use polymarket_client_sdk_v2::clob::types::OrderType;
use polyquant::{
    D,
    execution::{execute, walk},
    orderbook::{Pair, parse},
    paper::{Event, Tick},
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

fn market() -> Pair {
    let line = include_str!("../fixtures/demo.jsonl")
        .lines()
        .next()
        .unwrap();
    let Tick {
        event: Event::Start(markets),
        ..
    } = serde_json::from_str(line).unwrap()
    else {
        panic!()
    };
    Pair::new(markets.into_iter().next().unwrap())
}

fn send(p: &mut Pair, msg: Value) -> anyhow::Result<()> {
    for f in parse(&msg.to_string())? {
        p.apply(f)?;
    }
    Ok(())
}

fn snapshot(p: &mut Pair, n: u64, q: u32) {
    for i in [0, 1] {
        let msg = json!({"event_type":"book","market":p.m.id,"timestamp":n,"asset_id":p.m.tokens[i],"epoch":"e","seq":n,
            "bids":[{"price":"0.48","size":q}],"asks":[{"price":"0.52","size":q}]});
        send(p, msg).unwrap();
    }
}

fn changes(p: &mut Pair, levels: &[(usize, u64, u32)]) -> anyhow::Result<()> {
    let changes:Vec<_>=levels.iter().map(|&(i,n,q)|json!({
        "asset_id":p.m.tokens[i],"side":if i==0{"BUY"}else{"SELL"},"price":if i==0{"0.48"}else{"0.52"},
        "size":q,"epoch":"e","seq":n
    })).collect();
    send(
        p,
        json!({"event_type":"price_change","market":p.m.id,"timestamp":levels.last().unwrap().1,"price_changes":changes}),
    )
}

fn take(p: &mut Pair) -> D {
    execute(p, 1, true, dec!(10), dec!(0.52), dec!(0.5), OrderType::FAK).qty
}

fn available(p: &Pair) -> D {
    walk(p, 0, false, dec!(10), dec!(0.48), dec!(0.5)).qty
}

#[test]
fn mirrored_refill_only_restores_proven_increase() {
    let mut p = market();
    snapshot(&mut p, 1, 10);
    assert_eq!(take(&mut p), dec!(5));
    changes(&mut p, &[(0, 2, 4)]).unwrap();
    assert_eq!(take(&mut p), D::ZERO);
    changes(&mut p, &[(1, 2, 4), (1, 3, 10), (0, 3, 10)]).unwrap();
    p.valid(3, 10).unwrap();
    assert_eq!(available(&p), dec!(3));
    assert_eq!(take(&mut p), dec!(3));
    changes(&mut p, &[(0, 2, 4), (1, 2, 4), (0, 3, 10), (1, 3, 10)]).unwrap();
    assert_eq!(available(&p), D::ZERO);
    changes(&mut p, &[(1, 4, 0), (1, 5, 10), (0, 4, 0), (0, 5, 10)]).unwrap();
    assert_eq!(available(&p), dec!(5));
}

#[test]
fn reconnect_and_snapshot_gap_do_not_recredit_consumed_depth() {
    let mut p = market();
    snapshot(&mut p, 1, 10);
    assert_eq!(take(&mut p), dec!(5));
    changes(&mut p, &[(0, 2, 0)]).unwrap();
    assert!(changes(&mut p, &[(1, 3, 0)]).is_err());
    let mut resumed = market();
    resumed.spent = p.spent;
    snapshot(&mut resumed, 10, 10);
    assert_eq!(available(&resumed), D::ZERO);
    snapshot(&mut resumed, 20, 10);
    assert_eq!(available(&resumed), D::ZERO);
    snapshot(&mut resumed, 21, 6);
    snapshot(&mut resumed, 22, 10);
    assert_eq!(available(&resumed), dec!(2));
    assert_eq!(take(&mut resumed), dec!(2));
    snapshot(&mut resumed, 22, 10);
    assert_eq!(available(&resumed), D::ZERO);
}

#[test]
fn fluctuations_above_used_floor_preserve_a_partial_debit() {
    let mut p = market();
    snapshot(&mut p, 1, 10);
    assert_eq!(
        execute(
            &mut p,
            0,
            false,
            dec!(2),
            dec!(0.48),
            dec!(0.5),
            OrderType::FOK
        )
        .qty,
        dec!(2)
    );
    changes(&mut p, &[(0, 2, 8), (1, 2, 8), (0, 3, 10), (1, 3, 10)]).unwrap();
    assert_eq!(take(&mut p), dec!(3));
    assert_eq!(available(&p), D::ZERO);
    changes(&mut p, &[(1, 4, 0), (0, 4, 8), (1, 5, 10), (0, 5, 10)]).unwrap();
    assert_eq!(available(&p), D::ZERO);
}
