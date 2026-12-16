use polymarket_client_sdk_v2::clob::types::OrderType;
use polyquant::{
    Config, D,
    execution::{self, Stage, fee, walk},
    merge::Pending,
    orderbook::{Pair, parse},
    paper::{Engine, Event, Tick},
    recorder,
    risk::Risk,
    strategy::{self, Mode},
};
use rust_decimal_macros::dec;
use serde_json::json;
const T: i64 = 1800000000000;
fn cfg() -> Config {
    toml::from_str(include_str!("../config.toml")).unwrap()
}
fn ticks() -> Vec<Tick> {
    include_str!("../fixtures/demo.jsonl")
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}
fn engine(n: usize, mode: Mode) -> Engine {
    let mut e = Engine::new(cfg(), mode, vec![]);
    for t in ticks().iter().take(n) {
        e.apply(t).unwrap()
    }
    e
}
fn pair() -> Pair {
    engine(2, Mode::A).books.pop_first().unwrap().1
}
fn beat(e: &mut Engine, dt: i64) {
    e.apply(&Tick {
        ms: T + dt,
        event: Event::Beat,
    })
    .unwrap()
}
fn change(p: &mut Pair, i: usize, seq: u64, epoch: &str) -> anyhow::Result<()> {
    let raw = json!({"event_type":"price_change","market":p.m.id,"timestamp":T+50,"price_changes":[{"asset_id":p.m.tokens[i],"price":if i==0{"0.48"}else{"0.52"},"side":if i==0{"BUY"}else{"SELL"},"size":"14","epoch":epoch,"seq":seq.to_string()}]});
    p.apply(parse(&raw.to_string())?.pop().unwrap())?;
    Ok(())
}
#[test]
fn no_intermediate_publication() {
    let mut p = pair();
    change(&mut p, 0, 2, "e").unwrap();
    assert!(p.valid(T + 60, 100).is_err());
    change(&mut p, 1, 2, "e").unwrap();
    assert!(p.valid(T + 60, 100).is_ok());
    change(&mut p, 1, 2, "e").unwrap();
    assert_eq!(p.duplicates, 1);
    assert!(change(&mut p, 1, 4, "e").is_err());
    assert!(change(&mut p, 0, 3, "x").is_err());
    assert!(p.valid(T + 500, 100).is_err());
    assert!(p.valid(T, 100).is_err());
}
#[test]
fn crossed_and_shared() {
    let mut p = pair();
    let c = cfg();
    assert!(strategy::taker(&p, &c, c.capital).is_none());
    p.b[0].bids.insert(dec!(0.52), dec!(2));
    assert!(p.valid(T, 100).is_err());
    let mut p = pair();
    let f = execution::execute(
        &mut p,
        0,
        true,
        dec!(6),
        dec!(0.52),
        c.liquidity,
        OrderType::FOK,
    );
    assert_eq!(f.qty, D::ZERO);
    assert!(p.spent.is_empty());
    let f = execution::execute(
        &mut p,
        0,
        true,
        dec!(6),
        dec!(0.52),
        c.liquidity,
        OrderType::FAK,
    );
    assert_eq!(f.qty, dec!(5));
    assert_eq!(
        walk(&p, 1, false, dec!(5), D::ZERO, c.liquidity).qty,
        D::ZERO
    );
    assert_eq!(walk(&p, 0, true, dec!(5), D::ONE, c.liquidity).qty, D::ZERO);
}
#[test]
fn math_only_dislocated_depth_not_admissible() {
    let mut p = pair();
    let mut c = cfg();
    c.slippage = dec!(0.01);
    for b in &mut p.b {
        b.asks.clear();
        b.asks.insert(dec!(0.40), dec!(4));
        b.asks.insert(dec!(0.41), dec!(6));
    }
    let x = strategy::taker(&p, &c, dec!(10)).unwrap();
    assert_eq!(x.size, [dec!(5); 2]);
    assert_eq!(x.vwap, [dec!(0.406); 2]);
    assert!(x.net > D::ZERO);
    assert!(Risk::new(&c).reserve(&c, &p, &x, T).is_err());
    assert!(strategy::taker(&p, &c, dec!(3)).is_none());
}
#[test]
fn collateral_fees() {
    let mut m = pair().m;
    assert_eq!(fee(&m, dec!(0.5), dec!(5)), dec!(0.0875));
    m.rate = dec!(0.25);
    m.exponent = 2;
    assert_eq!(fee(&m, dec!(0.5), dec!(1)), dec!(0.01563));
    assert_eq!(fee(&m, dec!(0.01), dec!(5)), fee(&m, dec!(0.99), dec!(5)));
}
#[test]
fn risk_guards() {
    let p = pair();
    let c = cfg();
    c.validate().unwrap();
    let mut r = Risk::new(&c);
    let x = strategy::maker(&p, &c, Mode::B, None, T).unwrap();
    r.reserve(&c, &p, &x, T).unwrap();
    assert!(r.reserve(&c, &p, &x, T).is_err());
    r.locked = D::ZERO;
    r.mark(T, D::ZERO);
    r.cash -= dec!(3);
    r.mark(T + 10, D::ZERO);
    assert!(r.reserve(&c, &p, &x, T + 10).is_err());
    r.mark(T + 86400000, D::ZERO);
    assert_eq!(r.baseline, dec!(47));
    r.kill = true;
    assert!(r.reserve(&c, &p, &x, T).is_err());
    r.kill = false;
    r.cash -= dec!(2);
    r.mark(T + 86400001, D::ZERO);
    assert!(r.reserve(&c, &p, &x, T).is_err());
}
#[test]
fn merge_needs_receipt() {
    assert!(Pending::request([D::ZERO, D::ONE], T, D::ZERO).is_err());
    let mut b = [D::ONE; 2];
    let mut cash = D::ZERO;
    for (ms, net) in [(T - 1, D::ONE), (T, D::ZERO)] {
        assert!(
            Pending::request(b, T, D::ZERO)
                .unwrap()
                .settle(&mut b, &mut cash, ms, net)
                .is_err()
        );
        assert_eq!(cash, D::ZERO);
        assert_eq!(b, [D::ONE; 2]);
    }
}
#[test]
fn queue_no_touch_and_no_duplicate() {
    let mut e = engine(3, Mode::B);
    assert_eq!(e.metrics.fills, 0);
    let mut t = ticks();
    let Event::Data(s) = &mut t[3].event else {
        unreachable!()
    };
    *s = s.replace("26", "16");
    e.apply(&t[3]).unwrap();
    let cash = e.risk.cash;
    assert_eq!(cash, dec!(49.76));
    e.apply(&t[3]).unwrap();
    assert_eq!(cash, e.risk.cash);
    assert_eq!(e.stage(), Some(Stage::Partial));
}
#[test]
fn failure_freezes_cash() {
    let mut e = engine(4, Mode::B);
    let old = e.risk.cash;
    e.apply(&Tick {
        ms: T + 250,
        event: Event::Down,
    })
    .unwrap();
    beat(&mut e, 50000);
    assert!(e.risk.halt);
    assert!(e.risk.locked > D::ZERO);
    assert_eq!(old, e.risk.cash);
    assert_eq!(e.stage(), Some(Stage::Unknown));
}
#[test]
fn cancel_then_unwind() {
    let mut e = engine(4, Mode::B);
    let t = ticks();
    for i in [5, 6] {
        e.apply(&t[i]).unwrap()
    }
    beat(&mut e, 2120);
    beat(&mut e, 2230);
    assert_eq!(e.metrics.unwinds, 1);
    assert!(e.risk.cash < cfg().capital);
    assert_eq!(e.stage(), None);
    assert_eq!(e.risk.cash, dec!(49.90764));
}
#[test]
fn locked_until_merge() {
    let mut e = engine(5, Mode::B);
    assert_eq!(e.stage(), Some(Stage::Merge));
    assert_eq!(e.risk.cash, dec!(45.195));
    assert!(e.risk.locked > D::ZERO);
    beat(&mut e, 5310);
    assert_eq!(e.risk.cash, dec!(50.18));
    assert_eq!(e.risk.locked, D::ZERO);
    assert_eq!(e.metrics.merged, 1)
}
#[test]
fn restart_rebuilds_ledger() {
    let db = recorder::create(std::path::Path::new(":memory:"), "test").unwrap();
    recorder::append(&db, &ticks()).unwrap();
    let mut e = engine(0, Mode::B);
    recorder::read(&db, &mut e).unwrap();
    let original = engine(usize::MAX, Mode::B);
    assert_eq!(original.report(1), e.report(1));
    assert_eq!(e.metrics.submitted, 1)
}
#[test]
fn invalid_protocol_and_fees() {
    let mut m = pair().m;
    m.tokens.swap(0, 1);
    m.tokens[0] = m.tokens[1].clone();
    assert!(m.validate().is_err());
    let mut m = pair().m;
    m.exponent = 8;
    assert!(m.validate().is_err());
    let mut c = cfg();
    c.daily_loss = dec!(3.01);
    assert!(c.validate().is_err());
}

#[test]
fn replay_measured_delay_and_duplicate_snapshot() {
    let mut c = cfg();
    c.measured_delay = true;
    let mut e = Engine::new(c, Mode::B, vec![]);
    let t = ticks();
    e.apply(&t[0]).unwrap();
    e.apply(&Tick {
        ms: T + 5,
        event: Event::Rtt(420),
    })
    .unwrap();
    e.apply(&t[1]).unwrap();
    e.apply(&t[1]).unwrap();
    assert_eq!(e.metrics.duplicates, 2);
    for item in &t[2..5] {
        e.apply(item).unwrap()
    }
    assert_eq!(e.stage(), Some(Stage::Submitted));
    assert_eq!(e.metrics.submitted, 1);
    beat(&mut e, 440);
    assert_eq!(e.stage(), Some(Stage::Resting));
    assert_eq!(e.metrics.fills, 0)
}
#[test]
fn directional_requires_past_matching_signal() {
    use polyquant::research::Signal;
    let mut p = pair();
    p.m.up_down = true;
    let mut s = Signal {
        market: p.m.id.clone(),
        ms: T + 10,
        p: 0.72,
        margin: 0.1,
        end: p.m.end,
    };
    assert!(strategy::maker(&p, &cfg(), Mode::C, Some(&s), T + 10).is_none());
    let x = strategy::maker(&p, &cfg(), Mode::C, Some(&s), T + 15).unwrap();
    assert_eq!(x.size, [dec!(5), D::ZERO]);
    assert!(strategy::maker(&p, &cfg(), Mode::C, Some(&s), T + 1011).is_none());
    s.end += 1000;
    assert!(strategy::maker(&p, &cfg(), Mode::C, Some(&s), T + 15).is_none());
}
#[test]
fn protocol_isolation_and_kill() {
    let mut c = cfg();
    c.protocol = "position".into();
    let mut e = Engine::new(c, Mode::B, vec![]);
    for t in ticks() {
        e.apply(&t).unwrap()
    }
    assert_eq!(e.metrics.submitted, 0);
    let mut e = engine(1, Mode::B);
    e.apply(&Tick {
        ms: T + 1,
        event: Event::Kill,
    })
    .unwrap();
    e.apply(&ticks()[1]).unwrap();
    assert_eq!(e.metrics.submitted, 0);
}
#[test]
fn corrupted_recording_stops_replay() {
    let db = recorder::create(std::path::Path::new(":memory:"), "test").unwrap();
    recorder::append(&db, &ticks()).unwrap();
    db.execute("UPDATE tape SET n=0", []).unwrap();
    assert!(recorder::read(&db, &mut engine(0, Mode::A)).is_err());
}
#[test]
fn unknown_after_restart_stays_blocked() {
    let db = recorder::create(std::path::Path::new(":memory:"), "test").unwrap();
    recorder::append(&db, &ticks()[..4]).unwrap();
    recorder::append(
        &db,
        &[Tick {
            ms: T + 245,
            event: Event::Down,
        }],
    )
    .unwrap();
    let mut e = engine(0, Mode::B);
    recorder::read(&db, &mut e).unwrap();
    assert_eq!(e.stage(), Some(Stage::Unknown));
    assert!(e.risk.halt);
    assert!(e.risk.locked > D::ZERO);
    assert_eq!(e.risk.cash, dec!(47.60));
}
