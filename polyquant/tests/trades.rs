use polyquant::{
    execution::Stage,
    paper::{Engine, Event, Tick},
    strategy::Mode,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const T: i64 = 1800000000000;
fn tick(index: usize) -> Tick {
    serde_json::from_str(
        include_str!("../fixtures/demo.jsonl")
            .lines()
            .nth(index)
            .unwrap(),
    )
    .unwrap()
}
fn engine(accepted: bool) -> Engine {
    let cfg = toml::from_str(include_str!("../config.toml")).unwrap();
    let mut e = Engine::new(cfg, Mode::B, vec![]);
    for i in 0..if accepted { 3 } else { 2 } {
        e.apply(&tick(i)).unwrap()
    }
    e
}
fn packet(index: usize) -> Value {
    let Event::Data(data) = tick(index).event else {
        unreachable!()
    };
    serde_json::from_str(&data).unwrap()
}
fn send(e: &mut Engine, data: Value) {
    e.apply(&Tick {
        ms: T + 1010,
        event: Event::Data(data.to_string()),
    })
    .unwrap()
}

#[test]
fn same_timestamp_requires_a_previously_active_order_and_prior_book() {
    let book = packet(5);
    let mut trade = packet(3);
    trade["timestamp"] = json!(T + 1000);
    let forward = json!([book[0], book[1], trade]);
    let mut active = engine(true);
    send(&mut active, forward.clone());
    assert_eq!(active.metrics.fills, 1);
    let mut submitted = engine(false);
    send(&mut submitted, forward);
    assert_eq!(submitted.metrics.fills, 0);
    let mut reversed = engine(true);
    send(&mut reversed, json!([trade, book[0], book[1]]));
    assert_eq!(reversed.metrics.fills, 0);
}

#[test]
fn distinct_sells_in_one_transaction_only_deplete_queue_once_each() {
    let mut e = engine(true);
    let mut a = packet(3);
    a["size"] = json!("10");
    let mut dup = a.clone();
    dup["price"] = json!("0.480");
    dup["size"] = json!("10.00");
    dup["transaction_hash"] = json!("TEST0");
    let mut b = a.clone();
    b["size"] = json!("6");
    send(&mut e, json!([a, dup, b]));
    assert_eq!(e.metrics.duplicates, 1);
    assert_eq!(e.risk.cash, dec!(49.76));
    assert_eq!(e.stage(), Some(Stage::Partial));
}

#[test]
fn trade_id_disambiguates_identical_sells_and_blocks_replays() {
    let mut e = engine(true);
    let mut a = packet(3);
    a["size"] = json!("8");
    a["trade_id"] = json!("a");
    let mut b = a.clone();
    b["trade_id"] = json!("b");
    let mut dup = b.clone();
    dup["timestamp"] = json!(T + 201);
    send(&mut e, json!([a, b, dup]));
    assert_eq!(e.metrics.duplicates, 1);
    assert_eq!(e.risk.cash, dec!(49.76));
}

#[test]
fn unknown_identity_and_timestamp_equal_to_arrival_are_insufficient() {
    let mut e = engine(true);
    let mut trade = packet(3);
    trade["transaction_hash"] = json!("  ");
    send(&mut e, trade.clone());
    trade["timestamp"] = json!(T + 110);
    trade["trade_id"] = json!("alpha");
    send(&mut e, trade);
    assert_eq!(e.metrics.fills, 0);
    assert_eq!(e.risk.cash, dec!(50));
}
