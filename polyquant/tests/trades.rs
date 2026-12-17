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

#[test]
fn empty_nex_identity_and_mirrored_buy_cannot_spend_queue() {
    let mut e = engine(true);
    let mut sell = packet(3);
    sell["transaction_hash"] = json!("");
    let mut buy = sell.clone();
    buy["side"] = json!("BUY");
    buy["asset_id"] = packet(4)["asset_id"].clone();
    buy["price"] = json!("0.52");
    send(&mut e, json!([sell, buy]));
    let m = &e.metrics.maker;
    assert_eq!(
        (m.raw_trades, m.buy, m.sell, m.missing_id, m.sell_missing_id),
        (2, 1, 1, 2, 1)
    );
    assert_eq!(m.sell_screen["matching_missing_id"], 1);
    assert_eq!(m.mirror_buy_screen["matching_missing_id"], 1);
    assert_eq!(m.queue_depleted, dec!(0));
    sell["trade_id"] = json!("match");
    buy["trade_id"] = json!("match");
    sell["size"] = json!("15");
    buy["size"] = json!("15");
    send(&mut e, json!([buy, sell]));
    let m = &e.metrics.maker;
    assert_eq!(m.queue_depleted, dec!(15));
    assert_eq!(m.execution["queue_ahead"], 1);
    assert_eq!(m.matched_volume, dec!(15));
    assert_eq!(e.metrics.fills, 0);
}

#[test]
fn screen_separates_timing_price_and_book_validity() {
    let mut e = engine(true);
    let mut print = packet(3);
    print["timestamp"] = json!(T + 110);
    send(&mut e, print.clone());
    print["timestamp"] = json!(T + 1011);
    send(&mut e, print.clone());
    print["timestamp"] = json!(T + 200);
    print["price"] = json!("0.47");
    send(&mut e, print.clone());
    send(&mut e, packet(5));
    print["price"] = json!("0.48");
    send(&mut e, print.clone());
    let m = &e.metrics.maker;
    for key in [
        "before_activation",
        "invalid_timestamp",
        "wrong_price",
        "older_than_book",
    ] {
        assert_eq!(m.sell_screen[key], 1);
        assert_eq!(m.execution[key], 1);
    }
    e.apply(&Tick {
        ms: T + 2600,
        event: Event::Data(print.to_string()),
    })
    .unwrap();
    assert_eq!(e.metrics.maker.unsynchronized, 1);
    assert_eq!(e.metrics.fills, 0);
}

#[test]
fn timeout_records_lifetime_and_excludes_late_trade() {
    let mut e = engine(true);
    let mut books = packet(5);
    for b in books.as_array_mut().unwrap() {
        b["timestamp"] = json!(T + 3100);
    }
    e.apply(&Tick {
        ms: T + 3110,
        event: Event::Data(books.to_string()),
    })
    .unwrap();
    let mut late = packet(3);
    late["timestamp"] = json!(T + 3210);
    e.apply(&Tick {
        ms: T + 3210,
        event: Event::Data(late.to_string()),
    })
    .unwrap();
    let m = &e.metrics.maker;
    assert_eq!(m.cancel_reasons["quote_timeout"], 1);
    assert_eq!(m.lifetime_ms_total, 3100);
    assert_eq!(m.lifetime_histogram["3001+"], 1);
    assert_eq!(m.execution["after_cancellation"], 1);
    assert_eq!(e.metrics.fills, 0);
}

#[test]
fn cli_read_only_does_not_append_experiment() {
    let path = std::env::temp_dir().join(format!(
        "polyquant-readonly-{}-{}.sqlite",
        std::process::id(),
        polyquant::now()
    ));
    let db = polyquant::recorder::create(&path, "fixture").unwrap();
    polyquant::recorder::append(&db, &[tick(0), tick(1), tick(2), tick(3)]).unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_polyquant"))
        .args(["replay", "--read-only", "--strategy", "b", "--db"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        report["experiments"][0]["metrics"]["maker"]["execution"]["fill"],
        1
    );
    let count: i64 = db
        .query_row("SELECT count(*) FROM experiments", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
    drop(db);
    std::fs::remove_file(path).unwrap();
}

use polyquant::maker::{Model, Policy};

fn simulation(model: Model) -> Engine {
    simulate(model, Policy::Baseline)
}
fn simulate(model: Model, policy: Policy) -> Engine {
    let mut e = Engine::maker_replay(
        toml::from_str(include_str!("../config.toml")).unwrap(),
        model,
        policy,
    );
    for i in 0..3 {
        e.apply(&tick(i)).unwrap()
    }
    e
}
fn anon(ms: i64, size: &str, buy: bool) -> Value {
    let mut print = packet(3);
    print["transaction_hash"] = json!("");
    print["size"] = json!(size);
    print["timestamp"] = json!(T + ms);
    if buy {
        print["asset_id"] = packet(4)["asset_id"].clone();
        print["side"] = json!("BUY");
        print["price"] = json!("0.52");
    }
    print
}
fn delta(ms: i64, seq: u64, size: &str) -> Value {
    let legs:Vec<_>=(0..2).map(|i|json!({"asset_id":packet(3+i)["asset_id"],"price":(["0.48","0.52"][i]),"size":size,"side":(["BUY","SELL"][i]),"epoch":"e","seq":seq})).collect();
    json!({"event_type":"price_change","market":packet(3)["market"],"timestamp":T+ms,"price_changes":legs})
}
#[test]
fn anonymous_is_opt_in_and_collapses_mirrors_and_repeats() {
    for model in [
        Model::Strict,
        Model::AnonymousConservative,
        Model::DepthScenario,
    ] {
        let mut e = simulation(model);
        send(
            &mut e,
            json!([
                anon(200, "10", true),
                anon(200, "10", false),
                anon(200, "10.0", false)
            ]),
        );
        assert_eq!(e.metrics.fills, 0);
        let expected = if model == Model::AnonymousConservative {
            dec!(10)
        } else {
            dec!(0)
        };
        assert_eq!(e.metrics.maker.matched_volume, expected);
        send(&mut e, anon(205, "7", false));
        assert_eq!(
            e.metrics.fills,
            u64::from(model == Model::AnonymousConservative)
        );
        assert_eq!(e.report(1)["maker_comparison"]["confirmed_fills"], false);
    }
}
#[test]
fn depth_requires_print_and_consecutive_mirrored_loss_and_caps_quantity() {
    let mut e = simulation(Model::DepthScenario);
    send(&mut e, delta(200, 2, "2"));
    assert_eq!(e.metrics.maker.queue_depleted, dec!(0));
    send(&mut e, anon(201, "80", false));
    assert_eq!(e.metrics.maker.queue_depleted, dec!(0));
    send(&mut e, delta(300, 3, "22"));
    send(&mut e, delta(400, 4, "5"));
    send(&mut e, anon(400, "80", true));
    send(&mut e, anon(400, "80", false));
    assert_eq!(e.metrics.maker.matched_volume, dec!(17));
    assert_eq!(e.metrics.maker.queue_depleted, dec!(15));
    assert_eq!(e.metrics.maker.fill_volume, dec!(1));
    assert_eq!(e.metrics.fills, 1);
}
#[test]
fn scenarios_cannot_replay_pre_disconnect_print() {
    for model in [Model::AnonymousConservative, Model::DepthScenario] {
        let mut e = simulation(model);
        e.apply(&Tick {
            ms: T + 180,
            event: Event::Down,
        })
        .unwrap();
        for i in 0..2 {
            let mut item = tick(i);
            item.ms = T + 190;
            e.apply(&item).unwrap();
        }
        send(&mut e, anon(170, "100", false));
        assert_eq!(e.metrics.fills, 0);
        assert_eq!(e.metrics.maker.queue_depleted, dec!(0));
    }
}

fn improve_bid() -> Value {
    let mut v = delta(900, 2, "30");
    v["price_changes"][0]["price"] = json!("0.49");
    v["price_changes"][1]["price"] = json!("0.51");
    v
}

#[test]
fn hold_does_not_jump_better_orders_or_extend_expiry() {
    for policy in [Policy::Baseline, Policy::Hold] {
        let mut e = simulate(Model::AnonymousConservative, policy);
        send(&mut e, improve_bid());
        send(&mut e, anon(920, "50", false));
        assert_eq!(e.metrics.fills, 0);
        e.apply(&Tick {
            ms: T + 1110,
            event: Event::Beat,
        })
        .unwrap();
        if policy == Policy::Baseline {
            assert_eq!(e.metrics.maker.cancel_reasons["best_bid_changed"], 1);
        } else {
            assert_eq!(e.metrics.maker.held_cycles, 1);
            assert_eq!(e.metrics.maker.execution["better_bid_ahead"], 1);
            assert_eq!(e.stage(), Some(Stage::Resting));
            for (ms, seq) in [(2000, 3), (3100, 4)] {
                let mut packet = improve_bid();
                packet["timestamp"] = json!(T + ms);
                for leg in packet["price_changes"].as_array_mut().unwrap() {
                    leg["seq"] = json!(seq);
                }
                e.apply(&Tick {
                    ms: T + ms,
                    event: Event::Data(packet.to_string()),
                })
                .unwrap();
            }
            e.apply(&Tick {
                ms: T + 3210,
                event: Event::Beat,
            })
            .unwrap();
            assert_eq!(e.metrics.maker.cancel_reasons["quote_timeout"], 1);
        }
    }
}

#[test]
fn hold_rejects_lost_level_and_censors_stale_book() {
    let mut e = simulate(Model::AnonymousConservative, Policy::Hold);
    send(&mut e, improve_bid());
    send(&mut e, delta(960, 3, "0"));
    e.apply(&Tick {
        ms: T + 1110,
        event: Event::Beat,
    })
    .unwrap();
    assert_eq!(e.metrics.maker.cancel_reasons["best_bid_changed"], 1);
    let mut e = simulate(Model::AnonymousConservative, Policy::Hold);
    send(&mut e, improve_bid());
    e.apply(&Tick {
        ms: T + 2500,
        event: Event::Beat,
    })
    .unwrap();
    assert_eq!(e.stage(), Some(Stage::Unknown));
    assert!(e.risk.locked > dec!(0));
}

#[test]
fn cli_rejects_scenarios_outside_read_only_b() {
    for flags in [
        vec!["--model", "anonymous_conservative"],
        vec!["--policy", "hold"],
        vec![
            "--model",
            "depth_scenario",
            "--read-only",
            "--strategy",
            "a",
        ],
    ] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_polyquant"))
            .arg("replay")
            .args(flags)
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("require replay --read-only"));
    }
}
