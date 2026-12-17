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
        stream: "btc/usd".into(),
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

fn reconnect(e: &mut Engine, dt: i64) {
    let mut start = ticks().remove(0);
    start.ms = T + dt;
    e.apply(&start).unwrap();
}
fn disconnect(e: &mut Engine, dt: i64) {
    e.apply(&Tick {
        ms: T + dt,
        event: Event::Down,
    })
    .unwrap()
}
fn resolution(dt: i64, winner: usize) -> Tick {
    Tick {
        ms: T + dt,
        event: Event::Resolved {
            market: pair().m.id,
            winner,
        },
    }
}

#[test]
fn pending_merge_restart_once() {
    let db = recorder::create(std::path::Path::new(":memory:"), "merge").unwrap();
    recorder::append(&db, &ticks()[..5]).unwrap();
    recorder::append(
        &db,
        &[Tick {
            ms: T + 500,
            event: Event::Down,
        }],
    )
    .unwrap();
    let mut e = engine(0, Mode::B);
    recorder::read(&db, &mut e).unwrap();
    assert_eq!(e.stage(), Some(Stage::Unknown));
    beat(&mut e, 5309);
    assert_eq!(e.stage(), Some(Stage::Merge));
    assert_eq!(e.risk.cash, dec!(45.195));
    assert!(e.risk.locked > D::ZERO);
    beat(&mut e, 5310);
    disconnect(&mut e, 5311);
    beat(&mut e, 5312);
    assert_eq!(e.risk.cash, dec!(50.18));
    assert_eq!(e.metrics.merged, 1);
    assert_eq!(e.risk.locked, D::ZERO);
}
#[test]
fn partial_needs_complete_ledger_and_gtd() {
    let mut e = engine(4, Mode::B);
    disconnect(&mut e, 220);
    reconnect(&mut e, 500);
    e.apply(&ticks()[5]).unwrap();
    assert_eq!(e.stage(), Some(Stage::Unknown));
    let held = e.risk.locked;
    e.risk.locked -= dec!(0.01);
    e.apply(&ticks()[8]).unwrap();
    assert_eq!(e.stage(), Some(Stage::Unknown));
    e.risk.locked = held;
    beat(&mut e, 4011);
    assert_eq!(e.stage(), Some(Stage::Unwind));
    assert_eq!(e.risk.locked, held);
    beat(&mut e, 4111);
    assert_eq!(e.risk.cash, dec!(49.90764));
    assert!(e.risk.halt);
    assert_eq!(e.risk.locked, D::ZERO);
    assert_eq!(e.metrics.censored, 1);
    assert!(e.metrics.rows.is_empty());
}
#[test]
fn no_fill_restart_cancel_and_requote() {
    for n in [2, 3] {
        let mut e = engine(n, Mode::B);
        disconnect(&mut e, 150);
        beat(&mut e, 3300);
        assert!(e.risk.locked > D::ZERO);
        reconnect(&mut e, 3500);
        e.apply(&ticks()[8]).unwrap();
        assert_eq!(e.risk.cash, dec!(50));
        assert_eq!(e.risk.locked, D::ZERO);
        assert!(!e.risk.halt);
        e.apply(&ticks()[9]).unwrap();
        assert_eq!(e.metrics.submitted, 2);
    }
}
#[test]
fn dust_waits_for_confirmed_payout() {
    let mut e = engine(3, Mode::B);
    let mut t = ticks();
    let Event::Data(raw) = &mut t[3].event else {
        unreachable!()
    };
    *raw = raw.replace("26", "16");
    e.apply(&t[3]).unwrap();
    e.apply(&t[5]).unwrap();
    e.apply(&t[6]).unwrap();
    beat(&mut e, 2120);
    assert_eq!(e.stage(), Some(Stage::AwaitSettlement));
    assert_eq!(e.metrics.dust, 1);
    beat(&mut e, 300001);
    assert_eq!(e.risk.cash, dec!(49.755));
    assert!(e.risk.locked > D::ZERO);
    e.apply(&resolution(300010, 0)).unwrap();
    assert_eq!(e.risk.cash, dec!(50.255));
    assert_eq!(e.risk.locked, D::ZERO);
    e.apply(&resolution(300011, 0)).unwrap();
    assert_eq!(e.metrics.settled, 1);
}
#[test]
fn failed_exit_no_synthetic_sale() {
    let mut e = engine(4, Mode::B);
    let t = ticks();
    e.apply(&t[5]).unwrap();
    e.apply(&t[6]).unwrap();
    beat(&mut e, 2120);
    beat(&mut e, 5000);
    assert_eq!(e.metrics.no_exit, 1);
    assert!(e.risk.halt);
    assert!(e.risk.locked > D::ZERO);
    e.apply(&resolution(300001, 1)).unwrap();
    assert_eq!(e.risk.cash, dec!(47.595));
    assert_eq!(e.metrics.settled, 1);
    assert_eq!(e.metrics.fees, D::ZERO);
}
#[test]
fn c_holds_to_outcome_and_never_uses_terminal_ev_for_a_sale() {
    let p = pair();
    let mut e = Engine::new(
        cfg(),
        Mode::C,
        vec![polyquant::research::Signal {
            ms: T + 1,
            market: p.m.id,
            end: p.m.end,
            stream: "btc/usd".into(),
            p: 0.8,
            margin: 0.05,
        }],
    );
    for t in ticks().iter().take(4) {
        e.apply(t).unwrap()
    }
    beat(&mut e, 100000);
    assert_eq!(e.stage(), Some(Stage::AwaitSettlement));
    assert_eq!(e.metrics.unwinds, 0);
    assert!(e.risk.locked > D::ZERO);
    e.apply(&resolution(300100, 0)).unwrap();
    assert_eq!(e.risk.cash, dec!(52.595));
}
#[test]
fn maker_limits_and_adverse_reprice() {
    let mut p = pair();
    let c = cfg();
    for b in &mut p.b {
        b.bids.insert(dec!(0.48), dec!(60));
        b.asks.insert(dec!(0.52), dec!(60));
    }
    let plan = strategy::maker(&p, &c, Mode::B, None, T).unwrap();
    assert_eq!(plan.size, [dec!(6); 2]);
    let mut fake = plan;
    fake.limit = [dec!(0.5); 2];
    fake.size = [dec!(5); 2];
    fake.net = dec!(1);
    assert!(Risk::new(&c).reserve(&c, &p, &fake, T).is_err());
    let mut e = engine(4, Mode::B);
    let mut t = ticks().remove(5);
    let Event::Data(raw) = &mut t.event else {
        unreachable!()
    };
    *raw = raw.replace("0.48", "0.46").replace("0.52", "0.54");
    e.apply(&t).unwrap();
    assert_eq!(e.metrics.adverse_cancels, 1);
    beat(&mut e, 1110);
    assert_eq!(e.stage(), Some(Stage::Unwind));
}
#[test]
fn unsupported_clears_and_marks_expire() {
    let mut e = engine(4, Mode::B);
    e.apply(&Tick {
        ms: T + 250,
        event: Event::Unsupported("bad".into()),
    })
    .unwrap();
    assert_eq!(e.metrics.unsupported, 1);
    assert_eq!(e.stage(), Some(Stage::Unknown));
    assert!(e.books.is_empty());
    beat(&mut e, 300011);
    assert!(e.metrics.marks.is_empty());
}

#[test]
fn unwind_floor_is_bound_before_latency() {
    let mut e = engine(4, Mode::B);
    let mut t = ticks();
    for item in &t[5..7] {
        e.apply(item).unwrap()
    }
    beat(&mut e, 2120);
    t[7].ms = T + 2220;
    let Event::Data(raw) = &mut t[7].event else {
        unreachable!()
    };
    *raw = raw
        .replace("0.48", "0.45")
        .replace("0.52", "0.55")
        .replace("1800000003000", "1800000002210");
    e.apply(&t[7]).unwrap();
    assert_eq!(e.metrics.no_exit, 1);
    assert_eq!(e.risk.cash, dec!(47.595));
    assert_eq!(e.stage(), Some(Stage::Unwind));
    beat(&mut e, 2320);
    assert_eq!(e.risk.locked, D::ZERO);
    assert_eq!(e.risk.cash, dec!(49.75837));
}

#[test]
fn unknown_delay_is_recordable_not_executable() {
    let mut t = ticks();
    let Event::Start(ref mut list) = t[0].event else {
        unreachable!()
    };
    list[0].delay = None;
    list[0].itode = Some(true);
    list[0].delay_source = polyquant::DelaySource::Unknown;
    for scenario in [None, Some(200)] {
        let mut c = cfg();
        c.taker_delay_scenario_ms = scenario;
        let mut e = Engine::new(c, Mode::B, vec![]);
        for item in &t[..2] {
            e.apply(item).unwrap();
        }
        assert_eq!(e.metrics.synced, 1);
        assert_eq!(e.metrics.submitted, u64::from(scenario.is_some()));
        if scenario.is_none() {
            let p = e.books.values().next().unwrap();
            let x = strategy::maker(p, &e.c, Mode::B, None, T + 10).unwrap();
            assert!(e.risk.validate(&e.c, p, &x, T + 10).is_err());
        }
    }
}

#[test]
fn smoke_needs_two_mirrored_successors_after_cached_books() {
    let mut t = ticks();
    let Event::Data(raw) = &mut t[1].event else {
        unreachable!()
    };
    let mut books: serde_json::Value = serde_json::from_str(raw).unwrap();
    for b in books.as_array_mut().unwrap() {
        b.as_object_mut().unwrap().remove("seq");
        b.as_object_mut().unwrap().remove("epoch");
    }
    *raw = books.to_string();
    let mut e = engine(0, Mode::A);
    for item in &t[..2] {
        e.apply(item).unwrap();
    }
    let p = pair();
    let mut change: serde_json::Value = serde_json::from_str::<serde_json::Value>(include_str!(
        "../fixtures/public-49986475246.json"
    ))
    .unwrap()["delta"]
        .take();
    change["market"] = json!(p.m.id);
    for i in [0, 1] {
        let v = &mut change["price_changes"][i];
        v["asset_id"] = json!(p.m.tokens[i]);
        v["price"] = json!(if i == 0 { "0.48" } else { "0.52" });
    }
    for (j, seq) in [92249, 92249, 92250].into_iter().enumerate() {
        for i in [0, 1] {
            change["price_changes"][i]["seq"] = json!(seq);
        }
        change["timestamp"] = json!(T + 20);
        e.apply(&Tick {
            ms: T + 21,
            event: Event::Data(change.to_string()),
        })
        .unwrap();
        assert_eq!(e.metrics.sequence_verified, u64::from(j == 2));
    }
    assert_eq!(e.metrics.snapshots, 2);
    assert_eq!(e.metrics.updates, 4);
    assert_eq!(e.metrics.duplicates, 2);
}

fn snapshots() -> Vec<serde_json::Value> {
    let Event::Data(raw) = &ticks()[1].event else {
        unreachable!()
    };
    serde_json::from_str(raw).unwrap()
}

fn frame(p: &mut Pair, v: &serde_json::Value) -> anyhow::Result<()> {
    p.apply(parse(&v.to_string())?.pop().unwrap())?;
    Ok(())
}

#[test]
fn same_cursor_correction_requires_two_new_mirrored_updates() {
    let mut p = pair();
    let mut b = snapshots();
    b[0]["bids"][0]["size"] = json!("15");
    b[1]["asks"][0]["size"] = json!("15");
    for book in &b {
        frame(&mut p, book).unwrap();
    }
    assert_eq!(p.conflicts, 2);
    assert!(p.valid(T + 50, 500).is_err());
    change(&mut p, 0, 2, "e").unwrap();
    assert!(p.valid(T + 50, 500).is_err());
    change(&mut p, 1, 2, "e").unwrap();
    p.valid(T + 50, 500).unwrap();
    frame(&mut p, &b[0]).unwrap();
    assert_eq!(p.b[0].cursor.as_ref().unwrap().1, 2);
    assert!(change(&mut p, 0, 4, "e").is_err());
}

#[test]
fn unsequenced_reset_and_partial_cursor_do_not_authorize_trading() {
    let mut p = pair();
    let mut b = snapshots().remove(0);
    b["epoch"] = json!(null);
    assert!(frame(&mut p, &b).is_err());
    b["seq"] = json!(null);
    frame(&mut p, &b).unwrap();
    frame(&mut p, &b).unwrap();
    assert!(p.b[0].cursor.is_none());
    assert!(p.valid(T + 50, 500).is_err());
}

#[test]
fn time_regression_never_advances_freshness() {
    let mut p = pair();
    for i in 0..2 {
        change(&mut p, i, 2, "e").unwrap();
    }
    for mut book in snapshots() {
        book["seq"] = json!(3);
        book["timestamp"] = json!(T + 20);
        frame(&mut p, &book).unwrap();
    }
    assert_eq!(p.regressions, 2);
    assert_eq!(p.b[0].ms, T + 20);
    assert!(p.valid(T + 50, 500).is_err());
    for i in 0..2 {
        change(&mut p, i, 4, "e").unwrap();
    }
    p.valid(T + 50, 500).unwrap();
}

#[test]
fn tick_transition_needs_new_baselines_and_does_not_restore_spent_depth() {
    let mut p = pair();
    p.spent.insert((0, dec!(0.48)), dec!(3));
    let msg = json!({"event_type":"tick_size_change","asset_id":p.m.tokens[0],"market":p.m.id,"timestamp":T,"old_tick_size":"0.01","new_tick_size":"0.001"});
    frame(&mut p, &msg).unwrap();
    frame(&mut p, &msg).unwrap();
    assert_eq!(p.tick_changes, 1);
    assert!(p.resubscribe);
    change(&mut p, 0, 2, "e").unwrap();
    assert_eq!(p.skipped, 1);
    for b in snapshots() {
        frame(&mut p, &b).unwrap();
    }
    assert!(p.valid(T + 50, 500).is_err());
    for i in 0..2 {
        change(&mut p, i, 2, "e").unwrap();
    }
    p.valid(T + 50, 500).unwrap();
    assert_eq!(p.spent[&(0, dec!(0.48))], dec!(3));
}
