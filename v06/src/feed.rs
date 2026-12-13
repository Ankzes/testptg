use crate::{
    l2::{Delta, Depth},
    model::*,
    replay::{Event, Recorder},
};
use anyhow::{ensure, Context, Result};
use futures_util::{SinkExt, StreamExt};
use prost::Message as Proto;
use rust_decimal::Decimal as D;
use std::{
    collections::{HashSet, VecDeque},
    time::{Duration, Instant},
};
use tokio::sync::{broadcast, watch};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{protocol::WebSocketConfig, Message},
};

// Wire-compatible subset of the official MEXC websocket-proto definitions.
#[derive(Clone, PartialEq, Proto)]
struct Envelope {
    #[prost(string, optional, tag = "3")]
    symbol: Option<String>,
    #[prost(int64, optional, tag = "6")]
    send_time: Option<i64>,
    #[prost(message, optional, tag = "313")]
    depth: Option<Delta>,
    #[prost(message, optional, tag = "315")]
    book: Option<Ticker>,
    #[prost(message, optional, tag = "314")]
    trades: Option<Deals>,
}
#[derive(Clone, PartialEq, Proto)]
struct Ticker {
    #[prost(string, tag = "1")]
    bid: String,
    #[prost(string, tag = "2")]
    bq: String,
    #[prost(string, tag = "3")]
    ask: String,
    #[prost(string, tag = "4")]
    aq: String,
    #[prost(string, tag = "5")]
    version: String,
}
#[derive(Clone, PartialEq, Proto)]
struct Deals {
    #[prost(message, repeated, tag = "1")]
    deals: Vec<Deal>,
}
#[derive(Clone, PartialEq, Proto)]
struct Deal {
    #[prost(string, tag = "1")]
    price: String,
    #[prost(string, tag = "2")]
    qty: String,
    #[prost(int32, tag = "3")]
    side: i32,
    #[prost(int64, tag = "4")]
    time: i64,
    #[prost(string, tag = "5")]
    id: String,
}

pub fn start(
    symbol: String,
    paper: bool,
    stale_ms: u64,
) -> (watch::Receiver<Option<Book>>, broadcast::Receiver<Trade>) {
    let (tx, rx) = watch::channel(None);
    let (dt, dr) = broadcast::channel(8192);
    tokio::spawn(async move {
        // Retain REST cooldown and trade IDs across reconnects.
        let mut state = match FeedState::new(0, stale_ms) {
            Ok(state) => state,
            Err(e) => {
                tracing::error!(error=%e, "public client initialization");
                return;
            }
        };
        loop {
            if tx.is_closed() {
                break;
            }
            state.generation += 1;
            if let Err(e) = run(&symbol, &tx, &dt, &mut state, paper, None).await {
                tracing::warn!(error=%e,"websocket reconnect");
            }
            tx.send_replace(None);
            if tx.is_closed() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
    (rx, dr)
}
struct FeedState {
    api: crate::api::Api,
    generation: u64,
    stale_ms: u64,
    seen: HashSet<String>,
    order: VecDeque<String>,
}
impl FeedState {
    fn new(generation: u64, stale_ms: u64) -> Result<Self> {
        Ok(Self {
            api: crate::api::Api::new(false)?,
            generation,
            stale_ms,
            seen: HashSet::new(),
            order: VecDeque::new(),
        })
    }

    fn fresh(&self, b: &Book) -> bool {
        b.at.elapsed().as_millis() <= u128::from(self.stale_ms)
            && now_ms().abs_diff(b.server_ms) <= self.stale_ms
    }

    // watch may coalesce None and Some; retain evidence in the next book.
    fn expire(&mut self, tx: &watch::Sender<Option<Book>>, depth: &mut Depth) {
        if tx.borrow().as_ref().is_some_and(|b| !self.fresh(b)) {
            tx.send_replace(None);
            self.generation += 1;
            depth.reset_history();
            tracing::warn!(
                generation = self.generation,
                stale_ms = self.stale_ms,
                "L2 stale; awaiting sequenced update"
            );
        }
    }

    fn remember_trade(&mut self, id: String) -> bool {
        if self.seen.contains(&id) {
            return false;
        }
        self.seen.insert(id.clone());
        self.order.push_back(id);
        if self.order.len() > 10000 {
            if let Some(id) = self.order.pop_front() {
                self.seen.remove(&id);
            }
        }
        true
    }
}

type SnapshotFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value>> + Send>>;

fn snapshot_request(api: &crate::api::Api, symbol: &str, delay: Duration) -> SnapshotFuture {
    let api = api.clone();
    let symbol = symbol.to_owned();
    Box::pin(async move {
        tokio::time::sleep(delay).await;
        api.public(
            "/api/v3/depth",
            vec![("symbol", symbol), ("limit", "5000".into())],
        )
        .await
    })
}

fn publish_pending(
    depth: &mut Depth,
    pending: &mut VecDeque<(Delta, i64)>,
    tx: &watch::Sender<Option<Book>>,
    state: &mut FeedState,
    rec: Option<&Recorder>,
) -> Result<bool> {
    // A depth update can arrive just before the watchdog tick.
    state.expire(tx, depth);
    let mut latest = None;
    while let Some((delta, ms)) = pending.pop_front() {
        if depth.apply(&delta)? {
            let mut bk = depth.book(ms, state.generation)?;
            // Preserve event age, including time spent waiting for the snapshot.
            let age = now_ms().saturating_sub(ms).max(0) as u64;
            bk.at = bk
                .at
                .checked_sub(Duration::from_millis(age))
                .context("invalid depth event age")?;
            if let Some(r) = rec {
                r.emit(Event::from_book(&bk))?;
            }
            latest = Some(bk);
        }
    }
    // Do not publish a partially validated buffered chain. A gap above returns an error.
    if let Some(bk) = latest {
        let age = bk.at.elapsed().as_millis();
        if !state.fresh(&bk) {
            depth.reset_history();
            if tx.send_replace(None).is_some() {
                state.generation += 1;
            }
            return Ok(false);
        }
        if tx.borrow().is_none() {
            tracing::info!(version=depth.version(), bid=%bk.bid, ask=%bk.ask, age_ms=age as u64, "L2 book synchronized");
        }
        tx.send_replace(Some(bk));
        return Ok(true);
    }
    // Duplicate/outdated deltas do not refresh timestamps.
    Ok(false)
}

pub async fn session(
    s: &str,
    tx: &watch::Sender<Option<Book>>,
    dt: &broadcast::Sender<Trade>,
    generation: u64,
    paper: bool,
    rec: Option<&Recorder>,
    stale_ms: u64,
) -> Result<()> {
    let mut state = FeedState::new(generation, stale_ms)?;
    run(s, tx, dt, &mut state, paper, rec).await
}

async fn run(
    s: &str,
    tx: &watch::Sender<Option<Book>>,
    dt: &broadcast::Sender<Trade>,
    state: &mut FeedState,
    paper: bool,
    rec: Option<&Recorder>,
) -> Result<()> {
    let ws_cfg = WebSocketConfig {
        max_message_size: Some(1024 * 1024),
        max_frame_size: Some(1024 * 1024),
        ..Default::default()
    };
    let (mut ws, _) = tokio::time::timeout(
        Duration::from_secs(10),
        connect_async_with_config("wss://wbs-api.mexc.com/ws", Some(ws_cfg), true),
    )
    .await??;
    let mut channels = vec![format!("spot@public.aggre.depth.v3.api.pb@50ms@{s}")];
    if paper {
        channels.push(format!("spot@public.aggre.deals.v3.api.pb@50ms@{s}"));
    }
    let sub = serde_json::json!({"method":"SUBSCRIPTION","params":channels});
    tokio::time::timeout(
        Duration::from_secs(3),
        ws.send(Message::Text(sub.to_string())),
    )
    .await??;
    let mut ping = tokio::time::interval(Duration::from_secs(15));
    let mut watchdog = tokio::time::interval(Duration::from_secs(1));
    let mut last = Instant::now();
    let started = Instant::now();
    let mut last_depth = Instant::now();
    let mut last_book = Instant::now();
    let mut depth: Option<Depth> = None;
    let mut pending: VecDeque<(Delta, i64)> = VecDeque::new();
    // A quiet stream keeps its sequence until the bounded resync deadline.
    let resync = Duration::from_millis((state.stale_ms * 2).max(8000));
    let mut snapshot: Option<SnapshotFuture> = None;
    let mut attempts = 0_u32;

    loop {
        tokio::select! {
            _ = tx.closed() => return Ok(()),
            _ = ping.tick() => {
                tokio::time::timeout(Duration::from_secs(3), ws.send(Message::Text("{\"method\":\"PING\"}".into()))).await??;
            },
            _ = watchdog.tick() => {
                ensure!(last.elapsed() < Duration::from_secs(45), "no websocket frames");
                ensure!(started.elapsed() < Duration::from_secs(23*3600), "scheduled reconnect");
                if let Some(d) = depth.as_mut() { state.expire(tx, d); }
                ensure!(last_depth.elapsed() < resync, "no depth updates for {resync:?}; resnapshot");
                ensure!(last_book.elapsed() < resync, "no synchronized fresh book for {resync:?}; resnapshot");
            },
            result = async { snapshot.as_mut().expect("guarded snapshot").await }, if snapshot.is_some() => {
                snapshot = None;
                let d = Depth::snapshot(&result?)?;
                let first = pending.front().context("missing buffered first delta")?.0.versions()?.0;
                tracing::debug!(symbol=%s, snapshot_version=d.version(), first, buffered=pending.len(), attempts, "L2 snapshot received");
                // Preserve MEXC bootstrap rule even on a quiet symbol.
                if d.version() < first {
                    ensure!(attempts < 5, "snapshot too old after five attempts: snapshot={} first={first}", d.version());
                    attempts += 1;
                    snapshot = Some(snapshot_request(&state.api, s, Duration::from_millis(300)));
                    continue;
                }
                depth = Some(d);
                if publish_pending(depth.as_mut().context("depth missing")?, &mut pending, tx, state, rec)? { last_book = Instant::now(); }
            },
            item = ws.next() => {
                let m = item.context("WS ended")??;
                last = Instant::now();
                match m {
                    Message::Binary(raw) => {
                        let e = Envelope::decode(raw.as_slice()).context("invalid public protobuf")?;
                        if e.symbol.as_deref() != Some(s) { continue; }
                        if let Some(delta) = e.depth {
                            let ms = e.send_time.context("L2 sendTime")?;
                            let wall = now_ms();
                            ensure!(ms > 0 && ms <= wall.saturating_add(1000) && wall.abs_diff(ms) <= 10000, "stale or future depth frame");
                            delta.versions()?;
                            last_depth = Instant::now();
                            pending.push_back((delta, ms));
                            ensure!(pending.len() <= 256, "snapshot buffer cap");
                            if let Some(d) = depth.as_mut() {
                                if publish_pending(d, &mut pending, tx, state, rec)? { last_book = Instant::now(); }
                            } else if snapshot.is_none() {
                                attempts = 1;
                                snapshot = Some(snapshot_request(&state.api, s, Duration::ZERO));
                            }
                        }
                        if let Some(ds) = e.trades {
                            if !tx.borrow().as_ref().is_some_and(|b| state.fresh(b)) { continue; }
                            for t in ds.deals {
                                let side = match t.side { 1 => Side::Buy, 2 => Side::Sell, _ => continue };
                                ensure!(!t.id.is_empty(), "missing trade ID: paper fill integrity not guaranteed");
                                if !state.remember_trade(t.id) { continue; }
                                ensure!(t.time > 0 && t.time <= now_ms()+1000, "invalid trade timestamp");
                                if now_ms().abs_diff(t.time) > state.stale_ms { continue; }
                                let tr = Trade { price: parse_decimal(&t.price)?, qty: parse_decimal(&t.qty)?, side, at_ms: t.time };
                                if tr.price > D::ZERO && tr.qty > D::ZERO {
                                    if let Some(r) = rec { r.emit(Event::Trade(tr.clone()))?; }
                                    let _ = dt.send(tr);
                                }
                            }
                        }
                    },
                    Message::Text(text) => {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                            if let Some(code) = v["code"].as_i64() { ensure!(code == 0, "WS rejected: {text}"); }
                            tracing::debug!(symbol=%s, response=%text, "WS response");
                        }
                    },
                    Message::Ping(p) => { tokio::time::timeout(Duration::from_secs(3), ws.send(Message::Pong(p))).await??; },
                    Message::Close(_) => return Ok(()),
                    _ => {}
                }
            }
        }
    }
}

// Standalone public-data preflight. Uses exactly the same decoder and L2 as paper.
pub async fn probe(symbol: String, seconds: u64) -> Result<()> {
    ensure!((5..=120).contains(&seconds), "probe seconds must be 5..120");
    ensure!(
        !symbol.is_empty()
            && symbol.len() <= 40
            && symbol.ends_with("USDT")
            && symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()),
        "invalid symbol"
    );
    let mut api = crate::api::Api::new(false)?;
    api.sync().await?;
    let _ = api.rules(&symbol).await?;
    let (maker_hint, taker_hint) = api.public_fee_hints(&symbol).await?;
    // The standalone probe takes no config file.
    const PROBE_STALE_MS: u64 = 2_500;
    let (mut rx, mut trades) = start(symbol.clone(), true, PROBE_STALE_MS);
    let start_time = Instant::now();
    let timer = tokio::time::sleep(Duration::from_secs(seconds));
    tokio::pin!(timer);
    let mut books = 0_u64;
    let mut warmed = 0_u64;
    let mut buys = 0_u64;
    let mut sells = 0_u64;
    let mut lagged = 0_u64;
    let mut resets = 0_u64;
    let mut generation = None;
    let mut last_update: Option<Instant> = None;
    let mut first_update_ms = None;
    let mut gaps = Vec::new();
    let mut ages = Vec::new();
    let mut spreads = Vec::new();
    let mut depths = Vec::new();
    loop {
        tokio::select! {
            _ = &mut timer => break,
            changed = rx.changed() => {
                changed?;
                let guard = rx.borrow_and_update();
                if let Some(b) = guard.as_ref() {
                    if generation.is_some() && generation != Some(b.generation) { resets += 1; }
                    generation = Some(b.generation);
                    if b.at.elapsed() <= Duration::from_millis(PROBE_STALE_MS) {
                        books += 1;
                        ages.push(b.at.elapsed().as_millis() as u64);
                        if first_update_ms.is_none() { first_update_ms = Some(start_time.elapsed().as_millis() as u64); }
                        if let Some(prev) = last_update { gaps.push(prev.elapsed().as_millis() as u64); }
                        last_update = Some(Instant::now());
                        if b.quality.warmed { warmed += 1; }
                        spreads.push((b.ask-b.bid)/b.bid*D::from(10000));
                        depths.push((b.bid*b.bid_qty).min(b.ask*b.ask_qty));
                    }
                }
            },
            trade = trades.recv() => match trade {
                Ok(t) => {
                    if now_ms().abs_diff(t.at_ms) <= PROBE_STALE_MS {
                        match t.side { Side::Buy => buys += 1, Side::Sell => sells += 1 }
                    }
                },
                Err(broadcast::error::RecvError::Lagged(n)) => lagged += n,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    }
    spreads.sort_unstable();
    depths.sort_unstable();
    let latest_age = rx
        .borrow()
        .as_ref()
        .map(|b| b.at.elapsed().as_millis() as u64);
    let tail = last_update.map(|t| t.elapsed().as_millis() as u64);
    if let Some(t) = tail {
        gaps.push(t);
    }
    ages.sort_unstable();
    gaps.sort_unstable();
    let summary = serde_json::json!({
        "symbol":symbol, "seconds":seconds,"books":books,"warmed":warmed,
        "buys":buys,"sells":sells,"lagged":lagged,"resets":resets,"generation":generation,
        "first_update_ms":first_update_ms,"latest_age_ms":latest_age,
        "max_gap_ms":gaps.last(),
        "p95_gap_ms":gaps.get(gaps.len().saturating_sub(1)*95/100),
        "p50_event_age_ms":ages.get(ages.len()/2),
        "p95_event_age_ms":ages.get(ages.len().saturating_sub(1)*95/100),
        "p99_event_age_ms":ages.get(ages.len().saturating_sub(1)*99/100),
        "maker_public":maker_hint.map(|f| f.to_string()),
        "taker_public":taker_hint.map(|f| f.to_string()),
        "median_spread_bps":spreads.get(spreads.len()/2).map(ToString::to_string),
        "p10_spread_bps":spreads.get(spreads.len().saturating_sub(1)/10).map(ToString::to_string),
        "p90_spread_bps":spreads.get(spreads.len().saturating_sub(1)*9/10).map(ToString::to_string),
        "median_depth_usdt":depths.get(depths.len()/2).map(ToString::to_string),
        "p10_depth_usdt":depths.get(depths.len().saturating_sub(1)/10).map(ToString::to_string)
    });
    println!("PROBE_JSON {summary}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn official_wire_book_fixture() {
        let e = Envelope::decode(&include_bytes!("../tests/fixtures/bbo.pb")[..]).unwrap();
        assert_eq!(e.symbol.as_deref(), Some("BTCUSDT"));
        let b = e.book.unwrap();
        assert_eq!(b.bid, "100");
        assert_eq!(b.ask, "100.5");
        assert_eq!(b.version, "42");
    }
    #[test]
    fn official_wire_trade_fixture() {
        let e = Envelope::decode(&include_bytes!("../tests/fixtures/trade.pb")[..]).unwrap();
        let d = e.trades.unwrap();
        assert_eq!(d.deals.len(), 1);
        assert_eq!(d.deals[0].side, 2);
        assert_eq!(d.deals[0].id, "test-id");
    }
    #[test]
    fn depth_wire_fixture() {
        let e = Envelope::decode(&include_bytes!("../tests/fixtures/depth.pb")[..]).unwrap();
        let d = e.depth.unwrap();
        assert_eq!(d.versions().unwrap(), (11, 12));
        assert_eq!(d.bids[0].price, "100");
    }
    #[test]
    fn malformed_frame_rejected() {
        assert!(Envelope::decode(&[0xff_u8][..]).is_err());
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    fn snapshot() -> Depth {
        Depth::snapshot(
            &serde_json::json!({"lastUpdateId":10,"bids":[["100","1"]],"asks":[["101","1"]]}),
        )
        .unwrap()
    }
    fn tick(seq: u64, ms: i64) -> (Delta, i64) {
        (
            Delta {
                from: seq.to_string(),
                to: seq.to_string(),
                ..Default::default()
            },
            ms,
        )
    }
    #[test]
    fn stale_expiry_survives_coalesced_watch_updates() {
        let mut depth = snapshot();
        let mut state = FeedState::new(1, 5000).unwrap();
        let (tx, mut rx) = watch::channel(None);
        let mut pending = VecDeque::from([tick(11, now_ms() - 3000)]);
        assert!(publish_pending(&mut depth, &mut pending, &tx, &mut state, None).unwrap());
        let before = rx.borrow_and_update().clone().unwrap();
        assert_eq!(before.generation, 1);
        pending.push_back(tick(11, now_ms()));
        assert!(!publish_pending(&mut depth, &mut pending, &tx, &mut state, None).unwrap());
        assert_eq!(rx.borrow().as_ref().unwrap().at, before.at);
        // No watchdog tick or receiver read between expiry and resumed data.
        state.stale_ms = 1000;
        pending.push_back(tick(12, now_ms()));
        assert!(publish_pending(&mut depth, &mut pending, &tx, &mut state, None).unwrap());
        let after = rx.borrow_and_update().clone().unwrap();
        assert_eq!(after.generation, 2);
        assert_eq!(before.bid, after.bid);
        assert!(!after.quality.warmed);
    }
    #[test]
    fn buffered_gap_and_stale_bootstrap_are_never_published() {
        let mut state = FeedState::new(1, 1000).unwrap();
        let (tx, rx) = watch::channel(None);
        let mut pending = VecDeque::from([tick(11, now_ms()), tick(13, now_ms())]);
        assert!(publish_pending(&mut snapshot(), &mut pending, &tx, &mut state, None).is_err());
        assert!(rx.borrow().is_none());
        pending.push_back(tick(11, now_ms() - 2000));
        assert!(!publish_pending(&mut snapshot(), &mut pending, &tx, &mut state, None).unwrap());
        assert!(rx.borrow().is_none());
    }
    #[test]
    fn reconnect_preserves_bounded_trade_deduplication() {
        let mut state = FeedState::new(1, 1000).unwrap();
        assert!(state.remember_trade("old".into()));
        state.generation += 1;
        assert!(!state.remember_trade("old".into()));
        for i in 0..10000 {
            assert!(state.remember_trade(i.to_string()));
        }
        assert_eq!(state.seen.len(), 10000);
        assert!(!state.seen.contains("old"));
    }
}
