// Replaces v0.3 session; preserves the public signature and recorder contract.
type SnapshotFuture = std::pin::Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value>> + Send>>;

fn snapshot_request(api: &crate::api::Api, symbol: &str, delay: Duration) -> SnapshotFuture {
    let api = api.clone();
    let symbol = symbol.to_owned();
    Box::pin(async move {
        tokio::time::sleep(delay).await;
        api.public("/api/v3/depth", vec![("symbol", symbol), ("limit", "5000".into())]).await
    })
}

fn publish_pending(depth: &mut Depth, pending: &mut VecDeque<(Delta, i64)>, tx: &watch::Sender<Option<Book>>, generation: u64, rec: Option<&Recorder>) -> Result<bool> {
    let mut latest = None;
    while let Some((delta, ms)) = pending.pop_front() {
        if depth.apply(&delta)? {
            let mut bk = depth.book(ms, generation)?;
            // Preserve event age, including time spent waiting for the snapshot.
            let age = now_ms().saturating_sub(ms).max(0) as u64;
            bk.at = bk.at.checked_sub(Duration::from_millis(age)).context("invalid depth event age")?;
            if let Some(r) = rec { r.emit(Event::from_book(&bk))?; }
            latest = Some(bk);
        }
    }
    // Do not publish a partially validated buffered chain. A gap above returns an error.
    if let Some(bk) = latest {
        let age = bk.at.elapsed().as_millis();
        if age > 2500 {
            tx.send_replace(None);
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
) -> Result<()> {
    let ws_cfg = WebSocketConfig { max_message_size: Some(1024 * 1024), max_frame_size: Some(1024 * 1024), ..Default::default() };
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(10), connect_async_with_config("wss://wbs-api.mexc.com/ws", Some(ws_cfg), true)).await??;
    let mut channels = vec![format!("spot@public.aggre.depth.v3.api.pb@50ms@{s}")];
    if paper { channels.push(format!("spot@public.aggre.deals.v3.api.pb@50ms@{s}")); }
    let sub = serde_json::json!({"method":"SUBSCRIPTION","params":channels});
    tokio::time::timeout(Duration::from_secs(3), ws.send(Message::Text(sub.to_string()))).await??;
    let mut ping = tokio::time::interval(Duration::from_secs(15));
    let mut watchdog = tokio::time::interval(Duration::from_secs(1));
    let mut last = Instant::now();
    let started = Instant::now();
    let mut last_depth = Instant::now();
    let mut last_book = Instant::now();
    let mut depth: Option<Depth> = None;
    let mut pending = VecDeque::new();
    let api = crate::api::Api::new(false)?;
    let mut snapshot: Option<SnapshotFuture> = None;
    let mut attempts = 0_u32;
    let mut seen = HashSet::new();
    let mut order = VecDeque::new();
    loop {
        tokio::select! {
            _ = tx.closed() => return Ok(()),
            _ = ping.tick() => {
                tokio::time::timeout(Duration::from_secs(3), ws.send(Message::Text("{\"method\":\"PING\"}".into()))).await??;
            },
            _ = watchdog.tick() => {
                ensure!(last.elapsed() < Duration::from_secs(45), "no websocket frames");
                ensure!(started.elapsed() < Duration::from_secs(23*3600), "scheduled reconnect");
                let stale = tx.borrow().as_ref().is_some_and(|b| b.at.elapsed() > Duration::from_millis(2500));
                if stale {
                    tx.send_replace(None);
                    tracing::warn!(symbol=%s, "L2 inactive; entries must wait for fresh data");
                }
                ensure!(last_depth.elapsed() < Duration::from_secs(30), "no depth updates in 30s: inactive symbol");
                ensure!(last_book.elapsed() < Duration::from_secs(30), "no synchronized fresh book in 30s");
            },
            result = async { snapshot.as_mut().expect("guarded snapshot").await }, if snapshot.is_some() => {
                snapshot = None;
                let d = Depth::snapshot(&result?)?;
                let first = pending.front().context("missing buffered first delta")?.0.versions()?.0;
                tracing::debug!(symbol=%s, snapshot_version=d.version(), first, buffered=pending.len(), attempts, "L2 snapshot received");
                // MEXC's documented bootstrap rule; retry without waiting for another delta.
                if d.version() < first {
                    ensure!(attempts < 5, "snapshot too old after five attempts: snapshot={} first={first}", d.version());
                    attempts += 1;
                    snapshot = Some(snapshot_request(&api, s, Duration::from_millis(300)));
                    continue;
                }
                depth = Some(d);
                if publish_pending(depth.as_mut().context("depth missing")?, &mut pending, tx, generation, rec)? { last_book = Instant::now(); }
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
                                if publish_pending(d, &mut pending, tx, generation, rec)? { last_book = Instant::now(); }
                            } else if snapshot.is_none() {
                                attempts = 1;
                                snapshot = Some(snapshot_request(&api, s, Duration::ZERO));
                            }
                        }
                        if let Some(ds) = e.trades {
                            for t in ds.deals {
                                let side = match t.side { 1 => Side::Buy, 2 => Side::Sell, _ => continue };
                                ensure!(!t.id.is_empty(), "missing trade ID: paper fill integrity not guaranteed");
                                if !seen.insert(t.id.clone()) { continue; }
                                order.push_back(t.id);
                                if order.len() > 10000 { if let Some(id) = order.pop_front() { seen.remove(&id); } }
                                ensure!(t.time > 0 && t.time <= now_ms()+1000, "invalid trade timestamp");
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
    ensure!(!symbol.is_empty() && symbol.len() <= 40 && symbol.ends_with("USDT") && symbol.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()), "invalid symbol");
    let mut api = crate::api::Api::new(false)?;
    api.sync().await?;
    let _ = api.rules(&symbol).await?;
    let (maker_hint, taker_hint) = api.public_fee_hints(&symbol).await?;
    let (mut rx, mut trades) = start(symbol.clone(), true);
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
                    if b.at.elapsed() <= Duration::from_millis(2500) {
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
                    if now_ms().abs_diff(t.at_ms) <= 2500 {
                        match t.side { Side::Buy => buys += 1, Side::Sell => sells += 1 }
                    }
                },
                Err(broadcast::error::RecvError::Lagged(n)) => lagged += n,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    }
    spreads.sort_unstable(); depths.sort_unstable();
    let latest_age = rx.borrow().as_ref().map(|b| b.at.elapsed().as_millis() as u64);
    let tail = last_update.map(|t| t.elapsed().as_millis() as u64);
    if let Some(t) = tail { gaps.push(t); }
    ages.sort_unstable(); gaps.sort_unstable();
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
