use crate::{
    Config, now,
    paper::{Engine, Event, Tick},
    scanner::Scanner,
    strategy::Mode,
};
use anyhow::{Context, Result, bail, ensure};
use futures::{SinkExt, StreamExt};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{Instant, interval, sleep, timeout},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};
const VERSION: &str = "nex-epoch-2";
pub fn create(path: &Path, tag: &str) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.execute_batch("PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS metadata (id INTEGER PRIMARY KEY, format TEXT, tag TEXT);
 CREATE TABLE IF NOT EXISTS tape (id INTEGER PRIMARY KEY, n INTEGER, batch BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS experiments(id INTEGER PRIMARY KEY, ms INTEGER, spec TEXT, result TEXT);")?;
    conn.execute(
        "INSERT OR IGNORE INTO metadata VALUES(1,?,?)",
        params![VERSION, tag],
    )?;
    let (v, t): (String, String) =
        conn.query_row("SELECT format,tag FROM metadata WHERE id=1", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    ensure!(
        v == VERSION && t == tag,
        "different session/config, choose a new --db"
    );
    Ok(conn)
}
pub fn append(db: &Connection, batch: &[Tick]) -> Result<()> {
    let raw = serde_json::to_vec(batch)?;
    ensure!(raw.len() <= 64 * 1024 * 1024, "oversized batch");
    db.execute(
        "INSERT INTO tape(n,batch) VALUES(?,?)",
        params![batch.len() as i64, zstd::bulk::compress(&raw, 1)?],
    )?;
    Ok(())
}
pub fn read(db: &Connection, e: &mut Engine) -> Result<usize> {
    for_each(db, |tick| e.apply(tick))
}
pub fn for_each(db: &Connection, mut f: impl FnMut(&Tick) -> Result<()>) -> Result<usize> {
    let tx = db.unchecked_transaction()?;
    let result = visit(&tx, &mut f)?;
    tx.commit()?;
    Ok(result)
}
fn visit(db: &Connection, f: &mut impl FnMut(&Tick) -> Result<()>) -> Result<usize> {
    let version: String =
        db.query_row("SELECT format FROM metadata WHERE id=1", [], |r| r.get(0))?;
    ensure!(
        version == VERSION || version == "nex-epoch-1",
        "incompatible recording"
    );
    let mut query = db.prepare("SELECT id,n,batch FROM tape ORDER BY id")?;
    let mut rows = query.query([])?;
    let mut decode = |blob: &[u8], count: i64| -> Result<()> {
        let raw = zstd::bulk::decompress(blob, 64 * 1024 * 1024)?;
        let batch: Vec<Tick> = serde_json::from_slice(&raw)?;
        ensure!(
            count == i64::try_from(batch.len())? && count > 0,
            "invalid batch"
        );
        for t in batch {
            f(&t)?
        }
        Ok(())
    };
    let mut n = crate::rotation::archives(db, &mut decode)?;
    while let Some(row) = rows.next()? {
        n += 1;
        ensure!(row.get::<_, i64>(0)? == n as i64, "missing batch");
        decode(row.get_ref(2)?.as_blob()?, row.get(1)?)?;
    }
    Ok(n)
}
pub fn experiment(
    path: &Path,
    mut e: Engine,
    trials: usize,
    oracle: Option<&Path>,
) -> Result<Value> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let spec =
        json!({"mode":e.mode,"config":e.c,"oracle":oracle,"trials":trials,"version":VERSION});
    db.execute(
        "INSERT INTO experiments(ms,spec) VALUES(?,?)",
        params![now(), spec.to_string()],
    )?;
    let id = db.last_insert_rowid();
    let result = (|| -> Result<_> {
        let n = read(&db, &mut e)?;
        ensure!(n > 0 && e.metrics.packets > 0, "empty recording");
        let mut v = e.report(trials);
        v["batches"] = json!(n);
        Ok(v)
    })();
    let data = match &result {
        Ok(v) => v.clone(),
        Err(err) => json!({"error":err.to_string()}),
    };
    db.execute(
        "UPDATE experiments SET result=? WHERE id=?",
        params![data.to_string(), id],
    )?;
    result
}
pub fn analyze(path: &Path) -> Result<Vec<Value>> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut stmt = db.prepare("SELECT id,ms,spec,result FROM experiments ORDER BY id")?;
    let mut r = stmt.query([])?;
    let mut out = vec![];
    while let Some(row) = r.next()? {
        out.push(json!({"id":row.get::<_,i64>(0)?,"ms":row.get::<_,i64>(1)?,"spec":serde_json::from_str::<Value>(&row.get::<_,String>(2)?)?,"result":serde_json::from_str::<Value>(row.get::<_,Option<String>>(3)?.as_deref().unwrap_or("null"))?}))
    }
    Ok(out)
}
pub fn import(path: &Path, source: &Path, c: Config) -> Result<Value> {
    use std::io::{BufRead, BufReader};
    ensure!(!path.exists(), "import requires fresh --db");
    let mut e = Engine::new(c, Mode::A, vec![]);
    e.diagnostic = true;
    let mut db = create(path, "import")?;
    let tx = db.transaction()?;
    let mut chunk = vec![];
    for line in BufReader::new(std::fs::File::open(source)?).lines() {
        let t: Tick = serde_json::from_str(&line?)?;
        e.apply(&t)?;
        chunk.push(t);
        if chunk.len() >= 64 {
            append(&tx, &chunk)?;
            chunk.clear()
        }
    }
    if !chunk.is_empty() {
        append(&tx, &chunk)?
    }
    ensure!(e.metrics.packets > 0, "no data");
    tx.commit()?;
    Ok(e.report(1))
}
type Tx = mpsc::Sender<Tick>;
fn emit(e: &mut Engine, tx: &Tx, event: Event) -> Result<()> {
    let permit = tx
        .try_reserve()
        .map_err(|_| anyhow::anyhow!("recorder overloaded or closed"))?;
    let t = Tick { ms: now(), event };
    if let Err(err) = e.apply(&t) {
        if let Event::Data(mut raw) = t.event {
            raw.truncate(raw.floor_char_boundary(65536));
            permit.send(Tick {
                ms: t.ms,
                event: Event::Unsupported(raw),
            });
            e.metrics.unsupported += 1;
        }
        return Err(err);
    }
    permit.send(t);
    Ok(())
}
pub async fn smoke(c: Config, seconds: u64) -> Result<Value> {
    let mut engine = Engine::new(c, Mode::A, vec![]);
    engine.diagnostic = true;
    let (tx, mut rx) = mpsc::channel(256);
    let drain = async { while rx.recv().await.is_some() {} };
    let scanner = Scanner::new()?;
    let result = {
        let run = async {
            let markets = scanner.discover_config(&engine.c).await?;
            stream(
                crate::endpoints::WS,
                markets,
                &mut engine,
                &tx,
                &scanner,
                true,
            )
            .await?;
            ensure!(
                engine.metrics.sequence_verified > 0,
                "no continuous mirrored NEX updates"
            );
            Ok::<_, anyhow::Error>(engine.report(1))
        };
        tokio::select! {r=timeout(Duration::from_secs(seconds),run)=>r.context("smoke timeout without valid mirror").and_then(|v|v),_=drain=>bail!("smoke stopped")}
    };
    if result.is_err() {
        let m = &engine.metrics;
        tracing::error!(packets=m.packets,snapshots=m.snapshots,updates=m.updates,synced=m.synced,valid_markets=m.covered,disconnects=m.disconnects,reject=?m.reject, "smoke incomplete");
    }
    result
}
async fn stream(
    url: &str,
    mut markets: Vec<crate::Market>,
    e: &mut Engine,
    tx: &Tx,
    scanner: &Scanner,
    smoke: bool,
) -> Result<Option<Vec<crate::Market>>> {
    if let Some(active) = e.inventory_market().filter(|m| m.end > now()) {
        markets.retain(|m| m.id != active.id);
        markets.push(active.clone());
    }
    let assets: Vec<_> = markets.iter().flat_map(|m| &m.tokens).collect();
    let mut sock = timeout(Duration::from_secs(12), connect_async(url))
        .await??
        .0;
    sock.send(Message::Text(
        json!({"type":"market","assets_ids":assets,"initial_dump":true})
            .to_string()
            .into(),
    ))
    .await?;
    info!(markets = markets.len(), "subscribed");
    emit(e, tx, Event::Start(markets))?;
    let mut beat = interval(Duration::from_millis(100));
    beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last = Instant::now();
    let mut ping = last;
    let mut awaiting_pong = false;
    let mut check = last;
    let mut refresh = last;
    let mut polling = futures::stream::FuturesUnordered::new();
    let config = e.c.clone();
    let mut scanning = futures::stream::FuturesUnordered::new();
    let mut poll_at = Instant::now();
    let mut skip = 0usize;
    loop {
        tokio::select! {
        Some((market,result))=polling.next(),if !polling.is_empty()=>{
            match result{
             Ok(Some(winner))=>emit(e,tx,Event::Resolved{market,winner})?,
             Err(err)=>warn!(reason=%err,"resolution unavailable"),_=>()
            }
        }
        Some(result)=scanning.next(),if !scanning.is_empty()=>{
            match result{
              Ok(list)=>{
                let list:Vec<crate::Market>=list;
                if list.len()!=e.books.len()||list.iter().any(|m|e.books.get(&m.id).is_none_or(|p|&p.m!=m)){
                    if e.stage().is_none()||e.stage()==Some(crate::execution::Stage::AwaitSettlement){return Ok(Some(list))}
                    refresh=Instant::now()-Duration::from_secs(config.refresh_secs.saturating_sub(5));
                }
              },
              Err(err)=>warn!(reason=%err,"market refresh failed"),
            }
        }
        item=sock.next()=>{
        let msg=item.context("ws closed")??;last=Instant::now();
        match msg{
        Message::Text(s) if s=="PONG" =>{if awaiting_pong{
            let ms=ping.elapsed().as_millis().max(1) as i64;
            emit(e,tx,Event::Rtt(ms))?;awaiting_pong=false;
        }},
        Message::Text(s)=>emit(e,tx,Event::Data(s.to_string()))?,
        Message::Close(_)=>bail!("socket closed"),
        Message::Ping(b)=>sock.send(Message::Pong(b)).await?,_=>()
        }
        }
        _=beat.tick()=>{
        if Instant::now()>=poll_at && polling.is_empty(){
            poll_at=Instant::now()+Duration::from_secs(10);
            let expired=e.awaiting();
            if !expired.is_empty(){
                for i in 0..expired.len().min(4){
                    let market=expired[(skip+i)%expired.len()].clone();
                    polling.push(async move{let result=scanner.winner(&market).await;(market.id,result)});
                }
                skip=skip.wrapping_add(4);
            }
        }
        ensure!(last.elapsed()<Duration::from_secs(22),"heartbeat timeout");
        ensure!(!awaiting_pong||ping.elapsed()<Duration::from_secs(20),"missing PONG");
        if !awaiting_pong&&ping.elapsed()>=Duration::from_secs(9){awaiting_pong=true;sock.send(Message::Text("PING".into())).await?;ping=Instant::now()}
        if !e.risk.kill&&tokio::fs::try_exists(&e.c.kill_file).await?{emit(e,tx,Event::Kill)?}
        emit(e,tx,Event::Beat)?;
        if e.risk.kill && e.stage().is_none(){return Ok(None)}
        if check.elapsed()>Duration::from_secs(30){
        info!(synced=e.metrics.synced,packets=e.metrics.packets,equity=%e.risk.equity,halt=e.risk.halt,"paper status");check=Instant::now();
        }
        let rollover=e.books.values().any(|p|p.m.up_down&&p.m.end<=now());
        if scanning.is_empty()&&(refresh.elapsed().as_secs()>=config.refresh_secs||(rollover&&refresh.elapsed().as_secs()>=10)){
            refresh=Instant::now();
            scanning.push(scanner.discover_config(&config));
        }
        }
        }
        if smoke && e.metrics.sequence_verified > 0 {
            return Ok(None);
        }
    }
}
async fn discover(scanner: &Scanner, e: &Engine) -> Result<Vec<crate::Market>> {
    scanner.discover_config(&e.c).await
}
async fn feed(e: &mut Engine, tx: &Tx) -> Result<()> {
    let scanner = Scanner::new()?;
    let mut pause = 1;
    let mut next = None;
    loop {
        if tokio::fs::try_exists(&e.c.kill_file).await? && !e.risk.kill {
            emit(e, tx, Event::Kill)?
        }
        if e.risk.kill && e.stage().is_none() {
            return Ok(());
        }
        if let Some(market) = e.inventory_market().filter(|m| m.end <= now()).cloned() {
            match scanner.winner(&market).await {
                Ok(Some(winner)) => emit(
                    e,
                    tx,
                    Event::Resolved {
                        market: market.id,
                        winner,
                    },
                )?,
                Ok(None) => (),
                Err(error) => warn!(reason=%error,"settlement unavailable"),
            }
        }
        let before = e.metrics.synced;
        let markets = match next.take() {
            Some(list) => Ok(list),
            None => discover(&scanner, e).await,
        };
        let result = match markets {
            Ok(list) => stream(crate::endpoints::WS, list, e, tx, &scanner, false).await,
            Err(err) => Err(err),
        };
        if let Ok(Some(markets)) = result {
            next = Some(markets);
            pause = 1;
            continue;
        }
        down(e, tx).await?;
        if let Err(err) = result {
            warn!(reason=%err,backoff=pause,"stream unavailable");
            if e.metrics.synced > before {
                pause = 1
            }
            sleep(Duration::from_secs(pause)).await;
            pause = (pause * 2).min(60);
        }
    }
}
async fn down(e: &mut Engine, tx: &Tx) -> Result<()> {
    let permit = tx
        .reserve()
        .await
        .context("recorder closed before disconnect")?;
    let tick = Tick {
        ms: now(),
        event: Event::Down,
    };
    e.apply(&tick)?;
    permit.send(tick);
    Ok(())
}

fn write_queue(
    db: &Connection,
    path: &Path,
    rx: &mut mpsc::Receiver<Tick>,
    limit: u64,
) -> Result<()> {
    let mut batch = Vec::with_capacity(64);
    let mut last_check = std::time::Instant::now();
    let mut incoming = 0usize;
    while let Some(t) = rx.blocking_recv() {
        let mut current = Some(t);
        let mut payload = 0usize;
        if rx.is_empty() {
            std::thread::sleep(Duration::from_millis(12));
        }
        while let Some(t) = current {
            payload += match &t.event {
                Event::Data(raw) | Event::Unsupported(raw) => raw.len(),
                Event::Start(markets) => markets
                    .iter()
                    .map(|m| m.rules.len() + m.slug.len() + 1024)
                    .sum(),
                _ => 128,
            };
            batch.push(t);
            if batch.len() >= 64 || payload >= 4 << 20 {
                break;
            }
            current = rx.try_recv().ok();
        }
        incoming += payload;
        if incoming >= 16 << 20 || last_check.elapsed() >= Duration::from_secs(3) {
            crate::rotation::check_space(path, 0)?;
            incoming = 0;
            last_check = std::time::Instant::now();
        }
        append(db, &batch)?;
        crate::rotation::rotate(db, limit)?;
        batch.clear();
    }
    Ok(())
}

pub async fn run(path: PathBuf, mut e: Engine, seconds: u64) -> Result<Value> {
    let (tx, mut rx) = mpsc::channel::<Tick>(1024);
    let limit = e.c.rotate_mib;
    let (db, mut e, lease, path) = tokio::task::spawn_blocking(move || -> Result<_> {
        let tag = json!({"mode":e.mode,"record":e.diagnostic,"cfg":e.c}).to_string();
        let lease = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        lease.try_lock().context("another recorder owns the tape")?;
        crate::rotation::check_space(&path, 0)?;
        let db = create(&path, &tag)?;
        if read(&db, &mut e)? > 0 {
            crate::rotation::check_space(&path, 0)?;
            let reset = Tick {
                ms: now(),
                event: Event::Down,
            };
            e.apply(&reset)?;
            append(&db, &[reset])?;
        }
        Ok((db, e, lease, path))
    })
    .await??;
    let writer = tokio::task::spawn_blocking(move || -> Result<()> {
        let _lease = lease;
        write_queue(&db, &path, &mut rx, limit)
    });
    let mut shutdown = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let result = tokio::select! {
        r=feed(&mut e,&tx)=>r,
        _=tx.closed()=>Err(anyhow::anyhow!("recorder writer exited")),
        _=sleep(Duration::from_secs(seconds)),if seconds>0=>Ok(()),
        r=tokio::signal::ctrl_c()=>r.map_err(Into::into),
        _=shutdown.recv()=>Ok(())
    };
    let down = down(&mut e, &tx).await;
    drop(tx);
    writer.await??;
    result?;
    down?;
    ensure!(e.metrics.packets > 0, "no public data received");
    Ok(e.report(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn backpressure_preserves_disconnect_order() -> Result<()> {
        let mut e = Engine::new(
            toml::from_str(include_str!("../config.toml"))?,
            Mode::B,
            vec![],
        );
        let (tx, mut rx) = mpsc::channel(1);
        emit(&mut e, &tx, Event::Beat)?;
        assert!(emit(&mut e, &tx, Event::Kill).is_err());
        assert!(!e.risk.kill);
        let (sent, first) = tokio::join!(down(&mut e, &tx), rx.recv());
        sent?;
        assert!(matches!(first.unwrap().event, Event::Beat));
        assert!(matches!(rx.recv().await.unwrap().event, Event::Down));
        assert_eq!(e.metrics.disconnects, 1);
        Ok(())
    }

    #[tokio::test]
    async fn ws_round_trip() -> Result<()> {
        let mut lines = include_str!("../fixtures/demo.jsonl").lines();
        let Tick {
            event: Event::Start(markets),
            ..
        } = serde_json::from_str(lines.next().unwrap())?
        else {
            unreachable!()
        };
        let Tick {
            event: Event::Data(packet),
            ..
        } = serde_json::from_str(lines.next().unwrap())?
        else {
            unreachable!()
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let mut ws = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            let input = ws.next().await.unwrap().unwrap();
            let msg: Value = serde_json::from_str(input.to_text().unwrap()).unwrap();
            assert_eq!(msg["assets_ids"].as_array().unwrap().len(), 2);
            let packet = packet.replace("1800000000000", &now().to_string());
            ws.send(Message::Text(packet.into())).await.unwrap();
            ws.close(None).await.unwrap();
        });
        let mut engine = Engine::new(
            toml::from_str(include_str!("../config.toml"))?,
            Mode::A,
            vec![],
        );
        let (tx, _rx) = mpsc::channel(16);
        let res = timeout(
            Duration::from_secs(3),
            stream(&url, markets, &mut engine, &tx, &Scanner::new()?, false),
        )
        .await?;
        assert!(res.is_err());
        server.await?;
        assert_eq!(engine.metrics.synced, 1);
        Ok(())
    }
}
