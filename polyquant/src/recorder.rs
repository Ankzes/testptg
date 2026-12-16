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
const VERSION: &str = "nex-epoch-1";
const WS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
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
    let version: String =
        db.query_row("SELECT format FROM metadata WHERE id=1", [], |r| r.get(0))?;
    ensure!(version == VERSION, "incompatible recording");
    let mut query = db.prepare("SELECT id,n,batch FROM tape ORDER BY id")?;
    let mut rows = query.query([])?;
    let mut n = 0;
    while let Some(row) = rows.next()? {
        n += 1;
        ensure!(row.get::<_, i64>(0)? == n as i64, "missing batch");
        let raw = zstd::bulk::decompress(row.get_ref(2)?.as_blob()?, 64 * 1024 * 1024)?;
        let batch: Vec<Tick> = serde_json::from_slice(&raw)?;
        ensure!(row.get::<_, i64>(1)? == batch.len() as i64);
        for t in batch {
            e.apply(&t)?
        }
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
    let t = Tick { ms: now(), event };
    e.apply(&t)?;
    tx.try_send(t)
        .map_err(|_| anyhow::anyhow!("recorder overloaded or closed"))
}
async fn session(scanner: &Scanner, e: &mut Engine, tx: &Tx) -> Result<()> {
    let markets = scanner.discover(e.c.max_markets).await?;
    stream(WS, markets, e, tx).await
}
async fn stream(url: &str, markets: Vec<crate::Market>, e: &mut Engine, tx: &Tx) -> Result<()> {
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
    let refresh = last;
    loop {
        tokio::select! {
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
        ensure!(last.elapsed()<Duration::from_secs(22),"heartbeat timeout");
        ensure!(!awaiting_pong||ping.elapsed()<Duration::from_secs(20),"missing PONG");
        if !awaiting_pong&&ping.elapsed()>=Duration::from_secs(9){awaiting_pong=true;sock.send(Message::Text("PING".into())).await?;ping=Instant::now()}
        if !e.risk.kill&&tokio::fs::try_exists(&e.c.kill_file).await?{emit(e,tx,Event::Kill)?}
        emit(e,tx,Event::Beat)?;
        if e.risk.kill && e.stage().is_none(){return Ok(())}
        if check.elapsed()>Duration::from_secs(30){
        info!(synced=e.metrics.synced,packets=e.metrics.packets,equity=%e.risk.equity,halt=e.risk.halt,"paper status");check=Instant::now();
        }
        if e.stage().is_none()&&refresh.elapsed().as_secs()>=e.c.refresh_secs{
        // Refresh metadata and subscriptions together. No outstanding order spans generations.
        return Ok(())
        }
        }
        }
    }
}
async fn feed(e: &mut Engine, tx: &Tx) -> Result<()> {
    let scanner = Scanner::new()?;
    let mut pause = 1;
    loop {
        if tokio::fs::try_exists(&e.c.kill_file).await? && !e.risk.kill {
            emit(e, tx, Event::Kill)?
        }
        if e.risk.kill && e.stage().is_none() {
            return Ok(());
        }
        let before = e.metrics.synced;
        let result = session(&scanner, e, tx).await;
        emit(e, tx, Event::Down)?;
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
pub async fn run(path: PathBuf, mut e: Engine, seconds: u64) -> Result<Value> {
    let (tx, mut rx) = mpsc::channel::<Tick>(4096);
    let (db, mut e) = tokio::task::spawn_blocking(move || -> Result<_> {
        let tag = json!({"mode":e.mode,"record":e.diagnostic,"cfg":e.c}).to_string();
        let db = create(&path, &tag)?;
        if read(&db, &mut e)? > 0 {
            let reset = Tick {
                ms: now(),
                event: Event::Down,
            };
            e.apply(&reset)?;
            append(&db, &[reset])?;
        }
        Ok((db, e))
    })
    .await??;
    let writer = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut batch = Vec::with_capacity(64);
        while let Some(t) = rx.blocking_recv() {
            batch.push(t);
            std::thread::sleep(Duration::from_millis(12));
            while batch.len() < 64 {
                match rx.try_recv() {
                    Ok(t) => batch.push(t),
                    Err(_) => break,
                }
            }
            append(&db, &batch)?;
            batch.clear();
        }
        Ok(())
    });
    let mut shutdown = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let result = tokio::select! {r=feed(&mut e,&tx)=>r,_=sleep(Duration::from_secs(seconds)),if seconds>0=>Ok(()),r=tokio::signal::ctrl_c()=>r.map_err(Into::into),_=shutdown.recv()=>Ok(())};
    let down = emit(&mut e, &tx, Event::Down);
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
            stream(&url, markets, &mut engine, &tx),
        )
        .await?;
        assert!(res.is_err());
        server.await?;
        assert_eq!(engine.metrics.synced, 1);
        Ok(())
    }
}
