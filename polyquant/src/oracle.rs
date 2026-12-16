use crate::{
    D, now,
    orderbook::{Pair, parse},
    paper::Event,
    recorder,
    rules::{self, STREAMS},
};
use anyhow::{Context, Result, ensure};
use futures::StreamExt;
use polymarket_client_sdk_v2::rtds::Client;
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::{BufRead, BufReader, BufWriter, Write},
    path::Path,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    time::{sleep, timeout},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    kind: String,
    stream: String,
    ms: i64,
    ts: i64,
    price: D,
}

#[derive(Default)]
struct Clock {
    last_ms: i64,
    last: HashMap<String, (i64, D)>,
}
impl Clock {
    fn accept(&mut self, s: &Sample) -> Result<bool> {
        ensure!(
            s.kind == "oracle" && STREAMS.contains(&s.stream.as_str()),
            "unexpected oracle source"
        );
        ensure!(
            s.ts > 0 && s.ms >= s.ts && s.price > D::ZERO && s.ms >= self.last_ms,
            "invalid oracle price or time"
        );
        self.last_ms = s.ms;
        if let Some(&(ts, p)) = self.last.get(&s.stream) {
            ensure!(
                ts != s.ts || p == s.price,
                "conflicting Chainlink timestamp"
            );
            if ts >= s.ts {
                return Ok(false);
            }
        }
        self.last.insert(s.stream.clone(), (s.ts, s.price));
        Ok(true)
    }
}

pub async fn collect(path: &Path, seconds: u64) -> Result<Value> {
    let mut file = tokio::fs::File::create_new(path).await?;
    let mut clock = Clock::default();
    let mut count = 0u64;
    let mut skipped = 0u64;
    let stop = sleep(Duration::from_secs(seconds));
    tokio::pin!(stop);
    let client = Client::default();
    let feed = client.subscribe_chainlink_prices(None)?;
    futures::pin_mut!(feed);
    loop {
        let row = tokio::select! {
          _=&mut stop,if seconds>0=>break,
          result=tokio::signal::ctrl_c()=>{result?;break},
          event=timeout(Duration::from_secs(30),feed.next())=>event.context("RTDS idle for 30 seconds")?.context("RTDS closed")??,
        };
        let ms = now();
        let stream = row.symbol.to_ascii_lowercase();
        if !STREAMS.contains(&stream.as_str())
            || !(0..=5000).contains(&ms.saturating_sub(row.timestamp))
        {
            skipped += 1;
            continue;
        }
        let sample = Sample {
            kind: "oracle".into(),
            ms,
            stream,
            ts: row.timestamp,
            price: row.value,
        };
        if !clock.accept(&sample)? {
            skipped += 1;
            continue;
        }
        let mut line = serde_json::to_vec(&sample)?;
        line.push(b'\n');
        file.write_all(&line).await?;
        count += 1;
    }
    file.sync_all().await?;
    ensure!(count > 0, "no public Chainlink updates");
    Ok(json!({"source":"Polymarket RTDS crypto_prices_chainlink","ticks":count,"skipped":skipped}))
}

pub fn join(tape: &Path, oracle: &Path, output: &Path) -> Result<Value> {
    let db = Connection::open_with_flags(tape, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut input = BufReader::new(File::open(oracle)?)
        .lines()
        .map(|line| -> Result<Sample> { Ok(serde_json::from_str(&line?)?) });
    let mut next = input.next().transpose()?.context("empty Chainlink file")?;
    let mut out = BufWriter::new(File::create_new(output)?);
    let mut books = BTreeMap::new();
    let mut pending = HashMap::<String, i64>::new();
    let mut clock = Clock::default();
    let mut exhausted = false;
    let mut last_ms = 0;
    let (mut samples, mut quotes, mut resolved, mut unsupported) = (0u64, 0u64, 0u64, 0u64);
    recorder::for_each(&db, |tick| {
        let ms = tick.ms;
        ensure!(ms >= last_ms, "market tape time regression");
        last_ms = ms;
        while !exhausted && next.ms < ms {
            ensure!(
                clock.accept(&next)?,
                "unordered or duplicate Chainlink stream"
            );
            serde_json::to_writer(&mut out, &next)?;
            out.write_all(b"\n")?;
            samples += 1;
            if let Some(s) = input.next() {
                next = s?
            } else {
                exhausted = true;
            }
        }
        match &tick.event {
            Event::Start(markets) => {
                books.clear();
                pending.retain(|_, end| ms.saturating_sub(*end) < 86_400_000);
                for m in markets {
                    m.validate()?;
                    if let Some(contract) = rules::contract(m) {
                        books.insert(m.id.clone(), (Pair::new(m.clone()), contract));
                    } else {
                        unsupported += 1
                    }
                }
            }
            Event::Down | Event::Unsupported(_) => books.clear(),
            Event::Data(raw) => {
                for frame in parse(raw)? {
                    if let Some((pair, _)) = books.get_mut(&frame.market) {
                        pair.apply(frame)?;
                    }
                }
                for (market, (p, contract)) in &mut books {
                    if !std::mem::take(&mut p.dirty) || p.valid(ms, 1000).is_err() {
                        continue;
                    }
                    let (stream, start) = *contract;
                    let ts = p.b[0].ms.min(p.b[1].ms);
                    if ts < start
                        || ms >= p.m.end
                        || clock.last.get(stream).is_none_or(|(t, _)| ms - t > 1000)
                    {
                        continue;
                    }
                    let b = &p.b[0];
                    let bid = b.bid().context("missing bid")?;
                    let ask = b.ask().context("missing ask")?;
                    let quote = json!({"kind":"quote","ms":ms,"ts":ts,"market":market,"stream":stream,
                "rule":"chainlink_spot_up_gte_open","start":start,"end":p.m.end,
                "up_bid":f64::try_from(bid)?,"up_ask":f64::try_from(ask)?,
                "down_bid":f64::try_from(D::ONE-ask)?,"down_ask":f64::try_from(D::ONE-bid)?,
                "bid_size":f64::try_from(b.bids[&bid])?,"ask_size":f64::try_from(b.asks[&ask])?});
                    writeln!(out, "{quote}")?;
                    pending.insert(market.clone(), p.m.end);
                    quotes += 1;
                }
            }
            Event::Resolved { market, winner } => {
                if let Some(end) = pending.remove(market) {
                    ensure!(*winner < 2 && ms >= end, "invalid settlement");
                    writeln!(
                        out,
                        "{}",
                        json!({"kind":"settled","ms":ms,"market":market,"up":*winner==0})
                    )?;
                    resolved += 1;
                }
            }
            _ => (),
        }
        Ok(())
    })?;
    out.flush()?;
    ensure!(
        quotes > 0,
        "no verified overlapping UP/DOWN quotes and Chainlink ticks"
    );
    Ok(
        json!({"oracle_ticks":samples,"quotes":quotes,"settled":resolved,"unsupported_market_instances":unsupported}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tape_join_is_point_in_time() -> Result<()> {
        use crate::paper::Tick;
        let dir =
            std::env::temp_dir().join(format!("polyquant-rtds-{}-{}", std::process::id(), now()));
        std::fs::create_dir(&dir)?;
        let db_path = dir.join("tape.sqlite");
        let raw = dir.join("oracle.jsonl");
        let joined = dir.join("joined.jsonl");
        let db = recorder::create(&db_path, "oracle-test")?;
        let mut ticks: Vec<Tick> = include_str!("../fixtures/demo.jsonl")
            .lines()
            .take(2)
            .map(serde_json::from_str)
            .collect::<serde_json::Result<_>>()?;
        let Event::Start(ref markets) = ticks[0].event else {
            unreachable!()
        };
        ticks.push(Tick {
            ms: markets[0].end + 1,
            event: Event::Resolved {
                market: markets[0].id.clone(),
                winner: 0,
            },
        });
        recorder::append(&db, &ticks)?;
        drop(db);
        let mut data = File::create_new(&raw)?;
        for (ms, ts) in [
            (1800000000000_i64, 1800000000000_i64),
            (1800000000010, 1800000000001),
        ] {
            writeln!(
                data,
                "{}",
                json!({"kind":"oracle","ms":ms,"ts":ts,"stream":"btc/usd","price":"30000"})
            )?;
        }
        let result = join(&db_path, &raw, &joined)?;
        assert_eq!(result["quotes"], 1);
        assert_eq!(result["settled"], 1);
        let rows: Vec<Value> = std::fs::read_to_string(&joined)?
            .lines()
            .map(serde_json::from_str)
            .collect::<serde_json::Result<_>>()?;
        assert_eq!(rows[1]["kind"], "quote");
        assert_eq!(rows[2]["kind"], "oracle");
        assert_eq!(rows[3]["up"], true);
        assert!(join(&db_path, &raw, &joined).is_err());
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
    #[test]
    fn duplicate_and_revised_ticks() {
        let mut c = Clock::default();
        let mut s = Sample {
            kind: "oracle".into(),
            ms: 1500,
            ts: 1000,
            stream: "btc/usd".into(),
            price: D::ONE,
        };
        assert!(c.accept(&s).unwrap());
        assert!(!c.accept(&s).unwrap());
        s.price = D::TWO;
        assert!(c.accept(&s).is_err());
        s.ts = 1501;
        assert!(c.accept(&s).is_err());
    }
}
