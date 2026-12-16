use crate::{D, Market};
use anyhow::{Context, Result, bail, ensure};
use rust_decimal_macros::dec;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};

pub type Levels = BTreeMap<D, D>;
#[derive(Default, Debug)]
pub struct Book {
    pub bids: Levels,
    pub asks: Levels,
    pub ms: i64,
    pub cursor: Option<(String, u64)>,
    pub ready: bool,
}
impl Book {
    pub fn bid(&self) -> Option<D> {
        self.bids.last_key_value().map(|x| *x.0)
    }
    pub fn ask(&self) -> Option<D> {
        self.asks.first_key_value().map(|x| *x.0)
    }
    pub fn mid(&self) -> Option<D> {
        Some((self.bid()? + self.ask()?) / D::TWO)
    }
    fn set(&mut self, buy: bool, p: D, q: D) {
        let side = if buy { &mut self.bids } else { &mut self.asks };
        if q.is_zero() {
            side.remove(&p);
        } else {
            side.insert(p, q);
        }
    }
}
#[derive(Debug)]
pub struct Pair {
    pub m: Market,
    pub b: [Book; 2],
    // Canonical key is the bid that funds the liquidity, including the opposite ask.
    pub spent: HashMap<(usize, D), D>,
    pub dirty: bool,
    pub duplicates: u64,
}
#[derive(Debug, Clone)]
pub struct Trade {
    pub side: usize,
    pub p: D,
    pub q: D,
    pub key: String,
    pub ms: i64,
}
#[derive(Deserialize)]
struct Level {
    price: D,
    size: D,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum Number {
    Text(String),
    Int(u64),
}
impl Number {
    fn val(&self) -> Result<u64> {
        Ok(match self {
            Self::Int(n) => *n,
            Self::Text(t) => t.parse()?,
        })
    }
}
#[derive(Deserialize)]
struct Change {
    #[serde(alias = "token_id")]
    asset_id: String,
    side: String,
    price: D,
    size: D,
    epoch: Option<String>,
    seq: Option<Number>,
}
#[derive(Deserialize)]
pub struct Frame {
    pub market: String,
    event_type: String,
    timestamp: Number,
    #[serde(alias = "token_id")]
    asset_id: Option<String>,
    bids: Option<Vec<Level>>,
    asks: Option<Vec<Level>>,
    epoch: Option<String>,
    seq: Option<Number>,
    price_changes: Option<Vec<Change>>,
    side: Option<String>,
    price: Option<D>,
    size: Option<D>,
    transaction_hash: Option<String>,
}
pub fn parse(s: &str) -> Result<Vec<Frame>> {
    if s.trim_start().starts_with('[') {
        Ok(serde_json::from_str(s)?)
    } else {
        Ok(vec![serde_json::from_str(s)?])
    }
}
fn cursor(epoch: Option<String>, seq: Option<Number>) -> Result<Option<(String, u64)>> {
    match (epoch, seq) {
        (None, None) => Ok(None),
        (Some(e), Some(s)) if !e.is_empty() => Ok(Some((e, s.val()?))),
        _ => bail!("bad epoch/seq"),
    }
}
fn check(m: &Market, p: D, q: D) -> Result<()> {
    ensure!(
        p >= m.tick
            && p <= D::ONE - m.tick
            && (p % m.tick).is_zero()
            && (D::ZERO..=dec!(1000000000)).contains(&q)
            && q.normalize().scale() <= 6,
        "invalid level"
    );
    Ok(())
}
impl Pair {
    pub fn new(m: Market) -> Self {
        Self {
            m,
            b: Default::default(),
            spent: Default::default(),
            dirty: false,
            duplicates: 0,
        }
    }
    pub fn liquidity_key(i: usize, buy: bool, p: D) -> (usize, D) {
        if buy { (1 - i, D::ONE - p) } else { (i, p) }
    }
    pub fn fresh(&self, now: i64, age: i64) -> bool {
        self.b
            .iter()
            .all(|b| b.ready && b.cursor.is_some() && (0..=age).contains(&(now - b.ms)))
            && self.b[0].cursor == self.b[1].cursor
    }
    pub fn valid(&self, now: i64, age: i64) -> Result<()> {
        ensure!(self.fresh(now, age), "stale or unsynchronized");
        for i in 0..2 {
            let b = &self.b[i];
            let ask = b.ask().context("empty ask")?;
            ensure!(b.bid().context("empty bid")? < ask, "crossed");
            let opposite = &self.b[1 - i].bids;
            ensure!(
                b.asks.len() == opposite.len()
                    && b.asks
                        .iter()
                        .all(|(p, q)| opposite.get(&(D::ONE - *p)) == Some(q)),
                "mirror mismatch"
            );
        }
        Ok(())
    }
    fn idx(&self, id: &str) -> Result<usize> {
        self.m
            .tokens
            .iter()
            .position(|t| t == id)
            .context("unknown asset")
    }
    // Caller must discard the whole stream on an error, never publish intermediate changes.
    pub fn apply(&mut self, f: Frame) -> Result<Option<Trade>> {
        ensure!(f.market == self.m.id);
        let ms = i64::try_from(f.timestamp.val()?)?;
        let asset = f.asset_id.as_deref().unwrap_or("");
        match f.event_type.as_str() {
            "book" => {
                let i = self.idx(asset)?;
                let pos = cursor(f.epoch, f.seq)?;
                let old = &self.b[i];
                if let (Some((e, n)), Some((a, v))) = (&old.cursor, &pos) {
                    ensure!(e == a, "epoch changed");
                    if v < n {
                        self.duplicates += 1;
                        return Ok(None);
                    }
                }
                ensure!(
                    ms >= old.ms && (!old.ready || pos.is_some()),
                    "regressed book"
                );
                let mut next = Book {
                    ready: true,
                    ms,
                    cursor: pos,
                    ..Default::default()
                };
                for (buy, levels) in [(true, f.bids), (false, f.asks)] {
                    for l in levels.context("missing levels")? {
                        check(&self.m, l.price, l.size)?;
                        ensure!(l.size > D::ZERO);
                        ensure!(
                            !if buy { &next.bids } else { &next.asks }.contains_key(&l.price),
                            "duplicate level"
                        );
                        next.set(buy, l.price, l.size);
                    }
                }
                if old.ready && old.cursor == next.cursor {
                    ensure!(
                        old.bids == next.bids && old.asks == next.asks,
                        "conflicting snapshot"
                    );
                    if old.ms == next.ms {
                        self.duplicates += 1;
                        return Ok(None);
                    }
                }
                self.b[i] = next;
                self.dirty = true;
            }
            "price_change" => {
                for c in f.price_changes.context("missing changes")? {
                    let i = self.idx(&c.asset_id)?;
                    let b = &mut self.b[i];
                    ensure!(b.ready, "snapshot required");
                    let (e, n) = cursor(c.epoch, c.seq)?.context("missing NEX cursor")?;
                    if let Some((epoch, k)) = &b.cursor {
                        ensure!(*epoch == e, "epoch changed");
                        if n <= *k {
                            self.duplicates += 1;
                            continue;
                        }
                        ensure!(k.checked_add(1) == Some(n), "sequence gap");
                    }
                    ensure!(ms >= b.ms, "time regression");
                    let buy = match c.side.as_str() {
                        "BUY" => true,
                        "SELL" => false,
                        _ => bail!("bad side"),
                    };
                    check(&self.m, c.price, c.size)?;
                    b.set(buy, c.price, c.size);
                    b.cursor = Some((e, n));
                    b.ms = ms;
                    self.dirty = true;
                }
            }
            "last_trade_price" if f.side.as_deref() == Some("SELL") => {
                let (Some(key), Some(p), Some(q)) = (f.transaction_hash, f.price, f.size) else {
                    return Ok(None);
                };
                if key.is_empty() {
                    return Ok(None);
                }
                check(&self.m, p, q)?;
                return Ok(Some(Trade {
                    side: self.idx(asset)?,
                    p,
                    q,
                    key,
                    ms,
                }));
            }
            "last_trade_price" | "best_bid_ask" => (),
            _ => bail!("resubscribe on {}", f.event_type),
        }
        Ok(None)
    }
}
