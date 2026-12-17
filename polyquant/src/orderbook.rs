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
type Floors = HashMap<(usize, D), [Option<(D, u64)>; 2]>;

fn observe(floors: &mut Floors, key: (usize, D), i: usize, n: u64, from: D, to: D) {
    if from != to {
        let side = &mut floors.entry(key).or_default()[i];
        let candidate = (from.min(to), n);
        *side = Some(side.map_or(candidate, |x| x.min(candidate)));
    }
}

fn displayed(book: &Book, i: usize, (asset, p): (usize, D)) -> D {
    if i == asset {
        book.bids.get(&p)
    } else {
        book.asks.get(&(D::ONE - p))
    }
    .copied()
    .unwrap_or_default()
}

#[derive(Debug)]
pub struct Pair {
    pub m: Market,
    pub b: [Book; 2],
    // Canonical key is the bid that funds the liquidity, including the opposite ask.
    pub spent: HashMap<(usize, D), D>,
    floors: Floors,
    pub dirty: bool,
    pub duplicates: u64,
    pub conflicts: u64,
    pub regressions: u64,
    pub tick_changes: u64,
    pub resubscribe: bool,
    pub skipped: u64,
    high_ms: [i64; 2],
    quarantine: [bool; 2],
    pub snapshots: u64,
    pub updates: u64,
    pub advanced: [bool; 2],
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
    old_tick_size: Option<D>,
    new_tick_size: Option<D>,
    price_changes: Option<Vec<Change>>,
    side: Option<String>,
    price: Option<D>,
    size: Option<D>,
    transaction_hash: Option<String>,
    trade_id: Option<String>,
}
fn usable_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && s.bytes().all(|b| b.is_ascii_graphic())
}
pub(crate) struct Print {
    pub size: D,
    pub buy: bool,
    pub asset: usize,
    pub price: D,
    pub ms: i64,
    pub identified: bool,
}
impl Print {
    pub fn scenario(&self, m: &Market, model: crate::maker::Model) -> Option<Trade> {
        use crate::maker::Model;
        if model == Model::Strict
            || (self.buy && model != Model::DepthScenario)
            || check(m, self.price, self.size).is_err()
        {
            return None;
        }
        // Local grouping key only. Treat complementary legs as one possible event.
        Some(Trade {
            side: self.asset,
            p: self.price,
            q: self.size,
            ms: self.ms,
            key: format!(
                "local:{}:{}:{}",
                self.asset,
                self.price.normalize(),
                self.ms
            ),
        })
    }
}
impl Frame {
    // Observe before the strict SELL-only execution filter, never synthesize an ID.
    pub(crate) fn observe(
        &self,
        p: &Pair,
        now: i64,
        age: i64,
        m: &mut crate::metrics::Maker,
    ) -> Option<Print> {
        if self.event_type != "last_trade_price" {
            return None;
        }
        m.raw_trades += 1;
        m.with_seq += u64::from(self.seq.is_some());
        let identified = if self
            .trade_id
            .as_deref()
            .is_some_and(|id| usable_id(id.trim()))
        {
            m.trade_id += 1;
            true
        } else if self
            .transaction_hash
            .as_deref()
            .is_some_and(|id| usable_id(id.trim()))
        {
            m.tx_fallback += 1;
            true
        } else {
            m.missing_id += 1;
            false
        };
        let buy = match self.side.as_deref() {
            Some("SELL") => {
                m.sell += 1;
                m.sell_missing_id += u64::from(!identified);
                false
            }
            Some("BUY") => {
                m.buy += 1;
                true
            }
            _ => {
                m.unknown_side += 1;
                return None;
            }
        };
        let ms = self
            .timestamp
            .val()
            .ok()
            .and_then(|v| i64::try_from(v).ok())
            .unwrap_or(0);
        let invalid = ms <= 0 || ms > now || now - ms > age;
        m.invalid_timestamp += u64::from(invalid);
        let unsynced = p.valid(now, age).is_err();
        m.unsynchronized += u64::from(unsynced);
        let asset = p.idx(self.asset_id.as_deref().unwrap_or("")).ok();
        m.wrong_asset += u64::from(asset.is_none());
        let reason = if asset.is_none() {
            Some("wrong_asset")
        } else if invalid {
            Some("invalid_timestamp")
        } else if unsynced {
            Some("unsynchronized")
        } else if self.price.is_none() || self.size.is_none_or(|q| q <= D::ZERO) {
            Some("invalid_level")
        } else {
            None
        };
        if let Some(reason) = reason {
            let screen = if buy {
                &mut m.mirror_buy_screen
            } else {
                &mut m.sell_screen
            };
            *screen.entry(reason).or_default() += 1;
            return None;
        }
        let i = asset?;
        Some(Print {
            size: self.size?,
            buy,
            asset: if buy { 1 - i } else { i },
            price: if buy {
                D::ONE - self.price?
            } else {
                self.price?
            },
            ms,
            identified,
        })
    }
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
            floors: Default::default(),
            dirty: false,
            duplicates: 0,
            conflicts: 0,
            regressions: 0,
            tick_changes: 0,
            resubscribe: false,
            skipped: 0,
            high_ms: [0; 2],
            quarantine: [false; 2],
            snapshots: 0,
            updates: 0,
            advanced: [false; 2],
        }
    }
    pub fn liquidity_key(i: usize, buy: bool, p: D) -> (usize, D) {
        if buy { (1 - i, D::ONE - p) } else { (i, p) }
    }
    fn confirm_depth(&mut self) {
        if !self.trusted() {
            self.floors.clear();
            return;
        }
        if self.floors.is_empty() || self.b[0].cursor != self.b[1].cursor {
            return;
        }
        if self
            .b
            .iter()
            .any(|b| b.bid().zip(b.ask()).is_some_and(|(bid, ask)| bid >= ask))
        {
            self.floors.clear();
            return;
        }
        for (key, [left, right]) in self.floors.drain() {
            if let Some((floor, _)) = left
                && left == right
                && displayed(&self.b[0], 0, key) == displayed(&self.b[1], 1, key)
            {
                if floor.is_zero() {
                    self.spent.remove(&key);
                } else if let Some(used) = self.spent.get_mut(&key) {
                    *used = (*used).min(floor);
                }
            }
        }
    }
    fn trusted(&self) -> bool {
        self.quarantine == [false; 2] && (0..2).all(|i| self.b[i].ms >= self.high_ms[i])
    }
    pub fn fresh(&self, now: i64, age: i64) -> bool {
        self.trusted()
            && self
                .b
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
            "tick_size_change" => {
                self.idx(asset)?;
                let tick = f.new_tick_size.context("missing new tick")?;
                if tick == self.m.tick {
                    return Ok(None);
                }
                ensure!(
                    f.old_tick_size == Some(self.m.tick),
                    "unexpected tick transition"
                );
                let mut m = self.m.clone();
                m.tick = tick;
                m.validate()?;
                self.m = m;
                self.tick_changes += 1;
                self.resubscribe = true;
                self.b = Default::default();
                self.advanced = [false; 2];
                self.quarantine = [true; 2];
                self.floors.clear();
                self.dirty = true;
            }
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
                // NEX book is a complete replacement even at equal seq. A correction
                // invalidates both legs until each has a new sequenced update.
                let same = old.ready && old.cursor == next.cursor;
                if same && old.bids == next.bids && old.asks == next.asks && ms == old.ms {
                    self.duplicates += 1;
                    return Ok(None);
                }
                if same && next.cursor.is_some() && (old.bids != next.bids || old.asks != next.asks)
                {
                    self.conflicts += 1;
                    self.quarantine = [true; 2];
                    self.floors.clear();
                    self.advanced = [false; 2];
                } else if !same && next.cursor.is_some() && old.cursor.is_some() {
                    self.quarantine[i] = false;
                }
                if ms < old.ms {
                    self.regressions += 1;
                }
                self.high_ms[i] = self.high_ms[i].max(ms);
                if next.cursor.is_none() {
                    self.floors.clear();
                }
                if !self.spent.is_empty() && old.cursor != next.cursor {
                    if let (Some((_, prev)), Some((_, n))) = (&old.cursor, &next.cursor)
                        && prev.checked_add(1) == Some(*n)
                    {
                        for &key in self.spent.keys() {
                            observe(
                                &mut self.floors,
                                key,
                                i,
                                *n,
                                displayed(old, i, key),
                                displayed(&next, i, key),
                            );
                        }
                    } else {
                        self.floors.clear();
                    }
                }
                self.snapshots += 1;
                self.advanced[i] = false;
                self.b[i] = next;
                self.confirm_depth();
                self.dirty = true;
            }
            "price_change" => {
                for c in f.price_changes.context("missing changes")? {
                    let i = self.idx(&c.asset_id)?;
                    let b = &mut self.b[i];
                    if !b.ready && self.quarantine[i] {
                        self.skipped += 1;
                        continue;
                    }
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
                    // Exchange timestamps measure age, not sequence. Never clamp a stale update forward.
                    if ms < b.ms {
                        self.regressions += 1;
                    }
                    self.high_ms[i] = self.high_ms[i].max(ms);
                    if b.cursor.is_some() {
                        self.quarantine[i] = false;
                    }
                    let buy = match c.side.as_str() {
                        "BUY" => true,
                        "SELL" => false,
                        _ => bail!("bad side"),
                    };
                    check(&self.m, c.price, c.size)?;
                    if !self.spent.is_empty() && b.cursor.is_some() {
                        let key = Self::liquidity_key(i, !buy, c.price);
                        if self.spent.contains_key(&key) {
                            observe(&mut self.floors, key, i, n, displayed(b, i, key), c.size);
                        }
                    }
                    self.advanced[i] = b.cursor.is_some();
                    self.updates += 1;
                    b.set(buy, c.price, c.size);
                    b.cursor = Some((e, n));
                    b.ms = ms;
                    self.confirm_depth();
                    self.dirty = true;
                }
            }
            "last_trade_price" if f.side.as_deref() == Some("SELL") => {
                let (Some(p), Some(q)) = (f.price, f.size) else {
                    return Ok(None);
                };
                check(&self.m, p, q)?;
                if q.is_zero() {
                    return Ok(None);
                }
                let side = self.idx(asset)?;
                let key = if let Some(id) = f
                    .trade_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| usable_id(s))
                {
                    format!("trade:{id}")
                } else if let Some(tx) = f
                    .transaction_hash
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| usable_id(s))
                {
                    format!(
                        "tx:{}:{side}:{}:{}:{ms}",
                        tx.to_ascii_lowercase(),
                        p.normalize(),
                        q.normalize()
                    )
                } else {
                    return Ok(None);
                };
                return Ok(Some(Trade {
                    side,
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
