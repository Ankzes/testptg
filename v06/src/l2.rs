//! Sequenced L2 book. Never publish before a snapshot has been bridged.
use crate::model::{dec, parse_decimal, Book, Quality};
use anyhow::{ensure, Context, Result};
use prost::Message;
use rust_decimal::Decimal as D;
use serde_json::Value;
use std::{
    collections::{BTreeMap, VecDeque},
    time::Instant,
};

#[derive(Clone, PartialEq, Message)]
pub struct Delta {
    #[prost(message, repeated, tag = "1")]
    pub asks: Vec<Level>,
    #[prost(message, repeated, tag = "2")]
    pub bids: Vec<Level>,
    #[prost(string, tag = "4")]
    pub from: String,
    #[prost(string, tag = "5")]
    pub to: String,
}
#[derive(Clone, PartialEq, Message)]
pub struct Level {
    #[prost(string, tag = "1")]
    pub price: String,
    #[prost(string, tag = "2")]
    pub qty: String,
}
impl Delta {
    pub fn versions(&self) -> Result<(u64, u64)> {
        let from = self.from.parse::<u64>()?;
        let to = self.to.parse::<u64>()?;
        ensure!(from > 0 && to >= from, "invalid L2 range");
        Ok((from, to))
    }
}
fn parse_level(p: &Value, q: &Value) -> Result<(D, D)> {
    let (p, q) = (dec(p)?, dec(q)?);
    ensure!(p > D::ZERO && q >= D::ZERO, "invalid depth level");
    Ok((p, q))
}
fn put(map: &mut BTreeMap<D, D>, p: D, q: D) {
    if q == D::ZERO {
        map.remove(&p);
    } else {
        map.insert(p, q);
    }
}
fn snapshot_side(v: &Value) -> Result<BTreeMap<D, D>> {
    let mut m = BTreeMap::new();
    let rows = v.as_array().context("depth side missing")?;
    ensure!(rows.len() <= 5000, "oversized snapshot side");
    for row in rows {
        let (p, q) = parse_level(&row[0], &row[1])?;
        put(&mut m, p, q);
    }
    Ok(m)
}
pub struct Depth {
    bids: BTreeMap<D, D>,
    asks: BTreeMap<D, D>,
    version: u64,
    bridged: bool,
    history: VecDeque<(i64, D)>,
    last_ms: Option<i64>,
}
impl Depth {
    pub fn snapshot(v: &Value) -> Result<Self> {
        let version = v["lastUpdateId"]
            .as_u64()
            .or_else(|| v["lastUpdateId"].as_str()?.parse().ok())
            .context("snapshot version")?;
        ensure!(version > 0, "invalid snapshot version");
        Ok(Self {
            bids: snapshot_side(&v["bids"])?,
            asks: snapshot_side(&v["asks"])?,
            version,
            bridged: false,
            history: VecDeque::new(),
            last_ms: None,
        })
    }
    // Keep sequence and timestamp guards when resuming after a pause.
    pub fn reset_history(&mut self) {
        self.history.clear();
    }
    pub fn version(&self) -> u64 {
        self.version
    }
    // Any error invalidates the entire Depth instance; caller must discard it.
    pub fn apply(&mut self, delta: &Delta) -> Result<bool> {
        let (from, to) = delta.versions()?;
        if to <= self.version {
            return Ok(false);
        }
        let next = self.version.checked_add(1).context("version overflow")?;
        ensure!(
            if self.bridged {
                from == next
            } else {
                from <= next
            },
            "L2 sequence gap/overlap: expected {next}, got {from}..{to}"
        );
        for (map, levels) in [(&mut self.bids, &delta.bids), (&mut self.asks, &delta.asks)] {
            for l in levels {
                let (p, q) = (parse_decimal(&l.price)?, parse_decimal(&l.qty)?);
                ensure!(p > D::ZERO && q >= D::ZERO, "invalid depth level");
                put(map, p, q);
            }
            ensure!(map.len() <= 20000, "L2 level cap; resnapshot required");
        }
        self.version = to;
        self.bridged = true;
        Ok(true)
    }
    pub fn book(&mut self, ms: i64, generation: u64) -> Result<Book> {
        ensure!(self.bridged, "snapshot not bridged");
        let (&bid, &bid_qty) = self.bids.last_key_value().context("empty bid side")?;
        let (&ask, &ask_qty) = self.asks.first_key_value().context("empty ask side")?;
        ensure!(bid < ask && ms > 0, "crossed book or invalid timestamp");
        ensure!(
            self.last_ms.is_none_or(|last| ms >= last),
            "L2 time regression"
        );
        self.last_ms = Some(ms);
        let mid = bid.checked_add(ask).context("mid overflow")? / D::from(2);
        // Sample at <=20Hz; retain a 2s baseline and bounded history.
        if self.history.back().is_none_or(|(t, _)| ms - *t >= 50) {
            self.history.push_back((ms, mid));
        }
        while self.history.len() > 1 && self.history[1].0 <= ms - 2000 {
            self.history.pop_front();
        }
        ensure!(self.history.len() <= 128, "history cap");
        let (old, baseline) = *self.history.front().context("history")?;
        let accumulate = |total: D, (p, q): (&D, &D)| total.checked_add(p.checked_mul(*q)?);
        let bid_value = self
            .bids
            .iter()
            .rev()
            .take(5)
            .try_fold(D::ZERO, accumulate)
            .context("bid value overflow")?;
        let ask_value = self
            .asks
            .iter()
            .take(5)
            .try_fold(D::ZERO, accumulate)
            .context("ask value overflow")?;
        let total = bid_value.checked_add(ask_value).context("depth overflow")?;
        let quality = Quality {
            depth_imbalance: (bid_value - ask_value)
                .checked_div(total)
                .context("zero depth")?,
            momentum_bps: mid
                .checked_div(baseline)
                .and_then(|ratio| (ratio - D::ONE).checked_mul(D::from(10000)))
                .context("invalid momentum")?,
            warmed: ms - old >= 2000,
        };
        Ok(Book {
            next_bid: self
                .bids
                .iter()
                .rev()
                .nth(1)
                .map(|(&price, &qty)| (price, qty)),
            bid,
            ask,
            bid_qty,
            ask_qty,
            at: Instant::now(),
            server_ms: ms,
            generation,
            quality,
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn snap() -> Depth {
        Depth::snapshot(
            &json!({"lastUpdateId":10,"bids":[["100","2"],["99","3"]],"asks":[["101","2"]]}),
        )
        .unwrap()
    }
    fn delta(a: u64, b: u64) -> Delta {
        Delta {
            from: a.to_string(),
            to: b.to_string(),
            asks: vec![],
            bids: vec![],
        }
    }
    #[test]
    fn bridge_and_gap() {
        let mut d = snap();
        assert!(d.book(1000, 1).is_err());
        assert!(!d.apply(&delta(8, 10)).unwrap());
        assert!(d.apply(&delta(9, 11)).unwrap());
        assert_eq!(
            d.book(1000, 1).unwrap().next_bid,
            Some((D::from(99), D::from(3)))
        );
        assert!(d.apply(&delta(13, 14)).is_err());
    }
    #[test]
    fn delete_and_replace() {
        let mut d = snap();
        let mut x = delta(11, 11);
        x.bids = vec![
            Level {
                price: "100".into(),
                qty: "0".into(),
            },
            Level {
                price: "99".into(),
                qty: "4".into(),
            },
        ];
        d.apply(&x).unwrap();
        let b = d.book(1000, 1).unwrap();
        assert_eq!(b.bid, D::from(99));
        assert_eq!(b.bid_qty, D::from(4));
    }
    #[test]
    fn no_overlap_after_bridge() {
        let mut d = snap();
        d.apply(&delta(11, 12)).unwrap();
        assert!(d.apply(&delta(12, 13)).is_err());
    }
    #[test]
    fn crossed_rejected() {
        let mut d = snap();
        let mut x = delta(11, 11);
        x.bids.push(Level {
            price: "102".into(),
            qty: "1".into(),
        });
        d.apply(&x).unwrap();
        assert!(d.book(1000, 1).is_err());
    }

    #[test]
    fn reset_preserves_time_guard() {
        let mut d = snap();
        d.apply(&delta(11, 11)).unwrap();
        d.book(2000, 1).unwrap();
        d.reset_history();
        d.apply(&delta(12, 12)).unwrap();
        assert!(d.book(1999, 2).is_err());
    }

    #[test]
    fn corrupted_notional_is_error_instead_of_panic() {
        let mut d = snap();
        let mut x = delta(11, 11);
        x.bids.push(Level {
            price: "100".into(),
            qty: D::MAX.to_string(),
        });
        d.apply(&x).unwrap();
        assert!(d.book(1500, 1).is_err());
    }
}
