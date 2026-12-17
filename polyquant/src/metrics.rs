use crate::{D, orderbook::Pair, stats::Observation};
use serde::Serialize;
use std::collections::BTreeMap;
#[derive(Default, Serialize)]
pub struct Metrics {
    pub maker: Maker,
    pub rtt_count: u64,
    pub rtt_max_ms: i64,
    pub subscription_refreshes: u64,
    pub subscriptions: u64,
    pub covered: u64,
    pub unsupported: u64,
    pub censored: u64,
    pub recovered: u64,
    pub settled: u64,
    pub dust: u64,
    pub no_exit: u64,
    pub cancels: u64,
    pub adverse_cancels: u64,
    pub maker_volume: D,
    pub evicted_marks: u64,
    pub omitted_cycles: u64,
    pub rebates: D,
    pub packets: u64,
    pub synced: u64,
    pub corrected_snapshots: u64,
    pub time_regressions: u64,
    pub tick_resyncs: u64,
    pub resync_skipped: u64,
    pub snapshots: u64,
    pub updates: u64,
    pub sequence_verified: u64,
    pub eligible_subscriptions: u64,
    pub unknown_delay: u64,
    pub metadata_conflicts: u64,
    pub nominal: u64,
    pub raw_dislocations: u64,
    pub valid: u64,
    pub submitted: u64,
    pub accepted: u64,
    pub fills: u64,
    pub partial: u64,
    pub unwinds: u64,
    pub merged: u64,
    pub failed: u64,
    pub duplicates: u64,
    pub queue_peak: usize,
    pub dropped_events: u64,
    pub reconnect_reasons: BTreeMap<String, u64>,
    pub disconnects: u64,
    pub reject: BTreeMap<String, u64>,
    pub fees: D,
    pub merge_cost: D,
    pub overhead: D,
    pub turnover: D,
    pub lock_ms: i64,
    pub windows: u64,
    pub max_window_ms: i64,
    pub markout_sum: [D; 5],
    pub markout_n: [u64; 5],
    #[serde(skip)]
    pub lat: BTreeMap<i64, u64>,
    #[serde(skip)]
    pub rows: Vec<Observation>,
    #[serde(skip)]
    pub marks: Vec<Mark>,
}
pub struct Mark {
    pub id: String,
    pub side: usize,
    pub price: D,
    pub due: [i64; 5],
}
impl Metrics {
    pub fn reject(&mut self, reason: &str) {
        *self.reject.entry(reason.into()).or_default() += 1
    }
    pub fn prune(&mut self, ms: i64) {
        self.marks
            .retain(|m| m.due.iter().any(|&t| t > 0 && t >= ms - 100))
    }
    pub fn timing(&mut self, d: i64) {
        *self.lat.entry(d.clamp(-1, 60000)).or_default() += 1
    }
    pub fn latency(&self) -> [Option<i64>; 3] {
        let n = self.lat.values().sum::<u64>();
        [50, 95, 99].map(|p| {
            let mut acc = 0;
            for (&k, &v) in &self.lat {
                acc += v;
                if acc * 100 >= p * n {
                    return Some(k);
                }
            }
            None
        })
    }
    pub fn entry(&mut self, p: &Pair, i: usize, price: D, ms: i64) {
        self.fills += 1;
        if self.marks.len() >= 8192 {
            self.evicted_marks += 1;
            return;
        }
        self.marks.push(Mark {
            id: p.m.id.clone(),
            side: i,
            price,
            due: [ms + 100, ms + 1000, ms + 5000, ms + 30000, p.m.end - 10000],
        })
    }
    pub fn mark(&mut self, p: &Pair, ms: i64) {
        self.marks.retain_mut(|m| {
            if m.id != p.m.id {
                return true;
            }
            for (j, t) in m.due.iter_mut().enumerate() {
                if *t > 0 && ms >= *t {
                    if ms - *t <= 100
                        && ms < p.m.end
                        && let Some(mid) = p.b[m.side].mid()
                    {
                        self.markout_sum[j] += mid - m.price;
                        self.markout_n[j] += 1;
                    }
                    *t = 0;
                }
            }
            m.due.iter().any(|t| *t > 0)
        })
    }
}

#[derive(Default, Serialize)]
pub struct Maker {
    pub held_cycles: u64,
    pub filled_cycles: u64,
    pub raw_trades: u64,
    pub buy: u64,
    pub sell: u64,
    pub unknown_side: u64,
    pub trade_id: u64,
    pub tx_fallback: u64,
    pub missing_id: u64,
    pub sell_missing_id: u64,
    pub with_seq: u64,
    pub invalid_timestamp: u64,
    pub unsynchronized: u64,
    pub wrong_asset: u64,
    pub sell_screen: BTreeMap<&'static str, u64>,
    pub mirror_buy_screen: BTreeMap<&'static str, u64>,
    pub execution: BTreeMap<&'static str, u64>,
    pub queue_at_activation: D,
    pub matched_volume: D,
    pub queue_depleted: D,
    pub fill_volume: D,
    pub cancel_reasons: BTreeMap<&'static str, u64>,
    pub lifetime_ms_total: i64,
    pub lifetime_ms_max: i64,
    pub lifetime_histogram: BTreeMap<&'static str, u64>,
}
impl Maker {
    pub(crate) fn outcome(&mut self, reason: &'static str) {
        *self.execution.entry(reason).or_default() += 1;
    }
    pub(crate) fn cancel(&mut self, reason: &'static str, life: Option<i64>) {
        *self.cancel_reasons.entry(reason).or_default() += 1;
        if let Some(t) = life {
            self.lifetime_ms_total += t;
            self.lifetime_ms_max = self.lifetime_ms_max.max(t);
            let bin = match t {
                ..=100 => "0-100",
                101..=250 => "101-250",
                251..=500 => "251-500",
                501..=1000 => "501-1000",
                1001..=3000 => "1001-3000",
                _ => "3001+",
            };
            *self.lifetime_histogram.entry(bin).or_default() += 1;
        }
    }
}
