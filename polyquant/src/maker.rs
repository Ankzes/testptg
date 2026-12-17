//! Replay-only sensitivity assumptions. A print is never an execution report.
use crate::{D, orderbook::Pair};
use serde::Serialize;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "snake_case")]
pub enum Model {
    #[default]
    Strict,
    AnonymousConservative,
    DepthScenario,
}
impl Model {
    pub fn assumption(self) -> &'static str {
        match self {
            Self::Strict => {
                "Identified direct SELL only. Transaction tuple fallback can conflate prints. Missing identity gives no queue credit."
            }
            Self::AnonymousConservative => {
                "Direct SELL only. One print per token/price/ms, no extra volume for opposite BUY. Distinct trades may collapse, delayed duplicates may survive."
            }
            Self::DepthScenario => {
                "Direct SELL or complementary BUY capped by same-ms mirrored bid loss on a consecutive delta. Cancellations and replenishment remain ambiguous. Print must follow the delta."
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Depth {
    seq: Option<u64>,
    displayed: [D; 2],
    available: [D; 2],
    timestamp: i64,
}
impl Depth {
    // Called only for a valid matched pair. Epoch changes force a disconnect.
    pub fn update(&mut self, p: &Pair, limit: [D; 2]) {
        let seq = p.b[0].cursor.as_ref().map(|(_, n)| *n);
        if self.seq == seq {
            if p.advanced != [true, true] {
                self.available = [D::ZERO; 2];
            }
            return;
        }
        let sizes = [0, 1].map(|i| p.b[i].bids.get(&limit[i]).copied().unwrap_or_default());
        self.available = if self.seq.and_then(|n| n.checked_add(1)) == seq
            && p.advanced == [true, true]
            && p.b[0].ms == p.b[1].ms
        {
            [0, 1].map(|i| (self.displayed[i] - sizes[i]).max(D::ZERO))
        } else {
            [D::ZERO; 2]
        };
        self.timestamp = p.b[0].ms;
        self.seq = seq;
        self.displayed = sizes;
    }
    pub fn take(&mut self, i: usize, ms: i64, q: D) -> D {
        if ms != self.timestamp {
            return D::ZERO;
        }
        let used = q.min(self.available[i]);
        self.available[i] -= used;
        used
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    #[default]
    Baseline,
    Hold,
}
