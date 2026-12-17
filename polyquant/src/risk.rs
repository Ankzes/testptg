use crate::{
    Config, D,
    orderbook::Pair,
    strategy::{Mode, Plan, compliant},
};
use anyhow::{Result, ensure};
#[derive(Debug)]
pub struct Risk {
    pub cash: D,
    pub equity: D,
    pub peak: D,
    pub dd: D,
    pub locked: D,
    pub halt: bool,
    pub kill: bool,
    pub baseline: D,
    pub day: i64,
    pub streak: u32,
}
impl Risk {
    pub fn new(c: &Config) -> Self {
        Self {
            cash: c.capital,
            equity: c.capital,
            peak: c.capital,
            dd: D::ZERO,
            locked: D::ZERO,
            halt: false,
            kill: false,
            baseline: c.capital,
            day: -1,
            streak: 0,
        }
    }
    pub fn mark(&mut self, ms: i64, exit: D) {
        let day = ms / 86400000;
        if day != self.day {
            self.day = day;
            self.baseline = self.equity
        }
        self.equity = self.cash + exit;
        self.peak = self.peak.max(self.equity);
        self.dd = self.dd.max(self.peak - self.equity);
    }
    pub fn loss_room(&self, c: &Config) -> D {
        (self.equity - self.baseline + c.daily_loss)
            .min(c.drawdown + self.equity - self.peak)
            .max(D::ZERO)
    }
    pub fn budget(&self, c: &Config) -> D {
        let left = self.loss_room(c);
        self.cash.min(c.exposure).min(left * D::TWO).max(D::ZERO)
    }
    pub fn validate(&self, c: &Config, p: &Pair, x: &Plan, ms: i64) -> Result<()> {
        ensure!(!self.kill && !self.halt && self.streak < 3, "breaker");
        p.valid(ms, c.max_age_ms)?;
        ensure!(
            ms + c.delay_ms
                + p.m
                    .execution_delay(c)
                    .ok_or_else(|| anyhow::anyhow!("unknown execution parameters"))?
                + c.unhedged_ms
                + c.merge_ms
                + c.quote_ms
                < p.m.end,
            "expiry"
        );
        ensure!(
            x.net >= c.min_profit && compliant(c, p, x) && x.size.iter().any(|q| *q > D::ZERO),
            "economics"
        );
        ensure!(x.kind != Mode::A, "diagnostic only");
        ensure!(
            if x.kind == Mode::C {
                crate::rules::verified(&p.m) && x.size[0].is_zero() != x.size[1].is_zero()
            } else {
                x.size[0] == x.size[1]
            },
            "invalid legs"
        );
        let lock = x.lock(p, c);
        if x.kind == Mode::B {
            ensure!(
                x.size[0] - lock - c.slippage * x.size[0] >= c.min_profit,
                "recalculated edge"
            );
        }
        let risk = x.costs(p).into_iter().max().unwrap() + c.merge_cost + c.overhead;
        ensure!(
            lock <= self.budget(c)
                && risk <= c.single_leg
                && self.equity - risk >= self.baseline - c.daily_loss
                && self.peak - self.equity + risk <= c.drawdown
                && self.dd < c.drawdown,
            "capital or loss limit"
        );
        for i in 0..2 {
            if x.size[i].is_zero() {
                continue;
            }
            let ask = p.b[i].ask().unwrap();
            if x.kind == Mode::A {
                ensure!(
                    x.limit[i] >= ask && x.limit[i] - ask <= c.slippage,
                    "slippage"
                )
            } else {
                ensure!(x.limit[i] < ask, "post-only")
            }
        }
        Ok(())
    }
    pub fn reserve(&mut self, c: &Config, p: &Pair, x: &Plan, ms: i64) -> Result<()> {
        ensure!(self.locked.is_zero(), "busy");
        self.validate(c, p, x, ms)?;
        self.locked = x.lock(p, c);
        Ok(())
    }
}
