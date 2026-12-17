use crate::{
    Config, D, Market,
    execution::{self, Stage, walk},
    maker::{Depth, Model, Policy},
    merge::Pending,
    metrics::Metrics,
    orderbook::{Pair, Trade, parse},
    research::Signal,
    risk::Risk,
    stats::{Observation, summarize},
    strategy::{self, Mode, Plan},
};
use anyhow::{Context, Result, ensure};
use polymarket_client_sdk_v2::clob::types::OrderType;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
type Used = HashMap<(usize, D), D>;

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum Event {
    Start(Vec<Market>),
    Resolved { market: String, winner: usize },
    Unsupported(String),
    Data(String),
    Beat,
    Rtt(i64),
    Down,
    Kill,
}
#[derive(Serialize, Deserialize, Debug)]
pub struct Tick {
    pub ms: i64,
    #[serde(flatten)]
    pub event: Event,
}
struct ObservedTrade {
    market: String,
    trade: Trade,
    same_ms_seq: Option<u64>,
}

struct Cycle {
    market: Market,
    prior: Option<(Stage, bool)>,
    ledger: [D; 2],
    exit_floor: [D; 2],
    last_fill: [i64; 2],
    retired: [D; 2],
    censored: bool,
    proceeds: D,
    expenses: D,
    disabled: [bool; 2],
    winner: Option<usize>,
    id: String,
    plan: Plan,
    stage: Stage,
    start: i64,
    due: i64,
    delay: i64,
    taker_delay: i64,
    expire: i64,
    cancel: Option<i64>,
    held: bool,
    cancel_reason: &'static str,
    first: Option<i64>,
    initial: D,
    qty: [D; 2],
    queue: [D; 2],
    depth: Depth,
    merge: Option<Pending>,
    seen: HashSet<String>,
}
impl Cycle {
    fn freeze(&mut self, r: &mut Risk) {
        if self.stage != Stage::Unknown {
            self.prior = Some((self.stage, r.halt));
            self.stage = Stage::Unknown;
        }
        r.halt = true;
    }
    fn matches(&self, r: &Risk, p: &Pair, c: &Config) -> bool {
        let paid = self.ledger[0] * self.plan.limit[0] + self.ledger[1] * self.plan.limit[1];
        r.locked == self.plan.lock(p, c)
            && r.locked > D::ZERO
            && self.initial - paid - self.expenses + self.proceeds == r.cash
            && (0..2).all(|i| {
                self.qty[i] >= D::ZERO
                    && self.qty[i] + self.retired[i] == self.ledger[i]
                    && self.ledger[i] <= self.plan.size[i]
            })
    }
}
pub struct Engine {
    covered: HashSet<String>,
    pending: BTreeMap<String, Market>,
    pub c: Config,
    pub mode: Mode,
    pub risk: Risk,
    pub metrics: Metrics,
    pub books: BTreeMap<String, Pair>,
    pub ms: i64,
    pub start: Option<i64>,
    cycle: Option<Cycle>,
    signals: VecDeque<Signal>,
    latest: BTreeMap<String, Signal>,
    windows: BTreeMap<String, i64>,
    cooldown: BTreeMap<String, i64>,
    used: HashMap<String, (i64, Used)>,
    protocol: Option<String>,
    last_rtt: Option<(i64, i64)>,
    pub diagnostic: bool,
    model: Model,
    policy: Policy,
}
impl Engine {
    pub fn new(c: Config, mode: Mode, signals: Vec<Signal>) -> Self {
        Self {
            covered: HashSet::new(),
            pending: BTreeMap::new(),
            risk: Risk::new(&c),
            c,
            mode,
            metrics: Metrics::default(),
            books: BTreeMap::new(),
            ms: 0,
            start: None,
            cycle: None,
            signals: signals.into(),
            latest: BTreeMap::new(),
            windows: BTreeMap::new(),
            cooldown: BTreeMap::new(),
            used: HashMap::new(),
            protocol: None,
            last_rtt: None,
            diagnostic: false,
            model: Model::Strict,
            policy: Policy::Baseline,
        }
    }
    pub fn maker_replay(c: Config, model: Model, policy: Policy) -> Self {
        Self {
            model,
            policy,
            ..Self::new(c, Mode::B, vec![])
        }
    }
    pub fn stage(&self) -> Option<Stage> {
        self.cycle.as_ref().map(|x| x.stage)
    }
    pub fn inventory_market(&self) -> Option<&Market> {
        self.cycle.as_ref().map(|x| &x.market)
    }
    pub fn awaiting(&self) -> Vec<Market> {
        let mut expired: Vec<_> = self
            .pending
            .values()
            .filter(|m| m.end <= self.ms)
            .cloned()
            .collect();
        if let Some(m) = self.inventory_market().filter(|m| m.end <= self.ms)
            && !expired.iter().any(|a| a.id == m.id)
        {
            expired.push(m.clone())
        }
        expired
    }
    pub fn disconnect(&mut self) {
        self.covered.clear();
        if let Some(x) = &mut self.cycle {
            x.freeze(&mut self.risk);
        }
        for (id, p) in std::mem::take(&mut self.books) {
            if !p.spent.is_empty() {
                self.used.insert(id, (p.m.end, p.spent));
            }
        }
        if self.risk.halt {
            self.risk.mark(self.ms, D::ZERO);
        }
        self.last_rtt = None;
        self.windows.clear();
        self.metrics.disconnects += 1;
    }
    pub fn apply(&mut self, t: &Tick) -> Result<()> {
        if let Err(e) = self.process(t) {
            self.disconnect();
            self.metrics.reject("invalid feed");
            return Err(e);
        }
        Ok(())
    }
    fn process(&mut self, t: &Tick) -> Result<()> {
        let ms = t.ms;
        ensure!((self.ms..=4102444800000).contains(&ms), "clock regression");
        self.ms = ms;
        self.start.get_or_insert(ms);
        let mut trades = vec![];
        match &t.event {
            Event::Start(markets) => {
                if !self.books.is_empty() {
                    self.disconnect()
                }
                ensure!(!markets.is_empty() && markets.len() <= 256);
                self.metrics.subscriptions += markets.len() as u64;
                self.used.retain(|_, (end, _)| *end > ms);
                self.pending
                    .retain(|_, m| ms.saturating_sub(m.end) < 86400000);
                ensure!(self.used.len() < 8192, "spent ledger capacity");
                let mut ids = HashSet::new();
                for m in markets {
                    m.validate()?;
                    if m.execution_delay(&self.c).is_some() {
                        self.metrics.eligible_subscriptions += 1;
                    }
                    if m.delay.is_none() {
                        self.metrics.unknown_delay += 1;
                    }
                    if m.metadata_conflict {
                        self.metrics.metadata_conflicts += 1;
                    }
                    if let Some(x) = &self.cycle
                        && x.id == m.id
                    {
                        ensure!(m == &x.market, "changed active contract")
                    }
                    if (m.up_down || m.end - ms <= 3600000) && self.pending.len() < 4096 {
                        self.pending.insert(m.id.clone(), m.clone());
                    }
                    ensure!(
                        m.tokens.iter().all(|id| ids.insert(id))
                            && self
                                .books
                                .insert(m.id.clone(), Pair::new(m.clone()))
                                .is_none(),
                        "ambiguous subscription"
                    );
                }
                for (id, p) in &mut self.books {
                    if let Some((_, spent)) = self.used.remove(id) {
                        p.spent = spent;
                    }
                }
            }
            Event::Unsupported(_) => {
                self.metrics.unsupported += 1;
                self.disconnect();
                return Ok(());
            }
            Event::Resolved { market, winner } => {
                ensure!(*winner < 2, "invalid winner");
                if let Some(m) = self.pending.get(market) {
                    ensure!(ms >= m.end, "premature settlement");
                }
                if let Some(x) = &mut self.cycle
                    && &x.id == market
                {
                    ensure!(
                        ms >= x.market.end && x.winner.is_none_or(|w| w == *winner),
                        "invalid settlement"
                    );
                    x.winner = Some(*winner);
                }
                self.pending.remove(market);
            }
            Event::Down => {
                self.disconnect();
                return Ok(());
            }
            Event::Kill => self.risk.kill = true,
            Event::Beat => {
                self.metrics.prune(ms);
                self.cooldown.retain(|_, until| *until >= ms);
                self.latest.retain(|_, s| ms - s.ms <= 1000);
            }
            Event::Rtt(rtt) => {
                ensure!((1..=60000).contains(rtt));
                self.last_rtt = Some((ms, *rtt));
                self.metrics.rtt_count += 1;
                self.metrics.rtt_max_ms = self.metrics.rtt_max_ms.max(*rtt);
            }
            Event::Data(s) => {
                self.metrics.packets += 1;
                for f in parse(s)? {
                    let pair = self
                        .books
                        .get_mut(&f.market)
                        .context("unsubscribed market")?;
                    let mut scenario = None;
                    if let Some(t) = f.observe(pair, ms, self.c.max_age_ms, &mut self.metrics.maker)
                    {
                        if self.model != Model::Strict
                            && self.cycle.as_ref().is_some_and(|x| x.id == f.market)
                        {
                            scenario = t.scenario(&pair.m, self.model);
                        }
                        // Frame-time screen only. BUY mirrors cannot prove a SELL at our bid.
                        let reason = match self.cycle.as_ref() {
                            _ if self
                                .cooldown
                                .get(&f.market)
                                .is_some_and(|until| ms <= *until) =>
                            {
                                "cooldown"
                            }
                            None => "no_order",
                            Some(x) if x.id != f.market => "wrong_market",
                            Some(x) if t.ms <= x.due || ms < x.due => "before_activation",
                            Some(x)
                                if t.ms >= x.cancel.unwrap_or(i64::MAX).min(x.expire + x.delay) =>
                            {
                                "after_cancellation"
                            }
                            Some(x)
                                if !matches!(
                                    x.stage,
                                    Stage::Submitted | Stage::Resting | Stage::Partial
                                ) =>
                            {
                                "inactive"
                            }
                            Some(x) if x.disabled[t.asset] => "disabled_leg",
                            Some(x) if x.plan.limit[t.asset] != t.price => "wrong_price",
                            Some(_) if t.ms < pair.b[t.asset].ms => "older_than_book",
                            Some(x)
                                if t.ms == pair.b[t.asset].ms && x.stage == Stage::Submitted =>
                            {
                                "activation_tie"
                            }
                            _ if !t.identified => "matching_missing_id",
                            _ => "matching_identified",
                        };
                        let m = &mut self.metrics.maker;
                        let screen = if t.buy {
                            &mut m.mirror_buy_screen
                        } else {
                            &mut m.sell_screen
                        };
                        *screen.entry(reason).or_default() += 1;
                    }
                    let before = (
                        pair.conflicts,
                        pair.regressions,
                        pair.tick_changes,
                        pair.skipped,
                    );
                    let dup = pair.duplicates;
                    let baseline = (pair.snapshots, pair.updates);
                    let strict = pair.apply(f)?;
                    if let Some(tr) = strict.or(scenario)
                        && pair.valid(ms, self.c.max_age_ms).is_ok()
                    {
                        let b = &pair.b[tr.side];
                        let same_ms_seq =
                            b.cursor.as_ref().filter(|_| b.ms == tr.ms).map(|(_, n)| *n);
                        trades.push(ObservedTrade {
                            market: pair.m.id.clone(),
                            trade: tr,
                            same_ms_seq,
                        })
                    }
                    self.metrics.corrected_snapshots += pair.conflicts - before.0;
                    self.metrics.time_regressions += pair.regressions - before.1;
                    self.metrics.tick_resyncs += pair.tick_changes - before.2;
                    self.metrics.resync_skipped += pair.skipped - before.3;
                    if (pair.conflicts, pair.regressions, pair.tick_changes)
                        != (before.0, before.1, before.2)
                    {
                        self.windows.remove(&pair.m.id);
                        trades.retain(|t| t.market != pair.m.id);
                        ensure!(
                            !self.cycle.as_ref().is_some_and(|x| x.id == pair.m.id),
                            "active cycle feed reset"
                        );
                    }
                    self.metrics.duplicates += pair.duplicates - dup;
                    self.metrics.snapshots += pair.snapshots - baseline.0;
                    self.metrics.updates += pair.updates - baseline.1;
                }
            }
        }
        while self.signals.front().is_some_and(|s| s.ms < ms) {
            let s = self.signals.pop_front().unwrap();
            self.latest.insert(s.market.clone(), s);
        }
        let mut usable = vec![];
        for (id, p) in &mut self.books {
            if !p.dirty {
                continue;
            }
            p.dirty = false;
            let d = ms - p.b[0].ms.min(p.b[1].ms);
            if p.b.iter().all(|b| b.ready) {
                self.metrics.timing(d)
            }
            if let (Some(a), Some(b)) = (p.b[0].ask(), p.b[1].ask())
                && a + b < D::ONE
            {
                self.metrics.raw_dislocations += 1;
            }
            if let Err(e) = p.valid(ms, self.c.max_age_ms) {
                self.metrics.reject(&e.to_string());
                self.windows.remove(id);
                continue;
            }
            if ms >= p.m.end {
                self.metrics.reject("expired");
                continue;
            }
            if self.covered.insert(id.clone()) {
                self.metrics.covered += 1;
            }
            self.metrics.synced += 1;
            if p.advanced == [true, true] {
                self.metrics.sequence_verified += 1;
            }
            if !self.metrics.marks.is_empty() {
                self.metrics.mark(p, ms)
            }
            usable.push(id.clone());
        }
        // A split mirror frame must never trigger execution or a maker fill.
        if self
            .cycle
            .as_ref()
            .and_then(|x| self.books.get(&x.id))
            .is_some_and(|p| {
                p.b[0].cursor != p.b[1].cursor
                    && ms < p.m.end
                    && p.b
                        .iter()
                        .all(|b| (0..=self.c.max_age_ms).contains(&(ms - b.ms)))
            })
        {
            return Ok(());
        }
        self.advance(&trades)?;
        if self.cycle.is_none() {
            self.risk.mark(ms, D::ZERO)
        }
        for id in usable {
            let p = &self.books[&id];
            let raw = p.b[0].ask().unwrap() + p.b[1].ask().unwrap() < D::ONE;
            if raw {
                if let Some(&t) = self.windows.get(&id) {
                    self.metrics.max_window_ms = self.metrics.max_window_ms.max(ms - t)
                } else {
                    self.windows.insert(id.clone(), ms);
                    self.metrics.nominal += 1;
                    self.metrics.windows += 1
                }
            } else {
                self.windows.remove(&id);
            }
            if self.cycle.is_some()
                || self.risk.halt
                || self.risk.kill
                || self.diagnostic
                || self.cooldown.get(&id).is_some_and(|&a| a >= ms)
            {
                continue;
            }
            let Some(taker_delay) = p.m.execution_delay(&self.c) else {
                self.metrics.reject(if p.m.metadata_conflict {
                    "metadata conflict"
                } else {
                    "unconfirmed taker delay"
                });
                continue;
            };
            let protocol = self.protocol.get_or_insert_with(|| {
                if self.c.protocol == "first" {
                    p.m.protocol.clone()
                } else {
                    self.c.protocol.clone()
                }
            });
            if protocol != &p.m.protocol {
                self.metrics.reject("different protocol");
                continue;
            }
            let plan = if self.mode == Mode::A {
                if !raw {
                    self.metrics.reject("no gross edge");
                    continue;
                }
                self.metrics.reject("diagnostic only");
                continue;
            } else {
                strategy::maker_budget(
                    p,
                    &self.c,
                    self.mode,
                    self.latest.get(&id),
                    ms,
                    self.risk.budget(&self.c),
                    self.risk.loss_room(&self.c),
                )
            };
            let Some(plan) = plan else {
                self.metrics.reject("size, costs or missing forecast");
                continue;
            };
            let mut cfg = self.c.clone();
            if cfg.measured_delay {
                let Some((at, rtt)) = self.last_rtt.filter(|&(at, _)| ms - at <= 20000) else {
                    self.metrics.reject("no recent RTT");
                    continue;
                };
                debug_assert!(at <= ms);
                cfg.delay_ms = cfg.delay_ms.max(rtt);
            }
            let mut expire = ms + cfg.delay_ms + cfg.quote_ms;
            if self.mode == Mode::C {
                expire = expire.min(self.latest[&id].ms + 1000 - cfg.delay_ms);
                if expire <= ms + cfg.delay_ms {
                    self.metrics.reject("forecast expires in flight");
                    continue;
                }
            }
            self.metrics.valid += 1;
            if let Err(e) = self.risk.reserve(&cfg, p, &plan, ms) {
                self.metrics.reject(&e.to_string());
                continue;
            }
            let due = ms + cfg.delay_ms;
            self.metrics.submitted += 1;
            let queue = [0, 1].map(|i| {
                p.b[i].bids.get(&plan.limit[i]).copied().unwrap_or_default() * cfg.queue_factor
            });
            self.cycle = Some(Cycle {
                market: p.m.clone(),
                prior: None,
                ledger: [D::ZERO; 2],
                exit_floor: [D::ONE; 2],
                last_fill: [0; 2],
                retired: [D::ZERO; 2],
                censored: false,
                expenses: D::ZERO,
                proceeds: D::ZERO,
                winner: None,
                disabled: [false; 2],
                id,
                plan,
                stage: Stage::Submitted,
                start: ms,
                delay: cfg.delay_ms,
                taker_delay,
                due,
                expire,
                cancel: None,
                held: false,
                cancel_reason: "unset",
                first: None,
                initial: self.risk.cash,
                qty: [D::ZERO; 2],
                queue,
                depth: Depth::default(),
                merge: None,
                seen: HashSet::new(),
            });
        }
        Ok(())
    }
    fn advance(&mut self, trades: &[ObservedTrade]) -> Result<()> {
        let Some(x) = self.cycle.as_mut() else {
            return Ok(());
        };
        let ms = self.ms;
        let c = &self.c;
        let m = &mut self.metrics;
        let r = &mut self.risk;
        let mut fallback;
        let p = match self.books.get_mut(&x.id) {
            Some(p) => p,
            None => {
                fallback = Pair::new(x.market.clone());
                &mut fallback
            }
        };
        let expired = ms >= x.market.end;
        let good = !expired && p.valid(ms, c.max_age_ms).is_ok();
        if x.stage == Stage::Unknown {
            let Some((prior, halt)) = x.prior else {
                return Ok(());
            };
            if !x.matches(r, p, c) {
                m.reject("ledger mismatch");
                return Ok(());
            }
            if matches!(prior, Stage::Submitted | Stage::Resting | Stage::Partial) {
                if !expired && (!good || ms < x.expire + x.delay) {
                    return Ok(());
                }
                if expired && x.winner.is_none() {
                    return Ok(());
                }
                x.stage = if x.first.is_some() {
                    Stage::Reconciled
                } else {
                    Stage::Failed
                };
                x.censored = true;
                m.censored += 1;
                m.maker.cancel("censored", None);
                m.cancels += 1;
            } else {
                x.stage = prior;
            }
            r.halt = halt;
            x.prior = None;
            m.recovered += 1;
        }
        if x.plan.kind == Mode::B
            && x.qty[0] != x.qty[1]
            && x.first.is_some_and(|t| ms - t > c.unhedged_ms)
        {
            r.halt = true;
        }
        if expired && matches!(x.stage, Stage::Submitted | Stage::Resting | Stage::Partial) {
            m.maker.cancel("market_expired", None);
            x.stage = if x.first.is_some() {
                Stage::Reconciled
            } else {
                Stage::Failed
            };
        }
        let activating = x.stage == Stage::Submitted && ms >= x.due;
        if activating {
            if !good {
                x.freeze(r);
                return Ok(());
            }
            for i in 0..2 {
                x.disabled[i] =
                    x.plan.size[i].is_zero() || x.plan.limit[i] >= p.b[i].ask().unwrap();
                x.queue[i] = x.queue[i].max(
                    p.b[i]
                        .bids
                        .get(&x.plan.limit[i])
                        .copied()
                        .unwrap_or_default()
                        * c.queue_factor,
                );
            }
            if x.disabled.iter().all(|v| *v) {
                m.reject("post-only would cross");
                x.stage = Stage::Failed;
            } else {
                m.accepted += 1;
                for i in 0..2 {
                    if !x.disabled[i] {
                        m.maker.queue_at_activation += x.queue[i];
                    }
                }
                x.stage = Stage::Resting;
                if x.plan.kind == Mode::B && x.disabled.iter().any(|v| *v) {
                    m.reject("post-only single rejection");
                    x.cancel_reason = "single_post_only_reject";
                    x.cancel = Some(ms + x.delay);
                }
            }
        }
        if matches!(x.stage, Stage::Resting | Stage::Partial) {
            if !good {
                x.freeze(r);
                r.mark(ms, D::ZERO);
                return Ok(());
            }
            if self.model == Model::DepthScenario {
                x.depth.update(p, x.plan.limit);
            }
            for ObservedTrade {
                market: id,
                trade: t,
                same_ms_seq,
            } in trades
            {
                if x.seen.len() >= 8192 {
                    x.freeze(r);
                    return Ok(());
                }
                let reject = if id != &x.id {
                    Some("wrong_market")
                } else if x.disabled[t.side] {
                    Some("disabled_leg")
                } else if t.ms <= x.due {
                    Some("before_activation")
                } else if t.ms > ms || ms - t.ms > c.max_age_ms {
                    Some("invalid_timestamp")
                } else if t.ms >= x.cancel.unwrap_or(i64::MAX).min(x.expire + x.delay) {
                    Some("after_cancellation")
                } else if t.ms < p.b[t.side].ms {
                    Some("older_than_book")
                } else if t.ms == p.b[t.side].ms && activating {
                    Some("activation_tie")
                } else if t.ms == p.b[t.side].ms
                    && *same_ms_seq != p.b[t.side].cursor.as_ref().map(|(_, n)| *n)
                {
                    Some("cursor_changed")
                } else if (self.policy == Policy::Hold || self.model != Model::Strict)
                    && p.b[t.side]
                        .bid()
                        .is_some_and(|bid| bid > x.plan.limit[t.side])
                {
                    Some("better_bid_ahead")
                } else if t.p != x.plan.limit[t.side] {
                    Some("wrong_price")
                } else {
                    None
                };
                if let Some(reason) = reject {
                    m.maker.outcome(reason);
                    continue;
                }
                // Identified trades keep the strict ID check too. An anonymous
                // copy arriving elsewhere in the same ms cannot add volume.
                if self.model != Model::Strict
                    && !t.key.starts_with("local:")
                    && !x
                        .seen
                        .insert(format!("local:{}:{}:{}", t.side, t.p.normalize(), t.ms))
                {
                    m.maker.outcome("ambiguous_group");
                    continue;
                }
                if !x.seen.insert(t.key.clone()) {
                    m.maker.outcome("duplicate");
                    m.duplicates += 1;
                    continue;
                }
                let i = t.side;
                let volume = if self.model == Model::DepthScenario {
                    let q = x.depth.take(i, t.ms, t.q);
                    if q.is_zero() {
                        m.maker.outcome("no_paired_depth_drop");
                        continue;
                    }
                    q
                } else {
                    t.q
                };
                let ahead = volume.min(x.queue[i]);
                x.queue[i] -= ahead;
                m.maker.matched_volume += volume;
                m.maker.queue_depleted += ahead;
                let q = execution::lots(
                    ((volume - ahead) * c.liquidity).min(x.plan.size[i] - x.qty[i]),
                );
                if q > D::ZERO {
                    m.maker.outcome("fill");
                    m.maker.fill_volume += q;
                    r.cash -= q * t.p;
                    m.turnover += q * t.p;
                    x.qty[i] += q;
                    x.last_fill[i] = x.last_fill[i].max(t.ms);
                    x.ledger[i] += q;
                    m.maker_volume += q * t.p;
                    if x.first.is_none() {
                        m.maker.filled_cycles += 1;
                    }
                    x.first.get_or_insert(ms);
                    m.entry(p, i, t.p, ms);
                    x.stage = if x.qty == x.plan.size {
                        Stage::Filled
                    } else {
                        Stage::Partial
                    };
                } else if ahead == volume {
                    m.maker.outcome("queue_ahead");
                } else if x.qty[i] == x.plan.size[i] {
                    m.maker.outcome("leg_full");
                } else {
                    m.maker.outcome("rounded_zero");
                }
            }
            let adverse = (0..2).any(|i| {
                x.qty[i] > D::ZERO
                    && p.b[i]
                        .bid()
                        .is_some_and(|bid| bid + c.slippage < x.plan.limit[i])
            });
            if adverse && x.cancel.is_none() {
                m.adverse_cancels += 1;
            }
            let reprice =
                (0..2).any(|i| x.plan.size[i] > x.qty[i] && p.b[i].bid() != Some(x.plan.limit[i]));
            // Keep the original reservation, expiry and queue. A better displayed
            // bid takes priority. Never extend a partial or a pending cancel.
            let keep = reprice
                && self.policy == Policy::Hold
                && x.cancel.is_none()
                && ms < x.expire
                && x.first.is_none()
                && !x.disabled.contains(&true)
                && x.plan.lock(p, c) == r.locked
                && ms + x.delay + x.taker_delay + c.merge_ms + c.unhedged_ms + c.quote_ms < p.m.end
                && (0..2).all(|i| p.b[i].bids.contains_key(&x.plan.limit[i]))
                && r.validate(c, p, &x.plan, ms).is_ok();
            if keep && !x.held {
                x.held = true;
                m.maker.held_cycles += 1;
            }
            if x.cancel.is_none()
                && ((reprice && !keep)
                    || adverse
                    || ms >= x.expire
                    || r.kill
                    || x.first
                        .is_some_and(|t| ms >= t + c.unhedged_ms - x.delay * 2 - x.taker_delay))
            {
                x.cancel_reason = if r.kill {
                    "kill"
                } else if adverse {
                    "adverse"
                } else if ms >= x.expire {
                    "quote_timeout"
                } else if reprice {
                    "best_bid_changed"
                } else {
                    "unhedged_timeout"
                };
                x.cancel = Some(ms.min(x.expire) + x.delay);
            }
            if let Some(at) = x.cancel
                && ms >= at
                && x.stage != Stage::Filled
            {
                m.maker.cancel(x.cancel_reason, Some(at - x.due));
                m.cancels += 1;
                x.stage = if x.first.is_some() {
                    Stage::Reconciled
                } else {
                    Stage::Failed
                }
            }
        }
        if x.stage == Stage::Filled {
            x.stage = Stage::Reconciled
        }
        if x.stage == Stage::Reconciled {
            r.cash -= c.overhead;
            x.expenses += c.overhead;
            m.overhead += c.overhead;
            let matched = x.qty[0].min(x.qty[1]);
            if x.qty != x.plan.size {
                m.partial += 1
            }
            if matched > c.merge_cost && ms + c.merge_ms < x.market.end {
                x.merge = Some(Pending::request(x.qty, ms + c.merge_ms, c.merge_cost)?)
            }
            if expired || x.plan.kind == Mode::C {
                x.stage = Stage::AwaitSettlement;
            } else if x.qty[0] != x.qty[1] || x.merge.is_none() {
                x.stage = Stage::Unwind;
                x.due = ms + x.delay + x.taker_delay;
                x.exit_floor = [0, 1].map(|i| {
                    if good {
                        (p.b[i].bid().unwrap() - c.slippage).max(p.m.tick)
                    } else {
                        D::ONE
                    }
                });
                m.unwinds += 1;
            } else {
                x.stage = Stage::Merge
            }
        }
        if x.stage == Stage::Unwind {
            let keep = x.merge.as_ref().map_or(D::ZERO, |a| a.qty);
            if expired || x.qty.iter().all(|v| *v - keep < p.m.min) {
                if !expired {
                    m.dust += 1
                }
                x.stage = Stage::AwaitSettlement;
            } else if ms >= x.due && !good {
                m.no_exit += 1;
                x.due = ms + x.delay + x.taker_delay;
                x.exit_floor = [D::ONE; 2];
            }
        }
        if x.stage == Stage::Unwind && ms >= x.due && good {
            let keep = x.merge.as_ref().map_or(D::ZERO, |a| a.qty);
            for i in 0..2 {
                let q = x.qty[i] - keep;
                if q < p.m.min {
                    continue;
                }
                let floor = x.exit_floor[i];
                x.exit_floor[i] = (p.b[i].bid().unwrap() - c.slippage).max(p.m.tick);
                if p.b[i].ms <= x.last_fill[i] || q * floor < c.min_notional {
                    m.no_exit += 1;
                    continue;
                }
                let f = execution::execute(p, i, false, q, floor, c.liquidity, OrderType::FAK);
                if f.qty.is_zero() {
                    m.no_exit += 1;
                }
                r.cash += f.proceeds();
                x.proceeds += f.proceeds();
                x.retired[i] += f.qty;
                x.qty[i] -= f.qty;
                m.fees += f.fee;
                m.turnover += f.value;
            }
            x.due = ms + x.delay + x.taker_delay;
            if x.qty == [keep; 2] {
                x.stage = Stage::Merge
            }
        }
        if x.merge.as_ref().is_some_and(|a| ms >= a.due) {
            let tx = x.merge.take().unwrap();
            let net = tx.qty - tx.cost;
            if tx.settle(&mut x.qty, &mut r.cash, ms, net).is_err() {
                r.halt = true;
                x.stage = Stage::Unknown;
                return Ok(());
            }
            for q in &mut x.retired {
                *q += net + c.merge_cost;
            }
            x.proceeds += net;
            m.merged += 1;
            m.merge_cost += c.merge_cost;
        }
        if expired
            && x.stage == Stage::AwaitSettlement
            && x.merge.is_none()
            && let Some(w) = x.winner
        {
            let payout = x.qty[w];
            for i in 0..2 {
                x.retired[i] += x.qty[i];
            }
            x.proceeds += payout;
            r.cash += payout;
            x.qty = [D::ZERO; 2];
            m.settled += 1;
            x.stage = Stage::Completed;
        }
        if x.stage == Stage::Merge && x.qty == [D::ZERO; 2] {
            x.stage = Stage::Completed
        }
        let exit = if let Some(tx) = &x.merge {
            tx.qty - tx.cost
        } else if good {
            [0, 1]
                .into_iter()
                .map(|i| {
                    if x.qty[i] < p.m.min || p.b[i].ms <= x.last_fill[i] {
                        return D::ZERO;
                    }
                    walk(p, i, false, x.qty[i], D::ZERO, c.liquidity).proceeds()
                })
                .sum()
        } else {
            D::ZERO
        };
        r.mark(ms, exit);
        if matches!(x.stage, Stage::Completed | Stage::Failed) {
            if !x.matches(r, p, c) || x.qty != [D::ZERO; 2] || x.merge.is_some() {
                r.halt = true;
                x.stage = Stage::Unknown;
                return Ok(());
            }
            let pnl = r.cash - x.initial;
            if x.stage == Stage::Completed {
                r.streak = if pnl < D::ZERO { r.streak + 1 } else { 0 };
                if x.censored {
                    m.omitted_cycles += 1;
                } else {
                    if m.rows.len() >= 100000 {
                        m.rows.drain(..10000);
                        m.omitted_cycles += 10000;
                    }
                    m.rows.push(Observation {
                        ms,
                        market: x.id.clone(),
                        group: p.m.slug.split('-').next().unwrap_or("other").to_owned(),
                        pnl: pnl.try_into().unwrap(),
                    });
                }
            } else {
                m.failed += 1;
            }
            self.cooldown.insert(x.id.clone(), ms + x.delay);
            m.lock_ms += ms - x.start;
            r.locked = D::ZERO;
            self.cycle = None;
        }
        Ok(())
    }
    pub fn report(&self, trials: usize) -> Value {
        let r = &self.risk;
        let m = &self.metrics;
        let mut by_market: BTreeMap<&str, f64> = BTreeMap::new();
        for row in &m.rows {
            *by_market.entry(&row.market).or_default() += row.pnl;
        }
        let closed = self.cycle.as_ref().map_or(r.cash, |x| x.initial) - self.c.capital;
        let markouts: [Option<D>; 5] =
            std::array::from_fn(|i| m.markout_sum[i].checked_div(D::from(m.markout_n[i])));
        let comparison = json!({"model":self.model,"policy":self.policy,"held_cycles":m.maker.held_cycles,"assumption":self.model.assumption(),"confirmed_fills":false,
          "reliability":if self.model!=Model::Strict{"scenario_only"}else if m.maker.sell==m.maker.sell_missing_id{"no_identifiable_sell"}else{"identified_print_simulation"},
          "submitted":m.submitted,"fills":m.fills,"filled_cycles":m.maker.filled_cycles,
          "fill_ratio":D::from(m.maker.filled_cycles).checked_div(D::from(m.submitted)),
          "matched_volume":m.maker.matched_volume,"fill_volume":m.maker.fill_volume,"merged":m.merged,"unwinds":m.unwinds,
          "fees":m.fees,"merge_cost":m.merge_cost,"overhead":m.overhead,"trading_net":r.equity-self.c.capital,
          "drawdown":r.dd,"censored":m.censored,"markout_mean":markouts,"markout_n":m.markout_n,"open":self.cycle.is_some()});
        json!({"maker_comparison":if self.mode==Mode::B{Some(comparison)}else{None},"paper":true,"valid_markets":self.covered.len(),"protocol":self.protocol,"mode":self.mode,"elapsed_ms":self.ms-self.start.unwrap_or(self.ms),"config":self.c,
 "stage":self.stage(),"capital_locked":r.locked,"cash":r.cash,"equity":r.equity,"drawdown":r.dd,
 "realized_closed":closed,"open_pnl":r.equity-self.c.capital-closed,"rebates":m.rebates,"trading_net":r.equity-self.c.capital,
 "inventory":self.cycle.as_ref().map(|x|(&x.id,x.qty)),"halted":r.halt||r.kill||r.streak>=3,"metrics":m,"feed_age_ms":m.latency(),
 "closed_market_pnl":by_market,"cycles":m.rows.len() as u64+m.omitted_cycles,"fill_cycles_per_submission":if m.submitted>0{Some(m.rows.len() as f64/m.submitted as f64)}else{None},
 "net_per_entry_fill":closed.checked_div(D::from(m.fills)),"lock_ms_open":self.cycle.as_ref().map(|x| self.ms-x.start),"statistics":if self.policy!=Policy::Baseline||self.model!=Model::Strict{json!({"inference":null,"reason":"scenario only"})}else if m.omitted_cycles>0||m.censored>0||self.cycle.is_some(){json!({"inference":null,"reason":"incomplete or censored sample"})}else{summarize(&m.rows,trials)},"live":"NO-GO"})
    }
}
