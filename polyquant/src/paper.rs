use crate::{
    Config, D, Market,
    execution::{self, Stage, walk},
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
struct Cycle {
    id: String,
    plan: Plan,
    stage: Stage,
    start: i64,
    due: i64,
    delay: i64,
    expire: i64,
    cancel: Option<i64>,
    first: Option<i64>,
    initial: D,
    qty: [D; 2],
    queue: [D; 2],
    merge: Option<Pending>,
    seen: HashSet<String>,
}
pub struct Engine {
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
    used: HashMap<String, Used>,
    protocol: Option<String>,
    last_rtt: Option<(i64, i64)>,
    pub diagnostic: bool,
}
impl Engine {
    pub fn new(c: Config, mode: Mode, signals: Vec<Signal>) -> Self {
        Self {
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
        }
    }
    pub fn stage(&self) -> Option<Stage> {
        self.cycle.as_ref().map(|x| x.stage)
    }
    pub fn disconnect(&mut self) {
        if let Some(x) = &mut self.cycle {
            x.stage = Stage::Unknown;
            self.risk.halt = true
        }
        for (id, p) in std::mem::take(&mut self.books) {
            if !p.spent.is_empty() {
                self.used.insert(id, p.spent);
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
                ensure!(!markets.is_empty());
                let mut ids = HashSet::new();
                for m in markets {
                    m.validate()?;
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
                    if let Some(spent) = self.used.remove(id) {
                        p.spent = spent;
                    }
                }
            }
            Event::Down => {
                self.disconnect();
                return Ok(());
            }
            Event::Kill => self.risk.kill = true,
            Event::Beat => (),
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
                    let dup = pair.duplicates;
                    if let Some(tr) = pair.apply(f)? {
                        trades.push((pair.m.id.clone(), tr))
                    }
                    self.metrics.duplicates += pair.duplicates - dup;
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
            self.metrics.synced += 1;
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
                strategy::taker(p, &self.c, self.risk.budget(&self.c))
            } else {
                strategy::maker(p, &self.c, self.mode, self.latest.get(&id), ms)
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
            self.metrics.valid += 1;
            if let Err(e) = self.risk.reserve(&cfg, p, &plan, ms) {
                self.metrics.reject(&e.to_string());
                continue;
            }
            let due = ms + cfg.delay_ms + if self.mode == Mode::A { p.m.delay } else { 0 };
            self.metrics.submitted += 1;
            self.cycle = Some(Cycle {
                id,
                plan,
                stage: Stage::Submitted,
                start: ms,
                delay: cfg.delay_ms,
                due,
                expire: due + self.c.quote_ms,
                cancel: None,
                first: None,
                initial: self.risk.cash,
                qty: [D::ZERO; 2],
                queue: [D::ZERO; 2],
                merge: None,
                seen: HashSet::new(),
            });
        }
        Ok(())
    }
    fn advance(&mut self, trades: &[(String, Trade)]) -> Result<()> {
        let Some(x) = self.cycle.as_mut() else {
            return Ok(());
        };
        if x.stage == Stage::Unknown {
            return Ok(());
        }
        let ms = self.ms;
        let c = &self.c;
        let p = self
            .books
            .get_mut(&x.id)
            .context("missing inventory book")?;
        let m = &mut self.metrics;
        let r = &mut self.risk;
        let good = p.valid(ms, c.max_age_ms).is_ok();
        let maker = x.plan.kind != Mode::A;
        if x.stage == Stage::Submitted && ms >= x.due {
            if !good || r.kill || ms >= p.m.end {
                x.stage = Stage::Unknown;
                r.halt = true;
                return Ok(());
            }
            if maker {
                if (0..2)
                    .any(|i| x.plan.size[i] > D::ZERO && x.plan.limit[i] >= p.b[i].ask().unwrap())
                {
                    m.reject("post-only would cross");
                    x.stage = Stage::Failed;
                } else {
                    m.accepted += 1;
                    for i in 0..2 {
                        x.queue[i] = p.b[i]
                            .bids
                            .get(&x.plan.limit[i])
                            .copied()
                            .unwrap_or_default()
                            * c.queue_factor
                    }
                    x.stage = Stage::Resting;
                }
            } else {
                // Separate FOK decisions at arrival. A failed second leg never rolls back the first.
                for i in 0..2 {
                    let f = execution::execute(
                        p,
                        i,
                        true,
                        x.plan.size[i],
                        x.plan.limit[i],
                        c.liquidity,
                        OrderType::FOK,
                    );
                    if f.qty > D::ZERO {
                        x.qty[i] = f.qty;
                        r.cash -= f.cost();
                        m.fees += f.fee;
                        m.turnover += f.value;
                        m.entry(p, i, f.vwap().unwrap(), ms);
                        x.first = Some(ms);
                    }
                }
                x.stage = if x.qty == x.plan.size {
                    Stage::Filled
                } else if x.first.is_some() {
                    Stage::Partial
                } else {
                    Stage::Failed
                };
            }
        }
        if maker && matches!(x.stage, Stage::Resting | Stage::Partial) {
            if !good {
                r.halt = true;
                x.stage = Stage::Unknown;
                return Ok(());
            }
            for (id, t) in trades {
                if id != &x.id
                    || t.ms <= x.due
                    || t.ms > ms
                    || ms - t.ms > c.max_age_ms
                    || t.ms >= x.cancel.unwrap_or(i64::MAX)
                    || t.ms >= x.expire + x.delay
                    || t.p != x.plan.limit[t.side]
                    || !x.seen.insert(t.key.clone())
                {
                    continue;
                }
                let i = t.side;
                let ahead = t.q.min(x.queue[i]);
                x.queue[i] -= ahead;
                let q =
                    execution::lots(((t.q - ahead) * c.liquidity).min(x.plan.size[i] - x.qty[i]));
                if q > D::ZERO {
                    r.cash -= q * t.p;
                    m.turnover += q * t.p;
                    x.qty[i] += q;
                    x.first.get_or_insert(ms);
                    m.entry(p, i, t.p, ms);
                    x.stage = if x.qty == x.plan.size {
                        Stage::Filled
                    } else {
                        Stage::Partial
                    };
                }
            }
            let reprice =
                (0..2).any(|i| x.plan.size[i] > x.qty[i] && p.b[i].bid() != Some(x.plan.limit[i]));
            if reprice
                || ms >= x.expire
                || r.kill
                || x.first
                    .is_some_and(|t| ms >= t + c.unhedged_ms - x.delay * 2 - p.m.delay)
            {
                x.cancel.get_or_insert(ms.min(x.expire) + x.delay);
            }
            if x.cancel.is_some_and(|a| ms >= a) && x.stage != Stage::Filled {
                x.stage = if x.first.is_some() {
                    Stage::Reconciled
                } else {
                    Stage::Failed
                }
            }
        }
        if x.stage == Stage::Filled || (!maker && x.stage == Stage::Partial) {
            x.stage = Stage::Reconciled
        }
        if x.stage == Stage::Reconciled {
            r.cash -= c.overhead;
            m.overhead += c.overhead;
            let matched = x.qty[0].min(x.qty[1]);
            if x.qty != x.plan.size {
                m.partial += 1
            }
            if matched > c.merge_cost {
                x.merge = Some(Pending::request(x.qty, ms + c.merge_ms, c.merge_cost)?)
            }
            if x.qty[0] != x.qty[1] || x.merge.is_none() {
                x.stage = Stage::Unwind;
                x.due = ms + x.delay + p.m.delay;
                m.unwinds += 1;
            } else {
                x.stage = Stage::Merge
            }
        }
        if x.stage == Stage::Unwind && ms >= x.due && good {
            let keep = x.merge.as_ref().map_or(D::ZERO, |a| a.qty);
            for i in 0..2 {
                let q = x.qty[i] - keep;
                if q < p.m.min {
                    continue;
                }
                let floor = (p.b[i].bid().unwrap() - c.slippage).max(p.m.tick);
                let f = execution::execute(p, i, false, q, floor, c.liquidity, OrderType::FAK);
                r.cash += f.proceeds();
                x.qty[i] -= f.qty;
                m.fees += f.fee;
                m.turnover += f.value;
            }
            x.due = ms + x.delay + p.m.delay;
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
            m.merged += 1;
            m.merge_cost += c.merge_cost;
        }
        if x.stage == Stage::Merge && x.qty == [D::ZERO; 2] {
            x.stage = Stage::Completed
        }
        if x.qty[0] != x.qty[1] && x.first.is_some_and(|t| ms - t > c.unhedged_ms) {
            r.halt = true;
        }
        let exit = if good {
            [0, 1]
                .into_iter()
                .map(|i| {
                    if x.qty[i] < p.m.min {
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
            let pnl = r.cash - x.initial;
            if x.stage == Stage::Completed {
                m.rows.push(Observation {
                    ms,
                    market: x.id.clone(),
                    group: p.m.slug.split('-').next().unwrap_or("other").to_owned(),
                    pnl: pnl.try_into().unwrap(),
                });
                r.streak = if pnl < D::ZERO { r.streak + 1 } else { 0 };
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
        json!({"paper":true,"protocol":self.protocol,"mode":self.mode,"elapsed_ms":self.ms-self.start.unwrap_or(self.ms),"config":self.c,
 "stage":self.stage(),"capital_locked":r.locked,"cash":r.cash,"equity":r.equity,"drawdown":r.dd,
 "realized_closed":closed,"open_pnl":r.equity-self.c.capital-closed,"rebates":0,"trading_net":r.equity-self.c.capital,
 "inventory":self.cycle.as_ref().map(|x|(&x.id,x.qty)),"halted":r.halt||r.kill||r.streak>=3,"metrics":m,"feed_age_ms":m.latency(),
 "closed_market_pnl":by_market,"cycles":m.rows.len(),"fill_cycles_per_submission":if m.submitted>0{Some(m.rows.len() as f64/m.submitted as f64)}else{None},
 "net_per_entry_fill":closed.checked_div(D::from(m.fills)),"lock_ms_open":self.cycle.as_ref().map(|x| self.ms-x.start),"statistics":summarize(&m.rows,trials),"live":"NO-GO"})
    }
}
