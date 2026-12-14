use anyhow::{bail, ensure, Context, Result};
use rust_decimal::Decimal as D;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    str::FromStr,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub fn dec(v: &Value) -> Result<D> {
    let raw = match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => bail!("missing/non-decimal field"),
    };
    parse_decimal(&raw)
}
pub fn parse_decimal(raw: &str) -> Result<D> {
    ensure!(raw.len() <= 64, "decimal field too long");
    D::from_str(raw)
        .or_else(|_| D::from_scientific(raw))
        .context("invalid decimal")
}
pub fn d(s: &str) -> D {
    D::from_str(s).expect("decimal constant")
}
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_millis() as i64
}
pub fn floor(x: D, step: D) -> D {
    (x / step).floor() * step
}
pub fn ceil(x: D, step: D) -> D {
    (x / step).ceil() * step
}
pub fn bps(x: D) -> D {
    x / D::from(10000)
}
pub fn fmt(x: D) -> String {
    x.normalize().to_string()
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub symbol: String,
    pub capital: D,
    // Preserve profits across flat paper trials without raising the seed capital cap.
    #[serde(default)]
    pub starting_balance: Option<D>,
    #[serde(default = "default_reprice_min")]
    pub sell_reprice_min_ms: u64,
    #[serde(default = "default_reprice_ticks")]
    pub sell_reprice_ticks: u32,
    pub order_usdt: D,
    pub daily_target: D,
    pub daily_stop: D,
    pub min_net_bps: D,
    pub max_spread_bps: D,
    pub max_imbalance: D,
    pub min_depth_multiple: D,
    pub maker_fee_paper: D,
    pub taker_fee_paper: D,
    pub slippage_bps_paper: D,
    pub position_stop_bps: D,
    pub buy_ttl_ms: u64,
    pub max_hold_ms: u64,
    pub stale_ms: u64,
    pub poll_ms: u64,
    pub paper_latency_ms: u64,
    pub cooldown_ms: u64,
    #[serde(default = "default_depth_min")]
    pub adverse_depth_min: D,
    #[serde(default = "default_momentum_min")]
    pub adverse_momentum_min_bps: D,
    #[serde(default = "default_queue_multiplier")]
    pub queue_ahead_multiplier: D,
}
fn default_reprice_min() -> u64 {
    5_000
}
fn default_reprice_ticks() -> u32 {
    2
}
fn default_depth_min() -> D {
    d("-0.35")
}
fn default_momentum_min() -> D {
    d("-8")
}
fn default_queue_multiplier() -> D {
    d("2")
}
impl Config {
    pub fn load(path: &str) -> Result<Self> {
        Self::read(path, false)
    }
    pub fn load_replay(path: &str) -> Result<Self> {
        Self::read(path, true)
    }
    /// The CLI budget limits total entry debit, including maker fees. Never
    /// derive it from a paper portfolio balance or from exchange free cash.
    pub fn load_live(path: &str, budget: &str) -> Result<Self> {
        ensure!(
            !budget.is_empty()
                && budget.len() <= 64
                && budget.bytes().all(|b| b.is_ascii_digit() || b == b'.'),
            "live budget must be a plain decimal in USDT"
        );
        let limit = D::from_str_exact(budget).context("invalid live budget")?;
        ensure!(
            limit > D::ZERO && limit <= D::from(50),
            "live budget must be >0 and <=50 USDT"
        );
        let mut c: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        c.capital = limit;
        c.order_usdt = limit;
        c.starting_balance = None;
        c.validate_common(false)?;
        Ok(c)
    }
    pub fn start_cash(&self) -> D {
        self.starting_balance.unwrap_or(self.capital)
    }
    fn read(path: &str, replay: bool) -> Result<Self> {
        let c: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        c.validate(replay)?;
        Ok(c)
    }
    fn validate(&self, replay: bool) -> Result<()> {
        self.validate_common(replay)?;
        ensure!(
            self.order_usdt <= self.capital / D::TWO,
            "paper order <=50% capital"
        );
        Ok(())
    }
    fn validate_common(&self, replay: bool) -> Result<()> {
        ensure!(
            self.symbol.ends_with("USDT")
                && self.symbol.len() > 4
                && self
                    .symbol
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()),
            "USDT spot symbol required"
        );
        ensure!(
            self.capital > d("0")
                && self.capital <= d("50")
                && self.start_cash() >= self.capital
                && self.order_usdt > D::ZERO
                && self.order_usdt <= self.capital,
            "capital <=50; starting_balance >= capital; order <= capital"
        );
        ensure!(
            self.daily_stop > D::ZERO
                && self.daily_stop <= d("3")
                && self.daily_stop < self.capital
                && self.daily_target > D::ZERO,
            "invalid daily limits"
        );
        ensure!(
            self.min_net_bps > D::ZERO
                && self.max_spread_bps > self.min_net_bps
                && self.max_spread_bps <= d("500"),
            "spread limits"
        );
        ensure!(
            self.max_imbalance >= D::ZERO
                && self.max_imbalance <= D::ONE
                && self.min_depth_multiple >= D::ONE,
            "depth limits"
        );
        ensure!(
            [self.maker_fee_paper, self.taker_fee_paper]
                .iter()
                .all(|x| *x >= D::ZERO && *x < d("0.05")),
            "fee limits"
        );
        ensure!(
            self.position_stop_bps > D::ZERO
                && self.position_stop_bps <= d("300")
                && self.slippage_bps_paper >= D::ZERO
                && self.slippage_bps_paper <= d("500"),
            "stop/slippage limits"
        );
        ensure!(
            self.adverse_depth_min >= -D::ONE
                && self.adverse_depth_min <= D::ZERO
                && self.adverse_momentum_min_bps >= d("-100")
                && self.adverse_momentum_min_bps <= D::ZERO
                && self.queue_ahead_multiplier >= D::ONE
                && self.queue_ahead_multiplier <= d("10"),
            "invalid adverse/queue parameters"
        );
        ensure!(
            (self.poll_ms >= 250 || (replay && self.poll_ms == 100))
                && (1..=100).contains(&self.sell_reprice_ticks)
                && (1000..=300000).contains(&self.sell_reprice_min_ms)
                && self.poll_ms <= 2000
                && self.stale_ms >= 1000
                && self.stale_ms <= 10000
                && self.buy_ttl_ms >= self.poll_ms * 2
                && self.max_hold_ms >= self.buy_ttl_ms
                && self.paper_latency_ms >= 100
                && self.paper_latency_ms <= self.buy_ttl_ms
                && self.cooldown_ms >= 1000
                && self.buy_ttl_ms <= 60000
                && self.max_hold_ms <= 300000
                && self.cooldown_ms <= 60000,
            "timing limits"
        );
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Quality {
    pub depth_imbalance: D,
    pub momentum_bps: D,
    pub warmed: bool,
}
impl Quality {
    pub fn permits_buy(self, c: &Config) -> bool {
        self.warmed
            && self.depth_imbalance >= c.adverse_depth_min
            && self.momentum_bps >= c.adverse_momentum_min_bps
    }
}
impl Default for Quality {
    fn default() -> Self {
        Self {
            depth_imbalance: D::ZERO,
            momentum_bps: D::ZERO,
            warmed: true,
        }
    }
}
#[derive(Clone, Debug)]
pub struct Book {
    pub next_bid: Option<(D, D)>,
    pub bid: D,
    pub ask: D,
    pub bid_qty: D,
    pub ask_qty: D,
    pub at: Instant,
    pub server_ms: i64,
    pub generation: u64,
    pub quality: Quality,
}
impl Book {
    pub fn valid(&self, c: &Config) -> bool {
        self.bid > D::ZERO
            && self.ask > self.bid
            && self.bid_qty > D::ZERO
            && self.ask_qty > D::ZERO
            && self.at.elapsed().as_millis() <= c.stale_ms as u128
            && now_ms().abs_diff(self.server_ms) <= c.stale_ms
    }
    pub fn spread(&self) -> D {
        (self.ask - self.bid) / self.bid * D::from(10000)
    }
    pub fn imbalance(&self) -> D {
        (self.bid_qty - self.ask_qty) / (self.bid_qty + self.ask_qty)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Buy,
    Sell,
}
impl Side {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Trade {
    pub price: D,
    pub qty: D,
    pub side: Side,
    pub at_ms: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Rules {
    pub base: String,
    pub tick: D,
    pub step: D,
    pub min_qty: D,
    pub min_notional: D,
    pub market_min: D,
}
impl Rules {
    pub fn tradable(&self, q: D, p: D, market: bool) -> bool {
        q > D::ZERO
            && p > D::ZERO
            && q >= self.min_qty
            && q * p
                >= if market {
                    self.market_min.max(self.min_notional)
                } else {
                    self.min_notional
                }
    }
}
#[derive(Clone, Copy, Debug)]
pub struct Fees {
    pub maker: D,
    pub taker: D,
}
#[derive(Clone, Copy, Debug)]
pub struct Wallet {
    pub cash: D,
    pub base: D,
    pub free_cash: D,
    pub free_base: D,
}
impl Wallet {
    pub fn equity(self, b: &Book, f: Fees) -> D {
        self.cash + self.base * b.bid * (D::ONE - f.taker)
    }
}
#[derive(Debug, Clone)]
pub struct Order {
    pub id: String,
    pub side: Side,
    pub price: D,
    pub qty: D,
    pub done: D,
    pub quote: D,
    pub status: String,
    pub sent: Instant,
    pub sent_ms: i64,
    pub market: bool,
}
impl Order {
    pub fn terminal(&self) -> bool {
        matches!(
            self.status.as_str(),
            "FILLED" | "CANCELED" | "PARTIALLY_CANCELED" | "EXPIRED" | "REJECTED"
        )
    }
}
#[derive(Serialize, Deserialize, Debug)]
pub struct Day {
    pub date: String,
    pub initial: D,
    pub halted: bool,
    pub symbol: String,
}

pub fn quote_edge(c: &Config, r: &Rules, f: Fees, b: &Book) -> Option<D> {
    if !b.valid(c) {
        return None;
    }
    quote_edge_at(c, r, f, b)
}
pub fn quote_edge_at(c: &Config, r: &Rules, f: Fees, b: &Book) -> Option<D> {
    if b.bid <= D::ZERO
        || b.ask <= b.bid
        || b.bid_qty <= D::ZERO
        || b.ask_qty <= D::ZERO
        || !b.quality.permits_buy(c)
        || b.spread() > c.max_spread_bps
        || b.imbalance().abs() > c.max_imbalance
    {
        return None;
    }
    let p = floor(b.bid, r.tick);
    if p <= D::ZERO || p != b.bid || ceil(b.ask, r.tick) != b.ask {
        return None;
    }
    let sell = ceil(b.ask, r.tick);
    let net = (sell * (D::ONE - f.maker) - p * (D::ONE + f.maker)) / (p * (D::ONE + f.maker));
    if net < bps(c.min_net_bps) {
        return None;
    }
    Some(p)
}
pub fn entry(c: &Config, r: &Rules, f: Fees, b: &Book, w: Wallet) -> Option<(D, D)> {
    if !b.valid(c) {
        return None;
    }
    entry_at(c, r, f, b, w)
}
pub fn entry_at(c: &Config, r: &Rules, f: Fees, b: &Book, w: Wallet) -> Option<(D, D)> {
    let p = quote_edge_at(c, r, f, b)?;
    size_entry(c, r, f, b, w, p)
}

pub fn live_buy_ceiling(c: &Config, f: Fees, b: &Book) -> D {
    let edge_limit =
        b.ask * (D::ONE - f.maker) / ((D::ONE + f.maker) * (D::ONE + bps(c.min_net_bps)));
    edge_limit.min(b.bid * (D::ONE + bps(D::from(20))))
}

pub fn live_entry(c: &Config, r: &Rules, f: Fees, b: &Book, w: Wallet) -> Option<(D, D)> {
    let bid = quote_edge(c, r, f, b)?;
    let midpoint = bid + (b.ask - bid) / D::TWO;
    let limit = live_buy_ceiling(c, f, b).min(midpoint);
    let price = floor(limit, r.tick);
    if price > bid
        && price <= limit
        && price < b.ask
        && b.ask * (D::ONE - f.maker) >= price * (D::ONE + f.maker) * (D::ONE + bps(c.min_net_bps))
    {
        if let Some(improved) = size_entry(c, r, f, b, w, price) {
            return Some(improved);
        }
    }
    size_entry(c, r, f, b, w, bid)
}

fn size_entry(c: &Config, r: &Rules, f: Fees, b: &Book, w: Wallet, p: D) -> Option<(D, D)> {
    // Cap worst-case debit, including maker fee, not only order notional.
    let budget = c.order_usdt.min(w.free_cash);
    let q = floor(budget / (D::ONE + f.maker) / p, r.step);
    // Decimal division can round up at a step boundary. Check the actual debit too.
    if q * p * (D::ONE + f.maker) > budget
        || !r.tradable(q, p, false)
        || b.bid_qty < q * c.min_depth_multiple
        || b.ask_qty < q * c.min_depth_multiple
    {
        return None;
    }
    if !r.tradable(q, p * (D::ONE - bps(c.position_stop_bps)), true) {
        return None;
    }
    Some((p, q))
}
pub fn settlement_matches(before: Wallet, after: Wallet, o: &Order, f: Fees) -> bool {
    if after.cash != after.free_cash || after.base != after.free_base {
        return false;
    }
    if o.done == D::ZERO {
        return before.cash == after.cash && before.base == after.base;
    }
    let fee = if o.market { f.taker } else { f.maker };
    let (cash, base) = match o.side {
        Side::Buy => (before.cash - after.cash, after.base - before.base),
        Side::Sell => (after.cash - before.cash, before.base - after.base),
    };
    if cash <= D::ZERO || base <= D::ZERO {
        return false;
    }
    // Small tolerance for exchange rounding, relative to executed quantity (not order size).
    let ct = (o.quote * d("0.0001")).min(d("0.0001"));
    let bt = o.done * d("0.0001");
    match o.side {
        Side::Buy => {
            cash >= o.quote - ct
                && cash <= o.quote * (D::ONE + fee) + ct
                && base >= o.done * (D::ONE - fee) - bt
                && base <= o.done + bt
        }
        Side::Sell => {
            cash >= o.quote * (D::ONE - fee) - ct
                && cash <= o.quote + ct
                && base >= o.done - bt
                && base <= o.done * (D::ONE + fee) + bt
        }
    }
}
pub fn risk_reserve(c: &Config, f: Fees) -> D {
    c.order_usdt * (bps(c.position_stop_bps) + f.maker + f.taker + bps(c.slippage_bps_paper))
}
pub fn risk_halt(c: &Config, pnl: D) -> bool {
    pnl <= -c.daily_stop || pnl >= c.daily_target
}
pub fn trade_through(side: Side, price: D, t: &Trade, earliest: i64) -> bool {
    t.at_ms >= earliest
        && match side {
            Side::Buy => t.side == Side::Sell && t.price < price,
            Side::Sell => t.side == Side::Buy && t.price > price,
        }
}
/// Only follow a meaningful drop in the fee-adjusted exit price. A partial
/// fill demonstrates queue priority, so require twice the improvement.
/// Forced exits are always evaluated separately, before this policy.
pub fn sell_reprice(
    c: &Config,
    r: &Rules,
    order_price: D,
    exit_price: D,
    age_ms: u64,
    partial: bool,
) -> bool {
    let ticks = D::from(c.sell_reprice_ticks) * if partial { D::TWO } else { D::ONE };
    age_ms >= c.sell_reprice_min_ms
        && r.tick > D::ZERO
        && exit_price > D::ZERO
        && order_price - exit_price >= ticks * r.tick
}
pub fn exit_price(c: &Config, r: &Rules, f: Fees, b: &Book, cost: D) -> D {
    let target = ceil(
        cost * (D::ONE + bps(c.min_net_bps)) / (D::ONE - f.maker),
        r.tick,
    );
    ceil(b.ask, r.tick).max(target)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn book() -> Book {
        Book {
            next_bid: None,
            bid: d("100"),
            ask: d("100.5"),
            bid_qty: d("2"),
            ask_qty: d("2"),
            at: Instant::now(),
            server_ms: now_ms(),
            generation: 1,
            quality: Quality::default(),
        }
    }
    fn rules() -> Rules {
        Rules {
            base: "X".into(),
            tick: d("0.01"),
            step: d("0.001"),
            min_qty: d("0.001"),
            min_notional: d("1"),
            market_min: d("1"),
        }
    }
    #[test]
    fn reprice_respects_queue_and_fee_floor() {
        let mut c = Config::load("config.json").unwrap();
        c.sell_reprice_min_ms = 5000;
        c.sell_reprice_ticks = 2;
        let r = rules();
        let ask = book().ask;
        let change =
            |delta: &str, age, partial| sell_reprice(&c, &r, ask, ask + d(delta), age, partial);
        assert!(!change("0.5", 20000, false));
        assert!(!change("-0.01", 10000, false));
        assert!(!change("-0.02", 4999, false));
        assert!(change("-0.02", 5000, false));
        assert!(!change("-0.02", 10000, true));
        assert!(change("-0.04", 10000, true));
        c.sell_reprice_min_ms = 10000;
        assert!(!sell_reprice(&c, &r, ask, ask - d("0.02"), 9999, false));
        assert!(sell_reprice(&c, &r, ask, ask - d("0.02"), 10000, false));
        let f = Fees {
            maker: d("0.001"),
            taker: D::ZERO,
        };
        let floor = exit_price(&c, &r, f, &book(), d("100.59"));
        assert!(!sell_reprice(&c, &r, d("100.60"), floor, 20000, false));
    }
    #[test]
    fn replay_only_polling_and_carryover() {
        let mut c = Config::load("config.json").unwrap();
        assert_eq!(c.start_cash(), c.capital);
        c.poll_ms = 250;
        c.starting_balance = Some(d("50.01"));
        assert!(c.validate(false).is_ok());
        assert_eq!(c.start_cash(), d("50.01"));
        c.poll_ms = 100;
        assert!(c.validate(false).is_err());
        assert!(c.validate(true).is_ok());
        c.poll_ms = 99;
        assert!(c.validate(true).is_err());
        c.poll_ms = 500;
        c.starting_balance = Some(D::ZERO);
        assert!(c.validate(false).is_err());
    }
    #[test]
    fn explicit_live_budget_keeps_paper_limits_separate() {
        for amount in ["10", "10.75", "50"] {
            let c = Config::load_live("config.json", amount).unwrap();
            assert_eq!(c.order_usdt, d(amount));
            assert_eq!(c.capital, d(amount));
            assert!(c.starting_balance.is_none());
            let f = Fees {
                maker: d("0.001"),
                taker: d("0.001"),
            };
            let wallet = Wallet {
                cash: d("500"),
                free_cash: d("500"),
                base: D::ZERO,
                free_base: D::ZERO,
            };
            let (price, qty) = entry_at(&c, &rules(), f, &book(), wallet).unwrap();
            assert!(price * qty * (D::ONE + f.maker) <= c.capital);
            assert!(c.validate(false).is_err());
            assert!(c.validate(true).is_err());
        }
        for amount in [
            "",
            "NaN",
            "1e1",
            "1_0",
            "-1",
            "0",
            "2.50",
            "50.01",
            "50.000000000000000000000000000000001",
        ] {
            assert!(
                Config::load_live("config.json", amount).is_err(),
                "{amount}"
            );
        }
    }
    #[test]
    fn rounding() {
        assert_eq!(floor(d("1.239"), d("0.01")), d("1.23"));
        assert_eq!(ceil(d("1.231"), d("0.01")), d("1.24"));
    }
    #[test]
    fn live_improvement_respects_tick_edge_and_cash() {
        let c = Config::load_live("config.json", "10").unwrap();
        let wallet = Wallet {
            cash: d("1000"),
            free_cash: d("1000"),
            base: D::ZERO,
            free_base: D::ZERO,
        };
        let mut b = book();
        let mut f = Fees {
            maker: D::ZERO,
            taker: d("0.001"),
        };
        let r = rules();
        let price = |b: &Book, f: Fees| {
            let (p, q) = live_entry(&c, &r, f, b, wallet).unwrap();
            assert!(p < b.ask && p * q * (D::ONE + f.maker) <= c.capital);
            assert!(
                b.ask * (D::ONE - f.maker)
                    >= p * (D::ONE + f.maker) * (D::ONE + bps(c.min_net_bps))
            );
            p
        };
        assert_eq!(price(&b, f), d("100.20"));
        b.ask = d("100.25");
        assert_eq!(price(&b, f), d("100.12"));
        f.maker = d("0.001");
        assert_eq!(price(&b, f), d("100.03"));
        b.ask = d("100.01");
        assert!(live_entry(&c, &r, f, &b, wallet).is_none());
        f.maker = D::ZERO;
        assert_eq!(price(&b, f), b.bid);
    }

    #[test]
    fn fees_and_spread() {
        let c = Config::load("config.json").unwrap();
        let w = Wallet {
            cash: d("50"),
            base: D::ZERO,
            free_cash: d("50"),
            free_base: D::ZERO,
        };
        let f = Fees {
            maker: d("0.001"),
            taker: d("0.001"),
        };
        assert!(entry(&c, &rules(), f, &book(), w).is_some());
        assert!(entry(
            &c,
            &rules(),
            Fees {
                maker: d("0.003"),
                ..f
            },
            &book(),
            w
        )
        .is_none());
    }
    #[test]
    fn stale_rejected() {
        let c = Config::load("config.json").unwrap();
        let mut b = book();
        b.server_ms -= 10000;
        assert!(!b.valid(&c));
    }
    #[test]
    fn paper_trade_through() {
        let t = Trade {
            price: d("99"),
            qty: d("1"),
            side: Side::Sell,
            at_ms: 1000,
        };
        assert!(trade_through(Side::Buy, d("100"), &t, 900));
        assert!(!trade_through(Side::Buy, d("99"), &t, 900));
        assert!(!trade_through(Side::Buy, d("100"), &t, 1100));
        assert!(!trade_through(Side::Sell, d("98"), &t, 900));
    }
    #[test]
    fn liquidation_equity() {
        let w = Wallet {
            cash: d("40"),
            base: d("0.1"),
            free_cash: d("40"),
            free_base: d("0.1"),
        };
        assert_eq!(
            w.equity(
                &book(),
                Fees {
                    maker: D::ZERO,
                    taker: d("0.001")
                }
            ),
            d("49.99")
        );
    }
    #[test]
    fn sell_floor() {
        let c = Config::load("config.json").unwrap();
        let p = exit_price(
            &c,
            &rules(),
            Fees {
                maker: d("0.001"),
                taker: D::ZERO,
            },
            &book(),
            d("101"),
        );
        assert!(p * (D::ONE - d("0.001")) >= d("101") * (D::ONE + bps(c.min_net_bps)));
    }
}

#[cfg(test)]
mod audit_tests {
    use super::*;
    fn w(c: &str, b: &str) -> Wallet {
        Wallet {
            cash: d(c),
            base: d(b),
            free_cash: d(c),
            free_base: d(b),
        }
    }
    fn order(side: Side) -> Order {
        Order {
            id: "fixture".into(),
            side,
            price: d("100"),
            qty: d("0.1"),
            done: d("0.1"),
            quote: d("10"),
            status: "FILLED".into(),
            sent: Instant::now(),
            sent_ms: now_ms(),
            market: false,
        }
    }
    fn fees() -> Fees {
        Fees {
            maker: d("0.001"),
            taker: d("0.002"),
        }
    }
    #[test]
    fn settlement_quote_fee() {
        assert!(settlement_matches(
            w("50", "0"),
            w("39.99", "0.1"),
            &order(Side::Buy),
            fees()
        ));
    }
    #[test]
    fn settlement_base_fee() {
        assert!(settlement_matches(
            w("50", "0"),
            w("40", "0.0999"),
            &order(Side::Buy),
            fees()
        ));
    }
    #[test]
    fn settlement_stale_balance() {
        assert!(!settlement_matches(
            w("50", "0"),
            w("50", "0"),
            &order(Side::Buy),
            fees()
        ));
    }
    #[test]
    fn settlement_wrong_inventory() {
        assert!(!settlement_matches(
            w("50", "0"),
            w("39.99", "0.05"),
            &order(Side::Buy),
            fees()
        ));
    }
    #[test]
    fn settlement_sell() {
        assert!(settlement_matches(
            w("40", "0.1"),
            w("49.99", "0"),
            &order(Side::Sell),
            fees()
        ));
    }
    #[test]
    fn settlement_zero_cancel() {
        let mut o = order(Side::Buy);
        o.done = D::ZERO;
        o.quote = D::ZERO;
        assert!(settlement_matches(w("50", "0"), w("50", "0"), &o, fees()));
    }
    #[test]
    fn settlement_locked_rejected() {
        let mut after = w("39.99", "0.1");
        after.free_base = D::ZERO;
        assert!(!settlement_matches(
            w("50", "0"),
            after,
            &order(Side::Buy),
            fees()
        ));
    }
    #[test]
    fn daily_limits() {
        let c = Config::load("config.json").unwrap();
        assert!(risk_halt(&c, d("-2.50")));
        assert!(risk_halt(&c, d("10")));
        assert!(!risk_halt(&c, d("-2.49")));
        assert_eq!(risk_reserve(&c, fees()), d("0.14"));
    }
    #[test]
    fn fee_inclusive_budget() {
        let c = Config::load("config.json").unwrap();
        let r = Rules {
            base: "X".into(),
            tick: d("0.01"),
            step: d("0.0001"),
            min_qty: d("0.0001"),
            min_notional: D::ONE,
            market_min: D::ONE,
        };
        let b = Book {
            next_bid: None,
            bid: d("100"),
            ask: d("100.5"),
            bid_qty: d("10"),
            ask_qty: d("10"),
            at: Instant::now(),
            server_ms: now_ms(),
            generation: 1,
            quality: Quality::default(),
        };
        let (p, q) = entry(&c, &r, fees(), &b, w("50", "0")).unwrap();
        assert!(p * q * (D::ONE + fees().maker) <= c.order_usdt);
    }
}
