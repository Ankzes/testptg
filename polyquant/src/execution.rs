use crate::{D, Market, orderbook::Pair};
use polymarket_client_sdk_v2::clob::types::OrderType;
use rust_decimal::RoundingStrategy;
use rust_decimal_macros::dec;
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize)]
pub enum Stage {
    Resting,
    Submitted,
    Filled,
    Partial,
    Failed,
    Unknown,
    AwaitSettlement,
    Reconciled,
    Merge,
    Unwind,
    Completed,
}
#[derive(Default, Debug, Clone)]
pub struct Fill {
    pub qty: D,
    pub value: D,
    pub fee: D,
    pub worst: D,
    pub levels: Vec<(D, D)>,
}
impl Fill {
    pub fn cost(&self) -> D {
        self.value + self.fee
    }
    pub fn proceeds(&self) -> D {
        self.value - self.fee
    }
    pub fn vwap(&self) -> Option<D> {
        self.value.checked_div(self.qty)
    }
}
pub fn fee(m: &Market, p: D, q: D) -> D {
    let base = p * (D::ONE - p);
    let mut f = q * m.rate;
    for _ in 0..m.exponent {
        f *= base
    }
    f.round_dp_with_strategy(5, RoundingStrategy::ToPositiveInfinity)
}
pub fn walk(pair: &Pair, i: usize, buy: bool, qty: D, limit: D, factor: D) -> Fill {
    let b = &pair.b[i];
    let mut fill = Fill::default();
    let mut step = |(&price, &size): (&D, &D)| {
        let used = pair
            .spent
            .get(&Pair::liquidity_key(i, buy, price))
            .copied()
            .unwrap_or_default();
        let x = ((size - used).max(D::ZERO) * factor)
            .trunc_with_scale(2)
            .min(qty - fill.qty);
        if x > D::ZERO {
            fill.qty += x;
            fill.value += x * price;
            fill.fee += fee(&pair.m, price, x);
            fill.worst = price;
            fill.levels.push((price, x));
        }
        fill.qty < qty
    };
    if buy {
        for l in b.asks.range(..=limit) {
            if !step(l) {
                break;
            }
        }
    } else {
        for l in b.bids.range(limit..).rev() {
            if !step(l) {
                break;
            }
        }
    }
    fill
}
pub fn execute(
    pair: &mut Pair,
    i: usize,
    buy: bool,
    q: D,
    limit: D,
    factor: D,
    kind: OrderType,
) -> Fill {
    let fill = walk(pair, i, buy, q, limit, factor);
    if !matches!(kind, OrderType::FAK | OrderType::FOK) || kind == OrderType::FOK && fill.qty != q {
        return Fill::default();
    }
    for &(p, x) in &fill.levels {
        *pair
            .spent
            .entry(Pair::liquidity_key(i, buy, p))
            .or_default() += x / factor
    }
    fill
}
pub fn lots(q: D) -> D {
    q.trunc_with_scale(2).max(dec!(0))
}
