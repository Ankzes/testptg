use crate::{
    Config, D,
    execution::{fee, lots, walk},
    orderbook::Pair,
    research::Signal,
};
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, clap::ValueEnum)]
pub enum Mode {
    A,
    B,
    C,
}
#[derive(Debug, Clone)]
pub struct Plan {
    pub kind: Mode,
    pub size: [D; 2],
    pub limit: [D; 2],
    pub net: D,
    pub vwap: [D; 2],
}
impl Plan {
    pub fn costs(&self, p: &Pair) -> [D; 2] {
        [0, 1].map(|i| {
            let q = self.size[i];
            let x = self.limit[i] * q;
            if self.kind == Mode::A {
                x + fee(&p.m, self.limit[i], q) + D::from(p.b[i].asks.len()) * dec!(0.00001)
            } else {
                x
            }
        })
    }
    pub fn lock(&self, p: &Pair, c: &Config) -> D {
        self.costs(p).iter().sum::<D>() + c.merge_cost + c.overhead
    }
}
pub fn compliant(c: &Config, p: &Pair, x: &Plan) -> bool {
    (0..2).all(|i| {
        let q = x.size[i];
        let l = x.limit[i];
        q.is_zero()
            || (q >= p.m.min
                && lots(q) == q
                && l >= p.m.tick
                && l < D::ONE
                && (l % p.m.tick).is_zero()
                && l * q >= c.min_notional)
    })
}
// Exhaustive cent lots inside the risk envelope. No search on a non-positive gross spread.
pub fn taker(p: &Pair, c: &Config, budget: D) -> Option<Plan> {
    let a = [p.b[0].ask()?, p.b[1].ask()?];
    if a[0] + a[1] >= D::ONE {
        return None;
    }
    let mut q = (p.m.min * D::ONE_HUNDRED).ceil() / D::ONE_HUNDRED;
    let max = lots(
        (budget / (a[0] + a[1]))
            .min(c.single_leg / a[0].max(a[1]))
            .min(dec!(100)),
    );
    let mut best = None;
    while q <= max {
        let fills = [0, 1].map(|i| walk(p, i, true, q, a[i] + c.slippage, c.liquidity));
        if fills.iter().any(|f| f.qty != q) {
            break;
        }
        let mut x = Plan {
            kind: Mode::A,
            size: [q; 2],
            limit: [0, 1].map(|i| fills[i].worst),
            net: D::ZERO,
            vwap: [0, 1].map(|i| fills[i].vwap().unwrap()),
        };
        let cap = x.lock(p, c);
        if cap > budget || x.costs(p).iter().any(|v| *v > c.single_leg) {
            break;
        }
        let buffer = c.slippage * q * D::TWO;
        x.net = q - fills[0].cost() - fills[1].cost() - c.overhead - c.merge_cost - buffer;
        if compliant(c, p, &x)
            && x.net >= c.min_profit
            && best.as_ref().is_none_or(|b: &Plan| x.net > b.net)
        {
            best = Some(x)
        }
        q += dec!(0.01);
    }
    best
}
pub fn maker(p: &Pair, c: &Config, kind: Mode, signal: Option<&Signal>, now: i64) -> Option<Plan> {
    maker_budget(
        p,
        c,
        kind,
        signal,
        now,
        c.exposure.min(c.capital),
        c.single_leg,
    )
}
pub fn maker_budget(
    p: &Pair,
    c: &Config,
    kind: Mode,
    signal: Option<&Signal>,
    now: i64,
    budget: D,
    loss: D,
) -> Option<Plan> {
    let price = [p.b[0].bid()?, p.b[1].bid()?];
    let q = (p.m.min * D::ONE_HUNDRED).ceil() / D::ONE_HUNDRED;
    let fixed = c.merge_cost + c.overhead;
    let q = if kind == Mode::B {
        let depth = [0, 1].map(|i| {
            let remaining =
                p.b[i].bids[&price[i]] - p.spent.get(&(i, price[i])).copied().unwrap_or_default();
            remaining.max(D::ZERO) * c.liquidity
        });
        let cap = lots(
            ((loss.min(c.single_leg) - fixed) / price[0].max(price[1]))
                .min((budget - fixed) / (price[0] + price[1]))
                .min(depth[0])
                .min(depth[1]),
        );
        if cap < q {
            return None;
        }
        cap
    } else {
        q
    };
    let mut size = [q; 2];
    let net = if kind == Mode::B {
        q * (D::ONE - price[0] - price[1] - c.slippage) - c.merge_cost - c.overhead
    } else {
        let s = signal?;
        if s.end != p.m.end
            || crate::rules::contract(&p.m)?.0 != s.stream
            || !p.m.up_down
            || s.market != p.m.id
            || !(1..=1000).contains(&(now - s.ms))
        {
            return None;
        }
        let prob = D::try_from(s.p).ok()?;
        let edge = [prob - price[0], D::ONE - prob - price[1]];
        let side = usize::from(edge[1] > edge[0]);
        size[1 - side] = D::ZERO;
        (edge[side] - D::try_from(s.margin).ok()? - c.slippage) * q - c.overhead
    };
    let x = Plan {
        kind,
        size,
        limit: price,
        net,
        vwap: price,
    };
    (net >= c.min_profit && compliant(c, p, &x)).then_some(x)
}
