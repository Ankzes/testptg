//! Conservative visible FIFO proxy; cancellations never advance queue.
use crate::model::{trade_through, Book, Side, Trade};
use rust_decimal::Decimal as D;
#[derive(Debug, Clone)]
pub struct Queue {
    ahead: Option<D>,
    earliest: i64,
    side: Side,
    price: D,
}
impl Queue {
    pub fn new(side: Side, price: D, b: &Book, earliest: i64, multiplier: D) -> Self {
        let ahead = match side {
            Side::Buy if price == b.bid => b.bid_qty,
            Side::Sell if price == b.ask => b.ask_qty,
            _ => D::ZERO,
        };
        // Padding for join latency/hidden orders. If not at BBO, do not simulate same-price fills.
        Self {
            ahead: if ahead > D::ZERO {
                Some(ahead * multiplier)
            } else {
                None
            },
            earliest,
            side,
            price,
        }
    }
    pub fn consume(&mut self, t: &Trade, remaining: D) -> D {
        if t.at_ms < self.earliest || remaining <= D::ZERO || t.qty <= D::ZERO || t.price <= D::ZERO
        {
            return D::ZERO;
        }
        // A delayed older print must never consume the queue after a newer
        // trade-through. Equal timestamps can represent distinct trades.
        self.earliest = t.at_ms;
        if trade_through(self.side, self.price, t, self.earliest) {
            self.ahead = Some(D::ZERO);
            return remaining.min(t.qty);
        }
        if self.side == t.side || t.price != self.price {
            return D::ZERO;
        }
        let Some(ahead) = self.ahead.as_mut() else {
            return D::ZERO;
        };
        let consumed = (*ahead).min(t.qty);
        *ahead -= consumed;
        remaining.min(t.qty - consumed)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{d, Quality};
    use std::time::Instant;
    fn book() -> Book {
        Book {
            next_bid: None,
            bid: d("100"),
            ask: d("101"),
            bid_qty: d("2"),
            ask_qty: d("2"),
            at: Instant::now(),
            server_ms: 1000,
            generation: 1,
            quality: Quality::default(),
        }
    }
    fn t(p: &str, q: &str, ms: i64) -> Trade {
        Trade {
            price: d(p),
            qty: d(q),
            side: Side::Sell,
            at_ms: ms,
        }
    }
    #[test]
    fn queue_consumes_once() {
        let mut q = Queue::new(Side::Buy, d("100"), &book(), 1100, D::from(2));
        assert_eq!(q.consume(&t("100", "9", 1099), d("1")), D::ZERO);
        assert_eq!(q.consume(&t("100", "3", 1100), d("1")), D::ZERO);
        assert_eq!(q.consume(&t("100", "2", 1101), d("1")), d("1"));
    }
    #[test]
    fn invalid_or_out_of_order_print_cannot_fill() {
        let mut q = Queue::new(Side::Buy, d("100"), &book(), 1100, D::TWO);
        assert_eq!(q.consume(&t("0", "1", 1100), D::ONE), D::ZERO);
        assert_eq!(q.consume(&t("99", "0.2", 1120), D::ONE), d("0.2"));
        assert_eq!(q.consume(&t("100", "1", 1110), d("0.8")), D::ZERO);
    }
    #[test]
    fn partial_sell_keeps_priority_and_caps_remainder() {
        let mut q = Queue::new(Side::Sell, d("101"), &book(), 1100, D::TWO);
        let buy = |qty| Trade {
            side: Side::Buy,
            ..t("101", qty, 1100)
        };
        assert_eq!(q.consume(&t("101", "5", 1100), D::ONE), D::ZERO);
        assert_eq!(q.consume(&buy("4.25"), D::ONE), d("0.25"));
        assert_eq!(q.consume(&buy("2"), d("0.75")), d("0.75"));
    }
    #[test]
    fn through_volume_cap() {
        let mut q = Queue::new(Side::Buy, d("100"), &book(), 1100, D::from(2));
        assert_eq!(q.consume(&t("99", "0.1", 1100), d("1")), d("0.1"));
    }
}
