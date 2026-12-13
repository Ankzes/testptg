//! Conservative visible FIFO proxy; cancellations never advance queue.
use crate::model::{Book,Side,Trade};
use rust_decimal::Decimal as D;
#[derive(Debug,Clone)]
pub struct Queue {ahead:Option<D>, earliest:i64, side:Side, price:D}
impl Queue {
 pub fn new(side:Side,price:D,b:&Book,earliest:i64,multiplier:D)->Self{
  let ahead=match side{Side::Buy if price==b.bid=>b.bid_qty,Side::Sell if price==b.ask=>b.ask_qty,_=>D::ZERO};
  // Padding for join latency/hidden orders. If not at BBO, do not simulate same-price fills.
  Self{ahead:if ahead>D::ZERO{Some(ahead*multiplier)}else{None},earliest,side,price}
 }
 pub fn consume(&mut self,t:&Trade,remaining:D)->D{
  if t.at_ms<self.earliest||remaining<=D::ZERO||t.qty<=D::ZERO{return D::ZERO;}
  let through=match self.side{Side::Buy=>t.side==Side::Sell&&t.price<self.price,Side::Sell=>t.side==Side::Buy&&t.price>self.price};
  if through{self.ahead=Some(D::ZERO);return remaining.min(t.qty);}
  if self.side==t.side||t.price!=self.price{return D::ZERO;}
  let Some(ahead)=self.ahead.as_mut() else{return D::ZERO;};let consumed=(*ahead).min(t.qty);*ahead-=consumed;remaining.min(t.qty-consumed)
 }
}
#[cfg(test)] mod tests{use super::*;use crate::model::{d,Quality};use std::time::Instant;
 fn book()->Book{Book{bid:d("100"),ask:d("101"),bid_qty:d("2"),ask_qty:d("2"),at:Instant::now(),server_ms:1000,generation:1,quality:Quality::default()}}
 fn t(p:&str,q:&str,ms:i64)->Trade{Trade{price:d(p),qty:d(q),side:Side::Sell,at_ms:ms}}
 #[test]fn queue_consumes_once(){let mut q=Queue::new(Side::Buy,d("100"),&book(),1100,D::from(2));assert_eq!(q.consume(&t("100","9",1099),d("1")),D::ZERO);assert_eq!(q.consume(&t("100","3",1100),d("1")),D::ZERO);assert_eq!(q.consume(&t("100","2",1101),d("1")),d("1"));}
 #[test]fn through_volume_cap(){let mut q=Queue::new(Side::Buy,d("100"),&book(),1100,D::from(2));assert_eq!(q.consume(&t("99","0.1",1100),d("1")),d("0.1"));}
}
