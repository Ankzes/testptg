//! Bounded JSONL capture and deterministic event-time research simulation.
use crate::{api::Api,feed,model::*,queue::Queue};
use anyhow::{ensure,Context,Result};
use rust_decimal::Decimal as D;
use serde::{Deserialize,Serialize};
use std::{fs::{File,OpenOptions},io::{BufRead,BufReader,BufWriter,Write},time::{Duration,Instant}};
use tokio::sync::{broadcast,mpsc,watch};
#[derive(Clone,Debug,Serialize,Deserialize)]
pub enum Event{Book{bid:D,ask:D,bid_qty:D,ask_qty:D,server_ms:i64,quality:Quality},Trade(Trade)}
impl Event{
 pub fn from_book(b:&Book)->Self{Self::Book{bid:b.bid,ask:b.ask,bid_qty:b.bid_qty,ask_qty:b.ask_qty,server_ms:b.server_ms,quality:b.quality}}
 fn book(&self)->Option<Book>{match self{Self::Book{bid,ask,bid_qty,ask_qty,server_ms,quality}=>Some(Book{bid:*bid,ask:*ask,bid_qty:*bid_qty,ask_qty:*ask_qty,server_ms:*server_ms,at:Instant::now(),generation:1,quality:*quality}),_=>None}}
}
#[derive(Debug,Serialize,Deserialize)] enum Line{Header{version:u32,symbol:String,rules:Rules,start_ms:i64},Event{elapsed:u64,event:Event},End{elapsed:u64}}
pub struct Recorder{tx:mpsc::Sender<Line>,start:Instant}
impl Recorder{pub fn emit(&self,event:Event)->Result<()>{self.tx.try_send(Line::Event{elapsed:self.start.elapsed().as_millis() as u64,event}).map_err(|_|anyhow::anyhow!("capture queue full/closed; recording invalid"))}}
pub async fn record(c:&Config,path:&str,secs:u64)->Result<()>{
 ensure!((5..=86400).contains(&secs),"record duration 5..86400 seconds");let api=Api::new(false)?;let rules=api.rules(&c.symbol).await?;
 let file=OpenOptions::new().write(true).create_new(true).open(path)?;let (sender,mut receiver)=mpsc::channel::<Line>(8192);
 let writer=tokio::task::spawn_blocking(move||->Result<()>{let mut w=BufWriter::new(file);let mut bytes=0usize;while let Some(line)=receiver.blocking_recv(){let line=serde_json::to_vec(&line)?;bytes+=line.len()+1;ensure!(bytes<=2_000_000_000,"capture size cap");w.write_all(&line)?;w.write_all(b"\n")?;}w.flush()?;w.get_ref().sync_all()?;Ok(())});
 let start=Instant::now();let start_ms=now_ms();sender.send(Line::Header{version:1,symbol:c.symbol.clone(),rules,start_ms}).await?;
 let rec=Recorder{tx:sender,start};let (tx,_rx)=watch::channel(None);let (dt,_dr)=broadcast::channel(8192);
 let result=tokio::select!{r=feed::session(&c.symbol,&tx,&dt,1,true,Some(&rec))=>r.and_then(|_|Err(anyhow::anyhow!("feed closed before scheduled end"))),_=tokio::time::sleep(Duration::from_secs(secs))=>Ok(()),r=tokio::signal::ctrl_c()=>r.map_err(anyhow::Error::from)};
 let end=if result.is_ok(){rec.tx.send(Line::End{elapsed:rec.start.elapsed().as_millis() as u64}).await.map_err(anyhow::Error::from)}else{Ok(())};drop(rec);writer.await??;end?;result
}
struct Pending{side:Side,price:D,qty:D,done:D,queue:Queue,placed:u64}
struct Sim{cash:D,base:D,cost:D,opened:u64,pending:Option<Pending>,last:Option<(u64,Book)>,cooldown:u64,halted:bool,buys:u64,sells:u64,market:u64,max_drawdown:D,peak:D}
impl Sim{
 fn new(c:&Config)->Self{Self{cash:c.capital,base:D::ZERO,cost:D::ZERO,opened:0,pending:None,last:None,cooldown:0,halted:false,buys:0,sells:0,market:0,max_drawdown:D::ZERO,peak:c.capital}}
 fn wallet(&self)->Wallet{Wallet{cash:self.cash,base:self.base,free_cash:self.cash,free_base:self.base}}
 fn fill(&mut self,side:Side,price:D,qty:D,fee:D,now:u64)->Result<()>{
  let value=price*qty;match side{Side::Buy=>{let debit=value*(D::ONE+fee);let before=self.base;self.cash-=debit;self.base+=qty;self.cost=(self.cost*before+debit)/self.base;if before==D::ZERO{self.opened=now;}self.buys+=1;},Side::Sell=>{self.base-=qty;self.cash+=value*(D::ONE-fee);self.sells+=1;if self.base==D::ZERO{self.cost=D::ZERO;self.cooldown=now;}}}ensure!(self.cash>=D::ZERO&&self.base>=D::ZERO,"replay wallet invariant");Ok(())
 }
 fn event(&mut self,c:&Config,r:&Rules,f:Fees,now:u64,clock:i64,event:Event,decide:bool)->Result<()>{
  if let Some(b)=event.book(){if let Some((at,_))=&self.last{ensure!(now-*at<=c.stale_ms,"gap between captured books");}ensure!(clock.abs_diff(b.server_ms)<=c.stale_ms,"recorded book stale relative to receipt");ensure!(b.bid>D::ZERO&&b.ask>b.bid&&b.bid_qty>D::ZERO&&b.ask_qty>D::ZERO,"invalid replay book");self.last=Some((now,b));}
  if let Event::Trade(t)=event{ensure!(t.at_ms<=clock+1000,"future trade in capture");if let Some(mut o)=self.pending.take(){let q=o.queue.consume(&t,o.qty-o.done);if q>D::ZERO{self.fill(o.side,o.price,q,f.maker,now)?;o.done+=q;}if o.done<o.qty{self.pending=Some(o);}}}
  let Some((at,b))=self.last.clone() else{return Ok(());};let eq=self.wallet().equity(&b,f);self.peak=self.peak.max(eq);self.max_drawdown=self.max_drawdown.max(self.peak-eq);self.halted|=risk_halt(c,eq-c.capital);
  if !decide{return Ok(());}ensure!(now-at<=c.stale_ms,"stale replay book; reject trial");
  let force=self.halted||(self.base>D::ZERO&&(now-self.opened>=c.max_hold_ms||b.bid*(D::ONE-f.taker)<=self.cost*(D::ONE-bps(c.position_stop_bps))));
  if let Some(o)=self.pending.as_ref(){let cancel=force||match o.side{Side::Buy=>o.done>D::ZERO||now-o.placed>=c.buy_ttl_ms||quote_edge_at(c,r,f,&b)!=Some(o.price),Side::Sell=>now-o.placed>=4000&&exit_price(c,r,f,&b,self.cost)!=o.price};if cancel{self.pending=None;}}
  if self.pending.is_some(){return Ok(());}
  if self.base>D::ZERO{let q=floor(self.base,r.step);if force{ensure!(r.tradable(q,b.bid,true)&&b.bid_qty>=q,"unliquidatable replay position");self.fill(Side::Sell,b.bid*(D::ONE-bps(c.slippage_bps_paper)),q,f.taker,now)?;self.market+=1;let after=self.wallet().equity(&b,f);self.max_drawdown=self.max_drawdown.max(self.peak-after);self.halted|=risk_halt(c,after-c.capital);return Ok(());}let p=exit_price(c,r,f,&b,self.cost);ensure!(r.tradable(q,p,false),"replay dust/partial fill below minimum");self.place(c,&b,now,clock,Side::Sell,p,q);return Ok(());}
  if self.halted||now-self.cooldown<c.cooldown_ms{return Ok(());}if eq-c.capital-risk_reserve(c,f)<=-c.daily_stop{self.halted=true;return Ok(());}if let Some((p,q))=entry_at(c,r,f,&b,self.wallet()){self.place(c,&b,now,clock,Side::Buy,p,q);}Ok(())
 }
 fn place(&mut self,c:&Config,b:&Book,now:u64,clock:i64,side:Side,price:D,qty:D){self.pending=Some(Pending{side,price,qty,done:D::ZERO,queue:Queue::new(side,price,b,clock+c.paper_latency_ms as i64,c.queue_ahead_multiplier),placed:now});}
}
pub fn replay(c:&Config,path:&str)->Result<()>{
 let f=Fees{maker:c.maker_fee_paper,taker:c.taker_fee_paper};let file=File::open(path)?;ensure!(file.metadata()?.len()<=2_000_000_000,"capture exceeds size cap");let mut lines=BufReader::new(file).lines();let first:Line=serde_json::from_str(&lines.next().context("missing capture header")??)?;
 let Line::Header{version:1,symbol,rules,start_ms}=first else{anyhow::bail!("unsupported capture format")};ensure!(start_ms>0&&start_ms<i64::MAX-100000000,"invalid capture start");ensure!(symbol==c.symbol,"capture/config symbol mismatch");ensure!(rules.tick>D::ZERO&&rules.step>D::ZERO&&rules.min_qty>D::ZERO&&rules.market_min>=D::ZERO&&rules.min_notional>D::ZERO,"invalid capture rules");
 let mut sim=Sim::new(c);let mut previous=0;let mut decision=0;let mut count=0;let mut ended=false;let mut first_book_ms=None;
 for line in lines{let line=line?;ensure!(line.len()<=1024*1024,"oversized capture line");ensure!(!ended,"data after capture end");match serde_json::from_str::<Line>(&line)?{Line::Event{elapsed,event}=>{ensure!(elapsed>=previous&&elapsed<=86400000,"invalid elapsed order");previous=elapsed;if let Some(b)=event.book(){let first=*first_book_ms.get_or_insert(b.server_ms);ensure!(b.server_ms>=first&&b.server_ms.div_euclid(86400000)==first.div_euclid(86400000),"replay must be within one UTC day");}let decide=elapsed>=decision;if decide{decision=elapsed+c.poll_ms;}sim.event(c,&rules,f,elapsed,start_ms+elapsed as i64,event,decide)?;count+=1;},Line::End{elapsed}=>{ensure!(elapsed>=previous&&elapsed<=86405000,"invalid capture end");let (last,_)=sim.last.as_ref().context("missing final book")?;ensure!(elapsed-*last<=c.stale_ms,"capture ends with stale book");ended=true;},_=>anyhow::bail!("duplicate header")}}
 ensure!(ended&&count>0,"incomplete/empty capture");let (_,b)=sim.last.context("no captured book")?;let equity=sim.wallet().equity(&b,f);println!("events={count} buy_fills={} sell_fills={} market_exits={} cash={} inventory={} liquidation_equity={} pnl={} max_drawdown={} halted={} open_order={} (estimated, not live performance)",sim.buys,sim.sells,sim.market,sim.cash,sim.base,equity,equity-c.capital,sim.max_drawdown,sim.halted,sim.pending.is_some());Ok(())
}

#[cfg(test)] mod tests{
 use super::*;
 fn b(ms:i64)->Event{Event::Book{bid:d("100"),ask:d("100.5"),bid_qty:d("2"),ask_qty:d("2"),server_ms:ms,quality:Quality::default()}}
 fn rules()->Rules{Rules{base:"X".into(),tick:d("0.01"),step:d("0.0001"),min_qty:d("0.0001"),min_notional:D::ONE,market_min:D::ONE}}
 #[test] fn deterministic_roundtrip(){let c=Config::load("config.json").unwrap();let r=rules();let f=Fees{maker:c.maker_fee_paper,taker:c.taker_fee_paper};let mut s=Sim::new(&c);let ms=1_000_000;let n=c.cooldown_ms;s.event(&c,&r,f,n,ms+n as i64,b(ms+n as i64),true).unwrap();assert!(s.pending.is_some());let t=Trade{price:d("99"),qty:d("1"),side:Side::Sell,at_ms:ms+n as i64+500};s.event(&c,&r,f,n+500,ms+n as i64+500,Event::Trade(t),false).unwrap();assert!(s.base>D::ZERO);s.event(&c,&r,f,n+1100,ms+n as i64+1100,b(ms+n as i64+1100),true).unwrap();let price=s.pending.as_ref().unwrap().price;let t=Trade{price:price+d("0.01"),qty:d("1"),side:Side::Buy,at_ms:ms+n as i64+1600};s.event(&c,&r,f,n+1600,ms+n as i64+1600,Event::Trade(t),false).unwrap();assert_eq!(s.base,D::ZERO);assert!(s.cash>c.capital);}
 #[test] fn stale_replay_rejected(){let c=Config::load("config.json").unwrap();let r=rules();let f=Fees{maker:c.maker_fee_paper,taker:c.taker_fee_paper};let mut s=Sim::new(&c);assert!(s.event(&c,&r,f,0,10000,b(1),true).is_err());}
}
