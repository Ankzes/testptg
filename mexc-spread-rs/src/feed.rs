use crate::{model::*,l2::{Depth,Delta},replay::{Event,Recorder}};
use anyhow::{ensure,Context,Result};
use futures_util::{SinkExt,StreamExt};
use prost::Message as Proto;
use rust_decimal::Decimal as D;
use std::{time::{Duration,Instant},collections::{HashSet,VecDeque}};
use tokio::sync::{watch,broadcast};
use tokio_tungstenite::{connect_async_with_config,tungstenite::{Message,protocol::WebSocketConfig}};

// Wire-compatible subset of the official MEXC websocket-proto definitions.
#[derive(Clone,PartialEq,Proto)] struct Envelope{
 #[prost(string,optional,tag="3")] symbol:Option<String>,
 #[prost(int64,optional,tag="6")] send_time:Option<i64>,
 #[prost(message,optional,tag="313")] depth:Option<Delta>,
 #[prost(message,optional,tag="315")] book:Option<Ticker>,
 #[prost(message,optional,tag="314")] trades:Option<Deals>,
}
#[derive(Clone,PartialEq,Proto)] struct Ticker{
 #[prost(string,tag="1")] bid:String,#[prost(string,tag="2")] bq:String,
 #[prost(string,tag="3")] ask:String,#[prost(string,tag="4")] aq:String,
 #[prost(string,tag="5")] version:String,
}
#[derive(Clone,PartialEq,Proto)] struct Deals{#[prost(message,repeated,tag="1")] deals:Vec<Deal>}
#[derive(Clone,PartialEq,Proto)] struct Deal{#[prost(string,tag="1")] price:String,#[prost(string,tag="2")] qty:String,#[prost(int32,tag="3")] side:i32,#[prost(int64,tag="4")] time:i64,#[prost(string,tag="5")] id:String}

pub fn start(symbol:String, paper:bool)->(watch::Receiver<Option<Book>>,broadcast::Receiver<Trade>){
 let (tx,rx)=watch::channel(None);let (dt,dr)=broadcast::channel(8192);
 tokio::spawn(async move{let mut generation=0_u64;loop{if tx.is_closed(){break;}generation+=1;if let Err(e)=session(&symbol,&tx,&dt,generation,paper,None).await{tracing::warn!(error=%e,"websocket reconnect");}tx.send_replace(None);if tx.is_closed(){break;}tokio::time::sleep(Duration::from_secs(2)).await;}});(rx,dr)
}
pub async fn session(s:&str,tx:&watch::Sender<Option<Book>>,dt:&broadcast::Sender<Trade>,generation:u64,paper:bool,rec:Option<&Recorder>)->Result<()> {
 let mut ws_cfg=WebSocketConfig::default();ws_cfg.max_message_size=Some(1024*1024);ws_cfg.max_frame_size=Some(1024*1024);
 let (mut ws,_)=tokio::time::timeout(Duration::from_secs(10),connect_async_with_config("wss://wbs-api.mexc.com/ws",Some(ws_cfg),true)).await??;
 let mut channels=vec![format!("spot@public.aggre.depth.v3.api.pb@50ms@{s}")];
 if paper{channels.push(format!("spot@public.aggre.deals.v3.api.pb@50ms@{s}"));}
 let sub=serde_json::json!({"method":"SUBSCRIPTION","params":channels});
 tokio::time::timeout(Duration::from_secs(3),ws.send(Message::Text(sub.to_string()))).await??;
 let mut ping=tokio::time::interval(Duration::from_secs(15));let mut watchdog=tokio::time::interval(Duration::from_secs(5));let mut last=Instant::now();let started=Instant::now();let mut depth:Option<Depth>=None;let mut pending=VecDeque::new();let api=crate::api::Api::new(false)?;let mut seen=HashSet::new();let mut order=VecDeque::new();
 loop{tokio::select!{
  _=tx.closed()=>return Ok(()),
  _=ping.tick()=>{tokio::time::timeout(Duration::from_secs(3),ws.send(Message::Text("{\"method\":\"PING\"}".into()))).await??;},
  _=watchdog.tick()=>{ensure!(last.elapsed()<Duration::from_secs(45),"no websocket frames");ensure!(started.elapsed()<Duration::from_secs(23*3600),"scheduled reconnect");if tx.is_closed(){return Ok(());}},
  item=ws.next()=>{let m=item.context("WS ended")??;last=Instant::now();match m{
   Message::Binary(raw)=>{let e=Envelope::decode(raw.as_slice())?;if e.symbol.as_deref()!=Some(s){continue;}
    if let Some(delta)=e.depth{
     let ms=e.send_time.context("L2 sendTime")?;ensure!(now_ms().abs_diff(ms)<=10000,"stale depth frame");
     if depth.is_none(){pending.push_back((delta,ms));ensure!(pending.len()<=256,"snapshot buffer cap");
      let snap=api.public("/api/v3/depth",vec![("symbol",s.into()),("limit","5000".into())]).await?;
      let d=Depth::snapshot(&snap)?;let first=pending.front().context("first delta")?.0.versions()?.0;
      if d.version()<first{ensure!(pending.len()<3,"snapshot too old");tokio::time::sleep(Duration::from_millis(250)).await;continue;}depth=Some(d);
     }else{pending.push_back((delta,ms));}
     let d=depth.as_mut().context("depth missing")?;
     while let Some((delta,ms))=pending.pop_front(){if d.apply(&delta)?{let bk=d.book(ms,generation)?;if let Some(r)=rec{r.emit(Event::from_book(&bk))?;}tx.send_replace(Some(bk));}}
    }
    if let Some(ds)=e.trades{for t in ds.deals{let side=match t.side{1=>Side::Buy,2=>Side::Sell,_=>continue};ensure!(!t.id.is_empty(),"missing trade ID: paper fill integrity not guaranteed");if !seen.insert(t.id.clone()){continue;}order.push_back(t.id);if order.len()>10000{if let Some(id)=order.pop_front(){seen.remove(&id);}}
     ensure!(t.time>0&&t.time<=now_ms()+1000,"invalid trade timestamp");let tr=Trade{price:parse_decimal(&t.price)?,qty:parse_decimal(&t.qty)?,side,at_ms:t.time};if tr.price>D::ZERO&&tr.qty>D::ZERO{if let Some(r)=rec{r.emit(Event::Trade(tr.clone()))?;}let _=dt.send(tr);}}}
   },Message::Text(text)=>{if let Ok(v)=serde_json::from_str::<serde_json::Value>(&text){if let Some(code)=v["code"].as_i64(){ensure!(code==0,"WS subscription rejected code {code}");}}},
   Message::Ping(p)=>{tokio::time::timeout(Duration::from_secs(3),ws.send(Message::Pong(p))).await??;},Message::Close(_)=>return Ok(()),_=>{}
  }}
 }}
}

#[cfg(test)]
mod tests {
 use super::*;
 #[test] fn official_wire_book_fixture(){let e=Envelope::decode(&include_bytes!("../tests/fixtures/bbo.pb")[..]).unwrap();assert_eq!(e.symbol.as_deref(),Some("BTCUSDT"));let b=e.book.unwrap();assert_eq!(b.bid,"100");assert_eq!(b.ask,"100.5");assert_eq!(b.version,"42");}
 #[test] fn official_wire_trade_fixture(){let e=Envelope::decode(&include_bytes!("../tests/fixtures/trade.pb")[..]).unwrap();let d=e.trades.unwrap();assert_eq!(d.deals.len(),1);assert_eq!(d.deals[0].side,2);assert_eq!(d.deals[0].id,"test-id");}
 #[test] fn depth_wire_fixture(){let e=Envelope::decode(&include_bytes!("../tests/fixtures/depth.pb")[..]).unwrap();let d=e.depth.unwrap();assert_eq!(d.versions().unwrap(),(11,12));assert_eq!(d.bids[0].price,"100");}
 #[test] fn malformed_frame_rejected(){assert!(Envelope::decode(&[0xff_u8][..]).is_err());}
}
