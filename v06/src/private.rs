//! Private WS is a wakeup hint only; REST remains authoritative for settlement.
use crate::api::Api;
use anyhow::{ensure, Context, Result};
use futures_util::{SinkExt, StreamExt};
use prost::Message as Proto;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{protocol::WebSocketConfig, Message},
};
#[derive(Clone, PartialEq, Proto)]
struct Envelope {
    #[prost(string, optional, tag = "3")]
    symbol: Option<String>,
    #[prost(message, optional, tag = "304")]
    order: Option<PrivateOrder>,
}
#[derive(Clone, PartialEq, Proto)]
struct PrivateOrder {
    #[prost(string, tag = "2")]
    client_id: String,
    #[prost(string, tag = "13")]
    cumulative_qty: String,
    #[prost(string, tag = "14")]
    cumulative_amount: String,
    #[prost(int32, tag = "15")]
    status: i32,
}
#[derive(Clone, Debug, Default)]
pub struct Hint {
    pub ready: bool,
    pub id: Option<String>,
}
pub fn start(api: Api, symbol: String) -> watch::Receiver<Hint> {
    let (tx, rx) = watch::channel(Hint::default());
    tokio::spawn(async move {
        let key = match api.listen_create().await {
            Ok(k) => k,
            Err(_) => {
                tracing::error!("private listen key creation failed");
                return;
            }
        };
        let result = session(&api, &key, &symbol, &tx).await;
        tx.send_replace(Hint::default());
        if result.is_err() {
            tracing::error!("private WS disconnected; live entries disabled until restart");
        }
        let _ = api.listen_close(&key).await;
    });
    rx
}
async fn session(api: &Api, key: &str, symbol: &str, tx: &watch::Sender<Hint>) -> Result<()> {
    let cfg = WebSocketConfig {
        max_message_size: Some(1024 * 1024),
        max_frame_size: Some(1024 * 1024),
        ..Default::default()
    };
    let (mut ws, _) = tokio::time::timeout(
        Duration::from_secs(8),
        connect_async_with_config(
            format!("wss://wbs-api.mexc.com/ws?listenKey={key}"),
            Some(cfg),
            true,
        ),
    )
    .await?
    .map_err(|_| anyhow::anyhow!("private WS connect failed"))?;
    let channel = "spot@private.orders.v3.api.pb";
    tokio::time::timeout(
        Duration::from_secs(3),
        ws.send(Message::Text(
            serde_json::json!({"method":"SUBSCRIPTION","params":[channel]}).to_string(),
        )),
    )
    .await??;
    let mut ping = tokio::time::interval(Duration::from_secs(15));
    let mut renew = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(1500),
        Duration::from_secs(1500),
    );
    let mut last = Instant::now();
    let started = Instant::now();
    let mut ready = false;
    loop {
        tokio::select! {
         _=tx.closed()=>return Ok(()),
         _=ping.tick()=>{ensure!(last.elapsed()<Duration::from_secs(45)&&started.elapsed()<Duration::from_secs(23*3600),"private WS expired");ensure!(ready||started.elapsed()<Duration::from_secs(20),"subscription not acknowledged");tokio::time::timeout(Duration::from_secs(3),ws.send(Message::Text("{\"method\":\"PING\"}".into()))).await??;},
         _=renew.tick()=>{api.listen_renew(key).await?;},
         msg=ws.next()=>{last=Instant::now();match msg.context("private WS ended")??{
          Message::Text(s)=>{let v:serde_json::Value=serde_json::from_str(&s)?;if let Some(code)=v["code"].as_i64(){ensure!(code==0,"private subscription error");if v["msg"].as_str().is_some_and(|m|m.contains(channel)){ready=true;tx.send_replace(Hint{ready,id:None});}}},
          Message::Binary(raw)=>{let e=Envelope::decode(raw.as_slice())?;if e.symbol.as_deref()==Some(symbol){if let Some(o)=e.order{ensure!(!o.client_id.is_empty()&&matches!(o.status,1..=5),"unknown private order event");ready=true;tx.send_replace(Hint{ready,id:Some(o.client_id)});}}},
          Message::Ping(p)=>{tokio::time::timeout(Duration::from_secs(3),ws.send(Message::Pong(p))).await??;},Message::Close(_)=>return Ok(()),_=>{}
         }}
        }
    }
}
pub async fn wait_ready(rx: &mut watch::Receiver<Hint>) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if rx.borrow().ready {
                return Ok(());
            }
            rx.changed().await.context("private feed closed")?;
        }
    })
    .await
    .context("private WS not ready")?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn private_wire_fixture() {
        let e = Envelope::decode(&include_bytes!("../tests/fixtures/private.pb")[..]).unwrap();
        assert_eq!(e.symbol.as_deref(), Some("BTCUSDT"));
        let o = e.order.unwrap();
        assert_eq!(o.client_id, "abc");
        assert_eq!(o.cumulative_qty, "0.04");
        assert_eq!(o.status, 3);
    }
}
