use polymarket_client_sdk_v2::clob::Client;

pub const CLOB: &str = "https://clob.polymarket.com";
pub const GAMMA: &str = "https://gamma-api.polymarket.com";
pub const WS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

pub fn clob() -> anyhow::Result<Client> {
    Ok(Client::new(CLOB, Default::default())?)
}
