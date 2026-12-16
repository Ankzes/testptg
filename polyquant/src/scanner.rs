use crate::{D, Market, now};
use anyhow::{Context, Result, ensure};
use polymarket_client_sdk_v2::clob::{Client, types::response::ClobMarketInfoResponse};
use serde_json::Value as V;
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tracing::warn;
pub struct Scanner {
    clob: Client,
    http: reqwest::Client,
}
fn field<'a>(v: &'a V, k: &str) -> Result<&'a str> {
    v[k].as_str().context("missing string")
}
fn strings(v: &V) -> Result<Vec<String>> {
    Ok(if let Some(s) = v.as_str() {
        serde_json::from_str(s)?
    } else {
        serde_json::from_value(v.clone())?
    })
}

impl Scanner {
    pub fn new() -> Result<Self> {
        Ok(Self {
            clob: Client::default(),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()?,
        })
    }
    pub async fn discover(&self, limit: usize) -> Result<Vec<Market>> {
        self.discover_from(limit, "https://gamma-api.polymarket.com")
            .await
    }
    async fn discover_from(&self, limit: usize, gamma: &str) -> Result<Vec<Market>> {
        let v = timeout(Duration::from_secs(10), self.clob.version()).await??;
        ensure!([2, 3].contains(&v), "unverified CLOB version {v}");
        let mut out = vec![];
        let mut urls = vec![];
        // Include current directional contracts even when not in the top volume page.
        let now_sec = now() / 1000;
        let mut filters = Vec::new();
        for asset in ["btc", "eth", "sol", "xrp"] {
            for minutes in [5, 15] {
                let start = now_sec / (minutes * 60) * (minutes * 60);
                filters.push(format!("slug={asset}-updown-{minutes}m-{start}"));
            }
        }
        urls.push(format!("{gamma}/markets?{}", filters.join("&")));
        for offset in [0, 100, 200] {
            let url = format!(
                "{gamma}/markets?active=true&closed=false&order=volume24hr&ascending=false&limit=100&offset={offset}"
            );
            urls.push(url);
        }
        for (page, url) in urls.into_iter().enumerate() {
            let items: Vec<V> = self
                .http
                .get(url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            for g in &items {
                if g["active"] != true
                    || g["closed"] != false
                    || g["archived"] == true
                    || g["negRisk"] != false
                    || g["negRiskOther"] == true
                    || g["enableOrderBook"] != true
                    || g["acceptingOrders"] != true
                    || !g["negRiskMarketID"].as_str().unwrap_or("").is_empty()
                {
                    continue;
                }
                match self.market(g).await {
                    Ok(m) if !out.iter().any(|x: &Market| x.id == m.id) => out.push(m),
                    Err(e) => warn!(reason=%e,"market skipped"),
                    _ => (),
                }
                if out.len() >= limit {
                    return Ok(out);
                }
            }
            if page > 0 && items.len() < 100 {
                break;
            }
        }
        ensure!(!out.is_empty(), "no verified binary metadata");
        Ok(out)
    }
    async fn market(&self, g: &V) -> Result<Market> {
        let id = field(g, "conditionId")?.to_lowercase();
        ensure!(
            id.starts_with("0x")
                && [64, 66].contains(&id.len())
                && id[2..].bytes().all(|b| b.is_ascii_hexdigit())
        );
        let end = chrono::DateTime::parse_from_rfc3339(field(g, "endDate")?)?.timestamp_millis();
        ensure!(end > now() + 30000);
        let labels = strings(&g["outcomes"])?;
        let up_down = labels == ["Up", "Down"];
        ensure!(up_down || labels == ["Yes", "No"]);
        let tokens: [String; 2] = strings(&g["clobTokenIds"])?
            .try_into()
            .map_err(|_| anyhow::anyhow!("not binary"))?;
        sleep(Duration::from_millis(120)).await;
        // The SDK response type drops sd (mandatory taker delay). Read it before decoding.
        let mut raw: V = self
            .http
            .get(self.clob.host().join(&format!("clob-markets/{id}"))?)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(raw["c"] == id && raw["nr"] != true, "market mismatch");
        let delay = match (raw["sd"].as_i64(), g["secondsDelay"].as_i64()) {
            (Some(a), Some(b)) if a == b => a,
            (Some(a), None) | (None, Some(a)) => a,
            _ => anyhow::bail!("unknown or inconsistent taker delay"),
        };
        ensure!((0..=60).contains(&delay));
        // SDK B256 cannot represent bytes31. Verify original ID before padding for deserialization.
        if id.len() == 64 {
            raw["c"] = V::String(format!("{id}00"));
        }
        let info: ClobMarketInfoResponse = serde_json::from_value(raw)?;
        ensure!(
            info.condition_id.to_string()
                == if id.len() == 66 {
                    id.clone()
                } else {
                    format!("{id}00")
                }
                && !info.neg_risk
                && info.tokens.len() == 2
        );
        for i in 0..2 {
            let t = info.tokens[i].as_ref().context("token")?;
            ensure!(tokens[i] == t.token_id.to_string() && labels[i] == t.outcome)
        }
        let (rate, exponent) = match (info.fee_details, g["feesEnabled"].as_bool()) {
            (Some(f), Some(true)) if f.taker_only && f.rate > D::ZERO => (f.rate, f.exponent),
            (None, Some(false)) => (D::ZERO, 1),
            (Some(f), Some(false)) if f.rate.is_zero() => (D::ZERO, 1),
            _ => anyhow::bail!("unsupported fee regime"),
        };
        let protocol = if id.len() == 64
            || tokens[0]
                .parse::<polymarket_client_sdk_v2::types::U256>()?
                .to_be_bytes::<32>()[19..27]
                == [0; 8]
        {
            "position"
        } else {
            "ctf"
        };
        let m = Market {
            id,
            tokens,
            slug: field(g, "slug")?.into(),
            rules: field(g, "description")?.into(),
            tick: info.min_tick_size.as_decimal(),
            min: info.min_order_size,
            rate,
            exponent,
            delay: delay * 1000,
            end,
            up_down,
            protocol: protocol.into(),
        };
        m.validate()?;
        Ok(m)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    #[tokio::test]
    async fn discovery_sdk_and_gamma() -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let id = format!("0x{}", "ab".repeat(32));
            let tok = ["1".repeat(50), "2".repeat(50)];
            for _ in 0..3 {
                let (mut client, _) = listener.accept().await.unwrap();
                let mut b = [0; 4096];
                let n = client.read(&mut b).await.unwrap();
                let req = std::str::from_utf8(&b[..n]).unwrap();
                let data = if req.starts_with("GET /version ") {
                    json!({"version":2})
                } else if req.starts_with("GET /markets?") {
                    json!([{"active":true,"closed":false,"negRisk":true},{"active":true,"closed":false,"negRisk":false,"enableOrderBook":true,"acceptingOrders":true,"feesEnabled":true,"outcomes":"[\"Yes\",\"No\"]","clobTokenIds":tok,"description":"synthetic","slug":"demo","conditionId":id,"endDate":"2090-01-01T00:00:00Z"}])
                } else {
                    assert!(req.starts_with("GET /clob-markets/"));
                    json!({"c":id,"t":[{"t":tok[0],"o":"Yes"},{"t":tok[1],"o":"No"}],"sd":3,"mos":5,"mts":0.01,"fd":{"r":0.07,"e":1,"to":true}})
                };
                let body = data.to_string();
                let res = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                client.write_all(res.as_bytes()).await.unwrap();
            }
        });
        let s = Scanner {
            clob: Client::new(&base, Default::default())?,
            http: reqwest::Client::builder().no_proxy().build()?,
        };
        let list = s.discover_from(1, &base).await?;
        server.await?;
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].delay, 3000);
        assert_eq!(list[0].rate, D::new(7, 2));
        Ok(())
    }
}
