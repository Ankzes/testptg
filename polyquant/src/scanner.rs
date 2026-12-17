use crate::{D, DelaySource, Market, now};
use anyhow::{Context, Result, ensure};
use futures::{StreamExt, stream};
use polymarket_client_sdk_v2::clob::{Client, types::response::ClobMarketInfoResponse};
use reqwest::StatusCode;
use serde_json::Value as V;
use std::{collections::HashSet, time::Duration};
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep_until, timeout};
use tracing::warn;

pub struct Scanner {
    gate: Mutex<Instant>,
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

fn scaled(v: &V, multiplier: u32) -> Option<i64> {
    let d = match v {
        V::String(s) => s.parse::<D>().ok()?,
        V::Number(n) => n.to_string().parse::<D>().ok()?,
        _ => return None,
    };
    let ms = d.checked_mul(D::from(multiplier))?;
    if !ms.fract().is_zero() || ms < D::ZERO || ms > D::from(60000) {
        return None;
    }
    ms.try_into().ok()
}
fn delay_fields(raw: &V, g: &V) -> (Option<i64>, DelaySource) {
    let conflict = (None, DelaySource::Conflict);
    let flag = raw["itode"].as_bool();
    if flag.is_none() && !raw["itode"].is_null() {
        return conflict;
    }
    let mut value = None;
    let mut source = DelaySource::Unknown;
    for (field, scale) in [
        (&raw["sd"], 1000),
        (&g["secondsDelay"], 1000),
        (&g["takerDelayMs"], 1),
    ] {
        if field.is_null() {
            continue;
        }
        let Some(n) = scaled(field, scale) else {
            return conflict;
        };
        if value.is_some_and(|prev| prev != n) || flag.is_some_and(|enabled| enabled != (n > 0)) {
            return conflict;
        }
        value = Some(n);
        source = if scale == 1 {
            DelaySource::Milliseconds
        } else {
            DelaySource::Seconds
        };
    }
    if flag == Some(false) {
        return (Some(0), DelaySource::Disabled);
    }
    (value, source)
}
fn metadata_conflict(g: &V, tick: D, min: D, rate: D, exponent: u32) -> bool {
    let f = &g["feeSchedule"];
    [
        (&g["orderPriceMinTickSize"], tick),
        (&g["orderMinSize"], min),
        (&f["rate"], rate),
        (&f["exponent"], D::from(exponent)),
    ]
    .into_iter()
    .any(|(v, expected)| {
        !v.is_null() && serde_json::from_value::<D>(v.clone()).ok() != Some(expected)
    }) || (rate > D::ZERO && !f["takerOnly"].is_null() && f["takerOnly"] != true)
}
impl Scanner {
    pub fn new() -> Result<Self> {
        Ok(Self {
            gate: Mutex::new(Instant::now()),
            clob: crate::endpoints::clob()?,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()?,
        })
    }
    async fn fetch(&self, url: &str) -> Result<reqwest::Response> {
        loop {
            let when = {
                let mut gate = self.gate.lock().await;
                let now = Instant::now();
                ensure!(
                    gate.saturating_duration_since(now) <= Duration::from_secs(1),
                    "scanner cooling down"
                );
                if *gate <= now {
                    *gate = now + Duration::from_millis(100);
                    break;
                }
                *gate
            };
            sleep_until(when).await;
        }
        let response = self.http.get(url).send().await?;
        if response.status() == StatusCode::TOO_MANY_REQUESTS {
            let wait = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                .unwrap_or(30)
                .clamp(1, 86400);
            let mut gate = self.gate.lock().await;
            *gate = (*gate).max(Instant::now() + Duration::from_secs(wait));
        }
        Ok(response.error_for_status()?)
    }

    pub async fn discover(&self, limit: usize) -> Result<Vec<Market>> {
        let assets = ["btc", "eth", "sol", "xrp"].map(String::from);
        self.discover_from(limit, crate::endpoints::GAMMA, &assets, 3, "first")
            .await
    }

    pub async fn discover_config(&self, c: &crate::Config) -> Result<Vec<Market>> {
        self.discover_from(
            c.max_markets,
            crate::endpoints::GAMMA,
            &c.assets,
            c.scan_pages,
            &c.protocol,
        )
        .await
    }

    async fn discover_from(
        &self,
        limit: usize,
        gamma: &str,
        assets: &[String],
        pages: usize,
        protocol: &str,
    ) -> Result<Vec<Market>> {
        ensure!((1..=100).contains(&limit) && pages <= 30 && assets.len() <= 16);
        ensure!(
            assets.iter().all(|asset| (1..=16).contains(&asset.len())
                && asset
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())),
            "invalid asset"
        );
        ensure!(pages != 0 || !assets.is_empty(), "no discovery source");
        let v = timeout(Duration::from_secs(10), self.clob.version()).await??;
        ensure!([2, 3].contains(&v), "unverified CLOB version {v}");
        let until = Instant::now() + Duration::from_secs(20);
        let mut out: Vec<Market> = vec![];
        let mut seen = HashSet::new();
        let now_sec = now() / 1000;
        let mut filters = Vec::new();
        for asset in assets {
            for minutes in [5, 15] {
                let start = now_sec / (minutes * 60) * (minutes * 60);
                filters.push(format!("slug={asset}-updown-{minutes}m-{start}"));
            }
        }
        'pages: for page in 0..=pages {
            let url = if page == 0 {
                if filters.is_empty() {
                    continue;
                }
                format!("{gamma}/markets?{}&limit=100", filters.join("&"))
            } else {
                let offset = (page - 1) * 100;
                format!(
                    "{gamma}/markets?active=true&closed=false&order=volume24hr&ascending=false&limit=100&offset={offset}"
                )
            };
            let items: Vec<V> = match self.fetch(&url).await {
                Ok(response) => response.json().await?,
                Err(err)
                    if page == 0
                        && pages > 0
                        && err
                            .downcast_ref::<reqwest::Error>()
                            .and_then(|e| e.status())
                            == Some(StatusCode::BAD_REQUEST) =>
                {
                    warn!("Gamma slug filter rejected");
                    continue;
                }
                Err(err) if !out.is_empty() => {
                    warn!(reason=%err,"partial Gamma scan");
                    break;
                }
                Err(err) => return Err(err),
            };
            ensure!(items.len() <= 100, "Gamma page too large");
            let candidates = items.iter().filter(|g| {
                g["active"] == true
                    && g["closed"] == false
                    && g["archived"] != true
                    && g["negRisk"] == false
                    && g["negRiskOther"] != true
                    && g["enableOrderBook"] == true
                    && g["acceptingOrders"] == true
                    && g["negRiskMarketID"].as_str().unwrap_or("").is_empty()
                    && g["conditionId"]
                        .as_str()
                        .is_some_and(|id| seen.insert(id.to_ascii_lowercase()))
            });
            let mut results = stream::iter(candidates)
                .map(|g| self.market(g, protocol))
                .buffered(4);
            while let Some(r) = results.next().await {
                match r {
                    Ok(Some(m)) => out.push(m),
                    Err(e) => {
                        warn!(reason=%e,"market skipped");
                        if self
                            .gate
                            .lock()
                            .await
                            .saturating_duration_since(Instant::now())
                            > Duration::from_secs(1)
                        {
                            if out.is_empty() {
                                return Err(e);
                            }
                            return Ok(out);
                        }
                    }
                    _ => (),
                }
                if out.len() >= limit || Instant::now() >= until {
                    break 'pages;
                }
            }
            if page > 0 && items.len() < 100 {
                break;
            }
        }
        out.retain(|m| m.end > now() + 30000);
        ensure!(!out.is_empty(), "no verified binary metadata");
        Ok(out)
    }

    pub async fn winner(&self, m: &Market) -> Result<Option<usize>> {
        m.validate()?;
        if now() < m.end {
            return Ok(None);
        }
        let url = self.clob.host().join(&format!("markets/{}", m.id))?;
        let market: V = self.fetch(url.as_str()).await?.json().await?;
        ensure!(
            market["condition_id"] == m.id && market["neg_risk"] == false,
            "nonmatching settlement"
        );
        if market["closed"] != true || market["accepting_orders"] != false {
            return Ok(None);
        }
        let tokens = market["tokens"]
            .as_array()
            .context("missing resolution tokens")?;
        ensure!(tokens.len() == 2, "nonbinary resolution");
        let outcomes = if m.up_down {
            ["Up", "Down"]
        } else {
            ["Yes", "No"]
        };
        let mut winner = None;
        for (i, id) in m.tokens.iter().enumerate() {
            let t = tokens
                .iter()
                .find(|t| t["token_id"] == *id)
                .context("unknown settlement token")?;
            ensure!(
                field(t, "outcome")?.eq_ignore_ascii_case(outcomes[i]),
                "outcome mismatch"
            );
            let price: D = serde_json::from_value(t["price"].clone())?;
            match t["winner"].as_bool() {
                Some(true) if price == D::ONE => {
                    ensure!(winner.replace(i).is_none(), "multiple winners")
                }
                Some(false) if price == D::ZERO => (),
                _ => return Ok(None),
            }
        }
        Ok(winner)
    }
    async fn market(&self, g: &V, filter: &str) -> Result<Option<Market>> {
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
        if filter != "first" && filter != protocol {
            return Ok(None);
        }
        let url = self.clob.host().join(&format!("clob-markets/{id}"))?;
        let mut raw: V = self.fetch(url.as_str()).await?.json().await?;
        ensure!(raw["c"] == id && raw["nr"] != true, "market mismatch");
        if !raw["fd"].is_null() {
            ensure!(
                raw["fd"].get("r").is_some_and(|r| !r.is_null()),
                "missing fee rate"
            );
        }
        let (delay, delay_source) = delay_fields(&raw, g);
        let itode = raw["itode"].as_bool();
        let unavailable = raw["ao"] == false;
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
        let m = Market {
            id,
            tokens,
            slug: field(g, "slug")?.into(),
            rules: field(g, "description")?.into(),
            tick: info.min_tick_size.as_decimal(),
            min: info.min_order_size,
            rate,
            exponent,
            delay,
            delay_source,
            itode,
            metadata_conflict: unavailable
                || metadata_conflict(
                    g,
                    info.min_tick_size.as_decimal(),
                    info.min_order_size,
                    rate,
                    exponent,
                ),
            end,
            up_down,
            protocol: protocol.into(),
        };
        m.validate()?;
        Ok(Some(m))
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
                    assert!(
                        req.contains("slug=btc-updown-5m-")
                            && req.contains("slug=btc-updown-15m-")
                            && !req.contains("eth-updown")
                    );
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
            gate: Mutex::new(Instant::now()),
            clob: Client::new(&base, Default::default())?,
            http: reqwest::Client::builder().no_proxy().build()?,
        };
        let list = s
            .discover_from(1, &base, &["btc".into()], 0, "first")
            .await?;
        server.await?;
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].delay, Some(3000));
        assert_eq!(list[0].rate, D::new(7, 2));
        Ok(())
    }

    #[tokio::test]
    async fn resolution_requires_matching_tokens_and_exact_payout() -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let mut s = Scanner::new()?;
        s.clob = Client::new(&base, Default::default())?;
        s.http = reqwest::Client::builder().no_proxy().build()?;
        let data: V = serde_json::from_str(
            include_str!("../fixtures/demo.jsonl")
                .lines()
                .next()
                .unwrap(),
        )?;
        let mut market: Market = serde_json::from_value(data["data"][0].clone())?;
        market.end = now() - 1000;
        let mut response = json!({"condition_id":market.id,"closed":true,"accepting_orders":false,"neg_risk":false,"tokens":[{"token_id":market.tokens[1],"outcome":"Down","price":0,"winner":false},{"token_id":market.tokens[0],"outcome":"Up","price":1,"winner":true}]});
        let server = tokio::spawn(async move {
            for i in 0..5 {
                let (mut client, _) = listener.accept().await.unwrap();
                let mut b = [0; 4096];
                let n = client.read(&mut b).await.unwrap();
                assert!(b[..n].starts_with(b"GET /markets/0x"));
                if i == 1 {
                    response["tokens"][1]["winner"] = json!(false);
                }
                if i == 2 {
                    response["tokens"][1]["winner"] = json!(true);
                    response["tokens"][1]["price"] = json!(0.995);
                }
                if i == 3 {
                    response["tokens"][1]["price"] = json!(1);
                    response["tokens"][0]["token_id"] = json!("1");
                }
                let body = response.to_string();
                let status = if i == 4 {
                    "429 Too Many Requests\r\nRetry-After: 15"
                } else {
                    "200 OK"
                };
                let res = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                client.write_all(res.as_bytes()).await.unwrap();
            }
        });
        assert_eq!(s.winner(&market).await?, Some(0));
        assert_eq!(s.winner(&market).await?, None);
        assert_eq!(s.winner(&market).await?, None);
        assert!(
            s.winner(&market)
                .await
                .unwrap_err()
                .to_string()
                .contains("unknown settlement token")
        );
        assert!(
            s.winner(&market)
                .await
                .unwrap_err()
                .to_string()
                .contains("429")
        );
        assert!(
            s.winner(&market)
                .await
                .unwrap_err()
                .to_string()
                .contains("cooling down")
        );
        server.await?;
        Ok(())
    }
}
#[cfg(test)]
mod metadata_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn public_metadata_has_flag_but_no_duration() {
        let data: V =
            serde_json::from_str(include_str!("../fixtures/public-49986475246.json")).unwrap();
        for sample in data["markets"].as_array().unwrap() {
            let raw = &sample["clob"];
            let g = &sample["gamma"];
            let info: ClobMarketInfoResponse = serde_json::from_value(raw.clone()).unwrap();
            assert_eq!(raw["itode"], true);
            assert_eq!(delay_fields(raw, g), (None, DelaySource::Unknown));
            assert_eq!(info.condition_id.to_string(), g["conditionId"]);
            let fees = info.fee_details.unwrap();
            assert!(fees.taker_only && fees.exponent == 1);
            assert_eq!(
                metadata_conflict(
                    g,
                    info.min_tick_size.as_decimal(),
                    info.min_order_size,
                    fees.rate,
                    fees.exponent
                ),
                g["slug"].as_str().unwrap().contains("-5m-")
            );
        }
    }
    #[test]
    fn exact_units_and_contradictions() {
        for (c, g, want) in [
            (
                json!({"sd":"0.15","itode":true}),
                json!({"takerDelayMs":150}),
                Some(150),
            ),
            (json!({"sd":null}), json!({"secondsDelay":0.1}), Some(100)),
            (json!({"itode":false}), json!({}), Some(0)),
            (json!({"sd":2}), json!({"takerDelayMs":150}), None),
            (json!({"itode":true}), json!({"secondsDelay":0}), None),
            (json!({"sd":0.0001}), json!({}), None),
            (json!({}), json!({"takerDelayMs":0.15}), None),
        ] {
            assert_eq!(delay_fields(&c, &g).0, want)
        }
    }
}
