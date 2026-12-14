use crate::model::*;
use anyhow::{anyhow, bail, ensure, Context, Result};
use hmac::{Hmac, Mac};
use reqwest::{Client, Method};
use rust_decimal::Decimal as D;
use serde_json::Value;
use sha2::Sha256;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

fn quote_total(v: &Value) -> Result<D> {
    let current = v.get("cumulativeQuoteQty");
    let legacy = v.get("cummulativeQuoteQty");
    match (current, legacy) {
        (Some(a), Some(b)) => {
            let a = dec(a)?;
            ensure!(a == dec(b)?, "contradictory quote totals");
            Ok(a)
        }
        (Some(a), None) | (None, Some(a)) => dec(a),
        (None, None) => bail!("missing cumulative quote quantity"),
    }
}
fn signature(secret: &str, query: &str) -> Result<String> {
    let mut h = Hmac::<Sha256>::new_from_slice(secret.as_bytes())?;
    h.update(query.as_bytes());
    Ok(hex::encode(h.finalize().into_bytes()))
}
#[derive(Clone)]
pub struct Api {
    http: Client,
    key: Option<String>,
    secret: Option<String>,
    offset: i64,
    base_url: String,
    blocked_until: Arc<AtomicI64>,
    // One account-scoped API instance per bounded trial. None quarantines
    // conflicting identity evidence; never cancel such an order by client ID.
    order_ids: Arc<Mutex<HashMap<String, Option<String>>>>,
}
impl Api {
    pub fn new(auth: bool) -> Result<Self> {
        let (key, secret) = if auth {
            let (key, secret) = crate::credentials::load()?;
            (Some(key), Some(secret))
        } else {
            (None, None)
        };
        Ok(Self {
            http: Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(3))
                .pool_idle_timeout(Duration::from_secs(90))
                .tcp_nodelay(true)
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            key,
            secret,
            offset: 0,
            base_url: "https://api.mexc.com".into(),
            blocked_until: Arc::new(AtomicI64::new(0)),
            order_ids: Arc::default(),
        })
    }
    async fn request(
        &self,
        method: Method,
        path: &str,
        mut params: Vec<(&str, String)>,
        signed: bool,
    ) -> Result<Value> {
        ensure!(
            now_ms() >= self.blocked_until.load(Ordering::Relaxed),
            "MEXC REST rate-limit cooldown; do not retry yet"
        );
        if signed {
            params.push(("recvWindow", "5000".into()));
            params.push(("timestamp", (now_ms() + self.offset).to_string()));
        }
        let mut q = {
            let mut q = url::form_urlencoded::Serializer::new(String::new());
            for (k, v) in params {
                q.append_pair(k, &v);
            }
            q.finish()
        };
        if signed {
            let sig = signature(self.secret.as_ref().context("missing secret")?, &q)?;
            q.push_str("&signature=");
            q.push_str(&sig);
        }
        let mut req = self
            .http
            .request(method, format!("{}{path}?{q}", self.base_url));
        if signed {
            let mut key = reqwest::header::HeaderValue::from_str(
                self.key.as_deref().context("missing key")?,
            )?;
            key.set_sensitive(true);
            req = req.header("X-MEXC-APIKEY", key);
        }
        // Strip URL (which includes a signature) from any network error.
        let mut res = req
            .send()
            .await
            .map_err(|e| anyhow!("{path}: {}", e.without_url()))?;
        let status = res.status();
        if matches!(status.as_u16(), 418 | 429) {
            let seconds = res
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(if status.as_u16() == 418 { 60 } else { 15 })
                .clamp(10, 3600);
            self.blocked_until
                .fetch_max(now_ms() + seconds * 1000, Ordering::Relaxed);
            bail!("{path}: HTTP {status}; rate-limited for at least {seconds}s; reconcile outstanding orders manually if necessary");
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = res
            .chunk()
            .await
            .map_err(|e| anyhow!("{path}: {}", e.without_url()))?
        {
            ensure!(
                bytes.len() + chunk.len() <= 16 * 1024 * 1024,
                "{path}: oversized response"
            );
            bytes.extend_from_slice(&chunk);
        }
        let v: Value = serde_json::from_slice(&bytes)
            .with_context(|| format!("{path}: invalid JSON, HTTP {status}"))?;
        if !status.is_success() {
            bail!(
                "{path}: HTTP {status}, exchange code {}",
                v.get("code")
                    .and_then(Value::as_i64)
                    .map_or_else(|| "unknown".to_owned(), |code| code.to_string())
            );
        }
        if let Some(code) = v.get("code") {
            ensure!(
                code == &serde_json::json!(0)
                    || code == &serde_json::json!(200)
                    || code == "0"
                    || code == "200",
                "{path}: exchange code {:?}",
                code.as_i64()
            );
        }
        Ok(v)
    }
    pub async fn listen_create(&self) -> Result<String> {
        let v = self
            .request(Method::POST, "/api/v3/userDataStream", vec![], true)
            .await?;
        let k = v["listenKey"].as_str().context("missing listenKey")?;
        ensure!(
            !k.is_empty() && k.len() <= 256 && k.chars().all(|c| c.is_ascii_alphanumeric()),
            "invalid listenKey"
        );
        Ok(k.into())
    }
    pub async fn listen_renew(&self, key: &str) -> Result<()> {
        self.request(
            Method::PUT,
            "/api/v3/userDataStream",
            vec![("listenKey", key.into())],
            true,
        )
        .await?;
        Ok(())
    }
    pub async fn listen_close(&self, key: &str) -> Result<()> {
        self.request(
            Method::DELETE,
            "/api/v3/userDataStream",
            vec![("listenKey", key.into())],
            true,
        )
        .await?;
        Ok(())
    }
    pub async fn public(&self, path: &str, p: Vec<(&str, String)>) -> Result<Value> {
        self.request(Method::GET, path, p, false).await
    }
    pub async fn sync(&mut self) -> Result<()> {
        let t = now_ms();
        let v = self.public("/api/v3/time", vec![]).await?;
        let end = now_ms();
        let server = v["serverTime"].as_i64().context("serverTime")?;
        self.offset = server - (t + end) / 2;
        ensure!(
            self.offset.unsigned_abs() < 1000,
            "VPS clock offset {} ms; fix NTP",
            self.offset
        );
        tracing::info!(
            rtt_ms = end - t,
            offset_ms = self.offset,
            "REST clock check"
        );
        Ok(())
    }
    pub async fn rules(&self, s: &str) -> Result<Rules> {
        let v = self
            .public("/api/v3/exchangeInfo", vec![("symbol", s.into())])
            .await?;
        let x = v["symbols"]
            .as_array()
            .and_then(|a| a.iter().find(|x| x["symbol"] == s))
            .context("symbol not found")?;
        Self::rules_from_symbol(x)
    }

    fn rules_from_symbol(x: &Value) -> Result<Rules> {
        ensure!(
            x["quoteAsset"] == "USDT" && x["isSpotTradingAllowed"] == true,
            "symbol not API spot tradable"
        );
        ensure!(
            x["status"] == "1" || x["status"] == 1 || x["status"] == "ENABLED",
            "symbol not online"
        );
        ensure!(
            x["st"] == false || x["st"] == "false",
            "special-treatment or unknown ST status rejected"
        );
        if let Some(side) = x.get("tradeSideType") {
            ensure!(side == "1" || side == 1, "symbol side restricted");
        }
        let types = x["orderTypes"].as_array().context("orderTypes")?;
        ensure!(
            types.iter().any(|a| a == "LIMIT_MAKER") && types.iter().any(|a| a == "MARKET"),
            "LIMIT_MAKER/MARKET required"
        );
        let prec = |k: &str| -> Result<D> {
            let n = x[k].as_u64().context("precision missing")?;
            ensure!(n <= 18, "precision too high");
            Ok(D::new(1, n as u32))
        };
        let mut tick = prec("quotePrecision")?;
        let mut step = prec("baseAssetPrecision")?;
        let mut min_qty = dec(&x["baseSizePrecision"])?;
        let mut min_notional = dec(&x["quoteAmountPrecision"])?;
        if let Some(filters) = x["filters"].as_array() {
            for f in filters {
                match f["filterType"].as_str().unwrap_or("") {
                    "PRICE_FILTER" => {
                        let v = dec(&f["tickSize"])?;
                        if v > D::ZERO {
                            tick = v;
                        }
                    }
                    "LOT_SIZE" => {
                        let v = dec(&f["stepSize"])?;
                        if v > D::ZERO {
                            step = v;
                        }
                        min_qty = min_qty.max(dec(&f["minQty"])?);
                    }
                    "MIN_NOTIONAL" | "NOTIONAL" => {
                        min_notional = min_notional.max(dec(&f["minNotional"])?);
                    }
                    _ => {}
                }
            }
        }
        let market_min = if x.get("quoteAmountPrecisionMarket").is_some() {
            dec(&x["quoteAmountPrecisionMarket"])?
        } else {
            min_notional
        };
        ensure!(tick > D::ZERO, "invalid tick: {tick}");
        ensure!(step > D::ZERO, "invalid step: {step}");
        ensure!(min_qty >= D::ZERO, "invalid min_qty: {min_qty}");
        ensure!(
            min_notional > D::ZERO,
            "invalid min_notional: {min_notional}"
        );
        ensure!(market_min >= D::ZERO, "invalid market_min: {market_min}");
        let base = x["baseAsset"].as_str().context("baseAsset")?;
        ensure!(
            !base.is_empty()
                && base != "USDT"
                && x["symbol"].as_str().and_then(|s| s.strip_suffix("USDT")) == Some(base),
            "verify baseAsset and symbol in exchangeInfo"
        );
        min_qty = min_qty.max(step);
        Ok(Rules {
            base: base.into(),
            tick,
            step,
            min_qty,
            min_notional,
            market_min,
        })
    }

    fn fee_hint(x: &Value, name: &str) -> Result<Option<D>> {
        let Some(v) = x.get(name).filter(|v| !v.is_null()) else {
            return Ok(None);
        };
        let fee = dec(v)?;
        ensure!(
            fee >= D::ZERO && fee < d("0.05"),
            "invalid public fee {name}: {fee}"
        );
        Ok(Some(fee))
    }

    pub async fn public_fee_hints(&self, symbol: &str) -> Result<(Option<D>, Option<D>)> {
        let v = self
            .public("/api/v3/exchangeInfo", vec![("symbol", symbol.into())])
            .await?;
        let x = v["symbols"]
            .as_array()
            .and_then(|a| a.iter().find(|x| x["symbol"].as_str() == Some(symbol)))
            .context("symbol metadata missing")?;
        Ok((
            Self::fee_hint(x, "makerCommission")?,
            Self::fee_hint(x, "takerCommission")?,
        ))
    }
    pub async fn fees(&self, s: &str) -> Result<Fees> {
        let v = self
            .request(
                Method::GET,
                "/api/v3/tradeFee",
                vec![("symbol", s.into())],
                true,
            )
            .await?;
        let f = Fees {
            maker: dec(&v["data"]["makerCommission"])?,
            taker: dec(&v["data"]["takerCommission"])?,
        };
        ensure!(
            f.maker >= D::ZERO && f.taker >= D::ZERO && f.maker < d("0.05") && f.taker < d("0.05"),
            "unexpected fees"
        );
        Ok(f)
    }
    pub async fn wallet(&self, base: &str) -> Result<Wallet> {
        Ok(self.portfolio(base).await?.0)
    }
    pub async fn portfolio(&self, base: &str) -> Result<(Wallet, HashSet<String>)> {
        let v = self
            .request(Method::GET, "/api/v3/account", vec![], true)
            .await?;
        ensure!(v["canTrade"] == true, "account cannot trade");
        let mut w = Wallet {
            cash: D::ZERO,
            base: D::ZERO,
            free_cash: D::ZERO,
            free_base: D::ZERO,
        };
        let mut assets = HashSet::new();
        let mut held = HashSet::new();
        for b in v["balances"].as_array().context("balances")? {
            let asset = b["asset"].as_str().context("missing balance asset")?;
            ensure!(
                !asset.is_empty() && assets.insert(asset),
                "duplicate or empty balance asset"
            );
            let f = dec(&b["free"])?;
            let l = dec(&b["locked"])?;
            ensure!(f >= D::ZERO && l >= D::ZERO, "negative balance");
            if asset == "USDT" {
                w.cash = f.checked_add(l).context("USDT balance overflow")?;
                w.free_cash = f;
            } else if f > D::ZERO || l > D::ZERO {
                held.insert(asset.to_owned());
                if asset == base {
                    w.base = f.checked_add(l).context("base balance overflow")?;
                    w.free_base = f;
                }
            }
        }
        ensure!(
            assets.contains("USDT") || w.base > D::ZERO,
            "no USDT or position in account response"
        );
        Ok((w, held))
    }
    pub async fn open(&self, s: &str) -> Result<Vec<Value>> {
        let p = if s.is_empty() {
            vec![]
        } else {
            vec![("symbol", s.into())]
        };
        let v = self
            .request(Method::GET, "/api/v3/openOrders", p, true)
            .await?;
        Ok(v.as_array().context("open orders")?.clone())
    }
    pub fn clear_settled_ids(&self) -> Result<()> {
        self.order_ids
            .lock()
            .map_err(|_| anyhow!("order identity lock"))?
            .clear();
        Ok(())
    }
    fn bind_identity(&self, v: &Value, symbol: &str, o: &Order, ack: bool) -> Result<()> {
        let mut ids = self
            .order_ids
            .lock()
            .map_err(|_| anyhow!("order identity lock"))?;
        let verified = (|| -> Result<String> {
            let id = match &v["orderId"] {
                Value::String(id)
                    if !id.is_empty()
                        && id.len() <= 128
                        && id != "0"
                        && id
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')) =>
                {
                    id.clone()
                }
                n if n.as_u64().is_some_and(|id| id > 0) => n.to_string(),
                _ => bail!("invalid exchange order ID"),
            };
            if let Some(previous) = ids.get(&o.id) {
                ensure!(
                    previous.as_ref() == Some(&id),
                    "exchange order ID changed or quarantined"
                );
            }
            ensure!(v["symbol"] == symbol, "symbol mismatch");
            // MEXC's creation response can omit clientOrderId. A query must
            // positively confirm both IDs before any cancellation.
            if !ack || v.get("clientOrderId").is_some() {
                ensure!(
                    v["clientOrderId"] == o.id.as_str(),
                    "client order ID mismatch"
                );
            }
            ensure!(v["side"] == o.side.as_str(), "order side mismatch");
            ensure!(dec(&v["origQty"])? == o.qty, "original order size mismatch");
            if !o.market {
                ensure!(dec(&v["price"])? == o.price, "limit price mismatch");
            }
            if let Some(kind) = v.get("type") {
                ensure!(
                    if o.market {
                        kind == "MARKET"
                    } else {
                        kind == "LIMIT_MAKER" || kind == "LIMIT"
                    },
                    "order type mismatch"
                );
            }
            Ok(id)
        })();
        ids.insert(o.id.clone(), verified.as_ref().ok().cloned());
        verified.map(|_| ())
    }
    pub async fn submit(&self, s: &str, o: &Order, test: bool) -> Result<()> {
        ensure!(
            test || cfg!(feature = "live-trading"),
            "real submission disabled in default audit build"
        );
        let mut p = vec![
            ("symbol", s.into()),
            ("side", o.side.as_str().into()),
            (
                "type",
                if o.market { "MARKET" } else { "LIMIT_MAKER" }.into(),
            ),
            ("quantity", fmt(o.qty)),
            ("newClientOrderId", o.id.clone()),
        ];
        if !o.market {
            p.push(("price", fmt(o.price)));
        }
        let v = self
            .request(
                Method::POST,
                if test {
                    "/api/v3/order/test"
                } else {
                    "/api/v3/order"
                },
                p,
                true,
            )
            .await?;
        if test {
            ensure!(
                v.is_object() && v.get("orderId").is_none(),
                "unexpected order/test response"
            );
        } else {
            self.bind_identity(&v, s, o, true)?;
        }
        Ok(())
    }
    pub async fn query(&self, s: &str, o: &mut Order) -> Result<()> {
        let v = self
            .request(
                Method::GET,
                "/api/v3/order",
                vec![("symbol", s.into()), ("origClientOrderId", o.id.clone())],
                true,
            )
            .await?;
        self.bind_identity(&v, s, o, false)?;
        let status = v["status"].as_str().context("order status")?;
        ensure!(
            matches!(
                status,
                "NEW"
                    | "PARTIALLY_FILLED"
                    | "FILLED"
                    | "CANCELED"
                    | "PARTIALLY_CANCELED"
                    | "EXPIRED"
                    | "REJECTED"
            ),
            "unknown status {status}"
        );
        let done = dec(&v["executedQty"])?;
        let quote = quote_total(&v)?;
        ensure!(
            done >= o.done
                && done <= o.qty
                && quote >= o.quote
                && (done == D::ZERO) == (quote == D::ZERO),
            "order cumulative mismatch"
        );
        ensure!(
            (done == o.done) == (quote == o.quote),
            "inconsistent cumulative delta"
        );
        ensure!(status != "NEW" || done.is_zero(), "NEW has execution");
        ensure!(
            status != "PARTIALLY_FILLED" || (done > D::ZERO && done < o.qty),
            "invalid partial quantity"
        );
        ensure!(
            status != "FILLED" || done == o.qty,
            "FILLED quantity mismatch"
        );
        o.done = done;
        o.quote = quote;
        o.status = status.into();
        Ok(())
    }
    async fn cancel(&self, s: &str, id: &str) -> Result<()> {
        ensure!(
            cfg!(feature = "live-trading"),
            "real cancellation disabled in default audit build"
        );
        let exchange_id = self
            .order_ids
            .lock()
            .map_err(|_| anyhow!("order identity lock"))?
            .get(id)
            .cloned()
            .flatten()
            .context("missing verified exchange ID")?;
        self.request(
            Method::DELETE,
            "/api/v3/order",
            vec![("symbol", s.into()), ("orderId", exchange_id)],
            true,
        )
        .await?;
        Ok(())
    }
    pub async fn reconcile_cancel(&self, s: &str, o: &mut Order) -> Result<()> {
        // An unknown POST result is not proof of ownership. Resolve it
        // through a matching read before sending a single mutating request.
        // A matching order can become visible shortly after a lost POST response.
        for attempt in 0..3 {
            match self.query(s, o).await {
                Ok(()) => break,
                Err(error) => {
                    let quarantined = self
                        .order_ids
                        .lock()
                        .map_err(|_| anyhow!("order identity lock"))?
                        .get(&o.id)
                        .is_some_and(Option::is_none);
                    if quarantined || attempt == 2 {
                        return Err(error.context("order unverified; cancellation withheld"));
                    }
                    tokio::time::sleep(Duration::from_millis(350)).await;
                }
            }
        }
        if o.terminal() {
            return Ok(());
        }
        // Even a lost DELETE response may mean success. Only read thereafter.
        let _ = self.cancel(s, &o.id).await;
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(450)).await;
            if self.query(s, o).await.is_ok() && o.terminal() {
                return Ok(());
            }
        }
        bail!("unresolved order {}; inspect exchange manually", o.id)
    }
    pub async fn candidates(&self, c: &Config) -> Result<Vec<(D, String, D, D, D)>> {
        let allowed = self.public("/api/v3/defaultSymbols", vec![]).await?;
        let allowed: HashSet<&str> = allowed["data"]
            .as_array()
            .context("default symbols")?
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let vols = self.public("/api/v3/ticker/24hr", vec![]).await?;
        let vols: HashMap<&str, D> = vols
            .as_array()
            .context("24hr list")?
            .iter()
            .filter_map(|x| Some((x["symbol"].as_str()?, dec(&x["quoteVolume"]).ok()?)))
            .collect();
        let books = self.public("/api/v3/ticker/bookTicker", vec![]).await?;
        let mut rows = Vec::new();
        for x in books.as_array().context("book list")? {
            let Some(s) = x["symbol"].as_str() else {
                continue;
            };
            if !s.ends_with("USDT")
                || !allowed.contains(s)
                || ["2LUSDT", "2SUSDT", "3LUSDT", "3SUSDT", "5LUSDT", "5SUSDT"]
                    .iter()
                    .any(|a| s.ends_with(*a))
            {
                continue;
            }
            let v = vols.get(s).copied().unwrap_or_default();
            if v < d("100000") {
                continue;
            }
            let (Ok(bid), Ok(ask), Ok(bq), Ok(aq)) = (
                dec(&x["bidPrice"]),
                dec(&x["askPrice"]),
                dec(&x["bidQty"]),
                dec(&x["askQty"]),
            ) else {
                continue;
            };
            if bid <= D::ZERO || ask <= bid || bq <= D::ZERO || aq <= D::ZERO {
                continue;
            }
            let depth = (bid * bq).min(ask * aq);
            let spread = (ask - bid) / bid * D::from(10000);
            let net = (ask * (D::ONE - c.maker_fee_paper) / (bid * (D::ONE + c.maker_fee_paper))
                - D::ONE)
                * D::from(10000);
            if depth < c.order_usdt * c.min_depth_multiple
                || spread > c.max_spread_bps
                || net < c.min_net_bps
            {
                continue;
            }
            rows.push((net, s.to_string(), spread, depth, v));
        }
        rows.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut accepted = Vec::new();
        // Bounded metadata traffic: 5 batches of up to 20 candidates per scan.
        for chunk in rows[..rows.len().min(100)].chunks(20) {
            let symbols = chunk
                .iter()
                .map(|r| r.1.as_str())
                .collect::<Vec<_>>()
                .join(",");
            let meta = self
                .public("/api/v3/exchangeInfo", vec![("symbols", symbols)])
                .await?;
            let list = meta["symbols"]
                .as_array()
                .context("missing batched symbol rules")?;
            for row in chunk {
                let result = list
                    .iter()
                    .find(|x| x["symbol"].as_str() == Some(row.1.as_str()))
                    .context("symbol metadata missing")
                    .and_then(|x| {
                        let rules = Self::rules_from_symbol(x)?;
                        let maker = Self::fee_hint(x, "makerCommission")?
                            .unwrap_or(c.maker_fee_paper)
                            .max(c.maker_fee_paper);
                        let _ = Self::fee_hint(x, "takerCommission")?;
                        Ok((rules, maker))
                    });
                match result {
                    Ok((r, maker))
                        if r.min_notional <= c.order_usdt && r.market_min <= c.order_usdt =>
                    {
                        let net = ((D::ONE + row.2 / D::from(10000)) * (D::ONE - maker)
                            / (D::ONE + maker)
                            - D::ONE)
                            * D::from(10000);
                        if net >= c.min_net_bps {
                            let mut candidate = (*row).clone();
                            candidate.0 = net;
                            accepted.push(candidate);
                        }
                    }
                    Ok(_) => {
                        tracing::debug!(symbol=%row.1, "scanner rejected: order budget below minimum")
                    }
                    Err(e) => {
                        tracing::debug!(symbol=%row.1, error=%e, "scanner rejected: symbol rules")
                    }
                }
            }
        }
        accepted.sort_by_key(|a| std::cmp::Reverse(a.0));
        Ok(accepted)
    }
    pub async fn scan(&self, c: &Config) -> Result<()> {
        let rows = self.candidates(c).await?;
        println!(
            "symbol          spread_bps  approx_net_bps min_BBO_USDT  24h_USDT (snapshot only)"
        );
        for (net, s, spread, depth, v) in rows.iter().take(30) {
            println!(
                "{s:15} {:>10} {:>15} {:>12} {:>12}",
                spread.round_dp(2),
                net.round_dp(2),
                depth.round_dp(2),
                v.round_dp(0)
            );
        }
        println!(
            "{} candidates; paper validation required; fees are estimates",
            rows.len()
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn official_hmac_vector() {
        assert_eq!(signature("45d0b3c26f2644f19bfb98b07741b2f5","symbol=BTCUSDT&side=BUY&type=LIMIT&quantity=1&price=11&recvWindow=5000&timestamp=1644489390087").unwrap(),"fd3e4e8543c5188531eb7279d68ae7d26a573d0fc5ab0d18eb692451654d837a");
    }
    #[test]
    fn quote_current() {
        assert_eq!(
            quote_total(&serde_json::json!({"cumulativeQuoteQty":"10.25"})).unwrap(),
            d("10.25")
        );
    }
    #[test]
    fn quote_legacy() {
        assert_eq!(
            quote_total(&serde_json::json!({"cummulativeQuoteQty":"10.25"})).unwrap(),
            d("10.25")
        );
    }
    #[test]
    fn quote_conflict() {
        assert!(quote_total(
            &serde_json::json!({"cumulativeQuoteQty":"10","cummulativeQuoteQty":"11"})
        )
        .is_err());
    }
    #[test]
    fn quote_missing() {
        assert!(quote_total(&serde_json::json!({})).is_err());
    }
}

#[cfg(test)]
pub(crate) mod mock_tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        thread,
    };
    pub(crate) fn mock(
        responses: Vec<(&'static str, &'static str, &'static str)>,
    ) -> (Api, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            let mut last_id = String::new();
            for (expected, status, body) in responses {
                let (mut s, _) = listener.accept().unwrap();
                s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                let mut buf = Vec::new();
                while !buf.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    s.read_exact(&mut byte).unwrap();
                    buf.push(byte[0]);
                    assert!(buf.len() < 32768);
                }
                let req = String::from_utf8(buf).unwrap();
                assert!(req.starts_with(expected), "wrong HTTP request");
                assert!(req.contains("signature="));
                assert!(req.to_ascii_lowercase().contains("x-mexc-apikey: test-key"));
                if let Some((_, tail)) = req.split_once("newClientOrderId=") {
                    last_id = tail.split('&').next().unwrap().to_string();
                }
                let body = body.replace("$client", &last_id);
                if status == "DROP" {
                    continue;
                }
                write!(s,"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
            }
        });
        let mut api = Api::new(false).unwrap();
        api.base_url = format!("http://{address}");
        api.key = Some("test-key".into());
        api.secret = Some("test-secret".into());
        (api, handle)
    }
    fn order() -> Order {
        Order {
            id: "abc".into(),
            side: Side::Buy,
            price: d("100"),
            qty: d("0.1"),
            done: D::ZERO,
            quote: D::ZERO,
            status: "NEW".into(),
            sent: std::time::Instant::now(),
            sent_ms: now_ms(),
            market: false,
        }
    }
    const PARTIAL: &str = r#"{"orderId":"42","origQty":"0.1","price":"100","symbol":"BTCUSDT","side":"BUY","clientOrderId":"abc","status":"PARTIALLY_FILLED","executedQty":"0.04","cumulativeQuoteQty":"4"}"#;
    const FINAL: &str = r#"{"orderId":"42","origQty":"0.1","price":"100","symbol":"BTCUSDT","side":"BUY","clientOrderId":"abc","status":"PARTIALLY_CANCELED","executedQty":"0.05","cumulativeQuoteQty":"5"}"#;
    #[tokio::test]
    async fn portfolio_separates_usdt_and_held_assets() {
        let body = r#"{"canTrade":true,"balances":[
            {"asset":"USDT","free":"1000","locked":"0"},
            {"asset":"BTC","free":"0","locked":"2"},
            {"asset":"ETH","free":"0.00001","locked":"0"},
            {"asset":"SOL","free":"0","locked":"0"}]}"#;
        let (api, h) = mock(vec![("GET /api/v3/account?", "200 OK", body)]);
        let (wallet, held) = api.portfolio("BTC").await.unwrap();
        assert_eq!(wallet.free_cash, d("1000"));
        assert_eq!(wallet.base, d("2"));
        assert_eq!(wallet.free_base, D::ZERO);
        assert_eq!(held, HashSet::from(["BTC".to_owned(), "ETH".to_owned()]));
        h.join().unwrap();
    }
    #[tokio::test]
    async fn duplicate_or_missing_balances_fail_closed() {
        for body in [
            r#"{"canTrade":true,"balances":[]}"#,
            r#"{"canTrade":true,"balances":[{"asset":"USDT","free":"10","locked":"0"},{"asset":"USDT","free":"2","locked":"0"}]}"#,
        ] {
            let (api, h) = mock(vec![("GET /api/v3/account?", "200 OK", body)]);
            assert!(api.wallet("BTC").await.is_err());
            h.join().unwrap();
        }
    }
    #[tokio::test]
    async fn account_wide_open_orders_include_unrelated_symbols() {
        let (a, h) = mock(vec![(
            "GET /api/v3/openOrders?recvWindow=",
            "200 OK",
            r#"[{"symbol":"ETHUSDT"}]"#,
        )]);
        assert!(!a.open("").await.unwrap().is_empty());
        h.join().unwrap();
    }
    #[tokio::test]
    async fn changed_exchange_id_quarantines_cancellation() {
        let (a, h) = mock(vec![("GET /api/v3/order?", "200 OK", PARTIAL)]);
        let mut o = order();
        let ack = serde_json::json!({"orderId":43,"symbol":"BTCUSDT","origQty":"0.1","price":"100","side":"BUY"});
        a.bind_identity(&ack, "BTCUSDT", &o, true).unwrap();
        let error = a.reconcile_cancel("BTCUSDT", &mut o).await.unwrap_err();
        assert!(format!("{error:#}").contains("exchange order ID changed"));
        assert_eq!(o.done, D::ZERO);
        assert!(a.bind_identity(&ack, "BTCUSDT", &o, true).is_err());
        h.join().unwrap();
    }
    #[test]
    fn mismatched_ack_rejected() {
        for (field, invalid) in [
            ("orderId", ""),
            ("symbol", "ETHUSDT"),
            ("clientOrderId", "other"),
            ("origQty", "0.2"),
            ("side", "SELL"),
            ("price", "101"),
            ("type", "MARKET"),
        ] {
            let a = Api::new(false).unwrap();
            let mut ack: Value = serde_json::from_str(PARTIAL).unwrap();
            ack[field] = Value::String(invalid.into());
            assert!(
                a.bind_identity(&ack, "BTCUSDT", &order(), true).is_err(),
                "{field}"
            );
        }
    }
    #[tokio::test]
    async fn mock_partial_then_terminal() {
        let (a, h) = mock(vec![
            ("GET /api/v3/order?", "200 OK", PARTIAL),
            ("GET /api/v3/order?", "200 OK", FINAL),
        ]);
        let mut o = order();
        a.query("BTCUSDT", &mut o).await.unwrap();
        assert_eq!(o.done, d("0.04"));
        a.query("BTCUSDT", &mut o).await.unwrap();
        assert!(o.terminal());
        assert_eq!(o.done, d("0.05"));
        h.join().unwrap();
    }
    #[tokio::test]
    async fn mock_regression_rejected() {
        let (a, h) = mock(vec![("GET /api/v3/order?", "200 OK", PARTIAL)]);
        let mut o = order();
        o.done = d("0.05");
        o.quote = d("5");
        assert!(a.query("BTCUSDT", &mut o).await.is_err());
        h.join().unwrap();
    }
    #[tokio::test]
    async fn mock_rate_limit_and_server_error() {
        let (a, h) = mock(vec![(
            "GET /api/v3/order?",
            "429 Too Many Requests",
            r#"{"code":429}"#,
        )]);
        let mut o = order();
        assert!(a.query("BTCUSDT", &mut o).await.is_err());
        assert!(a.query("BTCUSDT", &mut o).await.is_err());
        assert!(a.blocked_until.load(Ordering::Relaxed) > now_ms());
        h.join().unwrap();
        let (b, h) = mock(vec![(
            "GET /api/v3/order?",
            "500 Internal Server Error",
            r#"{"code":500}"#,
        )]);
        assert!(b.query("BTCUSDT", &mut o).await.is_err());
        assert_eq!(o.done, D::ZERO);
        h.join().unwrap();
    }
    #[tokio::test]
    async fn mock_listen_lifecycle() {
        let response = r#"{"listenKey":"abc123"}"#;
        let (a, h) = mock(vec![
            ("POST /api/v3/userDataStream?", "200 OK", response),
            ("PUT /api/v3/userDataStream?", "200 OK", response),
            ("DELETE /api/v3/userDataStream?", "200 OK", response),
        ]);
        let key = a.listen_create().await.unwrap();
        a.listen_renew(&key).await.unwrap();
        a.listen_close(&key).await.unwrap();
        h.join().unwrap();
    }
    #[cfg(feature = "live-trading")]
    #[tokio::test]
    async fn mock_ambiguous_submit_then_cancel() {
        let (a, h) = mock(vec![
            ("POST /api/v3/order?", "DROP", ""),
            ("GET /api/v3/order?", "200 OK", PARTIAL),
            (
                "DELETE /api/v3/order?symbol=BTCUSDT&orderId=42&",
                "200 OK",
                r#"{}"#,
            ),
            ("GET /api/v3/order?", "200 OK", FINAL),
        ]);
        let mut o = order();
        assert!(a.submit("BTCUSDT", &o, false).await.is_err());
        a.reconcile_cancel("BTCUSDT", &mut o).await.unwrap();
        assert_eq!(o.done, d("0.05"));
        assert!(o.terminal());
        h.join().unwrap();
    }
}

#[cfg(test)]
mod v04_rules_tests {
    use super::*;

    fn meta() -> Value {
        serde_json::json!({"symbol":"TTMIONUSDT","status":"1","baseAsset":"TTMION",
            "baseAssetPrecision":3,"quoteAsset":"USDT","quotePrecision":2,
            "quoteAssetPrecision":2,"orderTypes":["LIMIT","MARKET","LIMIT_MAKER"],
            "isSpotTradingAllowed":true,"quoteAmountPrecision":"1","baseSizePrecision":"0",
            "quoteAmountPrecisionMarket":"1","tradeSideType":1,"st":false,
            "filters":[{"filterType":"PERCENT_PRICE_BY_SIDE","bidMultiplierUp":"0.2","askMultiplierDown":"0.2"}]})
    }

    #[test]
    fn zero_base_min_uses_step() {
        let r = Api::rules_from_symbol(&meta()).unwrap();
        assert_eq!(r.min_qty, D::new(1, 3));
        assert_eq!(r.step, D::new(1, 3));
        assert_eq!(r.min_notional, D::ONE);
    }
    #[test]
    fn negative_base_min_rejected() {
        let mut x = meta();
        x["baseSizePrecision"] = serde_json::json!("-1");
        assert!(Api::rules_from_symbol(&x).is_err());
    }
    #[test]
    fn st_and_unknown_st_rejected() {
        for v in [
            serde_json::json!(true),
            serde_json::json!("true"),
            Value::Null,
        ] {
            let mut x = meta();
            x["st"] = v;
            assert!(Api::rules_from_symbol(&x).is_err());
        }
        let mut x = meta();
        x["st"] = serde_json::json!("false");
        assert!(Api::rules_from_symbol(&x).is_ok());
    }
    #[test]
    fn invalid_order_type_and_side_rejected() {
        let mut x = meta();
        x["orderTypes"] = serde_json::json!(["LIMIT", "MARKET"]);
        assert!(Api::rules_from_symbol(&x).is_err());
        let mut x = meta();
        x["tradeSideType"] = serde_json::json!(2);
        assert!(Api::rules_from_symbol(&x).is_err());
    }
}
