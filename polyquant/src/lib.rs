#![forbid(unsafe_code)]
use anyhow::{Result, ensure};
pub use rust_decimal::Decimal as D;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
pub mod endpoints;
pub mod execution;
pub mod merge;
pub mod metrics;
pub mod oracle;
pub mod orderbook;
pub mod paper;
pub mod recorder;
pub mod research;
pub mod risk;
pub mod rotation;
pub mod rules;
pub mod scanner;
pub mod stats;
pub mod strategy;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub protocol: String,
    pub measured_delay: bool,
    pub capital: D,
    pub daily_loss: D,
    pub drawdown: D,
    pub exposure: D,
    pub single_leg: D,
    pub min_profit: D,
    pub min_notional: D,
    pub merge_cost: D,
    pub overhead: D,
    pub slippage: D,
    pub liquidity: D,
    pub queue_factor: D,
    pub delay_ms: i64,
    pub merge_ms: i64,
    pub max_age_ms: i64,
    pub unhedged_ms: i64,
    pub quote_ms: i64,
    pub scan_pages: usize,
    pub assets: Vec<String>,
    pub rotate_mib: u64,
    pub max_markets: usize,
    pub refresh_secs: u64,
    pub kill_file: String,
}
impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=65536).contains(&self.rotate_mib)
                && self.scan_pages <= 30
                && (self.scan_pages > 0 || !self.assets.is_empty())
                && self.assets.len() <= 16
                && self.assets.iter().all(|s| (1..=16).contains(&s.len())
                    && s.bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()))
        );
        ensure!(matches!(
            self.protocol.as_str(),
            "ctf" | "position" | "first"
        ));
        ensure!(
            [
                self.capital,
                self.daily_loss,
                self.drawdown,
                self.exposure,
                self.single_leg,
                self.min_profit,
                self.min_notional,
                self.liquidity
            ]
            .iter()
            .all(|v| *v > D::ZERO && *v <= dec!(10000)),
            "invalid limits"
        );
        ensure!(
            self.daily_loss <= dec!(3)
                && self.single_leg <= self.daily_loss
                && self.liquidity <= D::ONE
                && (D::ONE..=dec!(100)).contains(&self.queue_factor)
        );
        ensure!(
            (D::ZERO..=dec!(0.05)).contains(&self.slippage)
                && [self.overhead, self.merge_cost]
                    .iter()
                    .all(|&x| x >= D::ZERO && x <= D::ONE)
        );
        ensure!(
            [
                self.delay_ms,
                self.merge_ms,
                self.max_age_ms,
                self.unhedged_ms,
                self.quote_ms
            ]
            .iter()
            .all(|&x| (1..=60000).contains(&x))
                && (1..=100).contains(&self.max_markets)
                && (30..=86400).contains(&self.refresh_secs)
                && !self.kill_file.is_empty()
        );
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Market {
    pub id: String,
    pub tokens: [String; 2],
    pub slug: String,
    pub rules: String,
    pub tick: D,
    pub min: D,
    pub rate: D,
    pub exponent: u32,
    pub delay: i64,
    pub end: i64,
    pub up_down: bool,
    pub protocol: String,
}
impl Market {
    pub fn validate(&self) -> Result<()> {
        use polymarket_client_sdk_v2::types::U256;
        ensure!((1..=4102444800000).contains(&self.end), "invalid expiry");
        let hex = self
            .id
            .strip_prefix("0x")
            .ok_or_else(|| anyhow::anyhow!("condition"))?;
        ensure!(
            [62, 64].contains(&hex.len())
                && hex.bytes().all(|c| c.is_ascii_hexdigit())
                && hex.bytes().any(|c| c != b'0')
        );
        ensure!(
            self.tokens[0] != self.tokens[1]
                && !self.rules.trim().is_empty()
                && !self.slug.is_empty()
        );
        for (i, t) in self.tokens.iter().enumerate() {
            let x = U256::from_str_radix(t, 10)?;
            ensure!(x != U256::ZERO && x.to_string() == *t);
            let b = x.to_be_bytes::<32>();
            if b[19..27] == [0; 8] {
                ensure!(
                    self.protocol == "position"
                        && [1, 4].contains(&b[0])
                        && format!("{x:064x}") == format!("{}{:02x}", &hex[..62], i)
                        && (&hex[62..] == "00" || hex.len() == 62),
                    "unsupported position"
                );
            } else {
                ensure!(self.protocol == "ctf" && hex.len() == 64, "unknown CTF");
            }
        }
        ensure!(
            [
                dec!(0.1),
                dec!(0.01),
                dec!(0.005),
                dec!(0.0025),
                dec!(0.001),
                dec!(0.0001)
            ]
            .contains(&self.tick)
                && self.min > D::ZERO
                && self.min <= dec!(10000)
        );
        ensure!(
            (0..=60000).contains(&self.delay)
                && (D::ZERO..=D::ONE).contains(&self.rate)
                && self.exponent <= 4
                && (self.rate.is_zero() || self.exponent > 0)
        );
        Ok(())
    }
}
pub fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
