//! Market-wide REST prefilter, then parallel L2 validation of up to three symbols.
use crate::{api::Api, feed, model::*};
use anyhow::{Context, Result};
use futures_util::future::join_all;
use std::{collections::HashMap, time::Duration};
async fn validate(api: &Api, c: &Config, symbol: &str) -> Result<(usize, usize)> {
    let r = api.rules(symbol).await?;
    let mut c = c.clone();
    c.symbol = symbol.into();
    let f = Fees {
        maker: c.maker_fee_paper,
        taker: c.taker_fee_paper,
    };
    let w = Wallet {
        cash: c.capital,
        free_cash: c.capital,
        base: rust_decimal::Decimal::ZERO,
        free_base: rust_decimal::Decimal::ZERO,
    };
    let (mut rx, _trades) = feed::start(c.symbol.clone(), false, c.stale_ms);
    let result = tokio::time::timeout(Duration::from_secs(12), async {
        let mut total = 0;
        let mut passes = 0;
        let mut generation = None;
        let mut last_ms = 0;
        while total < 20 {
            rx.changed().await.context("L2 scanner feed closed")?;
            let b = rx.borrow_and_update().clone();
            if let Some(b) = b {
                if generation != Some(b.generation) {
                    total = 0;
                    passes = 0;
                    generation = Some(b.generation);
                    last_ms = 0;
                }
                if !b.valid(&c) || !b.quality.warmed || b.server_ms == last_ms {
                    continue;
                }
                last_ms = b.server_ms;
                total += 1;
                if entry(&c, &r, f, &b, w).is_some() {
                    passes += 1;
                }
            } else {
                total = 0;
                passes = 0;
                generation = None;
            }
        }
        Ok::<_, anyhow::Error>((passes, total))
    })
    .await
    .context("insufficient fresh L2 samples")?;
    result
}
pub async fn run(api: &Api, c: &Config) -> Result<()> {
    let mut streak: HashMap<String, u32> = HashMap::new();
    let mut delay = 30;
    loop {
        match api.candidates(c).await {
            Ok(rows) => {
                let mut next = HashMap::new();
                let mut stable = Vec::new();
                for (net, s, spread, depth, vol) in rows {
                    let count = streak.get(&s).copied().unwrap_or(0).saturating_add(1);
                    next.insert(s.clone(), count);
                    if count >= 3 {
                        stable.push((net, s, spread, depth, vol, count));
                    }
                }
                streak = next;
                stable.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.3.cmp(&a.3)));
                println!(
                    "{} stable REST candidates (3+ consecutive snapshots; estimated fees)",
                    stable.len()
                );
                let shortlist: Vec<_> = stable.into_iter().take(3).collect();
                let results = join_all(
                    shortlist
                        .iter()
                        .map(|(_, s, _, _, _, _)| validate(api, c, s)),
                )
                .await;
                for ((net, s, spread, depth, vol, count), result) in
                    shortlist.into_iter().zip(results)
                {
                    match result{Ok((pass,total))=>println!("{s:15} net={} bps spread={} bps depth={} vol={} streak={count} L2 entry samples={pass}/{total} candidate={}",net.round_dp(2),spread.round_dp(2),depth.round_dp(2),vol.round_dp(0),pass*100>=total*80),Err(_)=>println!("{s:15} L2 validation unavailable; rejected")}
                }
                delay = 30;
            }
            Err(e) => {
                streak.clear();
                tracing::warn!(error=%e,"scan failed; backoff");
                delay = (delay * 2).min(300);
            }
        }
        tokio::select! {_=tokio::time::sleep(Duration::from_secs(delay))=>{},r=tokio::signal::ctrl_c()=>{r?;return Ok(());}}
    }
}
