//! A bounded Spot trial. Exchange orders and balances are authoritative.
use crate::{api::Api, current, feed, model::*, Shutdown, Store};
use anyhow::{bail, ensure, Context, Result};
use rust_decimal::Decimal as D;
use std::time::{Duration, Instant};
use tokio::sync::watch;

struct Trial<'a> {
    api: &'a Api,
    store: &'a Store,
    config: &'a Config,
    rules: &'a Rules,
    fees: Fees,
    books: &'a watch::Receiver<Option<Book>>,
    position_stop: Option<D>,
}

impl Trial<'_> {
    fn book(&self) -> Result<Book> {
        current(self.books, self.config)
    }

    async fn wallet(&self) -> Result<Wallet> {
        let w = self.api.wallet(&self.rules.base).await?;
        ensure!(
            w.cash == w.free_cash && w.base == w.free_base,
            "locked cash or inventory"
        );
        Ok(w)
    }

    fn order(&self, side: Side, price: D, qty: D, market: bool) -> Order {
        Order {
            id: format!(
                "ms{}{}",
                now_ms(),
                if side == Side::Buy {
                    "b"
                } else if market {
                    "m"
                } else {
                    "s"
                }
            ),
            side,
            price,
            qty,
            done: D::ZERO,
            quote: D::ZERO,
            status: "NEW".into(),
            sent: Instant::now(),
            sent_ms: now_ms(),
            market,
        }
    }

    async fn execute(
        &self,
        order: &mut Order,
        generation: u64,
        shutdown: &mut Shutdown,
        drain: &mut bool,
    ) -> Result<()> {
        ensure!(
            self.api.open("").await?.is_empty(),
            "unexpected open orders"
        );
        let b = self.book()?;
        ensure!(
            b.generation == generation,
            "market generation changed before submission"
        );
        if order.side == Side::Buy {
            let wallet = self.wallet().await?;
            ensure!(
                wallet.base.is_zero() && wallet.cash <= self.config.capital,
                "dedicated wallet changed"
            );
            let fresh = self.book()?;
            ensure!(
                fresh.generation == generation
                    && entry(self.config, self.rules, self.fees, &fresh, wallet)
                        == Some((order.price, order.qty)),
                "entry lost freshness"
            );
        } else if order.market {
            ensure!(
                b.bid_qty >= order.qty && self.rules.tradable(order.qty, b.bid, true),
                "insufficient current liquidity for MARKET"
            );
        }
        if order.side == Side::Buy {
            tokio::select! { biased;
                _=shutdown.wait()=>bail!("interrupted before BUY"),
                _=std::future::ready(())=>{}
            }
        }
        let symbol = &self.config.symbol;
        self.store.mark(symbol, Some(order))?;
        tracing::info!(%symbol,id=%order.id,side=?order.side,qty=%order.qty,price=%order.price,market=order.market,"live submit");
        let outcome = self.api.submit(symbol, order, false).await;
        if let Err(ref error) = outcome {
            tracing::error!(%error, id=%order.id, "submit uncertain, reconciling without retry");
        }
        let ttl = if order.market {
            Duration::from_secs(5)
        } else if order.side == Side::Buy {
            Duration::from_millis(self.config.buy_ttl_ms)
        } else {
            Duration::from_millis(self.config.max_hold_ms.min(20_000))
        };
        let accepting = outcome.is_ok();
        while accepting && order.sent.elapsed() < ttl {
            if !*drain {
                tokio::select! { biased;
                    _ = shutdown.wait() => {*drain=true;},
                    _ = tokio::time::sleep(Duration::from_millis(650)) => {}
                }
            } else {
                tokio::time::sleep(Duration::from_millis(650)).await;
            }
            if self.api.query(symbol, order).await.is_err() {
                break;
            }
            self.store.mark(symbol, Some(order))?;
            if order.terminal() {
                break;
            }
            if *drain
                || self.book().map_or(true, |b| {
                    b.generation != generation
                        || if order.side == Side::Buy {
                            b.ask <= order.price || b.bid < order.price
                        } else {
                            !order.market
                                && self
                                    .position_stop
                                    .is_some_and(|stop| b.bid * (D::ONE - self.fees.taker) <= stop)
                        }
                })
                || (order.side == Side::Buy && order.done > D::ZERO)
            {
                break;
            }
        }
        if !order.terminal() {
            self.api.reconcile_cancel(symbol, order).await?;
            self.store.mark(symbol, Some(order))?;
        }
        tracing::info!(id=%order.id,side=?order.side,status=%order.status,filled=%order.done,quote=%order.quote,"exchange terminal");
        Ok(())
    }

    async fn settlement(&self, before: Wallet, order: &Order) -> Result<Wallet> {
        for _ in 0..5 {
            if let Ok(after) = self.wallet().await {
                if settlement_matches(before, after, order, self.fees)
                    && self.api.open("").await?.is_empty()
                {
                    return Ok(after);
                }
            }
            tokio::time::sleep(Duration::from_millis(650)).await;
        }
        bail!("exchange settlement unresolved for {}", order.id)
    }

    async fn fresh_book(&self) -> Result<Book> {
        crate::wait_book(&mut self.books.clone(), self.config).await
    }
}

pub async fn run(mut config: Config, check: bool, symbol: Option<&str>) -> Result<()> {
    ensure!(
        check || cfg!(feature = "live-trading"),
        "build with MEXC_BUILD_LIVE=1 for real orders"
    );
    ensure!(
        check || std::env::var("MEXC_LIVE_ACK").as_deref() == Ok("I_ACCEPT_REAL_LOSS"),
        "live requires MEXC_LIVE_ACK=I_ACCEPT_REAL_LOSS"
    );
    let store = Store::open(true)?;
    ensure!(
        !store.path("unclean.json").exists(),
        "unresolved live trial in state/live/unclean.json"
    );
    let mut shutdown = Shutdown::listen()?;
    let mut api = Api::new(true)?;
    api.sync().await?;
    ensure!(
        api.open("").await?.is_empty(),
        "dedicated account must have zero open orders"
    );
    // Match the dedicated-account policy before making market-specific requests.
    let account = api.wallet("").await?;
    ensure!(
        account.cash > D::ZERO
            && account.cash == account.free_cash
            && account.cash <= config.capital,
        "dedicated account needs unlocked USDT, with total balance <= budget"
    );
    let date = chrono::Utc::now().date_naive().to_string();
    let mut day = store.load::<Day>("trial-day.json")?.unwrap_or(Day {
        date: date.clone(),
        initial: account.cash,
        halted: false,
        symbol: "USDT".into(),
    });
    ensure!(day.date <= date, "UTC clock rollback");
    if day.date != date {
        day.date = date;
        day.initial = account.cash;
        day.halted = false;
    }
    ensure!(
        !day.halted && !risk_halt(&config, account.cash - day.initial),
        "live daily limit reached"
    );
    let symbols = if let Some(s) = symbol {
        ensure!(
            s.len() > 4
                && s.len() <= 40
                && s.ends_with("USDT")
                && s.bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()),
            "invalid USDT symbol"
        );
        vec![s.to_owned()]
    } else {
        tracing::info!("scanning public MEXC Spot");
        api.candidates(&config)
            .await?
            .into_iter()
            .take(6)
            .map(|row| row.1)
            .collect()
    };
    for s in symbols {
        config.symbol = s;
        let r = api.rules(&config.symbol).await?;
        let f = api.fees(&config.symbol).await?;
        let (rx, _) = feed::start(config.symbol.clone(), false, config.stale_ms);
        let mut trial = Trial {
            api: &api,
            store: &store,
            config: &config,
            rules: &r,
            fees: f,
            books: &rx,
            position_stop: None,
        };
        let candidate = tokio::select! {biased;
            _=shutdown.wait()=>return Ok(()),
            r=find_entry(&trial,account)=>r,
        };
        let Some((_, price, qty)) = candidate? else {
            tracing::info!(symbol=%config.symbol,"no qualifying fresh entry");
            continue;
        };
        let test_order = trial.order(Side::Buy, price, qty, false);
        api.submit(&config.symbol, &test_order, true)
            .await
            .context("MEXC rejected order/test")?;
        tracing::info!(symbol=%config.symbol,%price,%qty,maker_fee=%f.maker,taker_fee=%f.taker,max_usdt=%config.capital,"order/test accepted");
        if check {
            return Ok(());
        }
        tokio::select! { biased;
            _=shutdown.wait()=>return Ok(()),
            _=std::future::ready(())=>{}
        }
        let before = trial.wallet().await?;
        ensure!(
            before.base.is_zero() && before.cash == account.cash,
            "account changed during preflight"
        );
        let candidate = tokio::select! {biased;
            _=shutdown.wait()=>return Ok(()),
            r=find_entry(&trial,before)=>r,
        };
        let Some((b, price, qty)) = candidate? else {
            continue;
        };
        ensure!(
            before.cash - day.initial - risk_reserve(&config, f) > -config.daily_stop,
            "insufficient daily risk allowance"
        );
        store.save("trial-day.json", &day)?;
        let mut buy = trial.order(Side::Buy, price, qty, false);
        let mut draining = false;
        trial
            .execute(&mut buy, b.generation, &mut shutdown, &mut draining)
            .await?;
        let bought = trial.settlement(before, &buy).await?;
        if bought.base > D::ZERO {
            let cost = (before.cash - bought.cash) / bought.base;
            let b = trial
                .fresh_book()
                .await
                .context("inventory open; wait for fresh exit book failed")?;
            let stop = cost * (D::ONE - bps(config.position_stop_bps));
            trial.position_stop = Some(stop);
            let position_stop = b.bid * (D::ONE - f.taker) <= stop;
            let mut inventory = bought;
            if !draining && !position_stop {
                let qty = floor(bought.free_base, r.step);
                let px = exit_price(&config, &r, f, &b, cost);
                if r.tradable(qty, px, false) {
                    let mut sell = trial.order(Side::Sell, px, qty, false);
                    trial
                        .execute(&mut sell, b.generation, &mut shutdown, &mut draining)
                        .await?;
                    inventory = trial.settlement(bought, &sell).await?;
                }
            }
            if inventory.base > D::ZERO {
                let b = trial
                    .fresh_book()
                    .await
                    .context("inventory open; no fresh MARKET book")?;
                let qty = floor(inventory.free_base, r.step);
                if qty > D::ZERO {
                    let mut exit = trial.order(Side::Sell, b.bid, qty, true);
                    trial
                        .execute(&mut exit, b.generation, &mut shutdown, &mut draining)
                        .await?;
                    inventory = trial.settlement(inventory, &exit).await?;
                }
            }
            ensure!(
                inventory.base.is_zero(),
                "remaining live inventory {} {}; reconcile manually",
                inventory.base,
                r.base
            );
        }
        let after = trial.wallet().await?;
        ensure!(
            after.base.is_zero() && api.open("").await?.is_empty(),
            "live trial is not flat"
        );
        day.halted = risk_halt(&config, after.cash - day.initial);
        store.save("trial-day.json", &day)?;
        store.clear("unclean.json")?;
        tracing::info!(symbol=%config.symbol,buy_qty=%buy.done,cash=%after.cash,pnl=%(after.cash-before.cash),"live trial flat");
        return Ok(());
    }
    bail!("NO TRADE: no eligible MEXC Spot market for budget and current fees")
}

async fn find_entry(trial: &Trial<'_>, account: Wallet) -> Result<Option<(Book, D, D)>> {
    let c = trial.config;
    let mut rx = trial.books.clone();
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let mut consecutive = 0;
        let mut generation = None;
        loop {
            rx.changed().await.context("live L2 stream closed")?;
            let b = rx.borrow_and_update().clone();
            let Some(b) = b else {
                consecutive = 0;
                continue;
            };
            if Some(b.generation) != generation {
                consecutive = 0;
                generation = Some(b.generation);
            }
            if let Some((p, q)) = entry(c, trial.rules, trial.fees, &b, account) {
                consecutive += 1;
                if consecutive >= 3 {
                    return Ok::<_, anyhow::Error>(Some((b, p, q)));
                }
            } else {
                consecutive = 0;
            }
        }
    })
    .await;
    result.unwrap_or(Ok(None))
}
