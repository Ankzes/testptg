//! A bounded Spot trial. Exchange orders and balances are authoritative.
use crate::{api::Api, current, feed, model::*, Shutdown, Store};
use anyhow::{bail, ensure, Context, Result};
use rust_decimal::Decimal as D;
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveDay {
    date: chrono::NaiveDate,
    realized: D,
    halted: bool,
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum SavedDay {
    Current(LiveDay),
    Legacy(Day),
}

fn load_day(store: &Store, today: chrono::NaiveDate) -> Result<LiveDay> {
    match store.load::<SavedDay>("trial-day.json")? {
        Some(SavedDay::Current(day)) => {
            ensure!(day.date <= today, "UTC clock rollback");
            if day.date == today {
                return Ok(day);
            }
        }
        Some(SavedDay::Legacy(day)) => {
            ensure!(
                day.date.parse::<chrono::NaiveDate>()? < today,
                "legacy daily balance: wait until the next UTC day before trading"
            );
        }
        None => {}
    }
    Ok(LiveDay {
        date: today,
        realized: D::ZERO,
        halted: false,
    })
}

fn verified_fill(before: Wallet, after: Wallet, order: &Order, fees: Fees, budget: D) -> bool {
    if !order.terminal() || !settlement_matches(before, after, order, fees) {
        return false;
    }
    match order.side {
        Side::Buy => {
            before.base.is_zero()
                && after.base <= order.done
                && before.cash - after.cash <= budget
                && order.quote <= order.price * order.done
        }
        Side::Sell => {
            before.base - after.base >= order.done
                && (order.market || order.quote >= order.price * order.done)
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Submission {
    Withheld,
    Terminal,
}

async fn stopping(shutdown: &mut Shutdown, drain: &mut bool) -> bool {
    if !*drain {
        tokio::select! { biased;
            _ = shutdown.wait() => {
                *drain = true;
                tracing::info!("stop requested, reconciling orders and inventory");
            },
            _ = std::future::ready(()) => {}
        }
    }
    *drain
}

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
        let (w, held) = self.api.portfolio(&self.rules.base).await?;
        ensure!(
            !held.contains("MX"),
            "check MX commission settings and reconcile balances"
        );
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

    fn entry_matches(&self, order: &Order, generation: u64, wallet: Wallet) -> bool {
        self.book().is_ok_and(|fresh| {
            fresh.generation == generation
                && live_entry(self.config, self.rules, self.fees, &fresh, wallet)
                    == Some((order.price, order.qty))
        })
    }

    fn ready(&self, order: &Order, generation: u64, wallet: Wallet) -> bool {
        if order.side == Side::Buy {
            return self.entry_matches(order, generation, wallet);
        }
        self.book().is_ok_and(|b| {
            b.generation == generation
                && if order.market {
                    b.bid_qty >= order.qty && self.rules.tradable(order.qty, b.bid, true)
                } else {
                    !self
                        .position_stop
                        .is_some_and(|stop| b.bid * (D::ONE - self.fees.taker) <= stop)
                }
        })
    }

    fn cancel_reason(&self, order: &Order, generation: u64) -> Option<&'static str> {
        if order.side == Side::Buy && order.done > D::ZERO {
            return Some("partial_buy");
        }
        let Ok(mut b) = self.book() else {
            return Some("stale_book");
        };
        if b.generation != generation {
            return Some("book_reset");
        }
        if order.side == Side::Sell {
            return self
                .position_stop
                .is_some_and(|stop| b.bid * (D::ONE - self.fees.taker) <= stop)
                .then_some("position_stop");
        }
        if b.ask <= order.price {
            return Some("ask_crossed");
        }
        if b.bid == order.price {
            b.bid_qty -= order.qty - order.done;
            if b.bid_qty <= D::ZERO {
                let Some((price, qty)) = b.next_bid else {
                    return Some("no_external_bid");
                };
                b.bid = price;
                b.bid_qty = qty;
            }
        }
        if order.price > live_buy_ceiling(self.config, self.fees, &b) {
            return Some("buy_above_limit");
        }
        quote_edge(self.config, self.rules, self.fees, &b)
            .is_none()
            .then_some("market_filters")
    }

    async fn execute(
        &self,
        order: &mut Order,
        generation: u64,
        shutdown: &mut Shutdown,
        drain: &mut bool,
        expected: Wallet,
    ) -> Result<Submission> {
        ensure!(
            self.api.open("").await?.is_empty(),
            "unexpected open orders"
        );
        let wallet = self.wallet().await?;
        ensure!(
            wallet.cash == expected.cash && wallet.base == expected.base,
            "unexpected account change before order"
        );
        if order.side == Side::Buy {
            ensure!(
                wallet.base.is_zero()
                    && !order.market
                    && order.qty * order.price * (D::ONE + self.fees.maker)
                        <= self.config.capital.min(wallet.free_cash),
                "check existing spot holdings and BUY budget before retrying"
            );
        } else {
            ensure!(
                order.qty > D::ZERO && order.qty <= expected.free_base,
                "sell exceeds verified inventory"
            );
        }
        let symbol = &self.config.symbol;
        if (!order.market && stopping(shutdown, drain).await)
            || !self.ready(order, generation, wallet)
        {
            tracing::info!(%symbol,side=?order.side,"order withheld before submission");
            return Ok(Submission::Withheld);
        }
        let prior = if order.side == Side::Sell {
            Some(
                self.store
                    .load::<serde_json::Value>("unclean.json")?
                    .context("missing inventory marker")?,
            )
        } else {
            None
        };
        self.store.mark(symbol, Some(order))?;
        if (!order.market && stopping(shutdown, drain).await)
            || !self.ready(order, generation, wallet)
        {
            if let Some(marker) = prior {
                self.store.save("unclean.json", &marker)?;
            } else {
                self.store.clear("unclean.json")?;
            }
            tracing::info!(%symbol,side=?order.side,"order withheld after marker sync");
            return Ok(Submission::Withheld);
        }
        order.sent = Instant::now();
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
        let mut reason = if accepting {
            "timeout"
        } else {
            "uncertain_submit"
        };
        while accepting && order.sent.elapsed() < ttl {
            if !*drain {
                tokio::select! { biased;
                    _ = shutdown.wait() => {
                        *drain = true;
                        tracing::info!("stopping, reconciling active order");
                        if !order.market { reason = "shutdown"; break; }
                    },
                    _ = tokio::time::sleep(Duration::from_millis(650)) => {}
                }
            } else {
                tokio::time::sleep(Duration::from_millis(650)).await;
            }
            let previous_done = order.done;
            if let Err(error) = self.api.query(symbol, order).await {
                reason = "query_failed";
                tracing::warn!(%error,id=%order.id,"query failed, reconciling");
                break;
            }
            if order.terminal() || previous_done != order.done {
                if let Err(error) = self.store.mark(symbol, Some(order)) {
                    if !order.terminal() {
                        self.api.reconcile_cancel(symbol, order).await?;
                    }
                    return Err(error.context("cannot persist exchange update"));
                }
            }
            if order.terminal() {
                break;
            }
            if order.market {
                continue;
            }
            if let Some(cause) = self.cancel_reason(order, generation) {
                reason = cause;
                break;
            }
        }
        if !order.terminal() {
            tracing::info!(%symbol, id=%order.id, %reason, elapsed_ms=%order.sent.elapsed().as_millis(), "reconciling open order");
            self.api.reconcile_cancel(symbol, order).await?;
            self.store.mark(symbol, Some(order))?;
        }
        tracing::info!(id=%order.id,side=?order.side,status=%order.status,filled=%order.done,quote=%order.quote,"exchange terminal");
        Ok(Submission::Terminal)
    }

    async fn settlement(&self, before: Wallet, order: &Order) -> Result<Wallet> {
        for _ in 0..5 {
            if let Ok(after) = self.wallet().await {
                if verified_fill(before, after, order, self.fees, self.config.capital)
                    && self.api.open("").await?.is_empty()
                {
                    return Ok(after);
                }
            }
            tokio::time::sleep(Duration::from_millis(650)).await;
        }
        bail!("exchange settlement unresolved for {}", order.id)
    }

    async fn liquid_bid(&self, qty: D) -> Result<Book> {
        let mut rx = self.books.clone();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(b) = current(&rx, self.config) {
                    if b.bid_qty >= qty && self.rules.tradable(qty, b.bid, true) {
                        return Ok(b);
                    }
                }
                rx.changed()
                    .await
                    .context("exit channel closed with inventory")?;
            }
        })
        .await
        .context("insufficient executable bid for 5 seconds; inventory remains")?
    }

    async fn close_inventory(
        &self,
        mut inventory: Wallet,
        shutdown: &mut Shutdown,
        drain: &mut bool,
    ) -> Result<Wallet> {
        for _ in 0..3 {
            let qty = floor(inventory.free_base, self.rules.step);
            if qty <= D::ZERO {
                break;
            }
            let b = self.liquid_bid(qty).await?;
            let mut exit = self.order(Side::Sell, b.bid, qty, true);
            if self
                .execute(&mut exit, b.generation, shutdown, drain, inventory)
                .await?
                == Submission::Withheld
            {
                continue;
            }
            inventory = self.settlement(inventory, &exit).await?;
            if inventory.base.is_zero() || exit.done.is_zero() {
                break;
            }
        }
        ensure!(
            inventory.base.is_zero(),
            "remaining live inventory {} {}; reconcile manually",
            inventory.base,
            self.rules.base
        );
        Ok(inventory)
    }
}

struct Plan<'a> {
    symbol: Option<&'a str>,
    cycles: u64,
    attempts: u64,
}

impl<'a> Plan<'a> {
    fn parse(mut args: &'a [String], check: bool) -> Result<Self> {
        let symbol =
            if let Some((first, rest)) = args.split_first().filter(|(s, _)| !s.starts_with('-')) {
                args = rest;
                Some(first.as_str())
            } else {
                None
            };
        ensure!(
            !check || args.is_empty(),
            "live-check accepts only a budget and optional symbol"
        );
        if matches!(args, [flag] if flag == "--continuous") {
            return Ok(Self {
                symbol,
                cycles: u64::MAX,
                attempts: u64::MAX,
            });
        }
        let mut cycles = None;
        let mut attempts = None;
        while let [flag, value, rest @ ..] = args {
            let slot = match flag.as_str() {
                "--cycles" => &mut cycles,
                "--attempts" => &mut attempts,
                _ => bail!("use --cycles N --attempts M"),
            };
            ensure!(slot.is_none(), "duplicate {flag}");
            *slot = Some(
                value
                    .parse::<u64>()
                    .with_context(|| format!("use an integer for {flag}"))?,
            );
            args = rest;
        }
        ensure!(args.is_empty(), "use --cycles N --attempts M");
        let cycles = cycles.unwrap_or(1);
        let attempts = attempts.unwrap_or(cycles);
        ensure!(
            cycles > 0 && cycles <= attempts && attempts <= 100,
            "require 1 <= cycles <= attempts <= 100"
        );
        Ok(Self {
            symbol,
            cycles,
            attempts,
        })
    }
}

fn available_budget(limit: D, session: D, daily: D) -> D {
    (limit + session.min(daily).min(D::ZERO)).max(D::ZERO)
}

enum Outcome {
    Checked,
    Stop,
    NoEntry,
    Flat { filled: bool, stop: bool, pnl: D },
}

#[derive(Default)]
struct Progress {
    attempts: u64,
    cycles: u64,
}

impl Progress {
    fn record(&mut self, plan: &Plan<'_>, outcome: Outcome) -> bool {
        self.attempts = self.attempts.saturating_add(1);
        if matches!(outcome, Outcome::Flat { filled: true, .. }) {
            self.cycles += 1;
        }
        self.cycles < plan.cycles
            && self.attempts < plan.attempts
            && matches!(
                outcome,
                Outcome::NoEntry | Outcome::Flat { stop: false, .. }
            )
    }
}

pub async fn run(config: Config, check: bool, args: &[String]) -> Result<()> {
    let plan = Plan::parse(args, check)?;
    ensure!(
        check || cfg!(feature = "live-trading"),
        "build with MEXC_BUILD_LIVE=1 for real orders"
    );
    ensure!(
        check || std::env::var("MEXC_LIVE_ACK").as_deref() == Ok("I_ACCEPT_REAL_LOSS"),
        "live requires MEXC_LIVE_ACK=I_ACCEPT_REAL_LOSS"
    );
    let store = Store::open(true)?;
    let mut shutdown = Shutdown::listen()?;
    let mut api = Api::new(true)?;
    let mut progress = Progress::default();
    let mut current = config;
    let limit = current.capital;
    let mut session_pnl = D::ZERO;
    let mut previous = None;
    loop {
        ensure!(
            !store.path("unclean.json").try_exists()?,
            "inspect state/live/unclean.json before restarting"
        );
        {
            let day = load_day(&store, chrono::Utc::now().date_naive())?;
            current.capital = available_budget(limit, session_pnl, day.realized);
            current.order_usdt = current.capital;
            ensure!(current.capital > D::ZERO, "live budget exhausted");
        }
        if plan.attempts == u64::MAX {
            tracing::info!(attempt=progress.attempts+1,cycles=progress.cycles,max_usdt=%current.capital,%session_pnl,"continuous live");
        } else if !check {
            tracing::info!(
                attempt = progress.attempts + 1,
                max_attempts = plan.attempts,
                cycles = progress.cycles,
                target = plan.cycles,
                max_usdt = %current.capital,
                "live attempt"
            );
        }
        let outcome = attempt(
            &mut api,
            &mut current,
            check,
            plan.symbol,
            previous.as_deref(),
            &store,
            &mut shutdown,
        )
        .await?;
        if check {
            ensure!(!matches!(outcome, Outcome::Stop), "live-check interrupted");
            ensure!(
                !matches!(outcome, Outcome::NoEntry),
                "NO TRADE: no eligible MEXC Spot market for budget and current fees"
            );
            return Ok(());
        }
        if let Outcome::Flat { pnl, .. } = outcome {
            session_pnl += pnl;
            api.clear_settled_ids()?;
        }
        previous =
            matches!(outcome, Outcome::Flat { filled: false, .. }).then(|| current.symbol.clone());
        if !progress.record(&plan, outcome) {
            break;
        }
        tokio::select! { biased;
            _ = shutdown.wait() => break,
            _ = tokio::time::sleep(Duration::from_millis(current.cooldown_ms.max(5000))) => {}
        }
    }
    tracing::info!(
        cycles = progress.cycles,
        %session_pnl,
        attempts = progress.attempts,
        "live session finished"
    );
    Ok(())
}

async fn attempt(
    api: &mut Api,
    config: &mut Config,
    check: bool,
    symbol: Option<&str>,
    previous: Option<&str>,
    store: &Store,
    shutdown: &mut Shutdown,
) -> Result<Outcome> {
    api.sync().await?;
    ensure!(
        api.open("").await?.is_empty(),
        "check Spot Orders and wait for all open orders to close before starting"
    );
    let (account, held) = api.portfolio("").await?;
    ensure!(
        !held.contains("MX"),
        "MX fees cannot be verified in USDT, use a Spot account without MX"
    );
    ensure!(
        account.cash == account.free_cash && account.free_cash >= config.capital,
        "check locked USDT and choose a budget within the available USDT balance"
    );
    let mut day = load_day(store, chrono::Utc::now().date_naive())?;
    ensure!(
        !day.halted && !risk_halt(config, day.realized),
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
        ensure!(
            s != "MXUSDT" && !held.contains(s.strip_suffix("USDT").context("USDT pair required")?),
            "{s} excluded due to existing holdings or MX fees, choose another pair"
        );
        vec![s.to_owned()]
    } else {
        tracing::info!("scanning public MEXC Spot");
        let mut rows = tokio::select! { biased;
            _ = shutdown.wait() => return Ok(Outcome::Stop),
            result = api.candidates(config) => result?,
        };
        // Rank the viable shortlist by turnover, then depth, then net edge.
        rows.sort_by_key(|r| std::cmp::Reverse((r.4, r.3, r.0)));
        if let Some(previous) = previous {
            rows.sort_by_key(|row| row.1 == previous);
        }
        rows.into_iter()
            .map(|row| row.1)
            .filter(|s| {
                s.strip_suffix("USDT")
                    .is_some_and(|base| base != "MX" && !held.contains(base))
            })
            .take(6)
            .collect()
    };
    for s in symbols {
        config.symbol = s;
        let (r, f) = tokio::select! { biased;
            _ = shutdown.wait() => return Ok(Outcome::Stop),
            result = async { tokio::try_join!(api.rules(&config.symbol), api.fees(&config.symbol)) } => result?,
        };
        if day.realized - risk_reserve(config, f) <= -config.daily_stop {
            tracing::info!(symbol=%config.symbol, "insufficient daily risk allowance");
            continue;
        }
        let (rx, _) = feed::start(config.symbol.clone(), false, config.stale_ms);
        let mut trial = Trial {
            api,
            store,
            config,
            rules: &r,
            fees: f,
            books: &rx,
            position_stop: None,
        };
        let candidate = tokio::select! {biased;
            _=shutdown.wait()=>return Ok(Outcome::Stop),
            r=find_entry(&trial,account)=>r,
        };
        let Some((b, price, qty)) = candidate? else {
            tracing::info!(symbol=%config.symbol,"no qualifying fresh entry");
            continue;
        };
        let test_order = trial.order(Side::Buy, price, qty, false);
        let (before, ()) = tokio::try_join!(trial.wallet(), async {
            api.submit(&config.symbol, &test_order, true)
                .await
                .context("MEXC rejected order/test")
        })?;
        ensure!(
            before.base.is_zero() && before.cash == account.cash,
            "check Spot balances, account changed during scan"
        );

        tracing::info!(symbol=%config.symbol,bid=%b.bid,ask=%b.ask,%price,%qty,maker_fee=%f.maker,taker_fee=%f.taker,max_usdt=%config.capital,"order/test accepted");
        tokio::select! { biased;
            _=shutdown.wait()=>return Ok(Outcome::Stop),
            _=std::future::ready(())=>{}
        }
        // A test submission covers this exact price and quantity only.
        if !trial.entry_matches(&test_order, b.generation, before) {
            tracing::info!(symbol=%config.symbol,"tested entry changed, skipping");
            continue;
        }
        if check {
            return Ok(Outcome::Checked);
        }
        ensure!(
            day.date == chrono::Utc::now().date_naive(),
            "UTC rollover during scan"
        );
        let mut buy = test_order;
        let mut draining = false;
        if trial
            .execute(&mut buy, b.generation, shutdown, &mut draining, before)
            .await?
            == Submission::Withheld
        {
            if draining {
                return Ok(Outcome::Stop);
            }
            continue;
        }
        let bought = trial.settlement(before, &buy).await?;
        let mut inventory = bought;
        if bought.base > D::ZERO {
            let cost = (before.cash - bought.cash) / bought.base;
            let daily_floor =
                (before.cash - bought.cash - day.realized - config.daily_stop) / bought.base;
            let stop = (cost * (D::ONE - bps(config.position_stop_bps))).max(daily_floor);
            trial.position_stop = Some(stop);
            let mut exit_books = rx.clone();
            let book = if draining {
                None
            } else {
                tokio::select! {biased;
                    _=shutdown.wait()=>{draining=true; None},
                    result=crate::wait_book(&mut exit_books, config)=>Some(result?),
                }
            };
            if let Some(b) = book.filter(|b| b.bid * (D::ONE - f.taker) > stop) {
                let qty = floor(bought.free_base, r.step);
                let px = exit_price(config, &r, f, &b, cost);
                if r.tradable(qty, px, false) {
                    let mut sell = trial.order(Side::Sell, px, qty, false);
                    if trial
                        .execute(&mut sell, b.generation, shutdown, &mut draining, bought)
                        .await?
                        == Submission::Terminal
                    {
                        inventory = trial.settlement(bought, &sell).await?;
                    }
                }
            }
            if inventory.base > D::ZERO {
                inventory = trial
                    .close_inventory(inventory, shutdown, &mut draining)
                    .await?;
            }
        }
        let after = trial.wallet().await?;
        ensure!(
            after.base.is_zero() && after.cash == inventory.cash && api.open("").await?.is_empty(),
            "live trial is not flat"
        );
        let closed = chrono::Utc::now().date_naive();
        ensure!(closed >= day.date, "UTC clock rollback during live trade");
        if day.date != closed {
            day = load_day(store, closed)?;
        }
        day.realized += after.cash - before.cash;
        day.halted = risk_halt(config, day.realized);
        store.save("trial-day.json", &day)?;
        store.clear("unclean.json")?;
        tracing::info!(symbol=%config.symbol,buy_qty=%buy.done,daily_pnl=%day.realized,pnl=%(after.cash-before.cash),"live trial flat");
        let filled = buy.done > D::ZERO;
        let stop = draining || day.halted || buy.status == "REJECTED";
        return Ok(Outcome::Flat {
            filled,
            stop,
            pnl: after.cash - before.cash,
        });
    }
    tracing::info!("NO TRADE: no eligible MEXC Spot market for budget and current fees");
    Ok(Outcome::NoEntry)
}

async fn find_entry(trial: &Trial<'_>, account: Wallet) -> Result<Option<(Book, D, D)>> {
    let c = trial.config;
    let mut rx = trial.books.clone();
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let mut consecutive = 0;
        let mut generation = None;
        let mut last_ms = None;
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
                last_ms = None;
            }
            if last_ms.is_some_and(|last| last >= b.server_ms) {
                continue;
            }
            last_ms = Some(b.server_ms);
            if let Some((p, q)) = live_entry(c, trial.rules, trial.fees, &b, account) {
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_closed_fills_count_and_interrupts_stop_retries() {
        let args = ["--cycles", "1", "--attempts", "3"].map(String::from);
        let plan = Plan::parse(&args, false).unwrap();
        assert!(Plan::parse(&args, true).is_err());
        let continuous = ["--continuous".to_string()];
        let looping = Plan::parse(&continuous, false).unwrap();
        assert!(Plan::parse(&continuous, true).is_err());
        let mut p = Progress::default();
        for _ in 0..101 {
            assert!(p.record(&looping, Outcome::NoEntry));
        }
        assert!(!p.record(&looping, Outcome::Stop));
        let mut p = Progress::default();
        assert!(p.record(&plan, Outcome::NoEntry));
        assert!(p.record(
            &plan,
            Outcome::Flat {
                pnl: D::ZERO,
                filled: false,
                stop: false
            }
        ));
        assert!(!p.record(
            &plan,
            Outcome::Flat {
                pnl: D::ZERO,
                filled: true,
                stop: false
            }
        ));
        assert_eq!((p.cycles, p.attempts), (1, 3));
        let pair = ["--cycles".into(), "2".into()];
        let two = Plan::parse(&pair, false).unwrap();
        let mut multiple = Progress::default();
        for expected in [true, false] {
            assert_eq!(
                multiple.record(
                    &two,
                    Outcome::Flat {
                        pnl: D::ZERO,
                        filled: true,
                        stop: false
                    }
                ),
                expected
            );
        }
        assert!(!Progress::default().record(
            &plan,
            Outcome::Flat {
                pnl: D::ZERO,
                filled: true,
                stop: false
            }
        ));
        assert!(!Progress::default().record(
            &plan,
            Outcome::Flat {
                pnl: D::ZERO,
                filled: false,
                stop: true
            }
        ));
        assert!(!Progress::default().record(&Plan::parse(&[], false).unwrap(), Outcome::NoEntry));
        for n in ["0", "101", "-1"] {
            assert!(Plan::parse(&["--attempts".into(), n.into()], false).is_err());
        }
    }

    #[test]
    fn budget_does_not_refill_losses_or_compound_profit() {
        assert_eq!(available_budget(d("10"), d("-0.4"), D::ZERO), d("9.6"));
        assert_eq!(available_budget(d("10"), D::ZERO, d("-0.3")), d("9.7"));
        assert_eq!(available_budget(d("10"), D::ONE, D::ONE), d("10"));
    }

    #[test]
    fn daily_loss_survives_restart_until_utc_rollover() -> Result<()> {
        let path =
            std::env::temp_dir().join(format!("live-day-{}-{}", std::process::id(), now_ms()));
        let store = Store::open_dir(path.clone(), true)?;
        let today = chrono::Utc::now().date_naive();
        store.save(
            "trial-day.json",
            &Day {
                date: today.to_string(),
                initial: d("10"),
                halted: true,
                symbol: "USDT".into(),
            },
        )?;
        assert!(load_day(&store, today).is_err());
        let next = today.succ_opt().unwrap();
        let mut day = load_day(&store, next)?;
        day.realized = d("-2.5");
        day.halted = true;
        store.save("trial-day.json", &day)?;
        drop(store);
        let reopened = Store::open_dir(path.clone(), true)?;
        assert!(load_day(&reopened, today).is_err());
        let restored = load_day(&reopened, next)?;
        assert!(restored.halted);
        assert_eq!(restored.realized, day.realized);
        let reset = load_day(&reopened, next.succ_opt().unwrap())?;
        assert!(!reset.halted && reset.realized.is_zero());
        drop(reopened);
        std::fs::remove_dir_all(path)?;
        Ok(())
    }

    #[test]
    fn exclusive_lock_and_restart_marker() {
        let path =
            std::env::temp_dir().join(format!("live-lock-{}-{}", std::process::id(), now_ms()));
        let store = Store::open_dir(path.clone(), true).unwrap();
        store.mark("BTCUSDT", None).unwrap();
        assert!(Store::open_dir(path.clone(), true).is_err());
        drop(store);
        let reopened = Store::open_dir(path.clone(), true).unwrap();
        assert!(reopened.path("unclean.json").try_exists().unwrap());
        drop(reopened);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[cfg(all(test, feature = "live-trading"))]
mod execution_tests {
    use super::*;
    use crate::api::mock_tests::mock;
    const FLAT: &str = r#"{"canTrade":true,"balances":[{"asset":"USDT","free":"1000","locked":"0"},{"asset":"ETH","free":"2","locked":"0"}]}"#;
    const LONG: &str = r#"{"canTrade":true,"balances":[{"asset":"USDT","free":"990","locked":"0"},{"asset":"ETH","free":"2","locked":"0"},{"asset":"BTC","free":"0.1","locked":"0"}]}"#;
    const BUY: &str = r#"{"symbol":"BTCUSDT","orderId":"42","clientOrderId":"buy","side":"BUY","origQty":"0.1","price":"100","executedQty":"0.1","cumulativeQuoteQty":"10","status":"FILLED"}"#;
    const SELL: &str = r#"{"symbol":"BTCUSDT","orderId":"43","clientOrderId":"$client","side":"SELL","origQty":"0.1","type":"MARKET","executedQty":"0.1","cumulativeQuoteQty":"10","status":"FILLED"}"#;
    const OPEN: (&str, &str, &str) = ("GET /api/v3/openOrders?", "200 OK", "[]");
    const ACCOUNT: &str = "GET /api/v3/account?";
    const GET: &str = "GET /api/v3/order?";
    const POST: &str = "POST /api/v3/order?";
    #[tokio::test]
    async fn lost_buy_ack_and_market_exit_during_drain() -> Result<()> {
        let (api, server) = mock(vec![
            OPEN,
            (ACCOUNT, "200 OK", FLAT),
            ("POST /api/v3/order/test?", "200 OK", "{}"),
            OPEN,
            (ACCOUNT, "200 OK", FLAT),
            (POST, "DROP", ""),
            (GET, "400 Bad Request", r#"{"code":-2013}"#),
            (GET, "200 OK", BUY),
            (ACCOUNT, "200 OK", LONG),
            OPEN,
            OPEN,
            (ACCOUNT, "200 OK", LONG),
            (POST, "200 OK", SELL),
            (
                GET,
                "200 OK",
                r#"{"symbol":"BTCUSDT","orderId":"43","clientOrderId":"$client","side":"SELL","origQty":"0.1","type":"MARKET","executedQty":"0","cumulativeQuoteQty":"0","status":"NEW"}"#,
            ),
            (GET, "200 OK", SELL),
            (ACCOUNT, "200 OK", FLAT),
            OPEN,
        ]);
        let path =
            std::env::temp_dir().join(format!("live-cycle-{}-{}", std::process::id(), now_ms()));
        let store = Store::open_dir(path.clone(), true)?;
        let c = Config::load_live("config.json", "10")?;
        let r = Rules {
            base: "BTC".into(),
            tick: d("0.01"),
            step: d("0.001"),
            min_qty: d("0.001"),
            min_notional: D::ONE,
            market_min: D::ONE,
        };
        let b = Book {
            next_bid: None,
            bid: d("99.90"),
            ask: d("100.10"),
            bid_qty: D::ONE,
            ask_qty: D::ONE,
            at: Instant::now(),
            server_ms: now_ms(),
            generation: 1,
            quality: Quality::default(),
        };
        let (tx, rx) = watch::channel(Some(b.clone()));
        let t = Trial {
            api: &api,
            store: &store,
            config: &c,
            rules: &r,
            fees: Fees {
                maker: D::ZERO,
                taker: D::ZERO,
            },
            books: &rx,
            position_stop: None,
        };
        let mut stop = Shutdown::listen()?;
        let mut drain = false;
        let w = Wallet {
            cash: d("1000"),
            free_cash: d("1000"),
            base: D::ZERO,
            free_base: D::ZERO,
        };
        let mut buy = t.order(Side::Buy, d("100"), d("0.1"), false);
        buy.id = "buy".into();
        assert!(t.entry_matches(&buy, 1, w));
        assert!(!t.entry_matches(&buy, 2, w));
        assert_eq!(t.cancel_reason(&buy, 1), None);
        tx.send_replace(Some(Book {
            bid: buy.price,
            bid_qty: buy.qty,
            next_bid: Some((b.bid, b.bid_qty)),
            ..b.clone()
        }));
        assert_eq!(t.cancel_reason(&buy, 1), None);
        tx.send_replace(Some(Book {
            bid: buy.price,
            bid_qty: buy.qty,
            next_bid: Some((d("99.5"), b.bid_qty)),
            ..b.clone()
        }));
        assert_eq!(t.cancel_reason(&buy, 1), Some("buy_above_limit"));
        tx.send_replace(Some(Book {
            bid: d("99.99"),
            ..b.clone()
        }));
        assert!(!t.entry_matches(&buy, 1, w));
        assert_eq!(
            t.execute(&mut buy, 1, &mut stop, &mut drain, w).await?,
            Submission::Withheld
        );
        assert!(!store.path("unclean.json").try_exists()?);
        tx.send_replace(Some(b.clone()));
        api.submit(&c.symbol, &buy, true).await?;
        t.execute(&mut buy, 1, &mut stop, &mut drain, w).await?;
        let inventory = t.settlement(w, &buy).await?;
        assert_eq!(inventory.base, buy.done);
        assert_eq!(w.cash - inventory.cash, c.capital);
        let mut extra = inventory;
        extra.base += d("0.000001");
        extra.free_base = extra.base;
        assert!(!verified_fill(w, extra, &buy, t.fees, c.capital));
        let mut overspent = inventory;
        overspent.cash -= d("0.000001");
        overspent.free_cash = overspent.cash;
        assert!(!verified_fill(w, overspent, &buy, t.fees, c.capital));

        tx.send_replace(Some(Book {
            bid_qty: d("0.001"),
            ..b.clone()
        }));
        let replenish = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tx.send_replace(Some(b.clone()));
        };
        let (ready, ()) = tokio::join!(t.liquid_bid(inventory.base), replenish);
        assert!(ready?.bid_qty >= inventory.base);
        drain = true;
        let after = t.close_inventory(inventory, &mut stop, &mut drain).await?;
        assert!(after.base.is_zero());
        let mut partial = t.order(Side::Sell, b.bid, inventory.base, true);
        partial.done = d("0.05");
        partial.quote = d("5");
        partial.status = "CANCELED".into();
        let mut remainder = Wallet {
            cash: d("995"),
            free_cash: d("995"),
            base: d("0.05"),
            free_base: d("0.05"),
        };
        assert!(verified_fill(
            inventory, remainder, &partial, t.fees, c.capital
        ));
        partial.market = false;
        partial.price = d("110");
        assert!(!verified_fill(
            inventory, remainder, &partial, t.fees, c.capital
        ));
        partial.price = d("100");
        remainder.base += d("0.000001");
        remainder.free_base = remainder.base;
        assert!(!verified_fill(
            inventory, remainder, &partial, t.fees, c.capital
        ));
        assert_eq!(after.cash, w.cash);
        assert!(store.path("unclean.json").try_exists()?);
        server.join().unwrap();
        drop(store);
        std::fs::remove_dir_all(path)?;
        Ok(())
    }
}
