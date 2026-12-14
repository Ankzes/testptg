mod api;
mod credentials;
mod feed;
mod l2;
mod live;
mod model;
mod private;
mod queue;
mod replay;
mod scanner;
use anyhow::{bail, ensure, Context, Result};
use api::Api;
use chrono::Utc;
use fs2::FileExt;
use model::*;
use rust_decimal::Decimal as D;
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio::sync::{broadcast, watch};

struct Store {
    dir: PathBuf,
    _lock: File,
    live: bool,
}
impl Store {
    fn open(live: bool) -> Result<Self> {
        let dir = if live {
            let exe = std::env::current_exe()?;
            let profile = exe.parent().context("missing binary directory")?;
            let target = profile.parent().context("missing target directory")?;
            ensure!(
                target.ends_with("target"),
                "run the installed target/release binary"
            );
            let root = target.parent().context("missing project root")?;
            ensure!(
                std::env::current_dir()? == root,
                "run live from {} to use its existing state/live",
                root.display()
            );
            root.join("state/live")
        } else {
            PathBuf::from("state/paper")
        };
        Self::open_dir(dir, live)
    }
    fn open_dir(dir: PathBuf, live: bool) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join("lock"))?;
        lock.try_lock_exclusive()
            .context("another instance is running")?;
        Ok(Self {
            dir,
            _lock: lock,
            live,
        })
    }
    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
    fn save<T: serde::Serialize>(&self, name: &str, value: &T) -> Result<()> {
        let dst = self.path(name);
        let temp = self.path(&format!("{name}.tmp"));
        let mut f = File::create(&temp)?;
        f.write_all(&serde_json::to_vec_pretty(value)?)?;
        f.sync_all()?;
        fs::rename(temp, dst)?;
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
    fn load<T: serde::de::DeserializeOwned>(&self, name: &str) -> Result<Option<T>> {
        let p = self.path(name);
        if !p.try_exists()? {
            return Ok(None);
        }
        Ok(Some(serde_json::from_slice(&fs::read(p)?)?))
    }
    fn clear(&self, name: &str) -> Result<()> {
        let p = self.path(name);
        if p.try_exists()? {
            fs::remove_file(p)?;
            File::open(&self.dir)?.sync_all()?;
        }
        Ok(())
    }
    fn mark(&self, s: &str, order: Option<&Order>) -> Result<()> {
        self.save(
            "unclean.json",
            &serde_json::json!({
                "symbol":s, "live":self.live,
                "client_order_id":order.map(|o|o.id.as_str()),
                "side":order.map(|o|o.side.as_str()),
                "qty":order.map(|o|fmt(o.qty)),
                "price":order.map(|o|fmt(o.price)),
                "done":order.map(|o|fmt(o.done)),
                "quote":order.map(|o|fmt(o.quote)),
                "status":order.map(|o|o.status.as_str()),
                "time_ms":now_ms()
            }),
        )
    }
    fn day(&self, c: &Config, equity: D) -> Result<Day> {
        let date = Utc::now().date_naive().to_string();
        let old = self.load::<Day>("day.json")?;
        if let Some(day) = old {
            ensure!(
                day.symbol == c.symbol,
                "state is for another symbol; archive only after reconciliation and UTC day end"
            );
            if day.date == date {
                return Ok(day);
            }
            ensure!(day.date < date, "clock moved backwards");
        }
        let day = Day {
            date,
            initial: equity,
            halted: false,
            symbol: c.symbol.clone(),
        };
        self.save("day.json", &day)?;
        Ok(day)
    }
}
#[derive(serde::Serialize, serde::Deserialize)]
struct PaperState {
    cash: D,
    base: D,
    symbol: String,
}
struct Broker {
    live: bool,
    paper: PaperState,
    rx: broadcast::Receiver<Trade>,
    order: Option<Order>,
    before: Option<Wallet>,
    seq: u64,
    first_fill: Option<Instant>,
    queue: Option<queue::Queue>,
}
impl Broker {
    fn new(live: bool, c: &Config, store: &Store, rx: broadcast::Receiver<Trade>) -> Result<Self> {
        let paper = if live {
            PaperState {
                cash: D::ZERO,
                base: D::ZERO,
                symbol: c.symbol.clone(),
            }
        } else {
            store
                .load::<PaperState>("wallet.json")?
                .unwrap_or(PaperState {
                    cash: c.start_cash(),
                    base: D::ZERO,
                    symbol: c.symbol.clone(),
                })
        };
        ensure!(
            paper.symbol == c.symbol,
            "paper state symbol differs; archive state/paper before switching"
        );
        ensure!(
            paper.base >= D::ZERO && paper.cash >= D::ZERO,
            "invalid paper state"
        );
        Ok(Self {
            live,
            paper,
            rx,
            order: None,
            before: None,
            seq: 0,
            first_fill: None,
            queue: None,
        })
    }
    fn checkpoint(&self, store: &Store, phase: &str, initial: D) -> Result<()> {
        let active=self.order.as_ref().map(|o| serde_json::json!({"id":o.id,"side":o.side.as_str(),"price":o.price,"qty":o.qty,"done":o.done,"quote":o.quote,"status":o.status,"market":o.market,"sent_ms":o.sent_ms}));
        let pnl = if self.paper.base.is_zero() {
            Some(self.paper.cash - initial)
        } else {
            None
        };
        store.save("session.json",&serde_json::json!({"symbol":self.paper.symbol,"cash":self.paper.cash,"base":self.paper.base,"phase":phase,"active":active,"pnl":pnl,"time_ms":now_ms()}))
    }
    async fn wallet(&self, api: &Api, r: &Rules) -> Result<Wallet> {
        if self.live {
            return api.wallet(&r.base).await;
        }
        Ok(Wallet {
            cash: self.paper.cash,
            base: self.paper.base,
            free_cash: self.paper.cash,
            free_base: self.paper.base,
        })
    }
    fn paper_fill(&mut self, store: &Store, o: &mut Order, qty: D, price: D, fee: D) -> Result<()> {
        ensure!(
            qty > D::ZERO && qty <= o.qty - o.done,
            "invalid simulated fill"
        );
        let value = qty * price;
        match o.side {
            Side::Buy => {
                self.paper.cash -= value * (D::ONE + fee);
                self.paper.base += qty;
            }
            Side::Sell => {
                self.paper.base -= qty;
                self.paper.cash += value * (D::ONE - fee);
            }
        }
        ensure!(
            self.paper.cash >= D::ZERO && self.paper.base >= D::ZERO,
            "paper balance negative"
        );
        if o.done.is_zero() && o.side == Side::Buy {
            self.first_fill = Some(Instant::now());
        }
        tracing::info!(id=%o.id,%qty,%price,fee_usdt=%(fee*value),"paper_fill");
        o.done += qty;
        o.quote += value;
        o.status = if o.done == o.qty {
            "FILLED"
        } else {
            "PARTIALLY_FILLED"
        }
        .into();
        self.order = Some(o.clone());
        store.mark(&self.paper.symbol, Some(o))?;
        store.save("wallet.json", &self.paper)?;
        Ok(())
    }
    // Keep exchange, risk and order arguments explicit at the execution boundary.
    #[allow(clippy::too_many_arguments)]
    async fn place(
        &mut self,
        api: &Api,
        c: &Config,
        store: &Store,
        side: Side,
        price: D,
        qty: D,
        market: bool,
        b: &Book,
        wallet: Wallet,
    ) -> Result<()> {
        ensure!(self.order.is_none(), "only one active order");
        if !b.valid(c) {
            return Ok(());
        }
        ensure!(
            wallet.cash == wallet.free_cash && wallet.base == wallet.free_base,
            "locked balance before placement"
        );
        self.before = Some(wallet);
        self.seq += 1;
        let id = format!("sp{}{:05}", now_ms(), self.seq % 100000);
        let o = Order {
            id,
            side,
            price,
            qty,
            done: D::ZERO,
            quote: D::ZERO,
            status: "NEW".into(),
            sent: Instant::now(),
            sent_ms: now_ms(),
            market,
        };
        tracing::info!(id=%o.id,side=?side,price=%price,qty=%qty,market,"submit");
        self.rx = self.rx.resubscribe();
        store.mark(&c.symbol, Some(&o))?;
        if self.live {
            self.order = Some(o.clone());
            api.submit(&c.symbol, &o, false).await?;
        } else {
            self.queue = Some(queue::Queue::new(
                side,
                price,
                b,
                o.sent_ms + c.paper_latency_ms as i64,
                c.queue_ahead_multiplier,
            ));
            if market {
                ensure!(side == Side::Sell, "paper market buy forbidden");
            }
            self.order = Some(o);
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    async fn update(
        &mut self,
        api: &Api,
        c: &Config,
        store: &Store,
        f: Fees,
        b: &Book,
        r: &Rules,
        backlog: usize,
    ) -> Result<()> {
        let Some(mut o) = self.order.clone() else {
            return Ok(());
        };
        if o.terminal() {
            return Ok(());
        }
        if self.live {
            api.query(&c.symbol, &mut o).await?;
        } else if o.market {
            if o.sent.elapsed() >= Duration::from_millis(c.paper_latency_ms) && b.valid(c) {
                let px = b.bid * (D::ONE - bps(c.slippage_bps_paper));
                let qty = o.qty - o.done;
                if b.bid_qty >= qty && r.tradable(qty, px, true) {
                    tracing::info!(slippage_usdt=%((b.bid-px)*qty),bid=%b.bid,"market_execution");
                    self.paper_fill(store, &mut o, qty, px, f.taker)?;
                } else {
                    ensure!(
                        o.sent.elapsed() < Duration::from_secs(5),
                        "insufficient executable market depth or notional"
                    );
                }
            }
        } else {
            // Bound each drain to the backlog observed at tick entry.
            for _ in 0..backlog {
                if !b.valid(c) {
                    break;
                }
                match self.rx.try_recv() {
                    Ok(t) => {
                        if t.at_ms < o.sent_ms + c.paper_latency_ms as i64
                            || t.at_ms > now_ms() + 100
                            || now_ms().abs_diff(t.at_ms) > c.stale_ms
                            || o.sent.elapsed() < Duration::from_millis(c.paper_latency_ms)
                        {
                            continue;
                        }
                        let qty = self
                            .queue
                            .as_mut()
                            .context("missing paper queue")?
                            .consume(&t, o.qty - o.done);
                        if qty > D::ZERO {
                            let price = o.price;
                            self.paper_fill(store, &mut o, qty, price, f.maker)?;
                            if o.terminal() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::TryRecvError::Empty) => break,
                    Err(broadcast::error::TryRecvError::Lagged(_)) => {
                        tracing::warn!("trade backlog lost; cancel virtual remainder");
                        o.status = "CANCELED".into();
                        break;
                    }
                    Err(broadcast::error::TryRecvError::Closed) => bail!("trade feed closed"),
                }
            }
        }
        self.order = Some(o);
        Ok(())
    }
    async fn cancel(&mut self, api: &Api, c: &Config) -> Result<()> {
        if let Some(o) = self.order.as_mut() {
            if !o.terminal() {
                if self.live {
                    api.reconcile_cancel(&c.symbol, o).await?;
                } else {
                    o.status = "CANCELED".into();
                }
            }
        }
        Ok(())
    }
    fn take_terminal(&mut self) -> Option<Order> {
        if self.order.as_ref().is_some_and(Order::terminal) {
            self.order.take()
        } else {
            None
        }
    }
}
struct Position {
    cost: D,
    opened: Instant,
    marked: bool,
    entry_price: D,
}
fn current(rx: &watch::Receiver<Option<Book>>, c: &Config) -> Result<Book> {
    rx.has_changed().context("closed market channel")?;
    let b = rx.borrow().clone().context("no market book")?;
    ensure!(b.valid(c), "stale/invalid market book");
    Ok(b)
}
async fn wait_book(rx: &mut watch::Receiver<Option<Book>>, c: &Config) -> Result<Book> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Ok(b) = current(rx, c) {
                return Ok(b);
            }
            rx.changed().await.context("WS receiver closed")?;
        }
    })
    .await
    .context("no fresh websocket book in 30s")?
}

// Risk checks use liquidation equity (cash + bid-valued inventory, less estimated taker fee).
// Exit is MARKET only after cancel/query has conclusively finished the prior order.
async fn private_change(rx: &mut Option<watch::Receiver<private::Hint>>, active: Option<&str>) {
    match rx {
        Some(r) => loop {
            if r.changed().await.is_err() {
                return;
            }
            let h = r.borrow();
            if !h.ready || active.is_some() && h.id.as_deref() == active {
                return;
            }
        },
        None => std::future::pending::<()>().await,
    }
}
#[allow(clippy::too_many_arguments)]
async fn trade_loop(
    api: &mut Api,
    c: &Config,
    r: &Rules,
    mut f: Fees,
    store: &Store,
    broker: &mut Broker,
    rx: &watch::Receiver<Option<Book>>,
    mut day: Day,
    mut wallet: Wallet,
    mut private_rx: Option<watch::Receiver<private::Hint>>,
    mut shutdown: Shutdown,
) -> Result<()> {
    let mut pos: Option<Position> = None;
    let mut cooldown = Instant::now();
    let mut last_fee = Instant::now();
    let mut last_log = Instant::now();
    let mut force_exit = false;
    let mut last_wallet = Instant::now();
    let mut stopping = false;
    let mut generation = rx.borrow().as_ref().map(|b| b.generation);
    let mut recovering: Option<Instant> = None;
    let mut draining: Option<Instant> = None;
    let initial = wallet.cash;
    let mut watch = rx.clone();
    tracing::info!("TRADING");
    let mut interval = tokio::time::interval(Duration::from_millis(c.poll_ms));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let active = broker.order.as_ref().map(|o| o.id.as_str());
        tokio::select! {biased;
        _ = shutdown.wait(), if !stopping=>{stopping=true;},
        _ = interval.tick()=>{},
        _=watch.changed(), if recovering.is_some()=>{},
        _=private_change(&mut private_rx,active)=>{}}
        if stopping && draining.is_none() {
            tracing::info!("DRAINING");
            draining = Some(Instant::now());
            broker.checkpoint(store, "DRAINING", initial)?;
        }
        if let Some(start) = draining {
            ensure!(start.elapsed() < Duration::from_secs(35), "drain timeout");
        }
        if let Some(p) = private_rx.as_ref() {
            ensure!(
                p.borrow().ready,
                "private feed disconnected; reconcile manually"
            );
        }
        let backlog = broker.rx.len();
        let snapshot = current(rx, c);
        if snapshot
            .as_ref()
            .map_or(true, |b| Some(b.generation) != generation)
            || recovering.is_some()
        {
            ensure!(!broker.live, "feed interrupted");
            if recovering.is_none() {
                tracing::warn!(?generation,reason=?snapshot.as_ref().err(),"RECOVERING");
                recovering = Some(Instant::now());
                broker.cancel(api, c).await?;
                broker.rx = broker.rx.resubscribe();
                broker.checkpoint(store, "RECOVERING", initial)?;
            }
            if let Ok(ref b) = snapshot {
                generation = Some(b.generation);
                tracing::info!(
                    recovery_ms = recovering.take().unwrap().elapsed().as_millis(),
                    ?generation,
                    "recovered"
                );
                cooldown = Instant::now();
                broker.checkpoint(
                    store,
                    if stopping { "DRAINING" } else { "TRADING" },
                    initial,
                )?;
            } else {
                if stopping
                    || rx.has_changed().is_err()
                    || recovering.is_some_and(|t| t.elapsed() >= Duration::from_secs(20))
                {
                    if broker.paper.base.is_zero() {
                        if let Some(o) = broker.take_terminal() {
                            let before =
                                broker.before.take().context("missing pre-cancel wallet")?;
                            ensure!(
                                settlement_matches(before, broker.wallet(api, r).await?, &o, f),
                                "cancel mismatch"
                            );
                            tracing::info!(id=%o.id,side=?o.side,status=%o.status,filled=%o.done,quote=%o.quote,"terminal");
                        }
                        ensure!(broker.order.is_none(), "unresolved paper order");
                        tracing::warn!("flat without fresh data; end trial");
                        return Ok(());
                    }
                    ensure!(
                        rx.has_changed().is_ok()
                            && recovering.is_some_and(|t| t.elapsed() < Duration::from_secs(20)),
                        "book recovery failed with inventory"
                    );
                }
                continue;
            }
        }
        let b = snapshot?;
        // Never consume across a generation boundary, even if watch coalesced None.
        broker.update(api, c, store, f, &b, r, backlog).await?;
        if !broker.order.as_ref().is_some_and(Order::terminal)
            && (!broker.live
                || last_wallet.elapsed()
                    >= Duration::from_millis(if broker.order.is_some() || pos.is_some() {
                        1000
                    } else {
                        5000
                    }))
        {
            wallet = broker.wallet(api, r).await?;
            last_wallet = Instant::now();
        }
        let eq = wallet.equity(&b, f);
        let pnl = eq - day.initial;
        if !broker.order.as_ref().is_some_and(Order::terminal) && risk_halt(c, pnl) {
            if !day.halted {
                day.halted = true;
                store.save("day.json", &day)?;
                tracing::warn!(%pnl,"daily threshold: stop entries");
            }
            force_exit = true;
        }
        if Utc::now().date_naive().to_string() != day.date {
            stopping = true;
        } // restart manually for a new UTC day
        if day.halted || stopping {
            force_exit = true;
        }
        if last_log.elapsed() >= Duration::from_secs(5) && broker.order.is_none() {
            tracing::info!(%pnl,equity=%eq,cash=%wallet.cash,base=%wallet.base,spread_bps=%b.spread().round_dp(2),"status");
            last_log = Instant::now();
        }
        if let Some(p) = pos.as_mut() {
            if !p.marked && p.opened.elapsed() >= Duration::from_secs(1) {
                tracing::info!(markout_bps=%((b.bid/p.entry_price-D::ONE)*D::from(10000)),elapsed_ms=p.opened.elapsed().as_millis(),"markout");
                p.marked = true;
            }
            if b.bid * (D::ONE - f.taker) <= p.cost * (D::ONE - bps(c.position_stop_bps))
                || p.opened.elapsed().as_millis() >= c.max_hold_ms as u128
            {
                force_exit = true;
            }
        }
        if let Some(o) = broker.order.as_ref() {
            let cancel = if o.market {
                !o.terminal() && o.sent.elapsed() > Duration::from_secs(5)
            } else if o.side == Side::Buy {
                force_exit
                    || (o.done > D::ZERO
                        && (r.tradable(o.done, b.bid * (D::ONE - bps(c.slippage_bps_paper)), true)
                            || broker.first_fill.is_some_and(|t| {
                                t.elapsed() >= Duration::from_millis(c.max_hold_ms)
                            })
                            || b.bid * (D::ONE - f.taker)
                                <= o.price
                                    * (D::ONE + f.maker)
                                    * (D::ONE - bps(c.position_stop_bps))))
                    || o.sent.elapsed().as_millis() >= c.buy_ttl_ms as u128
                    || o.price != floor(b.bid, r.tick)
                    || quote_edge(c, r, f, &b).is_none()
                    || b.bid_qty < o.qty * c.min_depth_multiple
                    || b.ask_qty < o.qty * c.min_depth_multiple
            } else {
                force_exit
                    || pos.as_ref().is_some_and(|p| {
                        let target = exit_price(c, r, f, &b, p.cost);
                        r.tradable(o.qty - o.done, target, false)
                            && sell_reprice(
                                c,
                                r,
                                o.price,
                                target,
                                o.sent.elapsed().as_millis() as u64,
                                o.done > D::ZERO,
                            )
                    })
            };
            if cancel && !o.terminal() {
                let reason = if force_exit {
                    "risk_or_drain"
                } else if o.side == Side::Sell {
                    "sell_reprice"
                } else {
                    "buy_policy"
                };
                tracing::info!(reason,age_ms=o.sent.elapsed().as_millis(),order_price=%o.price,bid=%b.bid,ask=%b.ask,"cancel requested");
                broker.cancel(api, c).await?;
            }
        }
        if let Some(o) = broker.take_terminal() {
            // Let account REST reflect the terminal fill. Do not assume submitted quantity equals filled quantity.
            let before = broker.before.take().context("missing pre-order balance")?;
            if broker.live {
                // Do not trust a fixed sleep to make account data consistent.
                let mut matched = false;
                for _ in 0..4 {
                    tokio::time::sleep(Duration::from_millis(650)).await;
                    wallet = broker.wallet(api, r).await?;
                    last_wallet = Instant::now();
                    if settlement_matches(before, wallet, &o, f) {
                        matched = true;
                        break;
                    }
                }
                ensure!(
                    matched,
                    "terminal order balance mismatch; inspect last client order ID in marker"
                );
                ensure!(
                    api.open(&c.symbol).await?.is_empty(),
                    "unexpected open order after terminal status"
                );
            } else {
                wallet = broker.wallet(api, r).await?;
                last_wallet = Instant::now();
                ensure!(
                    settlement_matches(before, wallet, &o, f),
                    "paper settlement invariant failed"
                );
            }
            // Retain last order ID in durable marker until next placement or clean shutdown.
            tracing::info!(id=%o.id,side=?o.side,status=%o.status,filled=%o.done,quote=%o.quote,"terminal");
            if o.side == Side::Buy && o.done > D::ZERO {
                ensure!(
                    o.quote > D::ZERO && wallet.base > D::ZERO,
                    "fill not reflected in account"
                );
                let acquired = wallet.base - before.base;
                let debit = before.cash - wallet.cash;
                ensure!(
                    acquired > D::ZERO && debit > D::ZERO,
                    "zero acquisition/debit"
                );
                pos = Some(Position {
                    cost: debit / acquired,
                    opened: broker
                        .first_fill
                        .take()
                        .context("missing first fill clock")?,
                    marked: false,
                    entry_price: o.quote / o.done,
                });
            }
            if wallet.base.is_zero() {
                if let Some(p) = pos.as_ref() {
                    tracing::info!(hold_ms = p.opened.elapsed().as_millis(), "flat");
                }
                pos = None;
                cooldown = Instant::now();
                if !day.halted && !stopping {
                    force_exit = false;
                }
            }
        }
        if broker.order.is_some() {
            continue;
        }
        let Ok(b) = current(rx, c) else { continue };
        if Some(b.generation) != generation {
            continue;
        }
        let pnl = wallet.equity(&b, f) - day.initial;
        if risk_halt(c, pnl) {
            force_exit = true;
            if !day.halted {
                day.halted = true;
                store.save("day.json", &day)?;
            }
        }
        if !wallet.base.is_zero() {
            let p = pos
                .as_ref()
                .context("untracked inventory; manual review required")?;
            if b.bid * (D::ONE - f.taker) <= p.cost * (D::ONE - bps(c.position_stop_bps))
                || p.opened.elapsed().as_millis() >= c.max_hold_ms as u128
            {
                force_exit = true;
            }
            let q = floor(wallet.free_base, r.step);
            ensure!(q == wallet.base, "residual inventory below step");
            let price = exit_price(c, r, f, &b, p.cost);
            if force_exit {
                ensure!(
                    r.tradable(q, b.bid, true),
                    "cannot market-exit below exchange minimum; manual review"
                );
                // Intent only. Check depth at execution time after latency.
                broker
                    .place(api, c, store, Side::Sell, b.bid, q, true, &b, wallet)
                    .await?;
            } else {
                ensure!(r.tradable(q, price, false), "inventory below sell minimum");
                broker
                    .place(api, c, store, Side::Sell, price, q, false, &b, wallet)
                    .await?;
            }
            continue;
        }
        ensure!(
            pos.is_none() && wallet.base.is_zero(),
            "material inventory below trading minimum; reconcile manually"
        );
        if day.halted || stopping {
            tracing::warn!(%pnl,"stopped flat");
            return Ok(());
        }
        ensure!(
            !broker.live || wallet.equity(&b, f) <= c.capital + d("0.25") + c.daily_target,
            "capital outside configured bound; check external transfers"
        );
        if broker.live && last_fee.elapsed() > Duration::from_secs(300) {
            api.sync().await?;
            f = api.fees(&c.symbol).await?;
            last_fee = Instant::now();
            continue;
        }
        if cooldown.elapsed().as_millis() < c.cooldown_ms as u128 {
            continue;
        }
        // Reserve the modeled position loss, round-trip fees and a small slippage cushion.
        let reserve = risk_reserve(c, f);
        if pnl - reserve <= -c.daily_stop {
            day.halted = true;
            store.save("day.json", &day)?;
            tracing::warn!(%pnl,%reserve,"remaining daily risk budget too small");
            return Ok(());
        }
        // Do not start a buy while there is already meaningful base exposure or external orders.
        if let Some((price, qty)) = entry(c, r, f, &b, wallet) {
            ensure!(wallet.base.is_zero(), "entry requires zero inventory");
            if broker.live {
                // Fresh balance and risk budget, after external order check.
                ensure!(
                    api.open(&c.symbol).await?.is_empty(),
                    "external open order detected"
                );
                if last_wallet.elapsed() < Duration::from_millis(550) {
                    tokio::time::sleep(
                        Duration::from_millis(550)
                            - last_wallet.elapsed().min(Duration::from_millis(550)),
                    )
                    .await;
                }
                let refreshed = broker.wallet(api, r).await?;
                last_wallet = Instant::now();
                ensure!(
                    refreshed.cash == wallet.cash && refreshed.base == wallet.base,
                    "external balance change or unsettled trade"
                );
                wallet = refreshed;
            }
            let Ok(fresh) = current(rx, c) else { continue };
            if Some(fresh.generation) != generation {
                continue;
            }
            let fresh_pnl = wallet.equity(&fresh, f) - day.initial;
            if risk_halt(c, fresh_pnl) || fresh_pnl - reserve <= -c.daily_stop {
                day.halted = true;
                store.save("day.json", &day)?;
                return Ok(());
            }
            if Utc::now().date_naive().to_string() != day.date {
                continue;
            }
            if entry(c, r, f, &fresh, wallet) != Some((price, qty)) {
                continue;
            }
            if let Some(p) = private_rx.as_ref() {
                ensure!(p.borrow().ready, "private feed disconnected before buy");
            }
            broker
                .place(api, c, store, Side::Buy, price, qty, false, &fresh, wallet)
                .await?;
        }
    }
}

struct Shutdown {
    term: tokio::signal::unix::Signal,
    interrupt: tokio::signal::unix::Signal,
}
impl Shutdown {
    fn listen() -> Result<Self> {
        use tokio::signal::unix::{signal, SignalKind};
        Ok(Self {
            term: signal(SignalKind::terminate())?,
            interrupt: signal(SignalKind::interrupt())?,
        })
    }
    async fn wait(&mut self) {
        tokio::select! {_=self.term.recv()=>{},_=self.interrupt.recv()=>{}}
    }
}
async fn run(mode: &str, c: Config) -> Result<()> {
    ensure!(!matches!(mode, "live" | "check"), "paper only");
    let mut api = Api::new(false)?;
    if mode == "paper" {
        tracing::info!("WARMUP");
        let mut shutdown = Shutdown::listen()?;
        let warmup = async {
            api.sync().await?;
            let r = api.rules(&c.symbol).await?;
            ensure!(c.order_usdt >= r.min_notional, "order below symbol minimum");
            let (mut rx, dr) = feed::start(c.symbol.clone(), true, c.stale_ms);
            let b = wait_book(&mut rx, &c).await?;
            Ok::<_, anyhow::Error>((r, rx, dr, b))
        };
        let ready = tokio::select! {biased;
            _=shutdown.wait()=>Err(anyhow::anyhow!("warmup interrupted")),
            result=warmup=>result
        };
        let (r, rx, dr, b) = match ready {
            Ok(data) => data,
            Err(error) => {
                tracing::warn!(%error,"flat without fresh data requested; checking wallet");
                return finish_warmup(&c);
            }
        };
        let f = Fees {
            maker: c.maker_fee_paper,
            taker: c.taker_fee_paper,
        };
        tracing::info!(symbol=%c.symbol,maker=%f.maker,taker=%f.taker,tick=%r.tick,step=%r.step,min_notional=%r.min_notional,"symbol rules");
        return run_session(api, c, r, f, rx, dr, b, shutdown).await;
    }
    api.sync().await?;
    if mode == "scan" {
        return api.scan(&c).await;
    }
    if mode == "watch-scan" {
        return scanner::run(&api, &c).await;
    }
    if mode == "latency" {
        let mut times = Vec::new();
        for _ in 0..15 {
            let t = Instant::now();
            api.public("/api/v3/ping", vec![]).await?;
            times.push(t.elapsed().as_millis());
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        times.sort_unstable();
        println!(
            "REST warm RTT ms: min={} p50={} p95={} max={}",
            times[0], times[7], times[14], times[14]
        );
        return Ok(());
    }
    bail!("unsupported mode")
}
fn finish_warmup(c: &Config) -> Result<()> {
    let store = Store::open(false)?;
    ensure!(!store.path("unclean.json").exists(), "unresolved trial");
    let broker = Broker::new(false, c, &store, broadcast::channel(1).1)?;
    ensure!(broker.paper.base.is_zero(), "unresolved inventory");
    let cash = broker.paper.cash;
    store.day(c, cash)?;
    store.save("wallet.json", &broker.paper)?;
    broker.checkpoint(&store, "FLAT", cash)?;
    tracing::info!(pnl=0,equity=%cash,%cash,base=0,"status");
    tracing::info!("FLAT");
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn run_session(
    mut api: Api,
    c: Config,
    r: Rules,
    f: Fees,
    rx: watch::Receiver<Option<Book>>,
    dr: broadcast::Receiver<Trade>,
    b: Book,
    shutdown: Shutdown,
) -> Result<()> {
    let live = false;
    let store = Store::open(live)?;
    ensure!(!store.path("unclean.json").exists(),"previous run unresolved; inspect state/<mode>/unclean.json and balances; never blindly remove live marker");
    let mut broker = Broker::new(live, &c, &store, dr)?;
    let wallet = broker.wallet(&api, &r).await?;
    if live {
        ensure!(
            api.open(&c.symbol).await?.is_empty(),
            "existing open orders"
        );
        ensure!(
            wallet.cash == wallet.free_cash && wallet.base == wallet.free_base,
            "locked funds present"
        );
        ensure!(
            wallet.equity(&b, f) <= c.capital,
            "dedicated account equity exceeds configured capital"
        );
    }
    ensure!(
        wallet.base.is_zero(),
        "startup inventory not flat; reconcile manually"
    );
    ensure!(
        wallet.cash >= r.min_notional && c.order_usdt >= r.min_notional,
        "insufficient funds or order below min notional"
    );
    let day = store.day(&c, wallet.equity(&b, f))?;
    if day.halted {
        println!("Daily stop already triggered; no orders until new UTC day.");
        return Ok(());
    }
    let mut private_rx = if live {
        Some(private::start(api.clone(), c.symbol.clone()))
    } else {
        None
    };
    if let Some(p) = private_rx.as_mut() {
        private::wait_ready(p).await?;
    }
    store.mark(&c.symbol, None)?;
    broker.checkpoint(&store, "TRADING", wallet.cash)?;
    let result = trade_loop(
        &mut api,
        &c,
        &r,
        f,
        &store,
        &mut broker,
        &rx,
        day,
        wallet,
        private_rx,
        shutdown,
    )
    .await;
    // Fail closed on any error, including an ambiguous order placement. Keep durable marker.
    if let Err(e) = result {
        tracing::error!(error=%e,"TRADING HALTED; trying to cancel only tracked order");
        if let Err(cancel) = broker.cancel(&api, &c).await {
            tracing::error!(error=%cancel,"CANCEL UNCONFIRMED; manual action required");
        }
        if live {
            tracing::error!("Live marker retained. Check account, open orders, and inventory manually. No automatic market exit on unknown/stale data.");
        } else {
            tracing::error!("Paper marker retained; interrupted trial is not clean. Archive paper state before starting a new trial.");
        }
        broker.checkpoint(&store, "HALTED", wallet.cash)?;
        return Err(e);
    }
    let w = broker.wallet(&api, &r).await?;
    ensure!(
        broker.order.is_none() && w.base.is_zero(),
        "shutdown reconciliation failed; marker retained"
    );
    if live {
        ensure!(
            api.open(&c.symbol).await?.is_empty(),
            "open orders after shutdown; marker retained"
        );
    }
    store.save("wallet.json", &broker.paper)?;
    broker.checkpoint(&store, "FLAT", wallet.cash)?;
    tracing::info!(pnl=%(w.cash-wallet.cash),equity=%w.cash,cash=%w.cash,base=%w.base,"status");
    tracing::info!("FLAT");
    store.clear("unclean.json")?;
    Ok(())
}
#[tokio::main]
async fn main() -> Result<()> {
    {
        let args: Vec<String> = std::env::args().collect();
        if args.get(1).map(String::as_str) == Some("probe") {
            anyhow::ensure!(args.len() == 4, "usage: mexc-spread probe SYMBOL SECONDS");
            let _ = tracing_subscriber::fmt::try_init();
            return feed::probe(args[2].clone(), args[3].parse::<u64>()?).await;
        }
    }
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(String::as_str).unwrap_or("paper");
    let filter = if matches!(mode, "live" | "live-check") {
        tracing_subscriber::EnvFilter::new("off,mexc_spread=info")
    } else {
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())
    };
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_env_filter(filter)
        .init();
    if !matches!(
        mode,
        "paper" | "live" | "live-check" | "scan" | "latency" | "watch-scan" | "record" | "replay"
    ) {
        bail!("usage: mexc-spread [paper|scan|watch-scan|record|replay|latency|live-check|live] [config.json]");
    }
    let path = args.get(2).map(String::as_str).unwrap_or("config.json");
    if matches!(mode, "live" | "live-check") {
        ensure!(
            args.len() <= 5,
            "usage: mexc-spread [live|live-check] [config.json] [budget USDT] [symbol]"
        );
        let budget = args.get(3).map_or("10", String::as_str);
        let c = Config::load_live(path, budget)?;
        return live::run(c, mode == "live-check", args.get(4).map(String::as_str)).await;
    }
    let c = if mode == "replay" {
        Config::load_replay(path)?
    } else {
        Config::load(path)?
    };
    match mode {
        "record" => {
            replay::record(
                &c,
                args.get(3).context("record output path required")?,
                args.get(4)
                    .map(|s| s.parse::<u64>())
                    .transpose()?
                    .unwrap_or(3600),
            )
            .await
        }
        "replay" => replay::replay(&c, args.get(3).context("capture path required")?),
        _ => run(mode, c).await,
    }
}

#[cfg(test)]
mod session_tests;
