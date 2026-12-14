//! Exercise the real session, broker, signal handlers and on-disk state in a
//! separate process per scenario. No mock inputs are compiled into release.
use super::*;

fn book(recovered: bool) -> Book {
    Book {
        next_bid: None,
        bid: d(if recovered { "3.980" } else { "4.000" }),
        ask: d("4.020"),
        bid_qty: d("30"),
        ask_qty: d("30"),
        at: Instant::now(),
        server_ms: now_ms(),
        generation: if recovered { 2 } else { 1 },
        quality: Quality::default(),
    }
}

async fn inject(
    books: watch::Sender<Option<Book>>,
    trades: broadcast::Sender<Trade>,
) -> Result<()> {
    let mut previous = String::new();
    loop {
        let stage = fs::read_to_string("feed")?;
        if stage == "closed" {
            books.send(None)?;
            drop(books);
            std::future::pending::<()>().await;
            return Ok(());
        }
        let next = match stage.as_str() {
            "thin" => {
                let mut b = book(false);
                b.bid_qty = d("0.1");
                Some(b)
            }
            "gap" => None,
            "stale" => {
                let mut b = book(false);
                b.server_ms -= 60_000;
                Some(b)
            }
            _ => Some(book(stage == "recovered")),
        };
        books.send(next)?;
        if previous != stage {
            // The partial through prints are smaller than the resting order.
            let print = match stage.as_str() {
                "tiny" => Some((Side::Sell, "3.999", "0.1")),
                "balance" => Some((Side::Sell, "3.999", "1.9")),
                "partial_buy" => Some((Side::Sell, "3.999", "2")),
                "partial_sell" => Some((Side::Buy, "4.021", "0.5")),
                "finish_sell" => Some((Side::Buy, "4.021", "2")),
                "overflow" => {
                    // More than the broadcast buffer in one scheduler turn.
                    for _ in 0..64 {
                        trades.send(Trade {
                            side: Side::Sell,
                            price: d("3.999"),
                            qty: D::ONE,
                            at_ms: now_ms(),
                        })?;
                    }
                    None
                }
                _ => None,
            };
            if let Some((side, price, qty)) = print {
                trades.send(Trade {
                    side,
                    price: d(price),
                    qty: d(qty),
                    at_ms: now_ms(),
                })?;
            }
            fs::write("ack", &stage)?;
            previous = stage;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn paper_session() -> Result<()> {
    if std::env::var_os("MEXC_SESSION_CHILD").is_none() {
        let status = std::process::Command::new("python3")
            .arg("test_session.py")
            .env("MEXC_TEST_BIN", std::env::current_exe()?)
            .status()?;
        ensure!(status.success(), "offline Paper integration failed");
        return Ok(());
    }
    // Only the Python driver creates this directory and the synthetic feed.
    ensure!(fs::read_to_string("feed")? == "fresh" && !PathBuf::from("state").exists());
    tracing_subscriber::fmt()
        .with_ansi(false)
        .try_init()
        .unwrap();
    let c = Config::load("config.json")?;
    let r = Rules {
        base: "UNI".into(),
        tick: d("0.001"),
        step: d("0.01"),
        min_qty: d("0.01"),
        min_notional: D::ONE,
        market_min: D::ONE,
    };
    let f = Fees {
        maker: c.maker_fee_paper,
        taker: c.taker_fee_paper,
    };
    let b = book(false);
    let (books, rx) = watch::channel(Some(b.clone()));
    let (trades, dr) = broadcast::channel(16);
    tokio::select! {
        result = run_session(Api::new(false)?, c, r, f, rx, dr, b, Shutdown::listen()?) => result,
        result = inject(books, trades) => result,
    }
}
