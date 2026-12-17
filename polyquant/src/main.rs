#![forbid(unsafe_code)]
use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use polyquant::{
    Config,
    maker::{Model, Policy},
    paper::Engine,
    recorder, research,
    scanner::Scanner,
    strategy::Mode,
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};
#[derive(Parser)]
#[command(
    version,
    about = "Public Polymarket tape & paper simulator. No signing."
)]
struct Cli {
    #[command(subcommand)]
    cmd: Option<Command>,
    #[arg(long, global = true, default_value = "config.toml")]
    config: PathBuf,
    #[arg(long, global = true, default_value = "paper.sqlite")]
    db: PathBuf,
    #[arg(long, global = true, value_enum, default_value = "b")]
    strategy: Mode,
    #[arg(long, global = true)]
    oracle: Option<PathBuf>,
    #[arg(long, global = true, default_value_t = 0)]
    seconds: u64,
    #[arg(long, global = true, default_value_t = 1)]
    trials: usize,
}
#[derive(Subcommand)]
enum Command {
    Scan,
    Smoke,
    Oracle,
    Join {
        #[arg(long)]
        output: PathBuf,
    },
    Record {
        #[arg(long)]
        input: Option<PathBuf>,
    },
    Replay {
        #[arg(long)]
        read_only: bool,
        #[arg(long, value_enum, default_value = "strict")]
        model: Model,
        #[arg(long, value_enum, default_value = "baseline")]
        policy: Policy,
    },
    Backtest {
        #[arg(long)]
        all: bool,
    },
    Paper,
    Research,
    Analyze,
    Benchmark {
        #[arg(long, default_value_t = 100000)]
        iterations: u32,
    },
    Live,
}
fn benchmark(c: Config, n: u32) -> Result<Value> {
    use polyquant::paper::{Event, Tick};
    ensure!(n > 0);
    let mut e = Engine::new(c, Mode::A, vec![]);
    let mut lines = include_str!("../fixtures/demo.jsonl").lines();
    let start: Tick = serde_json::from_str(lines.next().unwrap())?;
    let book: Tick = serde_json::from_str(lines.next().unwrap())?;
    e.apply(&start)?;
    e.apply(&book)?;
    let id = e.books.keys().next().unwrap();
    let template = format!(
        r#"{{"market":"{id}","event_type":"price_change","timestamp":"1800000000000","price_changes":[{{"asset_id":"11111111111111111111111111111111111111111111111111","side":"BUY","price":"0.48","size":"50","epoch":"e","seq":SEQ}},{{"asset_id":"22222222222222222222222222222222222222222222222222","side":"SELL","price":"0.52","size":"50","epoch":"e","seq":SEQ}}]}}"#
    );
    let t = Instant::now();
    for i in 0..n {
        e.apply(&Tick {
            ms: 1800000000010,
            event: Event::Data(template.replace("SEQ", &(u64::from(i) + 2).to_string())),
        })?;
    }
    let elapsed = t.elapsed().as_secs_f64();
    ensure!(e.metrics.synced == u64::from(n) + 1);
    let mem = std::fs::read_to_string("/proc/self/status")?;
    Ok(
        json!({"synthetic":true,"packets":n,"seconds":elapsed,"packets_per_second":f64::from(n)/elapsed,"peak_rss":mem.lines().find(|l|l.starts_with("VmHWM"))}),
    )
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();
    let args = Cli::parse();
    let cmd = args.cmd.unwrap_or(Command::Paper);
    if matches!(cmd, Command::Live) {
        let clob = polyquant::endpoints::clob()?;
        let geo = match tokio::time::timeout(Duration::from_secs(5), clob.check_geoblock()).await {
            Ok(Ok(g)) if g.blocked => "blocked",
            Ok(Ok(_)) => "IP allowed, eligibility not verified",
            _ => "unknown",
        };
        bail!("LIVE DISABLED. Geoblock={geo}. No keys loaded or orders sent.")
    }
    let c: Config = toml::from_str(&std::fs::read_to_string(args.config)?)?;
    c.validate()?;
    ensure!(args.trials > 0);
    let v = match cmd {
        Command::Scan => json!(Scanner::new()?.discover_config(&c).await?),
        Command::Smoke => {
            recorder::smoke(c, if args.seconds == 0 { 60 } else { args.seconds }).await?
        }
        Command::Oracle => {
            polyquant::oracle::collect(
                args.oracle.as_deref().context("--oracle required")?,
                args.seconds,
            )
            .await?
        }
        Command::Join { output } => polyquant::oracle::join(
            &args.db,
            args.oracle.as_deref().context("--oracle required")?,
            &output,
        )?,
        Command::Paper | Command::Record { input: None } => {
            let record = matches!(cmd, Command::Record { .. });
            ensure!(
                record || args.strategy != Mode::C,
                "C requires a recorded oracle. Use replay --strategy c --oracle PATH"
            );
            let mut e = Engine::new(c, if record { Mode::A } else { args.strategy }, vec![]);
            e.diagnostic = record;
            recorder::run(args.db, e, args.seconds).await?
        }
        Command::Record { input: Some(path) } => recorder::import(&args.db, &path, c)?,
        Command::Analyze => json!(recorder::analyze(&args.db)?),
        Command::Research => {
            research::evaluate(args.oracle.as_deref().context("--oracle required")?)?
        }
        Command::Benchmark { iterations } => benchmark(c, iterations)?,
        Command::Replay { .. } | Command::Backtest { .. } => {
            let (model, policy) = if let Command::Replay {
                model,
                policy,
                read_only,
            } = cmd
            {
                ensure!(
                    (model == Model::Strict && policy == Policy::Baseline)
                        || (args.strategy == Mode::B && read_only),
                    "execution scenarios require replay --read-only --strategy b"
                );
                (model, policy)
            } else {
                (Model::Strict, Policy::Baseline)
            };
            let modes = if matches!(cmd, Command::Backtest { all: true }) {
                if args.oracle.is_some() {
                    vec![Mode::A, Mode::B, Mode::C]
                } else {
                    vec![Mode::A, Mode::B]
                }
            } else {
                vec![args.strategy]
            };
            let mut delays = vec![c.delay_ms];
            if matches!(cmd, Command::Backtest { .. }) {
                delays.extend([10, 25, 50, 100, 250, 500, 1000]);
                delays.sort();
                delays.dedup();
            }
            let trials = args.trials.max(modes.len() * delays.len());
            let mut runs = vec![];
            for mode in modes {
                let signals = if mode == Mode::C {
                    research::signals(args.oracle.as_deref().context("--oracle required for C")?)?
                } else {
                    vec![]
                };
                for &d in &delays {
                    let cfg = Config {
                        delay_ms: d,
                        ..c.clone()
                    };
                    let e = if mode == Mode::B {
                        Engine::maker_replay(cfg, model, policy)
                    } else {
                        Engine::new(cfg, mode, signals.clone())
                    };
                    if matches!(
                        cmd,
                        Command::Replay {
                            read_only: true,
                            ..
                        }
                    ) {
                        let db = rusqlite::Connection::open_with_flags(
                            &args.db,
                            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                        )?;
                        let mut e = e;
                        let batches = recorder::read(&db, &mut e)?;
                        ensure!(batches > 0 && e.metrics.packets > 0, "empty recording");
                        let mut report = e.report(trials);
                        report["batches"] = json!(batches);
                        runs.push(report);
                        continue;
                    }
                    runs.push(recorder::experiment(
                        &args.db,
                        e,
                        trials,
                        args.oracle.as_deref(),
                    )?);
                }
            }
            json!({"experiments":runs,"oracle_supplied":args.oracle.is_some()})
        }
        Command::Live => unreachable!(),
    };
    println!("{}", serde_json::to_string_pretty(&v)?);
    Ok(())
}
