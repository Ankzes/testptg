//! C: point-in-time quotes joined to a recorded settlement oracle, with separate scoring.
use anyhow::{Context, Result, ensure};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
};

#[derive(Debug, Clone)]
pub struct Signal {
    pub stream: String,
    pub ms: i64,
    pub market: String,
    pub p: f64,
    pub margin: f64,
    pub end: i64,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Row {
    Oracle {
        ms: i64,
        ts: i64,
        stream: String,
        price: Decimal,
    },
    Quote {
        ms: i64,
        ts: i64,
        market: String,
        stream: String,
        rule: String,
        start: i64,
        end: i64,
        up_bid: f64,
        up_ask: f64,
        down_bid: f64,
        down_ask: f64,
        bid_size: f64,
        ask_size: f64,
    },
    Settled {
        ms: i64,
        market: String,
        up: bool,
    },
}

type Stream = VecDeque<(i64, Decimal)>;
const YEAR: f64 = 365.25 * 86400.;
const TTL: i64 = 1000;

fn ratio(a: Decimal, b: Decimal) -> f64 {
    let x: f64 = a.try_into().expect("Decimal fits f64");
    let y: f64 = b.try_into().expect("Decimal fits f64");
    (x / y).ln()
}

fn cdf(z: f64) -> f64 {
    0.5 * libm::erfc(-z / std::f64::consts::SQRT_2)
}

// Keep the quote independent of outcomes. Never forward-fill the opening strike.
fn forecast(s: &Stream, ms: i64, start: i64, end: i64) -> Option<(f64, f64, f64)> {
    let &(ts, spot) = s.back()?;
    if ms - ts > TTL || end - ms <= TTL {
        return None;
    }
    let strike = s.iter().rev().find(|r| r.0 == start)?.1;
    let (mut t, mut p) = (ts, spot);
    let mut rv = 0.;
    let mut n = 0;
    for &(prev, price) in s.iter().rev().skip(1) {
        if ts - prev > 300_000 {
            break;
        }
        if t - prev > 3000 {
            return None;
        }
        rv += ratio(p, price).powi(2);
        t = prev;
        p = price;
        n += 1;
    }
    if n < 120 || ts - t < 295_000 || rv <= 0. {
        return None;
    }
    let sigma = (rv * YEAR * 1000. / (ts - t) as f64).sqrt();
    let tau = (end - ms) as f64 / (1000. * YEAR);
    let z = ratio(spot, strike) / (sigma * tau.sqrt());
    let prob = cdf(z);
    // Stress one stale second in addition to the measured oracle age, with +/-25% vol.
    let lag = 1.96 * ((ms - ts + TTL) as f64 / (end - ms) as f64).sqrt();
    let mut margin: f64 = 0.02;
    for d in [lag, -lag] {
        for factor in [0.75, 1.25] {
            margin = margin.max((cdf((z + d) / factor) - prob).abs());
        }
    }
    Some((prob, margin, sigma))
}

fn id(raw: &str) -> Result<String> {
    ensure!(
        matches!(raw.len(), 64 | 66)
            && raw.starts_with("0x")
            && raw[2..].bytes().all(|b| b.is_ascii_hexdigit())
            && raw[2..].bytes().any(|b| b != b'0'),
        "condition ID"
    );
    Ok(raw.to_ascii_lowercase())
}

#[derive(Copy, Clone)]
struct Top {
    ts: i64,
    b: f64,
    a: f64,
    qb: f64,
    qa: f64,
}

#[derive(Default)]
struct Sample {
    n: usize,
    wins: usize,
    p: f64,
    market: f64,
    brier: f64,
    ref_brier: f64,
    ll: f64,
    ref_ll: f64,
}

fn loss(p: f64, y: f64) -> f64 {
    -(if y == 1. { p } else { 1. - p }).max(1e-12).ln()
}

impl Sample {
    fn add(&mut self, p: f64, market: f64, up: bool) {
        let y = if up { 1. } else { 0. };
        self.n += 1;
        self.wins += usize::from(up);
        self.p += p;
        self.market += market;
        self.brier += (p - y).powi(2);
        self.ref_brier += (market - y).powi(2);
        self.ll += loss(p, y);
        self.ref_ll += loss(market, y);
    }
    fn report(self) -> Value {
        if self.n == 0 {
            return Value::Null;
        }
        let n = self.n as f64;
        let y = self.wins as f64 / n;
        let z = 1.96;
        let denom = 1. + z * z / n;
        let mid = (y + z * z / (2. * n)) / denom;
        let half = z * (y * (1. - y) / n + z * z / (4. * n * n)).sqrt() / denom;
        json!({"markets":self.n,"mean_p":self.p/n,"mean_market":self.market/n,
        "up_rate":y,"wilson95_iid":[(mid-half).max(0.),(mid+half).min(1.)],
        "brier":self.brier/n,"market_brier":self.ref_brier/n,
        "bss":(self.ref_brier>0.).then(||1.-self.brier/self.ref_brier),
        "log_loss":self.ll/n,"market_log_loss":self.ref_ll/n})
    }
}

struct Point {
    market: String,
    ms: i64,
    p: f64,
    mid: f64,
    ask_norm: f64,
    base: f64,
    sigma: f64,
    duration_ms: i64,
    remaining_ms: i64,
    obi: f64,
    flow: Option<(f64, bool)>,
}
#[derive(Default)]
struct Set {
    signals: Vec<Signal>,
    points: Vec<Point>,
    outcomes: HashMap<String, bool>,
    skipped: usize,
    quotes: usize,
}

fn read(reader: impl BufRead, score: bool) -> Result<Set> {
    let mut set = Set::default();
    let mut feeds: HashMap<String, Stream> = HashMap::new();
    let mut markets = HashMap::new();
    let mut tops: HashMap<String, Top> = HashMap::new();
    let mut prior: HashMap<(String, i64), (usize, usize)> = HashMap::new();
    let mut last = 0;
    for (i, line) in reader.lines().enumerate() {
        let row: Row =
            serde_json::from_str(&line?).with_context(|| format!("JSONL line {}", i + 1))?;
        let now = match &row {
            Row::Oracle { ms, .. } | Row::Quote { ms, .. } | Row::Settled { ms, .. } => *ms,
        };
        ensure!(
            (1_500_000_000_000..4_100_000_000_000).contains(&now) && now >= last,
            "arrival time at line {}",
            i + 1
        );
        last = now;
        if let Row::Oracle { ts, stream, .. } | Row::Quote { ts, stream, .. } = &row {
            ensure!(
                matches!(
                    stream.as_str(),
                    "btc/usd" | "eth/usd" | "sol/usd" | "xrp/usd"
                ),
                "unsupported Chainlink stream"
            );
            ensure!(*ts > 0 && *ts <= now, "source timestamp at line {}", i + 1);
        }
        match row {
            Row::Oracle {
                ts, stream, price, ..
            } => {
                let feed = feeds.entry(stream).or_default();
                ensure!(
                    price > Decimal::ZERO && feed.back().is_none_or(|r| r.0 < ts),
                    "invalid or out-of-order oracle at line {}",
                    i + 1
                );
                feed.push_back((ts, price));
                while feed.front().is_some_and(|r| r.0 < ts - 910_000) {
                    feed.pop_front();
                }
            }
            Row::Settled { ms, market, up } => {
                if !score {
                    continue;
                }
                let market = id(&market)?;
                let (stream, start, end) = markets.get(&market).context("outcome before market")?;
                ensure!(
                    ms >= *end && set.outcomes.insert(market, up).is_none(),
                    "premature or duplicate outcome"
                );
                let (n, w) = prior
                    .entry((String::clone(stream), end - start))
                    .or_default();
                *n += 1;
                *w += usize::from(up);
            }
            Row::Quote {
                market,
                ms,
                ts,
                stream,
                rule,
                start,
                end,
                up_bid: b,
                up_ask: a,
                down_bid: db,
                down_ask: da,
                bid_size: qb,
                ask_size: qa,
            } => {
                set.quotes += 1;
                let market = id(&market)?;
                ensure!(
                    rule == "chainlink_spot_up_gte_open"
                        && start > 0
                        && start <= ts
                        && ms < end
                        && matches!(end - start, 300_000 | 900_000),
                    "unsupported settlement or interval"
                );
                let desc = (stream.clone(), start, end);
                ensure!(
                    markets
                        .entry(market.clone())
                        .or_insert_with(|| desc.clone())
                        == &desc,
                    "metadata changed"
                );
                ensure!(
                    0. < b
                        && b < a
                        && a < 1.
                        && 0. < db
                        && db < da
                        && da < 1.
                        && (b + da - 1.).abs() < 1e-10
                        && (a + db - 1.).abs() < 1e-10
                        && qb > 0.
                        && qa > 0.
                        && qb + qa < 1e15,
                    "invalid or unmirrored book"
                );
                let prev = tops.insert(market.clone(), Top { ts, b, a, qb, qa });
                ensure!(prev.is_none_or(|x| x.ts <= ts), "quote time regression");
                let Some((p, margin, sigma)) = feeds
                    .get(&stream)
                    .and_then(|s| forecast(s, ms, start, end))
                    .filter(|_| ms - ts <= TTL)
                else {
                    set.skipped += 1;
                    continue;
                };
                set.signals.push(Signal {
                    stream: stream.clone(),
                    market: market.clone(),
                    ms,
                    p,
                    margin,
                    end,
                });
                if !score {
                    continue;
                }
                let (n, w) = prior
                    .get(&(stream, end - start))
                    .copied()
                    .unwrap_or_default();
                let base = (w as f64 + 1.) / (n as f64 + 2.);
                let flow = prev.filter(|x| ts - x.ts <= TTL).map(|x| {
                    let bid = if b > x.b {
                        qb
                    } else if b == x.b {
                        qb - x.qb
                    } else {
                        -x.qb
                    };
                    let ask = if a < x.a {
                        qa
                    } else if a == x.a {
                        qa - x.qa
                    } else {
                        -x.qa
                    };
                    (
                        bid - ask,
                        b < x.b || a > x.a || qb < x.qb / 2. || qa < x.qa / 2.,
                    )
                });
                set.points.push(Point {
                    market,
                    ms,
                    p,
                    mid: (b + a) / 2.,
                    ask_norm: a / (a + da),
                    base,
                    sigma,
                    duration_ms: end - start,
                    remaining_ms: end - ms,
                    obi: (qb - qa) / (qb + qa),
                    flow,
                });
            }
        }
    }
    ensure!(set.quotes > 0, "no quotes");
    Ok(set)
}

pub fn signals(path: &Path) -> Result<Vec<Signal>> {
    Ok(read(BufReader::new(File::open(path)?), false)?.signals)
}

pub fn evaluate(path: &Path) -> Result<Value> {
    let set = read(BufReader::new(File::open(path)?), true)?;
    let mut seen = HashSet::new();
    let mut buckets: BTreeMap<String, Sample> = BTreeMap::new();
    let (mut overall, mut shrink, mut base, mut ask) = (
        Sample::default(),
        Sample::default(),
        Sample::default(),
        Sample::default(),
    );
    let mut sum_sigma = 0.;
    let mut forecasted = HashSet::new();
    for q in &set.points {
        let first = forecasted.insert(&q.market);
        let Some(&up) = set.outcomes.get(&q.market) else {
            continue;
        };
        if first {
            overall.add(q.p, q.mid, up);
            sum_sigma += q.sigma;
            shrink.add(0.9 * q.p + 0.1 * q.base, q.mid, up);
            base.add(q.base, q.mid, up);
            ask.add(q.ask_norm, q.mid, up);
        }
        let mut add = |name: String| {
            if seen.insert((&q.market, name.clone())) {
                buckets.entry(name).or_default().add(q.p, q.mid, up);
            }
        };
        let time = match q.remaining_ms {
            ..=30_000 => "0-30",
            30_001..=120_000 => "30-120",
            _ => ">120",
        };
        let mins = q.duration_ms / 60_000;
        add(format!(
            "{mins}m/price_decile={}/left_s={time}",
            (q.mid * 10.).floor()
        ));
        add(format!(
            "{mins}m/calibration_decile={}",
            (q.p * 10.).floor().min(9.)
        ));
        add(format!("{mins}m/obi_positive={}", q.obi > 0.));
        if let Some((f, vanish)) = q.flow {
            add(format!(
                "{mins}m/ofi_positive={}/liquidity_drop={vanish}",
                f > 0.
            ));
        }
    }
    let scored = overall.n;
    let by_bucket: BTreeMap<_, _> = buckets.into_iter().map(|(k, v)| (k, v.report())).collect();
    Ok(
        json!({"quotes":set.quotes,"skipped":set.skipped,"signals":set.signals.len(),
       "first_signal_ms":set.points.first().map(|q|q.ms),"markets_unscored":forecasted.len()-scored,
       "annual_sigma_mean":(scored>0).then(||sum_sigma/scored as f64),
       "digital":overall.report(),"beta_base":base.report(),"shrink_10pct":shrink.report(),
       "normalized_asks":ask.report(),"buckets":by_bucket,"live":false}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample() -> Stream {
        (0..=300)
            .map(|t| (t * 1000, Decimal::from(10000 + t % 2)))
            .collect()
    }
    #[test]
    fn exact_strike_and_freshness() {
        let data = sample();
        let (p, buffer, sigma) = forecast(&data, 300_000, 300_000, 600_000).unwrap();
        assert_eq!(p, 0.5);
        assert!(buffer >= 0.02 && sigma > 0.);
        assert!(forecast(&data, 301_001, 300_000, 600_000).is_none());
        assert!(forecast(&data, 300_000, 299_999, 599_999).is_none());
    }
    #[test]
    fn no_flat_or_missing_data() {
        let mut data = sample();
        data.drain(120..124);
        assert!(forecast(&data, 300_000, 300_000, 600_000).is_none());
        let mut data = sample();
        data.iter_mut().for_each(|r| r.1 = Decimal::ONE);
        assert!(forecast(&data, 300_000, 300_000, 600_000).is_none());
        assert!(id(&format!("0x{}", "fa".repeat(31))).is_ok());
    }
    #[test]
    fn scores() {
        let mut s = Sample::default();
        s.add(0.75, 0.5, true);
        assert_eq!(s.report()["bss"], 0.75);
        assert!(Sample::default().report().is_null());
    }

    #[test]
    fn labels_only_affect_scoring() {
        let start = 1800000000000_i64;
        let market = format!("0x{}", "10".repeat(32));
        let mut rows = String::new();
        for t in 0..=300 {
            let ts = start - 300000 + t * 1000;
            rows.push_str(&format!(
                "{}\n",
                json!({"kind":"oracle","ms":ts,"ts":ts,"stream":"btc/usd","price":10000+t%2})
            ));
        }
        rows.push_str(&format!("{}\n",json!({"kind":"quote","ms":start+100,"ts":start,
      "market":market,"stream":"btc/usd","rule":"chainlink_spot_up_gte_open","start":start,"end":start+300000,
      "up_bid":0.44,"up_ask":0.46,"down_bid":0.54,"down_ask":0.56,"bid_size":20,"ask_size":15})));
        let before = read(rows.as_bytes(), false).unwrap();
        rows.push_str(
            &json!({"kind":"settled","ms":start+301000,"market":market,"up":true}).to_string(),
        );
        let after = read(rows.as_bytes(), true).unwrap();
        assert_eq!(before.signals.len(), 1);
        assert_eq!(before.signals[0].p, after.signals[0].p);
        assert_eq!(after.points[0].base, 0.5);
        assert_eq!(after.outcomes.get(&market), Some(&true));
    }
}
