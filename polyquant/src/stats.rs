//! Анализ закрытых циклов. Денежные расчёты и решения о сделках сюда не входят.
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};

pub struct Observation {
    /// Время закрытия в миллисекундах Unix.
    pub ms: i64,
    pub market: String,
    /// Общий фактор риска (например, событие или базовый актив).
    pub group: String,
    pub pnl: f64,
}

const DAY: i64 = 86_400_000;
const MIN_CLUSTERS: f64 = 30.0;

#[derive(Default, Clone, Copy)]
struct Bucket {
    count: usize,
    sum: f64,
}

impl Bucket {
    fn add(&mut self, pnl: f64) {
        self.sum += pnl;
        self.count += 1;
    }
}

fn variance(xs: &[f64], mean: f64) -> f64 {
    xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (xs.len() - 1) as f64
}

// Двусторонний нормальный порог с поправкой Бонферрони.
fn critical(trials: usize) -> f64 {
    let (mut lo, mut hi) = (0., 12.);
    for _ in 0..55 {
        let mid = (lo + hi) / 2.;
        if libm::erfc(mid * std::f64::consts::FRAC_1_SQRT_2) > 0.05 / trials as f64 {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    hi
}

// Однофакторная кластерная оценка дисперсии среднего с поправкой G/(G−1).
fn cluster<K>(map: &BTreeMap<K, Bucket>, mean: f64, n: f64) -> (f64, f64) {
    let g = map.len() as f64;
    let mut squares = 0.;
    let mut weights = 0.;
    for cell in map.values() {
        let weight = cell.count as f64 / n;
        weights += weight * weight;
        squares += (cell.sum / n - weight * mean).powi(2);
    }
    (
        1. / weights,
        if g > 1. { squares * g / (g - 1.) } else { 0. },
    )
}

// Детерминированный круговой bootstrap блоков последовательных активных дней.
// Переиспользуем суммы по блокам, не копируем отдельные исполнения.
fn bootstrap(days: &BTreeMap<i64, Bucket>) -> Option<Value> {
    let n = days.len();
    let width = 7;
    let draws = n.div_ceil(width);
    let reps = 4096.min(2_000_000 / draws.max(1));
    if n < 10 * width || reps < 1000 {
        return None;
    }
    let daily: Vec<_> = days.values().collect();
    let mut blocks = Vec::with_capacity(n);
    for start in 0..n {
        let mut block = Bucket::default();
        for offset in 0..width {
            let item = daily[(start + offset) % n];
            block.count += item.count;
            block.sum += item.sum;
        }
        blocks.push(block);
    }
    let mut state = 0xb01d_a11d_1181_3141_u64;
    let mut means = Vec::with_capacity(reps);
    for _ in 0..reps {
        let mut total = Bucket::default();
        for _ in 0..draws {
            // xorshift64* применяется только для воспроизводимой ресэмплизации.
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let index = state.wrapping_mul(2685821657736338717) % n as u64;
            let block = blocks[index as usize];
            total.count += block.count;
            total.sum += block.sum;
        }
        means.push(total.sum / total.count as f64);
    }
    means.sort_unstable_by(f64::total_cmp);
    let tail = reps / 40;
    Some(json!({"active_days_per_block":width,"reps":reps,
        "unadjusted_ev_ci95":[means[tail],means[reps-1-tail]]}))
}

fn distribution(data: &[&Observation], z: f64) -> Value {
    if data.is_empty() {
        return json!({"cycles":0,"inference":null});
    }
    let mut days = BTreeMap::<_, Bucket>::new();
    let mut markets = BTreeMap::<_, Bucket>::new();
    let mut groups = BTreeMap::<_, Bucket>::new();
    let mut pnls = Vec::with_capacity(data.len());
    let (mut pnl, mut gross, mut loss, mut peak, mut dd) = (0., 0., 0., 0_f64, 0_f64);
    for row in data {
        days.entry(row.ms.div_euclid(DAY)).or_default().add(row.pnl);
        markets.entry(&row.market).or_default().add(row.pnl);
        groups.entry(&row.group).or_default().add(row.pnl);
        pnls.push(row.pnl);
        pnl += row.pnl;
        gross += row.pnl.max(0.);
        loss += (-row.pnl).max(0.);
        peak = peak.max(pnl);
        dd = dd.max(peak - pnl);
    }
    let n = pnls.len() as f64;
    let mean = pnl / n;
    let (d, vd) = cluster(&days, mean, n);
    let (m, vm) = cluster(&markets, mean, n);
    let (g, vg) = cluster(&groups, mean, n);
    let s2 = if data.len() > 1 {
        variance(&pnls, mean)
    } else {
        0.
    };
    let v = (s2 / n).max(vd).max(vm).max(vg);
    let enough = d.min(m).min(g) + 1e-9 >= MIN_CLUSTERS;
    let inference = (enough && v.is_finite() && v > 0. && s2 > 0.).then(|| {
        let se = v.sqrt();
        let delta = 0.01;
        let required = ((z + 0.84162123357) / delta).powi(2) * n * v;
        json!({"se":se, "effective_cycles":(s2/v).clamp(1., n), "t_vs_zero":mean/se,
        "ev_ci95_bonferroni":[mean-z*se,mean+z*se],
        "target_ev_usd":delta,"cycles_for_power80_approx":required.ceil()})
    });
    let daily_ratio = if days.len() >= 32
        && days.last_key_value().unwrap().0 - days.first_key_value().unwrap().0 + 1
            == days.len() as i64
    {
        // Отсекаем обе границы наблюдения (возможные неполные сутки).
        let xs: Vec<_> = days
            .values()
            .skip(1)
            .take(days.len() - 2)
            .map(|d| d.sum)
            .collect();
        let avg = xs.iter().sum::<f64>() / xs.len() as f64;
        let sd = variance(&xs, avg).sqrt();
        (sd > 0.).then(|| avg / sd)
    } else {
        None
    };
    pnls.sort_unstable_by(f64::total_cmp);
    let tail = data.len().div_ceil(20);
    json!({
        "cycles":data.len(),"closed_pnl_usd":pnl,"ev_per_cycle_usd":mean,
        "profit_factor":(loss>0.).then(||gross/loss),"closed_max_drawdown_usd":dd,
        "worst_cycle_usd":pnls[0],
        "mean_worst_5pct_usd":(data.len()>=20).then(||pnls[..tail].iter().sum::<f64>() / tail as f64),
        "active_days":days.len(),"markets":markets.len(),"groups":groups.len(),
        "effective_clusters":{"days":d,"markets":m,"groups":g},
        "daily_pnl_mean_over_sd":daily_ratio,
        "inference":inference,"bootstrap":bootstrap(&days)
    })
}

/// Вызывающий код отделяет финальный holdout до передачи данных.
/// Для одной серии передавайте один режим, одну стратегию и одну конфигурацию.
pub fn summarize(rows: &[Observation], trials: usize) -> Value {
    if trials == 0
        || rows
            .iter()
            .any(|r| !r.pnl.is_finite() || r.market.trim().is_empty() || r.group.trim().is_empty())
    {
        return json!({"error":"invalid_observation_or_trials"});
    }
    let mut sorted: Vec<_> = rows.iter().collect();
    sorted.sort_by_key(|r| r.ms);
    let z = critical(trials);
    let mut folds = Vec::new();
    if let (Some(first), Some(last)) = (sorted.first(), sorted.last()) {
        let start = first.ms.div_euclid(DAY);
        let span = last.ms.div_euclid(DAY) - start + 1;
        if span >= 60 {
            let mut seen = HashSet::new();
            let mut history_end = 0;
            for step in 5..10 {
                let from = start + span * step / 10;
                let to = start + span * (step + 1) / 10;
                let i = sorted.partition_point(|r| r.ms.div_euclid(DAY) < from);
                let j = sorted.partition_point(|r| r.ms.div_euclid(DAY) < to);
                seen.extend(sorted[history_end..i].iter().map(|r| &r.market));
                history_end = i;
                let test = &sorted[i..j];
                let overlap = test.iter().filter(|r| seen.contains(&r.market)).count();
                folds.push(
                    json!({"from_utc_day":from,"until_utc_day":to,"prior_cycles":i,
                    "cycles_in_seen_markets":overlap,"test":distribution(test,z)}),
                );
            }
        }
    }
    json!({"trials":trials, "sample":distribution(&sorted,z),"chronological_folds":folds})
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(day: i64, pnl: f64) -> Observation {
        Observation {
            ms: day * DAY,
            market: day.to_string(),
            group: day.to_string(),
            pnl,
        }
    }
    #[test]
    fn closed_drawdown_sorts_and_empty_is_not_evidence() {
        assert_eq!(summarize(&[], 1)["sample"]["cycles"], 0);
        let s = summarize(&[row(2, -3.), row(1, 2.), row(0, -1.)], 1);
        assert_eq!(s["sample"]["closed_max_drawdown_usd"], 3.);
        assert_eq!(s["sample"]["profit_factor"], 0.5);
        assert!(s["sample"]["inference"].is_null());
        assert!(summarize(&[row(1, f64::NAN)], 1)["error"].is_string());
    }
    #[test]
    fn dependent_fills_do_not_create_independent_evidence() {
        let mut data: Vec<_> = (0..100)
            .flat_map(|day| (0..10).map(move |_| row(day, (day % 2) as f64)))
            .collect();
        let a = summarize(&data, 1);
        let b = summarize(&data, 21);
        let eff = a["sample"]["inference"]["effective_cycles"]
            .as_f64()
            .unwrap();
        assert!((95.0..101.).contains(&eff));
        assert!(critical(21) > critical(1));
        assert!((critical(1) - 1.96).abs() < 0.001);
        assert_eq!(a["sample"]["bootstrap"], b["sample"]["bootstrap"]);
        assert_eq!(a["chronological_folds"][0]["prior_cycles"], 500);
        assert_eq!(a["chronological_folds"][4]["test"]["cycles"], 100);
        for r in &mut data {
            r.group = "BTC".into();
        }
        assert!(summarize(&data, 1)["sample"]["inference"].is_null());
    }
}
