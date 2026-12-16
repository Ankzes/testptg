use crate::Market;

pub(crate) const STREAMS: [&str; 4] = ["btc/usd", "eth/usd", "sol/usd", "xrp/usd"];

pub(crate) fn contract(m: &Market) -> Option<(&'static str, i64)> {
    if !m.up_down {
        return None;
    }
    let mut parts = m.slug.split('-');
    let symbol = parts.next()?;
    let (name, stream) = match symbol {
        "btc" => ("bitcoin", STREAMS[0]),
        "eth" => ("ethereum", STREAMS[1]),
        "sol" => ("solana", STREAMS[2]),
        "xrp" => ("xrp", STREAMS[3]),
        _ => return None,
    };
    if parts.next()? != "updown" {
        return None;
    }
    let period = match parts.next()? {
        "5m" => 300000,
        "15m" => 900000,
        _ => return None,
    };
    let start = parts.next()?.parse::<i64>().ok()?.checked_mul(1000)?;
    if parts.next().is_some()
        || start < 1_500_000_000_000
        || start % period != 0
        || start.checked_add(period)? != m.end
    {
        return None;
    }
    let text = m
        .rules
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
        .replace(['“', '”'], "\"");
    let rule = format!(
        r#"this market will resolve to "up" if the {name} price at the end of the time range specified in the title is greater than or equal to the price at the beginning of that range. otherwise, this market will resolve to "down". the resolution source for this market is chainlink, specifically the {stream} data stream"#
    );
    let tail = text.strip_prefix(&rule)?;
    let link = format!(" available at https://data.chain.link/streams/{symbol}-usd");
    let tail = tail.strip_prefix(&link).unwrap_or(tail);
    if tail != "."
        && tail
            != ". please note that this market is about the price according to the chainlink data stream, not according to other sources or spot markets."
    {
        return None;
    }
    Some((stream, start))
}
pub fn verified(m: &Market) -> bool {
    contract(m).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_chainlink_rule_only() {
        let demo: serde_json::Value = serde_json::from_str(
            include_str!("../fixtures/demo.jsonl")
                .lines()
                .next()
                .unwrap(),
        )
        .unwrap();
        let mut m: Market = serde_json::from_value(demo["data"][0].clone()).unwrap();
        assert_eq!(contract(&m), Some(("btc/usd", 1800000000000)));
        m.end += 1;
        assert!(!verified(&m));
        m.end -= 1;
        let original = m.rules.clone();
        for rule in [
            original.replace("BTC/USD", "ETH/USD"),
            original.replace("greater than or equal to", "greater than"),
            format!("{original} Use 60s TWAP."),
        ] {
            m.rules = rule;
            assert!(!verified(&m));
        }
    }
}
