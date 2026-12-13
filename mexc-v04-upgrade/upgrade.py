#!/usr/bin/env python3
"""Create a new project from the user's repaired, formatted v0.3. Never edit it in place."""
import argparse
import re
import shutil
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent


def replace_once(text, pattern, replacement, label):
    out, n = re.subn(pattern, lambda _: replacement, text, flags=re.S)
    if n != 1:
        raise ValueError(f'{label}: expected exactly one match, got {n}. Original left untouched.')
    return out


def patch_api(s):
    # Extract the already tested rules parser so paper and scan use identical rules.
    start = re.search(r'pub\s+async\s+fn\s+rules\s*\(', s)
    end = re.search(r'pub\s+async\s+fn\s+fees\s*\(', s)
    if not start or not end or start.start() >= end.start():
        raise ValueError('api.rs: rules/fees anchors missing')
    section = s[start.start():end.start()]
    anchor = re.search(r'ensure!\s*\(\s*x\s*\[\s*"quoteAsset"\s*\]', section)
    if not anchor:
        raise ValueError('api.rs: rules parser anchor missing')
    prefix, parser = section[:anchor.start()], section[anchor.start():]
    if 'baseSizePrecision' not in parser or 'Ok(Rules' not in parser:
        raise ValueError('api.rs: unexpected rule implementation')
    # v0.3 as repaired on the VPS already has these separate checks; pristine variant too.
    old = r'ensure!\s*\(\s*tick\s*>\s*D::ZERO\s*&&\s*step\s*>\s*D::ZERO\s*&&\s*min_qty\s*>\s*D::ZERO\s*&&\s*min_notional\s*>\s*D::ZERO\s*&&\s*market_min\s*>=\s*D::ZERO\s*,\s*"bad symbol rules"\s*,?\s*\);'
    if re.search(old, parser):
        parser = replace_once(parser, old, '''ensure!(tick > D::ZERO, "invalid tick: {tick}");
        ensure!(step > D::ZERO, "invalid step: {step}");
        ensure!(min_qty >= D::ZERO, "invalid min_qty: {min_qty}");
        ensure!(min_notional > D::ZERO, "invalid min_notional: {min_notional}");
        ensure!(market_min >= D::ZERO, "invalid market_min: {market_min}");
        min_qty = min_qty.max(step);''', 'zero minimum')
    elif not re.search(r'min_qty\s*=\s*min_qty\.max\(step\)\s*;', parser):
        raise ValueError('api.rs: zero-minimum patch not recognized')
    # Fail closed on missing/unknown ST status, accepting both documented encodings.
    parser = replace_once(parser,
        r'ensure!\s*\(\s*x\s*\[\s*"st"\s*\]\s*!=\s*true\s*&&\s*x\s*\[\s*"st"\s*\]\s*!=\s*"true"\s*,\s*"special-treatment symbol rejected"\s*,?\s*\);',
        'ensure!(x["st"] == false || x["st"] == "false", "special-treatment or unknown ST status rejected");', 'ST gate')
    fee_methods = """
    fn fee_hint(x: &Value, name: &str) -> Result<Option<D>> {
        let Some(v) = x.get(name).filter(|v| !v.is_null()) else { return Ok(None); };
        let fee = dec(v)?;
        ensure!(fee >= D::ZERO && fee < d("0.05"), "invalid public fee {name}: {fee}");
        Ok(Some(fee))
    }

    pub async fn public_fee_hints(&self, symbol: &str) -> Result<(Option<D>, Option<D>)> {
        let v = self.public("/api/v3/exchangeInfo", vec![("symbol", symbol.into())]).await?;
        let x = v["symbols"].as_array().and_then(|a| a.iter().find(|x| x["symbol"].as_str() == Some(symbol))).context("symbol metadata missing")?;
        Ok((Self::fee_hint(x, "makerCommission")?, Self::fee_hint(x, "takerCommission")?))
    }
    """
    s = s[:start.start()] + prefix + 'Self::rules_from_symbol(x)\n    }\n\n    fn rules_from_symbol(x: &Value) -> Result<Rules> {\n        ' + parser + fee_methods + s[end.start():]
    start = re.search(r'pub\s+async\s+fn\s+candidates\s*\(', s)
    if not start:
        raise ValueError('api.rs: candidates anchor missing')
    sub = s[start.start():]
    # Preserve the snapshot ranker, then validate metadata in bounded batch calls.
    pattern = r'rows\.sort_by_key\(\s*\|a\|\s*std::cmp::Reverse\(a\.0\)\s*\)\s*;\s*Ok\(rows\)'
    if not re.search(pattern, sub):
        pattern = r'rows\.sort_by\(\s*\|a\s*,\s*b\|\s*b\.0\.cmp\(&a\.0\)\s*\)\s*;\s*Ok\(rows\)'
    code = '''rows.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut accepted = Vec::new();
        // Bounded metadata traffic: 5 batches of up to 20 candidates per scan.
        for chunk in rows[..rows.len().min(100)].chunks(20) {
            let symbols = chunk.iter().map(|r| r.1.as_str()).collect::<Vec<_>>().join(",");
            let meta = self.public("/api/v3/exchangeInfo", vec![("symbols", symbols)]).await?;
            let list = meta["symbols"].as_array().context("missing batched symbol rules")?;
            for row in chunk {
                let result = list.iter().find(|x| x["symbol"].as_str() == Some(row.1.as_str()))
                    .context("symbol metadata missing").and_then(|x| {
                        let rules = Self::rules_from_symbol(x)?;
                        let maker = Self::fee_hint(x, "makerCommission")?.unwrap_or(c.maker_fee_paper).max(c.maker_fee_paper);
                        let _ = Self::fee_hint(x, "takerCommission")?;
                        Ok((rules, maker))
                    });
                match result {
                    Ok((r, maker)) if r.min_notional <= c.order_usdt && r.market_min <= c.order_usdt => {
                        let net = ((D::ONE + row.2 / D::from(10000)) * (D::ONE-maker) / (D::ONE+maker) - D::ONE) * D::from(10000);
                        if net >= c.min_net_bps {
                            let mut candidate = (*row).clone();
                            candidate.0 = net;
                            accepted.push(candidate);
                        }
                    },
                    Ok(_) => tracing::debug!(symbol=%row.1, "scanner rejected: order budget below minimum"),
                    Err(e) => tracing::debug!(symbol=%row.1, error=%e, "scanner rejected: symbol rules"),
                }
            }
        }
        accepted.sort_by_key(|a| std::cmp::Reverse(a.0));
        Ok(accepted)'''
    sub = replace_once(sub, pattern, code, 'scanner final ranking')
    return s[:start.start()] + sub


def patch_feed(s, replacement):
    start = re.search(r'pub\s+async\s+fn\s+session\s*\(', s)
    end = re.search(r'#\s*\[\s*cfg\(test\)\s*\]', s)
    if not start or not end or end.start() <= start.start():
        raise ValueError('feed.rs: session/test anchors missing')
    if 'pub fn start(' not in s[:start.start()] or 'struct Envelope' not in s[:start.start()]:
        raise ValueError('feed.rs: unsupported layout')
    return s[:start.start()] + replacement.rstrip() + '\n\n' + s[end.start():]


def patch_main(s):
    # Add public-data probe before existing CLI parser, leave all other modes unchanged.
    pat = r'(?:pub\s+)?async\s+fn\s+main\s*\(\s*\)\s*->\s*(?:anyhow::)?Result\s*<\s*\(\s*\)\s*>\s*\{'
    matches = list(re.finditer(pat, s))
    if len(matches) != 1:
        raise ValueError('main.rs: unsupported main signature')
    i = matches[0].end()
    return s[:i] + '''
    {
        let args: Vec<String> = std::env::args().collect();
        if args.get(1).map(String::as_str) == Some("probe") {
            anyhow::ensure!(args.len() == 4, "usage: mexc-spread probe SYMBOL SECONDS");
            let _ = tracing_subscriber::fmt::try_init();
            return feed::probe(args[2].clone(), args[3].parse::<u64>()?).await;
        }
        // This release candidate is for paper tests; live remains in the v0.3 source,
        // but is deliberately not callable through this binary while validation is pending.
        anyhow::ensure!(args.get(1).map(String::as_str) != Some("live"), "v0.4 RC: live disabled pending VPS validation");
    }
''' + s[i:]


def patch_manifest(s):
    # Only the package version, not a dependency version.
    return replace_once(s, r'(?m)^version\s*=\s*"0\.3\.0"\s*$', 'version = "0.4.0-rc.1"', 'package version')


def validate_source(src):
    for name in ['Cargo.toml', 'src/api.rs', 'src/feed.rs', 'src/main.rs', 'src/l2.rs', 'src/model.rs', 'config.json']:
        if not (src / name).is_file():
            raise ValueError(f'not a v0.3 source tree: {name} missing')
    api = (src / 'src/api.rs').read_text()
    replay = (src / 'src/replay.rs').read_text()
    if not re.search(r'let\s+mut\s+q\s*=\s*\{', api) or not re.search(r'\.last\s*\.as_ref\s*\(\s*\)', replay):
        raise ValueError('Use the already repaired v0.3 on your VPS (Send and replay fixes required).')


def copy_and_patch(src, dest):
    src, dest = src.resolve(), dest.resolve()
    if dest.exists() or dest == src or src in dest.parents:
        raise ValueError('destination must be a new directory outside the source')
    validate_source(src)
    # Compute all transformations before copying anything.
    changed = {
        'src/api.rs': patch_api((src/'src/api.rs').read_text()) + '\n' + (HERE/'rules_tests.rs').read_text(),
        'src/feed.rs': patch_feed((src/'src/feed.rs').read_text(), (HERE/'feed_session.rs').read_text()),
        'src/main.rs': patch_main((src/'src/main.rs').read_text()),
        'Cargo.toml': patch_manifest((src/'Cargo.toml').read_text()),
    }
    dest.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix='.mexc-v04-stage-', dir=dest.parent))
    try:
        # Only known source/build assets. Do not copy previous state, credentials or logs.
        for name in ['Cargo.toml', 'Cargo.lock', 'build.rs', 'rust-toolchain.toml', 'rust-toolchain', 'src', 'tests', 'scripts', 'proto', 'protos', 'config.json']:
            p = src / name
            if not p.exists():
                continue
            if p.is_symlink():
                raise ValueError(f'symlink not copied: {name}')
            if p.is_dir():
                for child in p.rglob('*'):
                    if child.is_symlink():
                        raise ValueError(f'symlink not copied: {child}')
                shutil.copytree(p, stage/name, ignore=shutil.ignore_patterns('*.bak*', '*.log', '__pycache__', '.env*', '*secret*', '*credential*'))
            else:
                shutil.copy2(p, stage/name)
        for name, content in changed.items():
            (stage/name).write_text(content)
        for name in ['auto_paper.py', 'README-RU.md', 'AUDIT.md', 'build-and-check.sh']:
            shutil.copy2(HERE/name, stage/name)
        stage.rename(dest)
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise
    print(f'Created {dest}; original unchanged. Run build-and-check.sh next.')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source', type=Path, default=Path('/root/mexc-spread-rs'))
    p.add_argument('--dest', type=Path, default=Path('/root/mexc-spread-rs-v04'))
    args = p.parse_args()
    try:
        copy_and_patch(args.source, args.dest)
    except (OSError, ValueError) as e:
        sys.exit(f'UPGRADE STOPPED: {e}')

if __name__ == '__main__':
    main()
