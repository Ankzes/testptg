#!/usr/bin/env python3
"""Bounded automatic public-data qualification and single-symbol Rust paper run."""
import argparse
import concurrent.futures
import hashlib
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time

SYMBOL = re.compile(r'[A-Z0-9]{1,36}USDT\Z')
ROOT = Path(__file__).resolve().parent


def dec(value):
    n = Decimal(str(value))
    if not n.is_finite():
        raise ValueError('non-finite decimal')
    return n


def safe_env():
    env = dict(os.environ)
    for key in ('MEXC_API_KEY', 'MEXC_API_SECRET'):
        env.pop(key, None)
    env['RUST_LOG'] = 'warn'
    env['TOKIO_WORKER_THREADS'] = '1'
    return env


def run_public(binary, args, timeout):
    p = subprocess.run([str(binary), *map(str, args)], cwd=ROOT, env=safe_env(),
                       capture_output=True, text=True, timeout=timeout, check=False)
    if p.returncode:
        raise RuntimeError(f'{args[0]} failed: {p.stderr[-1200:] or p.stdout[-1200:]}')
    return p.stdout + '\n' + p.stderr


def parse_scan(output):
    rows = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) != 5 or not SYMBOL.fullmatch(fields[0]):
            continue
        try:
            spread, net, depth, volume = map(dec, fields[1:])
        except (ValueError, InvalidOperation):
            continue
        if spread > 0 and depth > 0 and volume > 0:
            rows[fields[0]] = (spread, net, depth, volume)
    return rows


def stable_candidates(scans):
    common = set(scans[0]) if scans else set()
    for scan in scans[1:]:
        common.intersection_update(scan)
    # Worst snapshot net instead of maximum observed net; then worst depth.
    return sorted(common, key=lambda s: (-min(x[s][1] for x in scans),
                                         -min(x[s][2] for x in scans), s))


def parse_probe(output, symbol):
    lines = [line[len('PROBE_JSON '):] for line in output.splitlines()
             if line.startswith('PROBE_JSON ')]
    if len(lines) != 1:
        raise ValueError('expected one PROBE_JSON result')
    r = json.loads(lines[0])
    if r.get('symbol') != symbol:
        raise ValueError('probe symbol mismatch')
    return r


def estimated_net(spread, fee):
    # Two maker fills; excludes adverse selection, failed exits and real fees.
    return ((1 + spread / 10000) * (1 - fee) / (1 + fee) - 1) * 10000


def effective_fees(r, cfg):
    result = []
    for key, hint in [('maker_fee_paper','maker_public'),('taker_fee_paper','taker_public')]:
        floor = dec(cfg[key])
        public = floor if r.get(hint) is None else dec(r[hint])
        if not 0 <= public < Decimal('0.05'):
            raise ValueError(f'invalid {hint}')
        result.append(max(floor, public))
    return tuple(result)


def qualify(r, cfg, args):
    reasons = []
    try:
        if type(r['seconds']) is not int or r['seconds'] != args.probe_seconds:
            reasons.append('wrong observation duration')
        for k in ('books', 'warmed', 'buys', 'sells', 'lagged', 'resets', 'generation', 'first_update_ms', 'latest_age_ms', 'max_gap_ms'):
            if type(r.get(k)) is not int or r[k] < 0:
                raise ValueError(f'missing/invalid {k}')
        if r['books'] < args.min_books or r['warmed'] < args.min_warmed:
            reasons.append('insufficient synchronized depth updates')
        if r['buys'] < args.min_trades_per_side or r['sells'] < args.min_trades_per_side:
            reasons.append('insufficient trades on both sides')
        if r['lagged'] or r['resets'] or r['generation'] != 1:
            reasons.append('feed loss/reconnect')
        stale = min(int(cfg['stale_ms']), 2500)
        if r['max_gap_ms'] > stale or r['latest_age_ms'] > stale:
            reasons.append('stale or irregular book')
        if r['first_update_ms'] > min(10000, args.probe_seconds*1000//2):
            reasons.append('slow bootstrap')
        if r['warmed'] > r['books']:
            reasons.append('invalid update counts')
        low, med, high = map(dec, (r['p10_spread_bps'], r['median_spread_bps'], r['p90_spread_bps']))
        depth = dec(r['p10_depth_usdt'])
        if not (0 < low <= med <= high) or depth <= 0:
            raise ValueError('invalid spread/depth statistics')
        fee, _ = effective_fees(r, cfg)
        net = estimated_net(low, fee)
        if net < dec(cfg['min_net_bps']):
            reasons.append('lower-decile estimated net below threshold')
        if high > dec(cfg['max_spread_bps']):
            reasons.append('upper-decile spread exceeds threshold')
        if depth < dec(cfg['order_usdt'])*dec(cfg['min_depth_multiple']):
            reasons.append('lower-decile BBO depth insufficient')
        # Rank the lower-decile estimated edge, then number of trades.
        rank = (net, min(r['buys'],r['sells']), depth)
        return not reasons, reasons, rank
    except (KeyError, ValueError, TypeError, InvalidOperation, OverflowError) as e:
        return False, [f'incomplete metrics: {e}'], None


def validate_config(cfg):
    # Keep the original strategy config; reject malformed settings before a scan.
    for key in ('capital', 'order_usdt', 'daily_target', 'daily_stop', 'min_net_bps',
                'max_spread_bps', 'min_depth_multiple'):
        if dec(cfg[key]) <= 0:
            raise ValueError(f'{key} must be positive')
    if dec(cfg['order_usdt']) > dec(cfg['capital']) or dec(cfg['daily_stop']) > dec(cfg['capital']):
        raise ValueError('order or loss limit exceeds capital')
    for key in ('maker_fee_paper','taker_fee_paper'):
        if not 0 <= dec(cfg[key]) < Decimal('0.05'):
            raise ValueError(f'invalid {key}')
    if type(cfg['stale_ms']) is not int or not 1 <= cfg['stale_ms'] <= 60000:
        raise ValueError('invalid stale_ms')
    # No secrets are written to generated paper configs.
    if any(re.search(r'api.?key|secret|password|token', key, re.I) for key in cfg):
        raise ValueError('remove secrets from paper config')


def probe_one(binary, symbol, cfg, args):
    try:
        r = parse_probe(run_public(binary, ['probe', symbol, args.probe_seconds], args.probe_seconds + 20), symbol)
        ok, why, rank = qualify(r, cfg, args)
        return symbol, r, ok, why, rank
    except (RuntimeError, ValueError, OSError, subprocess.TimeoutExpired) as e:
        return symbol, {}, False, [str(e)], None


def pick(binary, config_path, cfg, args):
    for cycle in range(args.cycles):
        scans = []
        print(f'\n[scan cycle {cycle+1}/{args.cycles}]', flush=True)
        for i in range(3):
            scan = parse_scan(run_public(binary, ['scan', config_path], 60))
            print(f'  snapshot {i+1}: {len(scan)} eligible candidates', flush=True)
            scans.append(scan)
            if i != 2:
                time.sleep(3)
        symbols = stable_candidates(scans)[:args.candidates]
        if not symbols:
            print('  no stable REST candidates', flush=True)
        results = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = [pool.submit(probe_one, binary, s, cfg, args) for s in symbols]
            for f in concurrent.futures.as_completed(futures):
                s,r,ok,why,rank = f.result()
                print(f'  {s}: {"PASS" if ok else "REJECT"} | {json.dumps(r, ensure_ascii=False)} | {"; ".join(why)}', flush=True)
                if ok:
                    results.append((rank,s))
        if results:
            # Probe again just before starting the paper run to avoid a stale winner.
            for _, symbol in sorted(results, key=lambda x: (x[0],x[1]), reverse=True):
                s,r,ok,why,_ = probe_one(binary, symbol, cfg, args)
                print(f'  final check {s}: {"PASS" if ok else "REJECT"} | {"; ".join(why)}', flush=True)
                if ok:
                    maker, taker = effective_fees(r, cfg)
                    cfg['maker_fee_paper'] = str(maker)
                    cfg['taker_fee_paper'] = str(taker)
                    print(f'  selected paper fee assumptions: maker={maker}, taker={taker}', flush=True)
                    return s
        if cycle+1 < args.cycles:
            time.sleep(args.retry_seconds)
    return None


def paper(binary, cfg, symbol, seconds):
    run_root = ROOT/'paper-runs'
    run_root.mkdir(exist_ok=True, mode=0o700)
    run = Path(tempfile.mkdtemp(prefix=f'{symbol}-', dir=run_root))
    config = run/'config.json'
    cfg = dict(cfg, symbol=symbol)
    config.write_text(json.dumps(cfg, indent=2)+'\n')
    config.chmod(0o600)
    print(f'PAPER ONLY: {symbol}, separate state: {run}', flush=True)
    env = safe_env()
    env['RUST_LOG'] = 'info,mexc_spread::feed=info'
    env['TOKIO_WORKER_THREADS'] = '2'
    child = subprocess.Popen([str(binary),'paper',str(config)], cwd=run,
                             env=env, start_new_session=True)
    try:
        return child.wait(timeout=seconds)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        print('Stopping paper run with SIGINT; no real orders can be sent by this command.', flush=True)
        if child.poll() is None:
            try:
                os.killpg(child.pid, signal.SIGINT)
            except ProcessLookupError:
                pass
        try:
            return child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(child.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                return child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                return child.wait()


def build_verified(binary, marker):
    try:
        h = hashlib.sha256()
        with binary.open('rb') as f:
            for block in iter(lambda: f.read(1024*1024), b''):
                h.update(block)
        return h.hexdigest() == marker.read_text().split()[0]
    except (OSError, IndexError):
        return False


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config', type=Path, default=ROOT/'config.json')
    p.add_argument('--probe-seconds', type=int, default=20, choices=range(5,121), metavar='5..120')
    p.add_argument('--candidates', type=int, default=12, choices=range(1,31), metavar='1..30')
    p.add_argument('--workers', type=int, default=2, choices=(1,2,3,4))
    p.add_argument('--cycles', type=int, default=3, choices=range(1,11))
    p.add_argument('--retry-seconds', type=int, default=20, choices=range(10,301), metavar='10..300')
    p.add_argument('--min-books', type=int, default=20)
    p.add_argument('--min-warmed', type=int, default=10)
    p.add_argument('--min-trades-per-side', type=int, default=2)
    p.add_argument('--duration', type=int, default=1800, help='paper run seconds, after qualification')
    p.add_argument('--scan-only', action='store_true')
    args = p.parse_args()
    if min(args.min_books,args.min_warmed,args.min_trades_per_side,args.duration) < 1:
        p.error('thresholds and duration must be positive')
    binary = ROOT/'target/release/mexc-spread'
    if not build_verified(binary, ROOT/'.v04-build-ok'):
        p.error('run build-and-check.sh successfully first (binary checksum must match)')
    try:
        config_path = args.config.resolve()
        cfg = json.loads(config_path.read_text())
        validate_config(cfg)
        symbol = pick(binary, config_path, cfg, args)
        if symbol is None:
            print('NO TRADE: no qualified symbol. No thresholds were silently relaxed.', flush=True)
            return 3
        print(f'SELECTED: {symbol}', flush=True)
        return 0 if args.scan_only else paper(binary,cfg,symbol,args.duration)
    except (OSError, ValueError, KeyError, TypeError, InvalidOperation, RuntimeError, subprocess.TimeoutExpired) as e:
        print(f'STOP: {e}', file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130

if __name__ == '__main__':
    sys.exit(main())
