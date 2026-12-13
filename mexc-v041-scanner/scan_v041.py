#!/usr/bin/env python3
"""Activity-first public scanner for the existing MEXC v0.4 RC1 binary. PAPER only."""
import argparse
import concurrent.futures
from collections import Counter
from dataclasses import dataclass
from decimal import Decimal as D, InvalidOperation
import json
from pathlib import Path
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

# Existing tested launcher: no edits to Rust, live code, state or original config.
import auto_paper as base

ROOT = Path(__file__).resolve().parent
ENDPOINTS = {'/api/v3/defaultSymbols', '/api/v3/exchangeInfo', '/api/v3/ticker/24hr',
             '/api/v3/ticker/bookTicker', '/api/v3/trades', '/api/v3/time'}
MAX_BYTES = 16 * 1024 * 1024


class StopScan(RuntimeError):
    pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Public:
    def __init__(self):
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        self.next_request = 0.0

    def get(self, path, **params):
        if path not in ENDPOINTS:
            raise StopScan('endpoint not on public GET allowlist')
        time.sleep(max(0, self.next_request - time.monotonic()))
        self.next_request = time.monotonic() + 0.35
        url = 'https://api.mexc.com' + path
        if params:
            url += '?' + urllib.parse.urlencode(params)
        try:
            with self.opener.open(urllib.request.Request(url, method='GET', headers={'Accept': 'application/json'}), timeout=8) as resp:
                data = resp.read(MAX_BYTES + 1)
            if len(data) > MAX_BYTES:
                raise StopScan(f'{path}: response too large')
            value = json.loads(data)
        except urllib.error.HTTPError as e:
            raise StopScan(f'{path}: HTTP {e.code}; scan stopped, no retry') from None
        except (OSError, ValueError) as e:
            raise StopScan(f'{path}: {e}') from None
        if isinstance(value, dict) and 'code' in value and str(value['code']) not in ('0', '200'):
            raise StopScan(f'{path}: exchange error code {value["code"]}')
        return value


def number(x):
    return base.dec(x)


def array(v, name):
    if not isinstance(v, list) or not v:
        raise StopScan(f'{name}: missing or empty array')
    return v


def index(rows, name):
    result = {}
    for r in array(rows, name):
        if not isinstance(r, dict) or not isinstance(r.get('symbol'), str):
            raise StopScan(f'{name}: malformed row')
        if r['symbol'] in result:
            raise StopScan(f'{name}: duplicate symbol {r["symbol"]}')
        result[r['symbol']] = r
    return result


def is_tokenized(meta):
    # ID 56 was observed with Tokenized Stocks in the user's exchangeInfo.
    plates = meta.get('conceptPlates') or []
    ids = meta.get('conceptPlateIds') or []
    if not isinstance(plates, list) or not isinstance(ids, list):
        return True  # unknown classification: skip by default
    return any('tokenized' in str(x).lower() and ('stock' in str(x).lower() or 'equity' in str(x).lower()) for x in plates) or any(str(x) == '56' for x in ids)


def fee_hint(meta, name, floor, required=False):
    v = meta.get(name)
    if v is None:
        if required:
            raise ValueError(f'missing {name}')
        return floor
    v = number(v)
    if not D(0) <= v < D('0.05'):
        raise ValueError(f'invalid {name}')
    return max(v, floor)


@dataclass(frozen=True)
class Candidate:
    symbol: str
    spread: D
    net: D
    depth: D
    volume: D
    maker: D
    taker: D


def discover(allowed, metadata, volumes, books, cfg, args):
    counts = Counter()
    result = []
    for symbol in sorted(set(allowed)):
        if not isinstance(symbol, str) or not base.SYMBOL.fullmatch(symbol):
            continue
        m, b, v = metadata.get(symbol), books.get(symbol), volumes.get(symbol)
        if not m or not b or not v:
            counts['missing_market_data'] += 1
            continue
        if (m.get('quoteAsset') != 'USDT' or m.get('isSpotTradingAllowed') is not True
                or str(m.get('status')) not in ('1', 'ENABLED')
                or (m.get('st') is not False and m.get('st') != 'false')
                or ('tradeSideType' in m and str(m['tradeSideType']) != '1')
                or not isinstance(m.get('orderTypes'), list)
                or not all(isinstance(t, str) for t in m['orderTypes'])
                or not {'LIMIT_MAKER', 'MARKET'}.issubset(m['orderTypes'])):
            counts['symbol_rules'] += 1
            continue
        if not args.include_tokenized and is_tokenized(m):
            counts['tokenized_stocks'] += 1
            continue
        if symbol.endswith(('2LUSDT','2SUSDT','3LUSDT','3SUSDT','5LUSDT','5SUSDT')):
            counts['leveraged_tokens'] += 1
            continue
        try:
            volume = number(v['quoteVolume'])
            if volume < args.min_volume:
                counts['volume'] += 1
                continue
            bid, ask, bq, aq = (number(b[k]) for k in ('bidPrice','askPrice','bidQty','askQty'))
            if not (0 < bid < ask and bq > 0 and aq > 0):
                raise ValueError('bad BBO')
            depth = min(bid*bq, ask*aq)
            spread = (ask-bid)/bid*10000
            if depth < number(cfg['order_usdt'])*number(cfg['min_depth_multiple']):
                counts['depth'] += 1
                continue
            maker = fee_hint(m, 'makerCommission', number(cfg['maker_fee_paper']), args.public_maker)
            taker = fee_hint(m, 'takerCommission', number(cfg['taker_fee_paper']))
            min_qty = number(m['baseSizePrecision'])
            min_notional = number(m['quoteAmountPrecision'])
            market_min = number(m.get('quoteAmountPrecisionMarket', min_notional))
            budget = number(cfg['order_usdt'])
            if not (min_qty >= 0 and min_notional > 0 and market_min >= 0
                    and max(min_qty*bid, min_notional, market_min)*(1+maker) <= budget):
                counts['minimum_order'] += 1
                continue
            net = base.estimated_net(spread, maker)
            if net < number(cfg['min_net_bps']) or spread > number(cfg['max_spread_bps']):
                counts['edge'] += 1
                continue
            result.append(Candidate(symbol, spread, net, depth, volume, maker, taker))
        except (KeyError, TypeError, ValueError, InvalidOperation, OverflowError, ZeroDivisionError):
            counts['invalid_values'] += 1
    return result, counts


def shortlist(candidates, limit):
    # Spend most of the budget on high-volume symbols; the remainder samples
    # narrower eligible spreads instead of only the widest, illiquid quotes.
    if not candidates or limit <= 0:
        return []
    volume = sorted(candidates, key=lambda x: (-x.volume, -x.depth, x.symbol))
    first = volume[:(limit*2+2)//3]
    seen = {x.symbol for x in first}
    remaining = sorted((x for x in candidates if x.symbol not in seen), key=lambda x: (x.spread, -x.volume, x.symbol))
    return first + remaining[:max(0, limit-len(first))]


def activity(rows, now_ms, window_ms=120000):
    if not isinstance(rows, list) or len(rows) > 100:
        raise ValueError('invalid recent trades response')
    buys = sells = 0
    latest = None
    buy_quote = sell_quote = D(0)
    for row in rows:
        if not isinstance(row, dict):
            continue
        try:
            t = row['time']
            side = row['isBuyerMaker']
            if type(t) is not int or type(side) is not bool or not 0 < t <= now_ms+2000:
                continue
            age = max(0, now_ms-t)
            if age > window_ms:
                continue
            price, qty = number(row['price']), number(row['qty'])
            if price <= 0 or qty <= 0:
                continue
            latest = age if latest is None else min(age, latest)
            if side:  # buyer maker => aggressive seller
                sells += 1
                sell_quote += price*qty
            else:
                buys += 1
                buy_quote += price*qty
        except (KeyError, TypeError, ValueError, InvalidOperation, OverflowError):
            continue
    return buys, sells, latest, min(buy_quote, sell_quote)


def activity_rank(a, c):
    buys, sells, age, flow = a
    return (min(buys,sells), buys+sells, flow, -age, c.volume, c.net)


def probe(binary, symbol, cfg, args):
    # Reuse the exact RC1 Rust engine and strict qualification, but expose causes.
    env = base.safe_env()
    env['RUST_LOG'] = 'warn,mexc_spread::feed=debug'
    try:
        p = subprocess.run([str(binary), 'probe', symbol, str(args.probe_seconds)], cwd=ROOT, env=env,
                           capture_output=True, text=True, timeout=args.probe_seconds+25, check=False)
        output = p.stdout + '\n' + p.stderr
        diag = [x for x in output.splitlines() if not x.startswith('PROBE_JSON ') and any(k in x.lower() for k in ('warn','error','reconnect','snapshot','synchronized','inactive','rate-limit','ws response'))][-8:]
        if any(s in output for s in ('HTTP 429', 'HTTP 418', 'rate-limit cooldown')):
            raise StopScan('Rust probe rate-limited; stop scan')
        if p.returncode:
            return {}, False, [f'probe exit {p.returncode}'], None, diag
        r = base.parse_probe(output, symbol)
        if args.public_maker and r.get('maker_public') is None:
            return r, False, ['missing public maker fee; no zero assumption'], None, diag
        ok, why, rank = base.qualify(r, cfg, args)
        if not r.get('books'):
            why = ['no synchronized L2 published (not proof of absent market updates)'] + why
        elif r.get('latest_age_ms') is None:
            why = ['book unavailable/stale at end of probe'] + why
        if ok:
            # Rank actual trade activity before theoretical edge.
            rank = (min(r['buys'],r['sells']), r['buys']+r['sells'], r['books'], rank[0], rank[2])
        return r, ok, why, rank, diag
    except (OSError, ValueError, subprocess.TimeoutExpired) as e:
        return {}, False, [str(e)], None, []


def show(symbol, r, ok, why, diag):
    print(f'  {symbol}: {"PASS" if ok else "REJECT"} | books={r.get("books")} buy={r.get("buys")} sell={r.get("sells")} '
          f'gap={r.get("max_gap_ms")} age={r.get("latest_age_ms")} spread_bps={r.get("median_spread_bps")} | {"; ".join(why)}', flush=True)
    for line in diag:
        print('    '+line, flush=True)


def pick(api, binary, cfg, args):
    for cycle in range(args.cycles):
        print(f'\n[activity-first scan {cycle+1}/{args.cycles}]', flush=True)
        raw = api.get('/api/v3/defaultSymbols')
        allowed = array(raw.get('data') if isinstance(raw,dict) else None, 'defaultSymbols')
        if not all(isinstance(s,str) for s in allowed):
            raise StopScan('invalid defaultSymbols entries')
        raw_meta = api.get('/api/v3/exchangeInfo')
        meta = index(raw_meta.get('symbols') if isinstance(raw_meta,dict) else None, 'exchangeInfo')
        volumes = index(api.get('/api/v3/ticker/24hr'), 'ticker/24hr')
        books = index(api.get('/api/v3/ticker/bookTicker'), 'bookTicker')
        candidates, counts = discover(allowed, meta, volumes, books, cfg, args)
        print(f'  eligible snapshot={len(candidates)} excluded={dict(counts)}', flush=True)
        pre = shortlist(candidates, args.precheck)
        active = []
        # Align the recent-trades clock to the exchange rather than trusting VPS wall clock.
        start = time.monotonic()
        server = api.get('/api/v3/time')
        t0 = server.get('serverTime') if isinstance(server,dict) else None
        if type(t0) is not int or t0 <= 0:
            raise StopScan('invalid server clock')
        anchor = (start+time.monotonic())/2
        for i,c in enumerate(pre,1):
            raw_trades = api.get('/api/v3/trades', symbol=c.symbol, limit=100)
            now = t0 + int((time.monotonic()-anchor)*1000)
            a = activity(raw_trades, now)
            b,s,age,flow = a
            ok = b >= 2 and s >= 2 and b+s >= 6 and age is not None and age <= 20000
            print(f'  activity {i}/{len(pre)} {c.symbol}: buy={b} sell={s} last_ms={age} net_bps={c.net:.2f} {"PASS" if ok else "SKIP"}', flush=True)
            if ok:
                active.append((activity_rank(a,c),c))
        active.sort(key=lambda x:(x[0],x[1].symbol), reverse=True)
        print(f'  active candidates={len(active)}; probing up to {args.candidates}', flush=True)
        selected = [c for _,c in active[:args.candidates]]
        passed = []
        # Batches bound simultaneous requests and stop scheduling if a probe rate-limits.
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
            for i in range(0,len(selected),args.workers):
                futures = {pool.submit(probe,binary,c.symbol,cfg,args):c for c in selected[i:i+args.workers]}
                for f in concurrent.futures.as_completed(futures):
                    c = futures[f]
                    r,ok,why,rank,diag = f.result()
                    show(c.symbol,r,ok,why,diag)
                    if ok:
                        passed.append((rank,c.symbol))
                if len(passed) >= 2:
                    break  # adequate choices, avoid wasting VPS time
        for _,symbol in sorted(passed, reverse=True):
            r,ok,why,_,diag = probe(binary,symbol,cfg,args)
            print('  final recheck:', flush=True)
            show(symbol,r,ok,why,diag)
            if ok:
                maker,taker = base.effective_fees(r,cfg)
                cfg['maker_fee_paper'],cfg['taker_fee_paper'] = str(maker),str(taker)
                return symbol
        if cycle+1 < args.cycles:
            time.sleep(args.retry_seconds)
    return None


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',type=Path,default=ROOT/'config.json')
    p.add_argument('--public-maker',action='store_true',help='Paper only: explicit zero floor, actual public maker fee required; account fee not verified')
    p.add_argument('--include-tokenized',action='store_true')
    p.add_argument('--min-volume',type=number,default=D('100000'))
    p.add_argument('--precheck',type=int,choices=range(1,81),default=60,metavar='1..80')
    p.add_argument('--candidates',type=int,choices=range(1,31),default=12,metavar='1..30')
    p.add_argument('--workers',type=int,choices=(1,2),default=2)
    p.add_argument('--probe-seconds',type=int,choices=range(20,121),default=35,metavar='20..120')
    p.add_argument('--cycles',type=int,choices=range(1,6),default=1,metavar='1..5')
    p.add_argument('--retry-seconds',type=int,choices=range(20,301),default=30,metavar='20..300')
    p.add_argument('--duration',type=int,choices=range(1,3601),default=600,metavar='1..3600')
    p.add_argument('--paper',action='store_true',help='Run isolated virtual trading only after qualification')
    args = p.parse_args()
    args.min_books,args.min_warmed,args.min_trades_per_side = 20,10,2
    if args.min_volume <= 0:
        p.error('min-volume must be positive')
    binary = ROOT/'target/release/mexc-spread'
    if not base.build_verified(binary,ROOT/'.v04-build-ok'):
        p.error('existing v0.4 build gate missing or checksum mismatch; run build-and-check.sh')
    try:
        cfg = json.loads(args.config.read_text())
        base.validate_config(cfg)
        cfg = dict(cfg)
        if args.public_maker:
            cfg['maker_fee_paper'] = '0'
            print('PAPER ASSUMPTION: public maker fee required, account fee unknown; original config unchanged',flush=True)
        print(f'SCAN settings: min_net_bps={cfg["min_net_bps"]} max_spread_bps={cfg["max_spread_bps"]} maker_floor={cfg["maker_fee_paper"]} taker_floor={cfg["taker_fee_paper"]}',flush=True)
        symbol = pick(Public(),binary,cfg,args)
        if symbol is None:
            print('NO TRADE: no qualified symbol. No thresholds silently relaxed.',flush=True)
            return 3
        print(f'SELECTED: {symbol} | PAPER fees maker={cfg["maker_fee_paper"]} taker={cfg["taker_fee_paper"]}',flush=True)
        return base.paper(binary,cfg,symbol,args.duration) if args.paper else 0
    except (OSError, ValueError, KeyError, TypeError, InvalidOperation, RuntimeError, subprocess.TimeoutExpired) as e:
        print(f'STOP: {e}',file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == '__main__':
    sys.exit(main())
