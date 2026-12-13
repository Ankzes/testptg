#!/usr/bin/env python3
"""MEXC v0.4.2: paper-first market discovery, uses the verified v0.4 RC1 Rust binary."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal as D, InvalidOperation, ROUND_DOWN
import json
from pathlib import Path
import subprocess
import sys
import time
import scan_v041 as old

base = old.base
ROOT = Path(__file__).resolve().parent
BAD = (KeyError, TypeError, ValueError, InvalidOperation, OverflowError, ZeroDivisionError)

@dataclass(frozen=True)
class Market:
    symbol: str
    spread: D
    net: D
    depth: D
    volume: D
    maker: D
    taker: D
    count: D


def paper_config(config, min_net=D('1')):
    # Separate research profile; never rewrite original config or account settings.
    base.validate_config(config)
    if not D('0.1') <= min_net <= D('12'):
        raise ValueError('paper min-net must be 0.1..12 bps')
    cfg = dict(config)
    cfg['min_net_bps']=str(min_net)
    # Public maker fee overrides the configured fallback when available. Keep taker floor, queue,
    # risk limits, paper latency, and stale-book checks; do not fabricate fills.
    base.validate_config(cfg)
    return cfg


def paper_maker(value, cfg):
    # Use public estimate when present, otherwise the original configured fee.
    fee=base.dec(cfg['maker_fee_paper']) if value is None else base.dec(value)
    if not 0 <= fee < D('0.05'): raise ValueError('invalid maker fee')
    return fee


def positive_or_zero(value):
    try:
        return max(D(0), base.dec(value))
    except BAD:
        return D(0)


def discover(allowed, meta, volumes, books, cfg):
    result, counts = [], Counter()
    budget = base.dec(cfg['order_usdt'])
    stop_fraction = base.dec(cfg.get('position_stop_bps', 0)) / 10000
    for s in sorted(set(allowed)):
        if not isinstance(s, str) or not base.SYMBOL.fullmatch(s):
            counts['not_usdt'] += 1
            continue
        m, b = meta.get(s), books.get(s)
        if not m or not b:
            counts['missing_metadata_or_bbo'] += 1
            continue
        # Same necessary rules as Rust; full precision check still done by probe.
        types = m.get('orderTypes')
        if (m.get('quoteAsset') != 'USDT' or m.get('isSpotTradingAllowed') is not True
            or str(m.get('status')) not in ('1','ENABLED')
            or (m.get('st') is not False and m.get('st') != 'false')
            or ('tradeSideType' in m and str(m['tradeSideType']) != '1')
            or not isinstance(types, list) or not all(isinstance(t,str) for t in types)
            or not {'LIMIT_MAKER','MARKET'}.issubset(types)):
            counts['symbol_rules'] += 1
            continue
        if old.is_tokenized(m) or s.endswith(('2LUSDT','2SUSDT','3LUSDT','3SUSDT','5LUSDT','5SUSDT')):
            counts['tokenized_or_leveraged'] += 1
            continue
        try:
            bid,ask,bq,aq = (base.dec(b[k]) for k in ('bidPrice','askPrice','bidQty','askQty'))
            if not (0 < bid < ask and bq > 0 and aq > 0):
                raise ValueError('bad BBO')
            maker = paper_maker(m.get('makerCommission'),cfg)
            taker = old.fee_hint(m,'takerCommission',base.dec(cfg['taker_fee_paper']))
            p = m['baseAssetPrecision']
            if type(p) is not int or not 0 <= p <= 18:
                raise ValueError('bad quantity precision')
            step = D(1).scaleb(-p)
            minimum = base.dec(m['baseSizePrecision'])
            minq = base.dec(m['quoteAmountPrecision'])
            minmarket = base.dec(m.get('quoteAmountPrecisionMarket',minq))
            if minimum < 0 or minq <= 0 or minmarket < 0:
                raise ValueError('bad minimum')
            filters = m.get('filters') or []
            if not isinstance(filters,list):
                raise ValueError('bad filters')
            for f in filters:
                if f['filterType']=='LOT_SIZE':
                    st = base.dec(f['stepSize'])
                    if st > 0: step = st
                    minimum = max(minimum,base.dec(f['minQty']))
                elif f['filterType'] in ('MIN_NOTIONAL','NOTIONAL'):
                    minq = max(minq,base.dec(f['minNotional']))
            # Maker BUY joins the bid. Allow for the stop price when checking
            # minimum exit notional, matching Rust entry_at.
            qty = (budget/(bid*(1+maker))/step).to_integral_value(rounding=ROUND_DOWN)*step
            if qty < max(step,minimum) or qty*bid*(1-stop_fraction) < max(minq,minmarket):
                counts['budget'] += 1
                continue
            depth = min(bid*bq,ask*aq)
            spread = (ask-bid)/bid*10000
            net = base.estimated_net(spread,maker)
            v = volumes.get(s) or {}
            # Missing daily stats aren't a rejection; recent trade probe is stronger.
            volume = positive_or_zero(v.get('quoteVolume'))
            count = positive_or_zero(v.get('count'))
            result.append(Market(s,spread,net,depth,volume,maker,taker,count))
        except BAD:
            counts['invalid_metadata'] += 1
    return result, counts


def shortlist(markets, cap, min_net, max_spread, budget):
    # No hard spread or 24h-volume gate in discovery. Reserve a place for
    # active markets with narrow spreads and one for broader spreads.
    affordable = [m for m in markets if m.depth >= budget]
    feasible = [m for m in affordable if min_net <= m.net and m.spread <= max_spread]
    # Daily count can be null on MEXC; quote turnover is the fallback.
    active = lambda m: (-m.volume,-m.count,-m.depth,m.symbol)
    groups = [sorted(feasible,key=active), sorted(feasible,key=lambda m:(m.net,-m.volume,m.symbol)),
              sorted(affordable,key=active), sorted(markets,key=active)]
    # Interleave to avoid one group monopolizing the cap; no duplicate requests.
    indices = [0]*len(groups)
    seen, out = set(), []
    while len(out)<cap:
        before = len(out)
        for i in (0,0,1,2,3):
            if len(out)>=cap: break
            g=groups[i]
            while indices[i]<len(g) and g[indices[i]].symbol in seen:
                indices[i]+=1
            if indices[i]<len(g):
                m=g[indices[i]]; indices[i]+=1
                seen.add(m.symbol); out.append(m)
        if len(out)==before: break
    return out


def entry_depth(cfg):
    # Quote-value proxy for the two q * min_depth_multiple checks in Rust.
    return base.dec(cfg['order_usdt']) * base.dec(cfg['min_depth_multiple'])


def flow_ratio(flow, depth, required):
    # Thin BBOs cannot increase the score by shrinking the denominator.
    return flow / max(depth, required)


def trade_rank(m, a, required=D(1)):
    buys,sells,age,flow = a
    # Recent data rank, not a hard gate. A one-sided interval can still be tested.
    return (age is not None and age <= 30000, bool(buys and sells),
            min(buys,sells), flow_ratio(flow,m.depth,required), buys+sells,
            -(age if age is not None else 10**9), m.volume)


def probe(binary,symbol,seconds):
    env=base.safe_env(); env['RUST_LOG']='warn,mexc_spread::feed=debug'
    try:
        p=subprocess.run([str(binary),'probe',symbol,str(seconds)],cwd=ROOT,env=env,
                         text=True,capture_output=True,timeout=seconds+25,check=False)
        text=p.stdout+'\n'+p.stderr
        if any(s in text for s in ('HTTP 429','HTTP 418','rate-limit cooldown')):
            raise old.StopScan('Rust probe rate-limited; stop instead of retrying')
        if p.returncode:
            return {},f'probe exit {p.returncode}: {text[-400:]}'
        r=base.parse_probe(text,symbol)
        diagnostics=[line for line in text.splitlines() if not line.startswith('PROBE_JSON ') and any(k in line.lower() for k in ('warn','error','reconnect','snapshot','inactive','sequence gap'))]
        return r, (' | '.join(diagnostics[-3:])[-600:] if not r.get('books') or r.get('latest_age_ms') is None else '')
    except (OSError,ValueError,subprocess.TimeoutExpired) as e:
        return {},str(e)


def classify(r, cfg, seconds):
    """TECHNICAL and STRATEGY are distinct. Neither implies a profitable market."""
    if not r: return 'UNAVAILABLE', ['probe failed'],None
    try:
        if r.get('seconds')!=seconds: raise ValueError('wrong duration')
        for k in ('books','warmed','buys','sells','resets','lagged','generation','first_update_ms'):
            if type(r.get(k)) is not int or r[k]<0: raise ValueError('missing/invalid '+k)
        if r['generation']<1 or r['warmed']>r['books']:
            raise ValueError('invalid generation/counts')
        if r['books']<5 or r['warmed']<1:
            return 'UNAVAILABLE',['not enough synchronized books'],None
        if r['lagged'] or r['resets'] or r['generation']!=1:
            return 'UNAVAILABLE',[f"feed reconnect/loss generation={r['generation']} resets={r['resets']} lagged={r['lagged']}"],None
        age=r.get('latest_age_ms')
        if type(age) is not int or not 0<=age<=cfg['stale_ms']:
            return 'UNAVAILABLE',['no fresh book at probe end'],None
        spread=base.dec(r['median_spread_bps']); depth=base.dec(r['p10_depth_usdt'])
        if spread<=0 or depth<=0: raise ValueError('invalid spread/depth')
        maker=paper_maker(r.get('maker_public'),cfg)
        _,taker=base.effective_fees(r,cfg)
        net=base.estimated_net(spread,maker)
        why=[]
        if net<base.dec(cfg['min_net_bps']): why.append('median net below paper entry threshold')
        if spread>base.dec(cfg['max_spread_bps']): why.append('median spread above paper cap')
        if depth < entry_depth(cfg):
            why.append(f'low top-of-book depth p10={depth:.2f} USDT, entry estimate={entry_depth(cfg):f} USDT')
        if not r['buys'] or not r['sells']: why.append('no two-sided trades during probe')
        # Worst gap and lower-decile edge are diagnostic statistics, no longer gates.
        rank=(bool(r['buys'] and r['sells']),min(r['buys'],r['sells']),r['buys']+r['sells'],r['books'],net,depth)
        return ('TECHNICAL' if why else 'STRATEGY'),why,(rank,maker,taker,net)
    except BAD as e:
        return 'UNAVAILABLE',[str(e)],None


def market_data(api):
    a=api.get('/api/v3/defaultSymbols')
    allowed=old.array(a.get('data') if isinstance(a,dict) else None,'defaultSymbols')
    if not all(isinstance(s,str) for s in allowed): raise old.StopScan('invalid defaultSymbols')
    m=api.get('/api/v3/exchangeInfo')
    return (allowed,old.index(m.get('symbols') if isinstance(m,dict) else None,'exchangeInfo'),
            old.index(api.get('/api/v3/ticker/24hr'),'24hr'),old.index(api.get('/api/v3/ticker/bookTicker'),'BBO'))


def inspect_one(binary,symbol,cfg,seconds):
    r,err=probe(binary,symbol,seconds)
    kind,why,details=classify(r,cfg,seconds)
    print(f'{kind} {symbol}: books={r.get("books")} warmed={r.get("warmed")} buy={r.get("buys")} sell={r.get("sells")} net={details[3] if details else None} | {"; ".join(why) or "observed opportunity, not expected profit"}{(" | "+err) if err else ""}',flush=True)
    if details:
        return (details[0],symbol,details[1],details[2],kind)
    return None


def pick(api,binary,cfg,args):
    if args.symbol:
        # Explicit diagnostic uses the Rust probe's own exchange rules; no bulk REST scan.
        return inspect_one(binary,args.symbol,cfg,args.probe_seconds)
    markets,counts=discover(*market_data(api),cfg)
    print(f'MARKETS {len(markets)} | excluded={dict(counts)}',flush=True)
    minimum=base.dec(cfg['min_net_bps']); maximum=base.dec(cfg['max_spread_bps']); budget=entry_depth(cfg)
    pre=shortlist(markets,args.precheck,minimum,maximum,budget)
    if not pre:
        print("No market metadata candidates; trying BTCUSDT control via Rust rules",flush=True)
        return inspect_one(binary,"BTCUSDT",cfg,args.probe_seconds)
    t0=time.monotonic(); data=api.get('/api/v3/time'); anchor=(t0+time.monotonic())/2
    server=data.get('serverTime') if isinstance(data,dict) else None
    if type(server) is not int or server<=0: raise old.StopScan('invalid server clock')
    recent=[]
    for m in pre:
        try:
            rows=api.get('/api/v3/trades',symbol=m.symbol,limit=100)
            a=old.activity(rows,server+int((time.monotonic()-anchor)*1000))
        except old.StopScan as e:
            # A symbol may disappear between metadata and trade requests. Never ignore 429/418.
            if 'HTTP 400;' not in str(e) and 'HTTP 404;' not in str(e): raise
            a=(0,0,None,D(0))
        except BAD:
            a=(0,0,None,D(0))
        print(f'RECENT {m.symbol} buy={a[0]} sell={a[1]} age={a[2]} spread={m.spread:.3f} net={m.net:.3f} depth={m.depth:.2f}',flush=True)
        recent.append((m,a))
    def promising(x):
        m,a=x
        return minimum<=m.net and m.spread<=maximum and m.depth>=budget
    first=sorted([x for x in recent if promising(x)],key=lambda x:trade_rank(*x,budget),reverse=True)
    allrank=sorted(recent,key=lambda x:trade_rank(*x,budget),reverse=True)
    # Reserve 1/3 of the probe budget for the most active symbols, even when
    # their snapshot edge is too small. Include at least one control if possible.
    n=args.candidates
    selected=[]; seen=set()
    def add(rows,k):
        for m,a in rows:
            if k<=0 or len(selected)>=n: break
            if m.symbol not in seen:
                seen.add(m.symbol); selected.append(m); k-=1
    add(first,max(1,(2*n)//3)); add(allrank,n-len(selected))
    print('PROBE shortlist: '+', '.join(m.symbol for m in selected),flush=True)
    technical=[]; strategy=[]
    with ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(0,len(selected),2):
            batch=selected[i:i+2]
            fs=[pool.submit(probe,binary,m.symbol,args.probe_seconds) for m in batch]
            for m,f in zip(batch,fs):
                r,err=f.result(); kind,why,details=classify(r,cfg,args.probe_seconds)
                print(f'{kind} {m.symbol}: books={r.get("books")} warmed={r.get("warmed")} buy={r.get("buys")} sell={r.get("sells")} net={details[3] if details else None} | {'; '.join(why) or 'observed opportunity, not expected profit'}{(' | '+err) if err else ''}',flush=True)
                if details:
                    item=(details[0],m.symbol,details[1],details[2],kind)
                    (strategy if kind=='STRATEGY' else technical).append(item)
            if strategy: break
    # No redundant second 35s preflight; Rust Paper independently starts a fresh
    # feed and revalidates the strategy before entry. Never use probe prices as orders.
    pool=strategy or technical
    if pool:
        return max(pool,key=lambda x:(x[0],x[1]))
    # The scanner is not a gate for engineering diagnostics: one known liquid
    # control is tried even when the economic shortlist failed. Rust still
    # validates the market and fresh book; no bypass of trade safety.
    for control in ('BTCUSDT','ETHUSDT'):
        if control in seen: continue
        print(f'CONTROL fallback: {control}',flush=True)
        item=inspect_one(binary,control,cfg,args.probe_seconds)
        if item: return item
    return None


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',type=Path,default=ROOT/'config.json')
    p.add_argument('--paper',action='store_true',help='start Rust paper after selection; technical fallback is allowed and labeled')
    p.add_argument('--symbol',help='direct diagnostic on a real symbol; bypass automatic shortlist, not exchange/feed checks')
    p.add_argument('--min-net',type=base.dec,default=D('1'),help='paper-only min edge in bps (default 1)')
    p.add_argument('--precheck',type=int,choices=range(1,81),default=36,metavar='1..80')
    p.add_argument('--candidates',type=int,choices=range(1,25),default=8,metavar='1..24')
    p.add_argument('--probe-seconds',type=int,choices=range(15,121),default=20,metavar='15..120')
    p.add_argument('--duration',type=int,choices=range(30,3601),default=600,metavar='30..3600')
    args=p.parse_args(argv)
    if args.symbol and not base.SYMBOL.fullmatch(args.symbol): p.error('invalid USDT symbol')
    binary=ROOT/'target/release/mexc-spread'
    if not base.build_verified(binary,ROOT/'.v04-build-ok'):
        p.error('verified Rust binary missing; run build-and-check.sh')
    try:
        original=json.loads(args.config.read_text()); cfg=paper_config(original,args.min_net)
        print(f'PAPER RESEARCH profile: min_net={cfg["min_net_bps"]}bps; depth_multiple={cfg["min_depth_multiple"]}; buy_ttl={cfg["buy_ttl_ms"]}ms; hold={cfg["max_hold_ms"]}ms; cooldown={cfg["cooldown_ms"]}ms; public maker fee if present, configured fee otherwise; taker floor and fill model retained. No actual order submission.',flush=True)
        picked=pick(old.Public(),binary,cfg,args)
        if not picked:
            print('NO USABLE FEED: inspect probe diagnostics; no market was technically qualified in this bounded sample.',flush=True)
            return 3
        _,symbol,maker,taker,kind=picked
        cfg.update(maker_fee_paper=str(maker),taker_fee_paper=str(taker))
        print(f'SELECTED {symbol} | {kind} | maker={maker} taker={taker}',flush=True)
        if kind=='TECHNICAL': print('TECHNICAL ONLY: paper may correctly make zero trades; no evidence of sufficient edge. No forced fills.',flush=True)
        if args.paper: return base.paper(binary,cfg,symbol,args.duration)
        return 0
    except (OSError,RuntimeError,ValueError,KeyError,TypeError,InvalidOperation) as e:
        print(f'STOP: {e}',file=sys.stderr,flush=True);return 1
    except KeyboardInterrupt:
        return 130

if __name__=='__main__': sys.exit(main())
