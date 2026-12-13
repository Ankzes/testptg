#!/usr/bin/env python3
"""Bounded adaptive PAPER-only runner for the existing verified Rust v0.4 binary."""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal as D
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time
import scan_v042 as scan

base, old = scan.base, scan.old
ROOT = Path(__file__).resolve().parent
ZERO = D(0)
EPS = D('0.00000001')
DAY = lambda: datetime.now(timezone.utc).date()


def economics(spread, maker, taker, slip_bps, adverse_bps):
    """All values in bps relative to entry cost, entry at bid, maker exit at ask.
    Failure: exit at bid after specified adverse movement, slippage, taker fee.
    A scenario, not a forecast or a claimed fill probability.
    """
    if not (spread > 0 and 0 <= maker < D('.05') and 0 <= taker < D('.05')
            and 0 <= slip_bps < 10000 and 0 <= adverse_bps < 10000):
        raise ValueError('invalid economic assumptions')
    gain = base.estimated_net(spread, maker)
    loss = (1 - (1-adverse_bps/10000)*(1-slip_bps/10000)*(1-taker)/(1+maker))*10000
    p = loss/(gain+loss) if gain > 0 else None
    return gain, loss, p


@dataclass(frozen=True)
class Candidate:
    symbol: str
    maker: D
    taker: D
    gain: D
    loss: D
    break_even: D | None
    flow: D
    buys: int
    sells: int
    kind: str

    def prior_rank(self):
        # Prefer trade flow and tolerable failure cost. No invented probability.
        edge_ratio = self.gain/(self.loss+D('0.01'))
        return (self.kind == 'STRATEGY', self.buys > 0 and self.sells > 0,
                self.break_even is not None, min(self.flow,D(100)) * max(ZERO,edge_ratio),
                min(self.buys,self.sells), self.gain)


def candidate_from(symbol, r, cfg, seconds, flow, adverse):
    kind, why, details = scan.classify(r,cfg,seconds)
    if details is None:
        print(f'UNAVAILABLE {symbol}: {"; ".join(why)}',flush=True)
        return None
    _, maker, taker, _ = details
    gain,loss,p = economics(base.dec(r['median_spread_bps']),maker,taker,
                            base.dec(cfg['slippage_bps_paper']),adverse)
    c=Candidate(symbol,maker,taker,gain,loss,p,flow,r['buys'],r['sells'],kind)
    print(f'{kind} {symbol}: gain={gain:.2f}bps exit_loss={loss:.2f}bps '
          f'break_even={"n/a" if p is None else f"{p*100:.1f}%"} '
          f'buy/sell={c.buys}/{c.sells} flow/depth={flow:.2f}',flush=True)
    return c


def control_fallback(binary,cfg,args,stop,seen):
    if args.symbol: return []
    for symbol in ('BTCUSDT','ETHUSDT'):
        if symbol in seen or (stop and stop[0]): continue
        print(f'CONTROL fallback {symbol}; technical diagnostic, not proven edge',flush=True)
        r,err=scan.probe(binary,symbol,args.probe_seconds)
        if err: print(err,flush=True)
        c=candidate_from(symbol,r,cfg,args.probe_seconds,ZERO,args.adverse_bps)
        if c: return [c]
    return []


def discover(api,binary,cfg,args,stop=None):
    markets,counts=scan.discover(*scan.market_data(api),cfg)
    print(f'MARKETS {len(markets)} excluded={dict(counts)}',flush=True)
    if args.symbol:
        wanted=set(args.symbol)
        pre=[m for m in markets if m.symbol in wanted]
        if set(m.symbol for m in pre)!=wanted:
            raise ValueError('explicit symbol unavailable in market rules or budget')
    else:
        pre=scan.shortlist(markets,args.precheck,base.dec(cfg['min_net_bps']),
                           base.dec(cfg['max_spread_bps']),base.dec(cfg['order_usdt']))
    t0=time.monotonic(); v=api.get('/api/v3/time'); anchor=(t0+time.monotonic())/2
    server=v.get('serverTime') if isinstance(v,dict) else None
    if type(server) is not int or server<=0: raise ValueError('invalid exchange clock')
    recent=[]
    for m in pre:
        if stop and stop[0]: return []
        try:
            a=old.activity(api.get('/api/v3/trades',symbol=m.symbol,limit=100),
                           server+int((time.monotonic()-anchor)*1000))
        except old.StopScan as e:
            if 'HTTP 400;' not in str(e) and 'HTTP 404;' not in str(e): raise
            continue
        except scan.BAD:
            continue
        flow=a[3]/max(D(1),m.depth)
        gain,loss,_=economics(m.spread,m.maker,m.taker,base.dec(cfg['slippage_bps_paper']),args.adverse_bps)
        # 2-minute recent flow is only a proxy; capped history and unknown queue ahead.
        rank=(a[2] is not None and a[2]<=30000, bool(a[0] and a[1]),
              min(flow,D(100))*max(ZERO,gain)/(loss+D('.01')), min(a[0],a[1]),m.volume)
        recent.append((m,a,flow,rank))
    if not recent: return control_fallback(binary,cfg,args,stop,set())
    ranked=sorted(recent,key=lambda x:x[3],reverse=True)
    eligible=[x for x in ranked if base.dec(cfg['min_net_bps'])<=x[0].net and
              x[0].spread<=base.dec(cfg['max_spread_bps']) and x[0].depth>=base.dec(cfg['order_usdt'])]
    selected=[]; seen=set()
    cap=len(ranked) if args.symbol else args.candidates
    for group,n in [(eligible,max(1,cap*2//3)),(ranked,cap)]:
        added=0
        for x in group:
            if len(selected)>=cap or added>=n: break
            if x[0].symbol not in seen:
                selected.append(x); seen.add(x[0].symbol); added+=1
    print('PROBE: '+', '.join(x[0].symbol for x in selected),flush=True)
    result=[]
    # Bound concurrency to two, do not stop at the first qualifying batch.
    with ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(0,len(selected),2):
            if stop and stop[0]: return []
            batch=selected[i:i+2]
            jobs=[pool.submit(scan.probe,binary,x[0].symbol,args.probe_seconds) for x in batch]
            for x,job in zip(batch,jobs):
                r,err=job.result()
                if err: print(f'PROBE diagnostic {x[0].symbol}: {err}',flush=True)
                c=candidate_from(x[0].symbol,r,cfg,args.probe_seconds,x[2],args.adverse_bps)
                if c: result.append(c)
    return result or control_fallback(binary,cfg,args,stop,seen)


@dataclass
class Ledger:
    """Reconstruct closed cycles from terminal logs, not from stale status PnL."""
    capital: D
    maker: D
    taker: D
    base_qty: D = ZERO
    cash: D = field(init=False)
    active: dict = field(default_factory=dict)
    seen: set = field(default_factory=set)
    buys: int = 0
    buy_fills: int = 0
    closed: int = 0
    maker_closed: int = 0
    market_closed: int = 0
    cycle_market: bool = False
    errors: list = field(default_factory=list)
    cancel: dict = field(default_factory=lambda:defaultdict(int))
    status_count: int = 0
    status_flat: int = 0
    cycle_start: D | None = None
    wins: int = 0

    def __post_init__(self): self.cash=self.capital

    @property
    def flat(self): return not self.active and self.base_qty == ZERO

    @property
    def pnl(self): return self.cash-self.capital

    def feed(self,line):
        if 'TRADING HALTED' in line or 'CANCEL UNCONFIRMED' in line:
            self.errors.append('Rust halted/uncertain state')
        # Only known Rust event grammar, ANSI escapes removed.
        line=re.sub(r'\x1b\[[0-9;]*m','',line)
        try:
            if 'submit id=' in line:
                m=re.search(r'submit id=(\S+) side=(Buy|Sell) price=(\S+) qty=(\S+) market=(true|false)',line)
                if not m: raise ValueError('malformed submit')
                oid,side,price,qty,market=m.groups()
                if self.active or oid in self.seen: raise ValueError('overlapping/duplicate submit')
                price,qty=base.dec(price),base.dec(qty)
                if price<=0 or qty<=0: raise ValueError('nonpositive order')
                if side=='Buy':
                    if self.base_qty!=ZERO or market=='true': raise ValueError('unexpected BUY with inventory or market BUY')
                    self.buys+=1
                elif qty>self.base_qty: raise ValueError('SELL exceeds inventory')
                self.active[oid]=(side,qty,market=='true')
            elif 'terminal id=' in line:
                m=re.search(r'terminal id=(\S+) side=(Buy|Sell) status=(\S+) filled=(\S+) quote=(\S+)',line)
                if not m: raise ValueError('malformed terminal')
                oid,side,status,filled,quote=m.groups()
                if oid not in self.active: raise ValueError('terminal without submit')
                expected,qty,market=self.active[oid]
                filled,quote=base.dec(filled),base.dec(quote)
                if (side!=expected or status not in ('FILLED','CANCELED','EXPIRED','REJECTED','PARTIALLY_CANCELED')
                    or not 0<=filled<=qty or quote<0 or (filled==0)!=(quote==0)
                    or (status=='FILLED' and filled!=qty)):
                    raise ValueError('invalid terminal totals')
                fee=self.taker if market else self.maker
                if side=='Buy' and filled>0:
                    self.buy_fills+=1; self.cycle_start=self.cash; self.cycle_market=False
                    self.base_qty+=filled; self.cash-=quote*(1+fee)
                elif side=='Sell' and filled>0:
                    if filled>self.base_qty: raise ValueError('sell fill exceeds inventory')
                    self.base_qty-=filled; self.cash+=quote*(1-fee)
                    self.cycle_market |= market
                    if self.base_qty==0:
                        if self.cycle_start is None: raise ValueError('missing cycle start')
                        self.closed+=1
                        self.market_closed+=int(self.cycle_market)
                        self.maker_closed+=int(not self.cycle_market)
                        self.wins+=int(self.cash>self.cycle_start)
                        self.cycle_start=None
                del self.active[oid]; self.seen.add(oid)
            elif 'cancel requested id=' in line:
                m=re.search(r'reason="?([a-z_]+)"?',line)
                if m: self.cancel[m.group(1)]+=1
            elif 'status pnl=' in line:
                m=re.search(r'status pnl=(\S+) equity=(\S+) cash=(\S+) base=(\S+)',line)
                if not m: raise ValueError('malformed status')
                pnl,equity,cash,qty=map(base.dec,m.groups())
                self.status_count+=1
                if self.flat:
                    self.status_flat+=1
                    if qty!=ZERO or abs(cash-self.cash)>EPS or abs(equity-self.cash)>EPS or abs(pnl-self.pnl)>EPS:
                        raise ValueError('flat status does not reconcile with terminal ledger')
        except (ValueError,TypeError,ArithmeticError) as e:
            self.errors.append(str(e))


@dataclass
class History:
    trials: int = 0
    seconds: D = ZERO
    pnl: D = ZERO
    cycles: int = 0
    maker_cycles: int = 0
    market_cycles: int = 0
    buy_orders: int = 0
    buy_fills: int = 0

    def update(self,ledger,seconds):
        if not ledger.flat or ledger.errors or seconds<=0: raise ValueError('unclean trial')
        self.trials+=1; self.seconds+=D(str(seconds)); self.pnl+=ledger.pnl
        self.cycles+=ledger.closed; self.maker_cycles+=ledger.maker_closed; self.market_cycles+=ledger.market_closed
        self.buy_orders+=ledger.buys; self.buy_fills+=ledger.buy_fills

    @property
    def p_sell(self):
        # Beta(1,1) smoothing, explicitly report sample size. No estimate without cycles.
        return D(self.maker_cycles+1)/D(self.cycles+2) if self.cycles else None

    @property
    def pnl_rate(self): return self.pnl*60/self.seconds if self.seconds else ZERO


def choose(candidates,history,trial_index):
    if not candidates: return None
    strategy=[c for c in candidates if c.kind=='STRATEGY']
    candidates=strategy or candidates
    unseen=[c for c in candidates if not history[c.symbol].trials]
    measured=[c for c in candidates if history[c.symbol].cycles]
    # Two initial exploratory runs, then every third run explores. Zero fills
    # never count as a successful strategy or dominate measured cycles.
    if unseen and (trial_index<2 or trial_index%3==2 or not measured):
        return max(unseen,key=lambda c:(c.prior_rank(),c.symbol))
    if not measured or trial_index%3==2:
        return max(candidates,key=lambda c:(-history[c.symbol].trials,c.prior_rank(),c.symbol))
    candidates=measured
    def score(c):
        h=history[c.symbol]
        # Smooth PnL/min toward zero over a 5-minute prior exposure. Zero-fill trials
        # are not evidence of edge; favor observed cycles on ties.
        rate=h.pnl*60/(h.seconds+300)
        p=h.p_sell
        expected=p*c.gain-(1-p)*c.loss if p is not None else -c.loss
        return (rate,h.cycles>0,expected,c.prior_rank(),c.symbol)
    return max(candidates,key=score)


def profile(config,args):
    c=scan.paper_config(config,args.min_net)
    c.update(poll_ms=args.poll_ms,max_hold_ms=args.hold_ms,paper_latency_ms=args.latency_ms)
    return c


def signal_child(child,sig):
    if child.poll() is not None: return False
    try: os.killpg(child.pid,sig)
    except ProcessLookupError: return False
    return True


def stop_child(child): return signal_child(child,signal.SIGINT)


def trial(binary,cfg,candidate,seconds,grace,root,stop_flag,day):
    run=Path(tempfile.mkdtemp(prefix=candidate.symbol+'-',dir=root)); run.chmod(0o700)
    config=run/'config.json'; config.write_text(json.dumps(cfg,indent=2)+'\n'); config.chmod(0o600)
    log=run/'paper.log'
    ledger=Ledger(base.dec(cfg['capital']),candidate.maker,candidate.taker)
    env=base.safe_env(); env.update(RUST_LOG='info,mexc_spread::feed=info',TOKIO_WORKER_THREADS='2',NO_COLOR='1')
    start=time.monotonic(); sent=None; forced=False; stop_reason="child_exit"; flat_at_signal=None
    print(f'PAPER TRIAL {candidate.symbol}: {run}',flush=True)
    with log.open('wb') as out, log.open('r',encoding='utf-8',errors='replace') as reader:
        child=subprocess.Popen([str(binary),'paper',str(config)],cwd=run,env=env,stdout=out,stderr=subprocess.STDOUT,start_new_session=True)
        def drain():
            while True:
                pos=reader.tell(); line=reader.readline()
                if not line: break
                if not line.endswith('\n') and child.poll() is None:
                    reader.seek(pos);break
                print(line.rstrip(),flush=True); ledger.feed(line)
        try:
            while child.poll() is None:
                drain(); elapsed=time.monotonic()-start
                if sent is None:
                    reason = ("user_stop" if stop_flag[0] else "ledger_error" if ledger.errors
                              else "utc_day_changed" if DAY()!=day
                              else "flat_deadline" if elapsed>=seconds and ledger.flat and ledger.status_count>0
                              else "grace_expired" if elapsed>=seconds+grace else None)
                    if reason is not None:
                        stop_reason=reason; flat_at_signal=ledger.flat
                        stop_child(child); sent=time.monotonic()
                if sent is not None and time.monotonic()-sent>20:
                    forced=True; signal_child(child,signal.SIGTERM)
                    try: child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        signal_child(child,signal.SIGKILL);child.wait()
                time.sleep(.25)
        finally:
            if child.poll() is None:
                stop_child(child)
                try: child.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    forced=True; signal_child(child,signal.SIGKILL); child.wait()
            drain()
    elapsed=time.monotonic()-start
    marker=run/'state/paper/unclean.json'
    # Do not rotate on unknown state, dust, abnormal exit, missing logs, or forced kill.
    clean=(child.returncode==0 and not forced and not marker.exists() and ledger.flat
           and not ledger.errors and ledger.status_flat>0)
    summary=dict(symbol=candidate.symbol,clean=clean,returncode=child.returncode,forced=forced,
                 seconds=round(elapsed,2),pnl=str(ledger.pnl) if clean else None,
                 stop_reason=stop_reason,flat_at_signal=flat_at_signal,
                 inventory=str(ledger.base_qty),active=list(ledger.active),buy_orders=ledger.buys,
                 buy_fills=ledger.buy_fills,cycles=ledger.closed,maker_cycles=ledger.maker_closed,
                 market_cycles=ledger.market_closed,wins=ledger.wins,cancel=dict(ledger.cancel),errors=ledger.errors,
                 unclean_marker=marker.exists(),path=str(run))
    (run/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    print('TRIAL_RESULT '+json.dumps(summary),flush=True)
    return clean,ledger,elapsed,summary


def bounded(lo,hi):
    def convert(s):
        n=int(s)
        if not lo<=n<=hi: raise argparse.ArgumentTypeError(f'expected {lo}..{hi}')
        return n
    return convert


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',type=Path,default=ROOT/'config.json')
    p.add_argument('--paper',action='store_true',help='explicitly enable virtual runs; otherwise scan only')
    p.add_argument('--symbol',action='append',default=[],help='optional repeated symbol for controlled comparison')
    p.add_argument('--min-net',type=base.dec,default=D('1'))
    p.add_argument('--precheck',type=bounded(1,80),default=36)
    p.add_argument('--candidates',type=bounded(1,16),default=4)
    p.add_argument('--probe-seconds',type=bounded(15,120),default=20)
    p.add_argument('--trials',type=bounded(1,24),default=6)
    p.add_argument('--trial-seconds',type=bounded(60,3600),default=300)
    p.add_argument('--grace-seconds',type=bounded(0,180),default=75)
    p.add_argument('--refresh-every',type=bounded(1,8),default=4)
    p.add_argument('--poll-ms',type=int,choices=(250,500,1100),default=500)
    p.add_argument('--hold-ms',type=int,choices=(30000,45000,60000,90000),default=60000)
    p.add_argument('--latency-ms',type=int,choices=(100,250),default=250)
    p.add_argument('--adverse-bps',type=base.dec,default=D('3'))
    args=p.parse_args(argv)
    if len(args.symbol)>16 or any(not base.SYMBOL.fullmatch(s) for s in args.symbol) or not 0<=args.adverse_bps<=100:
        p.error('invalid symbols/adverse scenario')
    binary=ROOT/'target/release/mexc-spread'
    if not base.build_verified(binary,ROOT/'.v04-build-ok'): p.error('run build-and-check.sh first')
    stop=[False]
    signal.signal(signal.SIGINT,lambda *_:stop.__setitem__(0,True))
    signal.signal(signal.SIGTERM,lambda *_:stop.__setitem__(0,True))
    try:
        cfg=profile(json.loads(args.config.read_text()),args); base.validate_config(cfg)
        with (ROOT/'.adaptive-paper.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            root=ROOT/'adaptive-runs';root.mkdir(mode=0o700,exist_ok=True)
            session=Path(tempfile.mkdtemp(prefix='session-',dir=root));session.chmod(0o700)
            history=defaultdict(History); total=ZERO; day=DAY(); start_cap=base.dec(cfg['capital'])
            daily_stop=base.dec(cfg['daily_stop']);target=base.dec(cfg['daily_target'])
            candidates=[]; api=old.Public()
            print(f'PAPER ONLY profile poll={args.poll_ms} hold={args.hold_ms} latency={args.latency_ms}; session={session}',flush=True)
            for i in range(args.trials if args.paper else 1):
                if stop[0] or DAY()!=day: break
                if i%args.refresh_every==0 or not candidates:
                    candidates=discover(api,binary,cfg,args,stop)
                if stop[0]: break
                if not candidates:
                    print('NO USABLE MARKET; no artificial fills',flush=True);return 3
                if stop[0]: break
                if not args.paper:
                    for c in sorted(candidates,key=lambda c:c.prior_rank(),reverse=True): print('RANK '+c.symbol,flush=True)
                    return 0
                # Fresh preflight before each trial; reject failed candidates, not all markets.
                while candidates and not stop[0]:
                    c=choose(candidates,history,i)
                    r,err=scan.probe(binary,c.symbol,args.probe_seconds)
                    fresh=candidate_from(c.symbol,r,cfg,args.probe_seconds,c.flow,args.adverse_bps)
                    if fresh: c=fresh;break
                    print(f'SKIP stale candidate {c.symbol}: {err}',flush=True)
                    candidates=[x for x in candidates if x.symbol!=c.symbol]
                else:
                    if stop[0]: break
                    print('NO FRESH CANDIDATE',flush=True);return 3
                if stop[0] or DAY()!=day: break
                capital=start_cap+total; remaining=min(daily_stop+total,capital); goal=target-total
                if remaining<=0 or goal<=0 or capital<base.dec(cfg['order_usdt']):
                    print('SESSION RISK/TARGET STOP',flush=True);break
                # Do not reset the loss allowance by rotating. Also cap at original per-trial limit.
                run_cfg=dict(cfg,symbol=c.symbol,capital=str(capital),daily_stop=str(min(daily_stop,remaining)),
                             daily_target=str(goal),maker_fee_paper=str(c.maker),taker_fee_paper=str(c.taker))
                base.validate_config(run_cfg)
                print(f'SELECTED {c.symbol} trial {i+1}/{args.trials} accumulated_pnl={total}',flush=True)
                clean,ledger,elapsed,result=trial(binary,run_cfg,c,args.trial_seconds,args.grace_seconds,session,stop,day)
                with (session/'results.jsonl').open('a') as f: f.write(json.dumps(result)+'\n')
                if not clean:
                    print('STOP: trial not proven flat and clean; no automatic rotation; inspect log/state',flush=True);return 2
                history[c.symbol].update(ledger,elapsed);total+=ledger.pnl
                snapshot={"session_pnl":str(total),"equity":str(start_cap+total),
                          "profile":{"poll_ms":args.poll_ms,"hold_ms":args.hold_ms,"latency_ms":args.latency_ms},
                          "symbols":{s:{"trials":h.trials,"seconds":str(h.seconds),"pnl":str(h.pnl),
                                     "pnl_per_min":str(h.pnl_rate),"cycles":h.cycles,"maker_cycles":h.maker_cycles,
                                     "market_cycles":h.market_cycles,"buy_orders":h.buy_orders,"buy_fills":h.buy_fills,
                                     "p_sell_smoothed":str(h.p_sell) if h.p_sell is not None else None}
                                     for s,h in history.items() if h.trials}}
                tmp=session/'history.tmp';tmp.write_text(json.dumps(snapshot,indent=2)+'\n');tmp.replace(session/'history.json')
                for s,h in sorted(history.items(),key=lambda x:x[1].pnl_rate,reverse=True):
                    if not h.trials: continue
                    prob='n/a' if h.p_sell is None else f'{h.p_sell*100:.1f}%'
                    print(f'HISTORY {s} trials={h.trials} pnl={h.pnl} pnl/min={h.pnl_rate:.6f} '
                          f'maker_exits={h.maker_cycles}/{h.cycles} p_sell_smoothed={prob} buy_fills={h.buy_fills}/{h.buy_orders}',flush=True)
                print(f'SESSION pnl={total} equity={start_cap+total}',flush=True)
                if total<=-daily_stop or total>=target: break
            return 130 if stop[0] else 0
    except (OSError,ValueError,RuntimeError,KeyError,TypeError,ArithmeticError) as e:
        print(f'STOP: {e}',file=sys.stderr,flush=True);return 1

if __name__=='__main__': sys.exit(main())
