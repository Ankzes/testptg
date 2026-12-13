import contextlib
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch
import io
import os
import sys
import adaptive_paper as m
import patch_hold as h
from test_scan_v042 import CFG


def cand(s='LINKUSDT',gain='3',loss='20',flow='2',kind='STRATEGY'):
    g,l=map(D,(gain,loss))
    return m.Candidate(s,D(0),D('.001'),g,l,l/(g+l) if g>0 else None,D(flow),5,5,kind)


def feed_buy(l,qty='2',quote='10',status='FILLED',oid='b',submitted='2'):
    l.feed(f'submit id={oid} side=Buy price=5 qty={submitted} market=false')
    l.feed(f'terminal id={oid} side=Buy status={status} filled={qty} quote={quote}')


def feed_sell(l,qty='2',quote='10.1',market=False,status='FILLED',oid='s',submitted='2'):
    l.feed(f'submit id={oid} side=Sell price=5.05 qty={submitted} market={str(market).lower()}')
    l.feed(f'terminal id={oid} side=Sell status={status} filled={qty} quote={quote}')


def ledger(): return m.Ledger(D(50),D(0),D('.001'))


class Economics(unittest.TestCase):
    def test_paper_log_scenario(self):
        g,l,p=m.economics(D('2.75'),D(0),D('.001'),D(10),D(3))
        self.assertEqual(g,D('2.75'));self.assertGreater(l,D(22));self.assertTrue(D('.88')<p<D('.90'))
    def test_no_profit_no_probability(self): self.assertIsNone(m.economics(D(2),D('.001'),D('.001'),D(10),D(0))[2])
    def test_fee_free(self): self.assertEqual(m.economics(D(2),D(0),D(0),D(0),D(0)),(D(2),D(0),D(0)))
    def test_bad_fee(self):
        with self.assertRaises(ValueError): m.economics(D(2),D('-.001'),D(0),D(0),D(0))
    def test_bad_slippage(self):
        with self.assertRaises(ValueError): m.economics(D(2),D(0),D(0),D(10000),D(0))
    def test_adverse_increases_p(self):
        a=m.economics(D(10),D(0),D('.001'),D(10),D(0))[2]
        b=m.economics(D(10),D(0),D('.001'),D(10),D(20))[2]
        self.assertGreater(b,a)


class LedgerTest(unittest.TestCase):
    def test_maker_roundtrip(self):
        l=ledger();feed_buy(l);feed_sell(l);self.assertEqual(l.pnl,D('.1'));self.assertTrue(l.flat);self.assertEqual((l.closed,l.maker_closed,l.wins),(1,1,1))
    def test_taker_roundtrip(self):
        l=ledger();feed_buy(l);feed_sell(l,quote='9.9',market=True);self.assertEqual(l.pnl,D('-.1099'));self.assertEqual(l.market_closed,1)
    def test_partial_buy_cancel(self):
        l=ledger();feed_buy(l,qty='1',quote='5',status='CANCELED');feed_sell(l,qty='1',quote='5.1',submitted='1');self.assertEqual(l.pnl,D('.1'));self.assertTrue(l.flat)
    def test_zero_cancel_not_fill(self):
        l=ledger();feed_buy(l,qty='0',quote='0',status='CANCELED');self.assertEqual((l.buys,l.buy_fills,l.closed,l.pnl),(1,0,0,D(0)))
    def test_partial_sell_then_market(self):
        l=ledger();feed_buy(l);feed_sell(l,qty='1',quote='5.1',status='CANCELED');self.assertFalse(l.flat)
        feed_sell(l,qty='1',quote='4.9',market=True,oid='s2',submitted='1');self.assertEqual((l.closed,l.maker_closed,l.market_closed),(1,0,1));self.assertEqual(l.pnl,D('-.0049'))
    def test_live_log_example_exact(self):
        l=ledger();l.capital=l.cash=D('50.002747252');
        l.feed('submit id=b side=Buy price=0.000003637 qty=2749518 market=false')
        l.feed('terminal id=b side=Buy status=CANCELED filled=1613090 quote=5.866808330')
        l.feed('submit id=s side=Sell price=0.000003638 qty=1613090 market=false')
        l.feed('terminal id=s side=Sell status=CANCELED filled=0 quote=0')
        l.feed('submit id=m side=Sell price=0.000003636 qty=1613090 market=true')
        l.feed('terminal id=m side=Sell status=FILLED filled=1613090 quote=5.859330044760')
        self.assertEqual(l.cash,D('49.989409636715240'));self.assertTrue(l.flat)
        l.feed('status pnl=-0.013337615284760 equity=49.989409636715240 cash=49.989409636715240 base=0');self.assertFalse(l.errors)
    def test_maker_fee(self):
        l=m.Ledger(D(50),D('.001'),D('.002'));feed_buy(l);feed_sell(l);self.assertEqual(l.pnl,D('.0799'))
    def test_duplicate(self):
        l=ledger();feed_buy(l);l.feed('terminal id=b side=Buy status=FILLED filled=2 quote=10');self.assertTrue(l.errors)
    def test_unmatched(self):
        l=ledger();l.feed('terminal id=x side=Buy status=FILLED filled=2 quote=10');self.assertTrue(l.errors)
    def test_overlapping(self):
        l=ledger();l.feed('submit id=b side=Buy price=5 qty=2 market=false');l.feed('submit id=c side=Buy price=5 qty=2 market=false');self.assertTrue(l.errors)
    def test_nonfinite(self):
        l=ledger();feed_buy(l,qty='NaN');self.assertTrue(l.errors)
    def test_oversell(self):
        l=ledger();feed_buy(l);feed_sell(l,qty='3',quote='15',submitted='3');self.assertTrue(l.errors)
    def test_overfill(self):
        l=ledger();feed_buy(l,qty='3');self.assertTrue(l.errors)
    def test_mismatched_filled(self):
        l=ledger();feed_buy(l,qty='1');self.assertTrue(l.errors)
    def test_status_reconcile(self):
        l=ledger();feed_buy(l);feed_sell(l);l.feed('status pnl=0.1 equity=50.1 cash=50.1 base=0');self.assertFalse(l.errors);self.assertEqual(l.status_flat,1)
    def test_bad_status(self):
        l=ledger();l.feed('status pnl=1 equity=51 cash=51 base=0');self.assertTrue(l.errors)
    def test_status_pending_ignored(self):
        l=ledger();l.feed('submit id=b side=Buy price=5 qty=2 market=false');l.feed('status pnl=0 equity=50 cash=50 base=0');self.assertFalse(l.errors);self.assertFalse(l.flat)
    def test_error_marker(self):
        l=ledger();l.feed('TRADING HALTED; trying to cancel only tracked order');self.assertTrue(l.errors)
    def test_ansi(self):
        l=ledger();l.feed('\x1b[32mstatus pnl=0 equity=50 cash=50 base=0\x1b[0m');self.assertFalse(l.errors)
    def test_reason(self):
        l=ledger();l.feed('cancel requested id=x reason="buy_ttl"');self.assertEqual(l.cancel['buy_ttl'],1)
    def test_unclosed_rejected(self):
        l=ledger();feed_buy(l)
        with self.assertRaises(ValueError):m.History().update(l,60)


class Selection(unittest.TestCase):
    def test_sparse_technical_probe_does_not_win_on_flow_spike(self):
        from test_scan_v042 import r
        cfg=dict(CFG,min_net_bps='1',slippage_bps_paper='10')
        def observed(symbol, gain, buys, sells, flow):
            sample=r(symbol=symbol,median_spread_bps=gain,buys=buys,sells=sells,
                     p10_depth_usdt='5')
            return m.candidate_from(symbol,sample,cfg,20,D(flow),D(3))
        with contextlib.redirect_stdout(io.StringIO()) as out:
            lit=observed('LITUSDT','47.28',11,5,'133.53')
            fox=observed('FOXSYUSDT','50.15',14,16,'8.12')
        self.assertIn('low top-of-book depth',out.getvalue())
        self.assertEqual((lit.kind,fox.kind),('TECHNICAL','TECHNICAL'))
        self.assertIs(m.choose([lit,fox],m.defaultdict(m.History),0),fox)

    def test_prior_activity_cost(self):
        a,b=cand('AUSDT',flow='1'),cand('BUSDT',flow='10')
        self.assertIs(m.choose([a,b],m.defaultdict(m.History),0),b)
    def test_technical_fallback(self):
        a=cand(kind='TECHNICAL');self.assertIs(m.choose([a],m.defaultdict(m.History),0),a)
    def test_no_technical_when_strategy_available(self):
        a,b=cand('AUSDT',kind='TECHNICAL'),cand('BUSDT')
        hs=m.defaultdict(m.History);hs[b.symbol].trials=1
        self.assertIs(m.choose([a,b],hs,1),b)
    def test_explore_unseen(self):
        a,b=cand('AUSDT'),cand('BUSDT');hs=m.defaultdict(m.History);hs[a.symbol].trials=1
        self.assertIs(m.choose([a,b],hs,1),b)
    def test_prefer_observed(self):
        a,b=cand('AUSDT'),cand('BUSDT');hs=m.defaultdict(m.History)
        hs[a.symbol]=m.History(trials=1,seconds=D(300),pnl=D('.1'),cycles=2,maker_cycles=2)
        hs[b.symbol]=m.History(trials=1,seconds=D(300),pnl=D('-.1'),cycles=2,market_cycles=2)
        self.assertIs(m.choose([a,b],hs,3),a)
    def test_zero_fills_not_success(self):
        a,b=cand('AUSDT'),cand('BUSDT');hs=m.defaultdict(m.History)
        hs[a.symbol]=m.History(trials=1,seconds=D(300),pnl=D('-.01'),cycles=1)
        hs[b.symbol]=m.History(trials=1,seconds=D(300))
        self.assertIs(m.choose([a,b],hs,3),a)
    def test_smoothed_probability(self):
        x=m.History(cycles=3,maker_cycles=2);self.assertEqual(x.p_sell,D('.6'));self.assertIsNone(m.History().p_sell)
    def test_pnl_rate(self): self.assertEqual(m.History(seconds=D(120),pnl=D('.1')).pnl_rate,D('.05'))
    def test_update(self):
        l=ledger();feed_buy(l);feed_sell(l);x=m.History();x.update(l,60);self.assertEqual((x.pnl,x.cycles,x.maker_cycles,x.p_sell),(D('.1'),1,1,D(2)/3))
    def test_profile(self):
        cfg=dict(CFG);c=m.profile(cfg,SimpleNamespace(min_net=D(1),poll_ms=500,hold_ms=30000,latency_ms=100));self.assertEqual(c['poll_ms'],500);self.assertEqual(c['max_hold_ms'],30000);self.assertEqual(c['paper_latency_ms'],100);self.assertEqual(cfg,CFG)


class Patch(unittest.TestCase):
    src='''async fn trade_loop() { if let Some(o) = broker.take_terminal() { pos=Some(Pos { cost: p, opened: o.sent, }); }} // v0.4 RC: live disabled pending VPS validation'''
    def test_exact(self):
        out,changed=h.transform(self.src);self.assertTrue(changed);self.assertIn(h.NEW,out);self.assertFalse(h.transform(out)[1])
    def test_unrecognized(self):
        with self.assertRaises(ValueError):h.transform(self.src.replace('o.sent','Instant::now()'))
    def test_no_live_guard(self):
        with self.assertRaises(ValueError):h.transform(self.src.split('//')[0])
    def test_nonexact_expression(self):
        with self.assertRaises(ValueError):h.transform(self.src.replace('o.sent,','o.sent + d,') )
    def test_duplicate(self):
        with self.assertRaises(ValueError):h.transform(self.src+' opened: o.sent,')


class TrialIntegration(unittest.TestCase):
    def make(self,root,body):
        path=root/'fake';path.write_text('#!'+sys.executable+' -S\nimport sys,os,signal,time\nassert sys.argv[1]=="paper"\nassert "MEXC_API_KEY" not in os.environ\n'+body);path.chmod(0o700);return path
    def run_fake(self,body,seconds=.5):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);b=self.make(root,body);cfg={'capital':'50'}
            with contextlib.redirect_stdout(io.StringIO()),patch.dict(os.environ,{'MEXC_API_KEY':'test'}):
                clean,ledger,elapsed,result=m.trial(b,cfg,cand(),seconds,.5,root,[False],m.DAY())
            self.assertTrue((Path(result['path'])/'summary.json').is_file());return clean,ledger,result
    def test_clean_sigint(self):
        clean,l,r=self.run_fake("""
def stop(*args):
    os.makedirs("state/paper")
    import datetime,json
    with open("state/paper/day.json","w") as f:
        json.dump(dict(date=str(datetime.datetime.now(datetime.timezone.utc).date()),symbol='LINKUSDT',initial="50",halted=False),f)
    with open("state/paper/session.json","w") as f:
        f.write('{"phase":"FLAT","active":null,"base":"0","cash":"50","pnl":"0","symbol":"LINKUSDT"}')
    sys.exit(0)
signal.signal(signal.SIGINT,stop)
print("status pnl=0 equity=50 cash=50 base=0",flush=True)
while True: time.sleep(.02)
""")
        self.assertTrue(clean)
        self.assertEqual(r['pnl'],'0')
        self.assertEqual(r['stop_reason'],'deadline')

    def test_malformed_day_blocks_even_when_flat(self):
        clean,_,r=self.run_fake("""
os.makedirs("state/paper")
with open("state/paper/session.json","w") as f:
    f.write('{"phase":"FLAT","active":null,"base":"0","cash":"50","pnl":"0","symbol":"LINKUSDT"}')
with open("state/paper/day.json","w") as f:
    f.write('{"halted":"false"}')
print("status pnl=0 equity=50 cash=50 base=0",flush=True)
""")
        self.assertFalse(clean)
        self.assertIsNone(r['halted'])

    def test_missing_checkpoint_even_after_flat_status(self):
        clean,_,r=self.run_fake('print("status pnl=0 equity=50 cash=50 base=0",flush=True)')
        self.assertFalse(clean)
        self.assertIn('session.json',r['errors'][0])

    def test_drain_open_buy_at_deadline(self):
        clean,l,r=self.run_fake("""
def stop(*args):
    print("terminal id=b side=Buy status=CANCELED filled=0 quote=0")
    os.makedirs("state/paper")
    import datetime,json
    with open("state/paper/day.json","w") as f:
        json.dump(dict(date=str(datetime.datetime.now(datetime.timezone.utc).date()),symbol='LINKUSDT',initial="50",halted=False),f)
    with open("state/paper/session.json","w") as f:
        f.write('{"phase":"FLAT","active":null,"base":"0","cash":"50","pnl":"0","symbol":"LINKUSDT"}')
    sys.exit(0)
signal.signal(signal.SIGINT,stop)
print("status pnl=0 equity=50 cash=50 base=0")
print("submit id=b side=Buy price=5 qty=2 market=false",flush=True)
while True: time.sleep(.02)
""")
        self.assertTrue(clean)
        self.assertFalse(r['flat_at_signal'])
        self.assertEqual(r['stop_reason'],'deadline')
        self.assertEqual(l.canceled,1)
    def test_open_inventory_stop(self):
        clean,l,r=self.run_fake('print("status pnl=0 equity=50 cash=50 base=0",flush=True)\nprint("submit id=b side=Buy price=5 qty=2 market=false",flush=True)\nprint("terminal id=b side=Buy status=FILLED filled=2 quote=10",flush=True)\n');self.assertFalse(clean);self.assertEqual(r['inventory'],'2')
    def test_error_exit(self):
        clean,l,r=self.run_fake('print("status pnl=0 equity=50 cash=50 base=0",flush=True)\nsys.exit(1)\n');self.assertFalse(clean)
    def test_unclean_marker(self):
        clean,l,r=self.run_fake('os.makedirs("state/paper")\nopen("state/paper/unclean.json","w").close()\nprint("status pnl=0 equity=50 cash=50 base=0",flush=True)\n');self.assertFalse(clean)

class ControllerIntegration(unittest.TestCase):
    def run_main(self,unclean=False,halted=False):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/'config.json').write_text(json.dumps(CFG))
            c1,c2=cand('AUSDT',flow='10'),cand('BUSDT',flow='2');calls=[]
            def run(binary,cfg,c,seconds,grace,session,stop,day):
                calls.append((c.symbol,cfg['capital'],cfg['daily_stop']))
                l=m.Ledger(D(cfg['capital']),c.maker,c.taker);feed_buy(l,qty='1',quote='5',submitted='1');feed_sell(l,qty='1',quote='4.9' if len(calls)==1 else '5.1',submitted='1')
                return (not unclean),l,300,{'symbol':c.symbol,'clean':not unclean,'halted':halted,'pnl':str(l.pnl)}
            def fresh(symbol,r,cfg,seconds,flow,adverse): return {c1.symbol:c1,c2.symbol:c2}[symbol]
            with patch.object(m,'ROOT',root),patch.object(m.base,'build_verified',return_value=True),patch.object(m,'discover',return_value=[c1,c2]),patch.object(m.scan,'probe',return_value=({},'')),patch.object(m,'candidate_from',side_effect=fresh),patch.object(m,'trial',side_effect=run),patch.object(m.signal,'signal'),contextlib.redirect_stdout(io.StringIO()):
                code=m.main(['--paper','--trials','2','--config',str(root/'config.json')])
            reports=list(root.glob('adaptive-runs/*/history.json'))
            history=json.loads(reports[0].read_text()) if reports else None
            return code,calls,history
    def test_rotation_and_capital(self):
        code,calls,h=self.run_main();self.assertEqual(code,0);self.assertEqual(calls[0],('AUSDT','50','2.5'));self.assertEqual(calls[1],('BUSDT','49.9','2.4'));self.assertEqual(D(h['session_pnl']),D(0))
    def test_halt_prevents_rotation_when_realized_pnl_recovered(self):
        code,calls,h=self.run_main(halted=True)
        self.assertEqual((code,len(calls),h['halted'],D(h['session_pnl'])),(0,1,True,D('-.1')))

    def test_unclean_prevents_next_pair(self):
        code,calls,h=self.run_main(True);self.assertEqual(code,2);self.assertEqual(len(calls),1);self.assertIsNone(h)
    def test_control_fallback_technical(self):
        args=SimpleNamespace(symbol=[],probe_seconds=20,adverse_bps=D(3))
        c=cand('BTCUSDT',kind='TECHNICAL')
        with patch.object(m.scan,'probe',return_value=({},'')),patch.object(m,'candidate_from',return_value=c),contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(m.control_fallback(None,{},args,[False],set()),[c])
    def test_explicit_does_not_fallback(self):
        self.assertEqual(m.control_fallback(None,{},SimpleNamespace(symbol=['AUSDT']),[False],set()),[])

class DurablePortfolio(unittest.TestCase):
    def test_new_day_keeps_balance_and_history(self):
        from datetime import timedelta
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'portfolio.json'
            m.commit(path,dict(cash='49.99',initial='50',opening='50',day=str(m.DAY()),pending=None,halted=True,
                               history={'AUSDT':dict(pnl='-0.01',trials=1)}))
            self.assertEqual(m.resume(path,CFG,m.DAY())[:2],(D('49.99'),D(50)))
            self.assertTrue(m.resume(path,CFG,m.DAY())[3])
            cash,opening,h,halted=m.resume(path,CFG,m.DAY()+timedelta(days=1))
            self.assertFalse(halted)
            self.assertEqual((cash,opening,h['AUSDT'].pnl),(D('49.99'),D('49.99'),D('-.01')))

    def test_restart_blocks_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'portfolio.json'
            m.commit(path,dict(pending=dict(symbol='AUSDT')))
            with self.assertRaisesRegex(ValueError,'unresolved'):
                m.resume(path,CFG,m.DAY())

    def test_profit_carries_across_restarts_then_blocks_unknown_trial(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            config=root/'config.json'
            config.write_text(json.dumps(CFG))
            candidate=cand()
            configs=[]
            def run(binary,cfg,c,seconds,grace,session,stop,day):
                configs.append(cfg)
                l=m.Ledger(D(cfg.get('starting_balance',cfg['capital'])),c.maker,c.taker)
                feed_buy(l)
                if len(configs)==1:
                    feed_sell(l)
                return l.flat,l,60,dict(symbol=c.symbol,clean=l.flat,halted=False)
            args=['--config',str(config),'--paper','--trials','1']
            with (patch.object(m,'ROOT',root),
                  patch.object(m.base,'build_verified',return_value=True),
                  patch.object(m,'discover',return_value=[candidate]),
                  patch.object(m.scan,'probe',return_value=({},'')),
                  patch.object(m,'candidate_from',return_value=candidate),
                  patch.object(m,'trial',side_effect=run),
                  patch.object(m.signal,'signal'),
                  contextlib.redirect_stdout(io.StringIO()),
                  contextlib.redirect_stderr(io.StringIO())):
                self.assertEqual(m.main(args),0)
                self.assertEqual(m.main(args),2)
                self.assertEqual(m.main(args),1)
            self.assertEqual(len(configs),2)
            self.assertEqual(configs[1]['capital'],'50')
            self.assertEqual(D(configs[1]['starting_balance']),D('50.1'))
            self.assertEqual(D(configs[1]['daily_target']),D('9.9'))

    def test_technical_stops_and_cancel_reason(self):
        l=ledger()
        l.feed('cancel requested reason="sell_reprice" age_ms=17000')
        l.feed('flat without fresh data; end trial')
        h=m.History()
        h.update(l,60)
        self.assertEqual((h.failures,l.cancel['sell_reprice']),(1,1))

    def test_profile_keeps_config_timing_and_depth(self):
        cfg=dict(CFG,buy_ttl_ms=11111,max_hold_ms=44000,cooldown_ms=7000,min_depth_multiple='4')
        result=m.scan.paper_config(cfg)
        for key in ('buy_ttl_ms','max_hold_ms','cooldown_ms','min_depth_multiple'):
            self.assertEqual(result[key],cfg[key])

    def test_recovery_penalty(self):
        a,b=cand('AUSDT'),cand('BUSDT')
        hs={c.symbol:m.History(trials=1,seconds=D(300),pnl=D('.1'),cycles=2,maker_cycles=2) for c in (a,b)}
        hs[b.symbol].recovery_ms=2000
        self.assertIs(m.choose([a,b],hs,3),a)

    def test_metrics_and_uncertainty(self):
        l=ledger()
        feed_buy(l)
        feed_sell(l,quote='9.9',market=True)
        l.feed('market_execution slippage_usdt=0.01 bid=4.955')
        l.feed('recovered recovery_ms=2300')
        l.feed('flat hold_ms=4500')
        l.feed('sample markout_bps=-1.52')
        stats=l.metrics(120)
        self.assertEqual(D(stats['market_pnl']),D('-.1099'))
        self.assertEqual(D(stats['fees']),D('.0099'))
        self.assertEqual(D(stats['slippage']),D('.01'))
        self.assertEqual(D(stats['shortfall_vs_submit_bid']),D('.2'))
        self.assertGreater(D(stats['maker_exit_ci95'][1]),D('.75'))
        self.assertEqual((stats['recovery_ms'],stats['mean_hold_ms'],stats['mean_markout_bps']),
                         (2300,'4500','-1.52'))

if __name__=='__main__':unittest.main()
