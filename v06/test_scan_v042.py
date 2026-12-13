import unittest
from unittest.mock import patch, Mock
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
import tempfile, json, io, contextlib, os, sys
import scan_v042 as m
import test_scanner as oldtest

CFG=dict(oldtest.CFG,buy_ttl_ms=6000,max_hold_ms=45000,cooldown_ms=3000, paper_latency_ms=250,queue_ahead_multiplier='2')
NOW=oldtest.NOW

def meta(s='ACTIVEUSDT',**kw): return oldtest.meta(s,baseAssetPrecision=3,**kw)
def book(s='ACTIVEUSDT',**kw): return oldtest.book(s,**kw)
def vol(s='ACTIVEUSDT',**kw): return oldtest.volume(s,**kw)
def one(mkw=None,bkw=None,vkw=None):
    s='ACTIVEUSDT'; return m.discover([s],{s:meta(**(mkw or {}))},{s:vol(**(vkw or {}))},{s:book(**(bkw or {}))},m.paper_config(CFG))
def r(**kw):
    x=oldtest.summary(seconds=20);x.update(kw);return x

def args(**kw):
    a=dict(symbol=None,precheck=36,candidates=8,probe_seconds=20);a.update(kw);return SimpleNamespace(**a)

class Config(unittest.TestCase):
    def test_isolation(self):
        c=dict(CFG); n=m.paper_config(c); self.assertEqual(c,CFG);self.assertEqual(n['min_net_bps'],'1');self.assertEqual(n['queue_ahead_multiplier'],'2');self.assertEqual(n['paper_latency_ms'],250);self.assertEqual(n['stale_ms'],2500);self.assertEqual(n['daily_stop'],'2.5')
    def test_min_net(self): self.assertEqual(m.paper_config(CFG,D('.1'))['min_net_bps'],'0.1')
    def test_negative_net(self):
        with self.assertRaises(ValueError): m.paper_config(CFG,D('-1'))
    def test_no_secrets(self):
        with self.assertRaises(ValueError): m.paper_config(dict(CFG,api_key='x'))
    def test_not_change_taker(self): self.assertEqual(m.paper_config(CFG)['taker_fee_paper'],'0.001')

class Discovery(unittest.TestCase):
    def test_narrow_included(self): self.assertTrue(one(bkw={'askPrice':'100.0001'})[0])
    def test_negative_net_included(self): self.assertLess(one({'makerCommission':'0.001'},{'askPrice':'100.01'})[0][0].net,0)
    def test_low_volume_included(self): self.assertTrue(one(vkw={'quoteVolume':'1'})[0])
    def test_null_volume_included(self): self.assertEqual(one(vkw={'quoteVolume':None})[0][0].volume,0)
    def test_null_count(self): self.assertEqual(one(vkw={'count':None})[0][0].count,0)
    def test_valid_count(self): self.assertEqual(one(vkw={'count':500})[0][0].count,500)
    def test_tiny_depth_not_hidden(self): self.assertTrue(one(bkw={'bidQty':'0.0001'})[0])
    def test_still_reject_st(self): self.assertFalse(one({'st':True})[0])
    def test_missing_st(self): self.assertFalse(one({'st':None})[0])
    def test_st_zero(self): self.assertFalse(one({'st':0})[0])
    def test_tokenized(self): self.assertFalse(one({'conceptPlateIds':[56]})[0])
    def test_no_market(self): self.assertFalse(one({'orderTypes':['LIMIT_MAKER']})[0])
    def test_crossed(self): self.assertFalse(one(bkw={'askPrice':'99'})[0])
    def test_zero_minimum(self): self.assertTrue(one({'baseSizePrecision':'0'})[0])
    def test_impossible_qty(self): self.assertFalse(one({'baseSizePrecision':'2'})[0])
    def test_impossible_notional(self): self.assertFalse(one({'quoteAmountPrecision':'20'})[0])
    def test_step_rounding(self): self.assertFalse(one({'filters':[{'filterType':'LOT_SIZE','stepSize':'1','minQty':'0'}]})[0])
    def test_negative_fee(self): self.assertFalse(one({'makerCommission':'-0.1'})[0])
    def test_missing_fee(self): self.assertTrue(one({'makerCommission':None})[0])
    def test_nan(self): self.assertFalse(one(bkw={'askPrice':'NaN'})[0])
    def test_entry_quantity_uses_bid_and_checks_stop_exit(self):
        # Bid 100 gives 0.100 units for 10 USDT. Sizing at ask 100.20 would
        # incorrectly round down to 0.099 and discard the candidate.
        self.assertTrue(one({'baseSizePrecision':'0.100'})[0])
        symbol='ACTIVEUSDT'
        cfg=dict(CFG,position_stop_bps='100')
        data={symbol:meta(quoteAmountPrecisionMarket='9.91')}
        markets,counts=m.discover([symbol],data,{}, {symbol:book()},cfg)
        self.assertEqual((markets,counts['budget']),([],1))

    def test_shallow_bbo_does_not_inflate_flow(self):
        required=m.entry_depth(CFG)
        self.assertEqual(required,D(30))
        self.assertEqual(m.flow_ratio(D(60),D('0.01'),required),D(2))
        self.assertEqual(m.flow_ratio(D(60),D(60),required),D(1))

    def test_shortlist_mixed(self):
        def x(i,net): return m.Market(f'S{i}USDT',D(20),D(net),D(100),D(i),D(0),D(0),D(0))
        markets=[x(i,2) for i in range(10)]+[x(i,-2) for i in range(10,20)]
        s=m.shortlist(markets,8,D(1),D(100),D(10)); self.assertEqual(len(s),8);self.assertEqual(len({x.symbol for x in s}),8);self.assertTrue(any(x.net<0 for x in s));self.assertTrue(any(x.net>=1 for x in s))
    def test_flow_rank(self):
        a=one()[0][0]; self.assertGreater(m.trade_rank(a,(5,5,100,D(500))),m.trade_rank(a,(5,5,100,D(10))))
    def test_recent_over_old(self):
        a=one()[0][0];self.assertGreater(m.trade_rank(a,(1,1,100,D(10))),m.trade_rank(a,(50,50,100000,D(10000))))

class Probe(unittest.TestCase):
    def classify(self,**kw): return m.classify(r(**kw),m.paper_config(CFG),20)
    def test_strategy(self): self.assertEqual(self.classify()[0],'STRATEGY')
    def test_narrow_technical(self): self.assertEqual(self.classify(median_spread_bps='0.002')[0],'TECHNICAL')
    def test_original_p10_rejection_removed(self): self.assertEqual(self.classify(p10_spread_bps='0.001',median_spread_bps='3')[0],'STRATEGY')
    def test_original_max_gap_rejection_removed(self): self.assertEqual(self.classify(max_gap_ms=6000)[0],'STRATEGY')
    def test_low_count(self): self.assertEqual(self.classify(books=5,warmed=1,buys=1,sells=1)[0],'STRATEGY')
    def test_one_side_technical(self): self.assertEqual(self.classify(buys=0)[0],'TECHNICAL')
    def test_no_trades_technical(self): self.assertEqual(self.classify(buys=0,sells=0)[0],'TECHNICAL')
    def test_no_books(self): self.assertEqual(self.classify(books=0,warmed=0,generation=None)[0],'UNAVAILABLE')
    def test_no_fresh_book(self): self.assertEqual(self.classify(latest_age_ms=None)[0],'UNAVAILABLE')
    def test_stale(self): self.assertEqual(self.classify(latest_age_ms=2501)[0],'UNAVAILABLE')
    def test_reconnect(self): self.assertEqual(self.classify(resets=1)[0],'UNAVAILABLE')
    def test_lagged(self): self.assertEqual(self.classify(lagged=1)[0],'UNAVAILABLE')
    def test_wide_technical(self): self.assertEqual(self.classify(median_spread_bps='200')[0],'TECHNICAL')
    def test_depth_technical(self): self.assertEqual(self.classify(p10_depth_usdt='1')[0],'TECHNICAL')
    def test_entry_depth_multiple_is_used_without_blocking_technical_trials(self):
        kind,reasons,details=self.classify(p10_depth_usdt='20')
        self.assertEqual(kind,'TECHNICAL')
        self.assertIsNotNone(details)
        self.assertIn('30 USDT',reasons[0])
        self.assertEqual(self.classify(p10_depth_usdt='30')[0],'STRATEGY')

    def test_no_fees(self): self.assertEqual(self.classify(maker_public=None)[0],'STRATEGY')
    def test_missing_fee_fallback(self): self.assertEqual(m.classify(r(maker_public=None),m.paper_config(dict(CFG,maker_fee_paper='0.001')),20)[0],'TECHNICAL')
    def test_public_fee_overrides_floor(self): self.assertEqual(m.classify(r(maker_public='0',median_spread_bps='3'),m.paper_config(dict(CFG,maker_fee_paper='0.001')),20)[0],'STRATEGY')
    def test_fee_math(self): self.assertEqual(self.classify(maker_public='0.001',median_spread_bps='5')[0],'TECHNICAL')
    def test_bad_values(self): self.assertEqual(self.classify(median_spread_bps='NaN')[0],'UNAVAILABLE')
    def test_real_btc_observation(self):
        self.assertEqual(self.classify(books=362,warmed=330,buys=24,sells=33,latest_age_ms=48,median_spread_bps='0.0020895589',maker_public='0',taker_public='0.0005')[0],'TECHNICAL')
    def test_rate_limit(self):
        with patch.object(m.subprocess,'run',return_value=SimpleNamespace(stdout='',stderr='Error: HTTP 429',returncode=1)):
            with self.assertRaises(m.old.StopScan):m.probe(Path('binary'),'ACTIVEUSDT',20)
    def test_process_no_keys(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/'fake'; f.write_text('#!'+sys.executable+'\nimport os,sys\nassert sys.argv[1:]==["probe","ACTIVEUSDT","20"]\nassert "MEXC_API_KEY" not in os.environ and "MEXC_API_SECRET" not in os.environ\nprint('+repr('PROBE_JSON '+json.dumps(r()))+')\n');f.chmod(0o700)
            with patch.dict(os.environ,{'MEXC_API_KEY':'x','MEXC_API_SECRET':'y'}):self.assertEqual(m.probe(f,'ACTIVEUSDT',20)[0]['books'],80)

class Integration(unittest.TestCase):
    def fake(self, inactive=False):
        syms=['WIDEUSDT','NARROWUSDT','SMALLUSDT']; a=Mock()
        def get(path,**kw):
            if path=='/api/v3/defaultSymbols':return {'data':syms}
            if path=='/api/v3/exchangeInfo':return {'symbols':[meta(s) for s in syms]}
            if path=='/api/v3/ticker/24hr':return [vol(s) for s in syms]
            if path=='/api/v3/ticker/bookTicker':return [book(s,askPrice={'WIDEUSDT':'100.95','NARROWUSDT':'100.03','SMALLUSDT':'100.0001'}[s]) for s in syms]
            if path=='/api/v3/time':return {'serverTime':NOW}
            if path=='/api/v3/trades':return [] if inactive or kw['symbol']=='WIDEUSDT' else [oldtest.row(i%2==0) for i in range(10)]
            raise AssertionError(path)
        a.get.side_effect=get;return a
    def fake_probe(self,b,s,seconds):
        if s=='WIDEUSDT':return r(symbol=s,books=0,warmed=0,generation=None),''
        return r(symbol=s,median_spread_bps='3' if s=='NARROWUSDT' else '.01'),''
    def test_select_narrow(self):
        with patch.object(m,'probe',side_effect=self.fake_probe),contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(m.pick(self.fake(),Path('bin'),m.paper_config(CFG),args())[1],'NARROWUSDT')
    def test_fallback_technical(self):
        with patch.object(m,'probe',side_effect=self.fake_probe),contextlib.redirect_stdout(io.StringIO()):
            item=m.pick(self.fake(),Path('bin'),m.paper_config(CFG),args(symbol='SMALLUSDT'));self.assertEqual(item[-1],'TECHNICAL')
    def test_no_activity_rest_still_probes(self):
        with patch.object(m,'probe',side_effect=self.fake_probe) as p,contextlib.redirect_stdout(io.StringIO()):
            self.assertIsNotNone(m.pick(self.fake(True),Path('bin'),m.paper_config(CFG),args()));self.assertTrue(p.called)
    def test_no_valid_feed(self):
        with patch.object(m,'probe',return_value=({},'failed')),contextlib.redirect_stdout(io.StringIO()):self.assertIsNone(m.pick(self.fake(),Path('bin'),m.paper_config(CFG),args()))
    def test_direct_does_not_call_bulk_api(self):
        api=Mock()
        with patch.object(m,'probe',return_value=(r(symbol='BTCUSDT',median_spread_bps='.002'),'')),contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(m.pick(api,Path('bin'),m.paper_config(CFG),args(symbol='BTCUSDT'))[-1],'TECHNICAL');api.get.assert_not_called()
    def test_control_fallback(self):
        def f(b,s,sec):
            return (r(symbol=s,median_spread_bps='.002'),'') if s=='BTCUSDT' else ({},'unavailable')
        with patch.object(m,'probe',side_effect=f),contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(m.pick(self.fake(),Path('bin'),m.paper_config(CFG),args())[1],'BTCUSDT')
    def test_control_no_duplicate(self):
        with patch.object(m,'probe',return_value=({},'failed')) as p,contextlib.redirect_stdout(io.StringIO()):
            m.pick(self.fake(),Path('bin'),m.paper_config(CFG),args());syms=[c.args[1] for c in p.call_args_list];self.assertEqual(len(syms),len(set(syms)))
    def test_only_paper(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'config';p.write_text(json.dumps(CFG));old=p.read_text()
            with patch.object(m.base,'build_verified',return_value=True),patch.object(m,'pick',return_value=((1,), 'NARROWUSDT',D(0),D('.001'),'TECHNICAL')),patch.object(m.base,'paper',return_value=0) as call,contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(m.main(['--config',str(p),'--paper','--duration','60']),0); self.assertEqual(call.call_args.args[2:4],('NARROWUSDT',60));self.assertEqual(p.read_text(),old)
    def test_real_paper_launcher_isolated(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d); f=root/'fake';f.write_text('#!'+sys.executable+'\nimport os,sys,json,pathlib\nassert sys.argv[1]=="paper"\nassert "MEXC_API_KEY" not in os.environ and "MEXC_API_SECRET" not in os.environ\np=pathlib.Path(sys.argv[2]); assert p.parent==pathlib.Path.cwd()\nassert json.loads(p.read_text())["symbol"]=="ACTIVEUSDT"\n');f.chmod(0o700)
            with patch.object(m.base,'ROOT',root),patch.dict(os.environ,{'MEXC_API_KEY':'x','MEXC_API_SECRET':'y'}),contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(m.base.paper(f,m.paper_config(CFG),'ACTIVEUSDT',30),0)
                self.assertEqual(len(list((root/'paper-runs').glob('*/config.json'))),1)
    def test_default_no_paper(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'config';p.write_text(json.dumps(CFG))
            with patch.object(m.base,'build_verified',return_value=True),patch.object(m,'pick',return_value=((1,), 'NARROWUSDT',D(0),D('.001'),'STRATEGY')),patch.object(m.base,'paper') as call,contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(m.main(['--config',str(p)]),0);call.assert_not_called()

if __name__=='__main__': unittest.main()
