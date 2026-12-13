import contextlib
import io
import json
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch, Mock
import scan_v041 as m

CFG = {'capital':'50','order_usdt':'10','daily_stop':'2.5','daily_target':'10','min_net_bps':'12','max_spread_bps':'100','min_depth_multiple':'3','maker_fee_paper':'0','taker_fee_paper':'0.001','stale_ms':2500}
NOW = 1797076180597

def args(**kw):
    a = dict(include_tokenized=False, public_maker=True, min_volume=D(100000), cycles=1, precheck=60, candidates=12, workers=2, probe_seconds=35, min_books=20, min_warmed=10, min_trades_per_side=2, retry_seconds=30)
    a.update(kw)
    return SimpleNamespace(**a)

def meta(symbol='ACTIVEUSDT', **kw):
    x=dict(symbol=symbol, quoteAsset='USDT', isSpotTradingAllowed=True,status='1',st=False,tradeSideType=1,orderTypes=['LIMIT_MAKER','MARKET'],baseSizePrecision='0',quoteAmountPrecision='1',quoteAmountPrecisionMarket='1',makerCommission='0',takerCommission='0.0008',conceptPlateIds=[],conceptPlates=[])
    x.update(kw)
    return x

def book(symbol='ACTIVEUSDT', **kw):
    x=dict(symbol=symbol,bidPrice='100',askPrice='100.20',bidQty='5',askQty='5'); x.update(kw); return x

def volume(symbol='ACTIVEUSDT',**kw):
    x=dict(symbol=symbol,quoteVolume='1000000'); x.update(kw); return x

def row(side=False,age=1000,**kw):
    x=dict(time=NOW-age,price='100',qty='1',isBuyerMaker=side,id=None); x.update(kw); return x

def summary(symbol='ACTIVEUSDT',**kw):
    x=dict(symbol=symbol,seconds=35,books=80,warmed=70,buys=15,sells=14,lagged=0,resets=0,generation=1,first_update_ms=500,latest_age_ms=100,max_gap_ms=1000,p10_spread_bps='18',median_spread_bps='20',p90_spread_bps='25',p10_depth_usdt='100',maker_public='0',taker_public='0.0008');x.update(kw);return x

def one(meta_kw=None, book_kw=None, volume_kw=None, cfg=None, a=None):
    return m.discover(['ACTIVEUSDT'],{'ACTIVEUSDT':meta(**(meta_kw or {}))},{'ACTIVEUSDT':volume(**(volume_kw or {}))},{'ACTIVEUSDT':book(**(book_kw or {}))},cfg or CFG,a or args())

class Scanner(unittest.TestCase):
    def test_zero_minimum_valid(self): self.assertEqual(len(one()[0]),1)
    def test_st(self): self.assertEqual(one({'st':True})[1]['symbol_rules'],1)
    def test_unknown_st(self): self.assertFalse(one({'st':None})[0])
    def test_paused(self): self.assertFalse(one({'status':'2'})[0])
    def test_side_restricted(self): self.assertFalse(one({'tradeSideType':2})[0])
    def test_market_required(self): self.assertFalse(one({'orderTypes':['LIMIT_MAKER']})[0])
    def test_bad_order_types(self): self.assertFalse(one({'orderTypes':[{}]})[0])
    def test_tokenized_name(self): self.assertFalse(one({'conceptPlates':['Tokenized Stocks']})[0])
    def test_tokenized_id(self): self.assertFalse(one({'conceptPlateIds':[56]})[0])
    def test_tokenized_explicit(self): self.assertTrue(one({'conceptPlateIds':[56]},a=args(include_tokenized=True))[0])
    def test_fee_floor(self): self.assertFalse(one(cfg=dict(CFG,maker_fee_paper='0.001'),a=args(public_maker=False))[0])
    def test_missing_public_fee(self): self.assertFalse(one({'makerCommission':None})[0])
    def test_higher_fee(self): self.assertFalse(one({'makerCommission':'0.001'})[0])
    def test_unknown_fee_default_floor(self): self.assertFalse(one({'makerCommission':None},cfg=dict(CFG,maker_fee_paper='0.001'),a=args(public_maker=False))[0])
    def test_negative_fee(self): self.assertFalse(one({'makerCommission':'-0.01'})[0])
    def test_crossed(self): self.assertFalse(one(book_kw={'askPrice':'99'})[0])
    def test_tiny_depth(self): self.assertFalse(one(book_kw={'bidQty':'0.001'})[0])
    def test_volume_low(self): self.assertFalse(one(volume_kw={'quoteVolume':'1000'})[0])
    def test_volume_null(self): self.assertFalse(one(volume_kw={'quoteVolume':None})[0])
    def test_volume_nan(self): self.assertFalse(one(volume_kw={'quoteVolume':'NaN'})[0])
    def test_market_min(self): self.assertFalse(one({'quoteAmountPrecisionMarket':'20'})[0])
    def test_min_qty(self): self.assertFalse(one({'baseSizePrecision':'1'})[0])
    def test_too_wide(self): self.assertFalse(one(book_kw={'askPrice':'102'})[0])
    def test_too_narrow(self): self.assertFalse(one(book_kw={'askPrice':'100.01'})[0])
    def test_discovery_only_allowed(self): self.assertFalse(m.discover([],{'ACTIVEUSDT':meta()},{'ACTIVEUSDT':volume()},{'ACTIVEUSDT':book()},CFG,args())[0])
    def test_shortlist_activity_proxy(self):
        c=[m.Candidate(f'S{i}USDT',D(100-i),D(90-i),D(100),D(i+1),D(0),D(0)) for i in range(10)]
        r=m.shortlist(c,5); self.assertEqual(len(set(x.symbol for x in r)),5); self.assertEqual(r[0].symbol,'S9USDT')
    def test_activity_sides(self): self.assertEqual(m.activity([row(False),row(True)],NOW),(1,1,1000,D(100)))
    def test_activity_old(self): self.assertEqual(m.activity([row(age=120001)],NOW)[:3],(0,0,None))
    def test_activity_future(self): self.assertEqual(m.activity([row(age=-2001)],NOW)[:3],(0,0,None))
    def test_activity_invalid(self): self.assertEqual(m.activity([row(isBuyerMaker='false'),row(qty='0'),row(price='NaN')],NOW)[:3],(0,0,None))
    def test_activity_empty(self): self.assertEqual(m.activity([],NOW)[:3],(0,0,None))
    def test_activity_rank(self):
        c=one()[0][0]; self.assertGreater(m.activity_rank((6,6,100,D(10)),c),m.activity_rank((1,20,100,D(100)),c))
    def test_duplicate_symbol(self):
        with self.assertRaises(m.StopScan): m.index([meta(),meta()],'test')
    def test_get_only_allowlist(self):
        with self.assertRaises(m.StopScan): m.Public().get('/api/v3/order')
    def test_http_rate_limit(self):
        api=m.Public(); api.opener=Mock(); api.opener.open.side_effect=m.urllib.error.HTTPError('https://api.mexc.com',429,'rate',{},None)
        with self.assertRaisesRegex(m.StopScan,'429'): api.get('/api/v3/time')
        self.assertEqual(api.opener.open.call_count,1)
    def test_probe_pass(self):
        p=SimpleNamespace(stdout='PROBE_JSON '+json.dumps(summary()),stderr='',returncode=0)
        with patch.object(m.subprocess,'run',return_value=p) as run:
            self.assertTrue(m.probe(Path('binary'),'ACTIVEUSDT',CFG,args())[1]); self.assertEqual(run.call_args.args[0],['binary','probe','ACTIVEUSDT','35'])
    def test_probe_stale(self):
        p=SimpleNamespace(stdout='PROBE_JSON '+json.dumps(summary(latest_age_ms=None)),stderr='',returncode=0)
        with patch.object(m.subprocess,'run',return_value=p): self.assertFalse(m.probe(Path('binary'),'ACTIVEUSDT',CFG,args())[1])
    def test_probe_zero_books(self):
        p=SimpleNamespace(stdout='PROBE_JSON '+json.dumps(summary(books=0,generation=None)),stderr='',returncode=0)
        with patch.object(m.subprocess,'run',return_value=p): self.assertIn('no synchronized L2',m.probe(Path('binary'),'ACTIVEUSDT',CFG,args())[2][0])
    def test_probe_reconnect(self):
        p=SimpleNamespace(stdout='PROBE_JSON '+json.dumps(summary(resets=1)),stderr='',returncode=0)
        with patch.object(m.subprocess,'run',return_value=p): self.assertFalse(m.probe(Path('binary'),'ACTIVEUSDT',CFG,args())[1])
    def test_probe_fee_missing(self):
        p=SimpleNamespace(stdout='PROBE_JSON '+json.dumps(summary(maker_public=None)),stderr='',returncode=0)
        with patch.object(m.subprocess,'run',return_value=p): self.assertFalse(m.probe(Path('binary'),'ACTIVEUSDT',CFG,args())[1])
    def test_probe_rate_limit(self):
        p=SimpleNamespace(stdout='',stderr='Error: HTTP 429',returncode=1)
        with patch.object(m.subprocess,'run',return_value=p):
            with self.assertRaises(m.StopScan): m.probe(Path('binary'),'ACTIVEUSDT',CFG,args())
    def test_probe_wrong_symbol(self):
        p=SimpleNamespace(stdout='PROBE_JSON '+json.dumps(summary('OTHERUSDT')),stderr='',returncode=0)
        with patch.object(m.subprocess,'run',return_value=p): self.assertFalse(m.probe(Path('binary'),'ACTIVEUSDT',CFG,args())[1])
    def test_checksum(self):
        import hashlib
        with tempfile.TemporaryDirectory() as d:
            b=Path(d)/'binary'; marker=Path(d)/'marker'; b.write_bytes(b'fake'); marker.write_text(hashlib.sha256(b'fake').hexdigest()+'  binary\n'); self.assertTrue(m.base.build_verified(b,marker)); b.write_bytes(b'tampered');self.assertFalse(m.base.build_verified(b,marker))

class Integration(unittest.TestCase):
    def api(self, active=True):
        a=Mock(); syms=['ACTIVEUSDT','WIDEUSDT']; rows=[row(i%2==0) for i in range(10)]
        def get(path,**kw):
            return {'/api/v3/defaultSymbols':lambda:{'data':syms},'/api/v3/exchangeInfo':lambda:{'symbols':[meta(s) for s in syms]},'/api/v3/ticker/24hr':lambda:[volume(s) for s in syms],'/api/v3/ticker/bookTicker':lambda:[book(s,askPrice='100.95' if s=='WIDEUSDT' else '100.20') for s in syms],'/api/v3/time':lambda:{'serverTime':NOW},'/api/v3/trades':lambda:rows if active and kw['symbol']=='ACTIVEUSDT' else [row(age=300000)]}[path]()
        a.get.side_effect=get; return a
    def test_active_beats_wide_and_final_recheck(self):
        cfg=dict(CFG); a=self.api(); r=summary(); good=(r,True,[],(14,29,80,D(18),D(100)),[])
        with contextlib.redirect_stdout(io.StringIO()),patch.object(m,'probe',return_value=good) as probe:
            self.assertEqual(m.pick(a,Path('binary'),cfg,args()),'ACTIVEUSDT'); self.assertEqual([x.args[1] for x in probe.call_args_list],['ACTIVEUSDT','ACTIVEUSDT']);self.assertEqual(cfg['taker_fee_paper'],'0.001')
    def test_no_active_no_probe(self):
        with contextlib.redirect_stdout(io.StringIO()),patch.object(m,'probe') as probe:
            self.assertIsNone(m.pick(self.api(False),Path('binary'),dict(CFG),args()));probe.assert_not_called()
    def test_final_recheck_rejects(self):
        good=(summary(),True,[],(14,29,80,D(18),D(100)),[]);bad=(summary(),False,['stale'],None,[])
        with contextlib.redirect_stdout(io.StringIO()),patch.object(m,'probe',side_effect=[good,bad]): self.assertIsNone(m.pick(self.api(),Path('binary'),dict(CFG),args()))
    def test_rate_limit_stops(self):
        with contextlib.redirect_stdout(io.StringIO()),patch.object(m,'probe',side_effect=m.StopScan('429')):
            with self.assertRaises(m.StopScan): m.pick(self.api(),Path('binary'),dict(CFG),args())

class RealProcess(unittest.TestCase):
    def test_public_probe_subprocess_no_secrets(self):
        import os
        import sys
        with tempfile.TemporaryDirectory() as d:
            fake=Path(d)/'fake-probe'
            fake.write_text('#!'+sys.executable+'\nimport os,sys,json\nassert sys.argv[1:]==["probe","ACTIVEUSDT","35"]\nassert "MEXC_API_KEY" not in os.environ and "MEXC_API_SECRET" not in os.environ\nprint("PROBE_JSON "+'+repr(json.dumps(summary()))+')\n')
            fake.chmod(0o700)
            with patch.dict(os.environ,{'MEXC_API_KEY':'fake','MEXC_API_SECRET':'fake'}):
                self.assertTrue(m.probe(fake,'ACTIVEUSDT',CFG,args())[1])
    def test_user_rejected_counts(self):
        # User-observed counts: none qualify, even before spread/fee checks.
        observed=[(0,0,2),(0,0,2),(0,1,1),(0,2,1),(0,1,1),(1,2,0),(0,1,0),(34,0,1),(0,0,2),(11,0,1),(10,2,1),(1,0,2)]
        for books,buys,sells in observed:
            with self.subTest(books=books,buys=buys,sells=sells):
                r=summary(books=books,buys=buys,sells=sells,warmed=min(books,10))
                self.assertFalse(m.base.qualify(r,CFG,args())[0])
    def test_probe_debug_diagnostics(self):
        p=SimpleNamespace(stdout='PROBE_JSON '+json.dumps(summary(books=0,generation=None)),stderr='WARN websocket reconnect: L2 sequence gap',returncode=0)
        with patch.object(m.subprocess,'run',return_value=p):
            self.assertIn('L2 sequence gap',m.probe(Path('binary'),'ACTIVEUSDT',CFG,args())[4][0])
    def test_no_public_maker_changes_to_original(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'config.json'; old=json.dumps(dict(CFG,maker_fee_paper='0.001')); p.write_text(old)
            with patch.object(m.base,'build_verified',return_value=True),patch.object(m,'pick',return_value=None) as pick,patch.object(m.sys,'argv',['scan_v041.py','--config',str(p),'--public-maker']),contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(m.main(),3)
                self.assertEqual(pick.call_args.args[2]['maker_fee_paper'],'0')
                self.assertEqual(p.read_text(),old)

if __name__=='__main__': unittest.main(verbosity=2)
