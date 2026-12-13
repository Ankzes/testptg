import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import tempfile
import unittest
from decimal import Decimal as D
from unittest.mock import patch
import upgrade as u
import auto_paper as a

HERE=Path(__file__).resolve().parent
FIX=(HERE/'api_excerpt.fixture').read_text()
FEED=(HERE.parent/'feed_session.rs').read_text()
CFG={'symbol':'BTCUSDT','capital':'50','order_usdt':'10','daily_target':'10','daily_stop':'2.50','min_net_bps':'12','max_spread_bps':'100','min_depth_multiple':'3','maker_fee_paper':'0.001','taker_fee_paper':'0.001','stale_ms':2500}
ARGS=argparse.Namespace(probe_seconds=20,min_books=20,min_warmed=10,min_trades_per_side=2,candidates=12,workers=2,cycles=1,retry_seconds=20)
BASE={'symbol':'GOODUSDT','seconds':20,'books':80,'warmed':60,'buys':8,'sells':9,'lagged':0,'resets':0,'generation':1,'first_update_ms':400,'latest_age_ms':100,'max_gap_ms':1000,'median_spread_bps':'65','p10_spread_bps':'55','p90_spread_bps':'75','p10_depth_usdt':'120'}

class A01Compatibility(unittest.TestCase):
    def test_api_original_shape(self):
        s=u.patch_api(FIX); self.assertIn('Self::rules_from_symbol(x)',s); self.assertIn('Ok(accepted)',s)
    def test_api_repaired_shape(self):
        s=u.patch_api(FIX)
        import re
        parser=s[s.index('ensure!(tick > D::ZERO'):s.index('min_qty = min_qty.max(step);')+len('min_qty = min_qty.max(step);')]
        old=r'ensure!\(tick>D::ZERO&&step>D::ZERO&&min_qty>D::ZERO&&min_notional>D::ZERO&&market_min>=D::ZERO,"bad symbol rules"\);'
        v=re.sub(old,lambda _:parser,FIX)
        v=v.replace('rows.sort_by(|a,b|b.0.cmp(&a.0))','rows.sort_by_key(|a| std::cmp::Reverse(a.0))')
        self.assertIn('Ok(accepted)',u.patch_api(v))
    def test_main_formatted(self):
        for sig in ('async fn main() -> Result<()> {','async fn main()->anyhow::Result<()>{'):
            self.assertIn('feed::probe',u.patch_main(sig+'Ok(())}'))
    def test_fail_closed_anchor(self):
        with self.assertRaises(ValueError): u.patch_api('unknown')
        with self.assertRaises(ValueError): u.patch_main('fn main() {}')
    def test_double_patch_fails(self):
        with self.assertRaises(ValueError): u.patch_api(u.patch_api(FIX))

class A02Rules(unittest.TestCase):
    def test_shared_parser(self):
        s=u.patch_api(FIX); self.assertEqual(s.count('fn rules_from_symbol'),1); self.assertIn('let rules = Self::rules_from_symbol(x)?',s)
    def test_st_explicit_false(self): self.assertIn('x["st"] == false || x["st"] == "false"',u.patch_api(FIX))
    def test_zero_minimum(self):
        s=u.patch_api(FIX); self.assertIn('min_qty >= D::ZERO',s); self.assertIn('min_qty = min_qty.max(step);',s)
    def test_preserve_signature_guard(self):
        s=u.patch_api(FIX); self.assertIn('signature(self.secret.as_ref()',s); self.assertIn('cfg!(feature="live-trading")',s)
    def test_regression_fixture_written(self):
        s=(HERE.parent/'rules_tests.rs').read_text(); self.assertEqual(s.count('#[test]'),4); self.assertIn('TTMIONUSDT',s)

# Independent sequence oracle; not an execution of Rust.
def bridge(version, deltas):
    bridged=False
    applied=[]
    for first,last in deltas:
        if first<=0 or last<first: raise ValueError('bad interval')
        if last<=version: continue
        if (bridged and first != version+1) or (not bridged and first > version+1):
            raise ValueError('gap or overlap')
        version=last; bridged=True; applied.append(version)
    return version,applied

class A03L2Sequence(unittest.TestCase):
    def test_duplicate_before_bridge(self): self.assertEqual(bridge(10,[(8,10),(9,12),(13,15)]),(15,[12,15]))
    def test_quiet_no_publish(self): self.assertEqual(bridge(10,[(8,10)]),(10,[]))
    def test_gap(self):
        with self.assertRaises(ValueError): bridge(10,[(12,13)])
    def test_overlap_after_bridge(self):
        with self.assertRaises(ValueError): bridge(10,[(11,12),(12,14)])
    def test_random_sequences(self):
        rng=random.Random(44)
        for _ in range(5000):
            v=rng.randint(10,100000); width=rng.randint(1,20)
            delta=[(v-1,v),(v-rng.randint(0,4),v+width),(v+width+1,v+width+3)]
            self.assertEqual(bridge(v,delta)[0],v+width+3)
            with self.assertRaises(ValueError): bridge(v,delta[:-1]+[(v+width+2,v+width+3)])

class A04SnapshotBuffer(unittest.TestCase):
    def test_concurrent_snapshot_branch(self):
        self.assertIn('result = async { snapshot.as_mut()',FEED); self.assertIn('item = ws.next()',FEED)
    def test_documented_bootstrap(self): self.assertIn('if d.version() < first',FEED)
    def test_retry_and_bound(self):
        for t in ('attempts < 5','pending.len() <= 256','Duration::from_millis(300)'): self.assertIn(t,FEED)
    def test_no_partial_publish(self):
        s=FEED[FEED.index('fn publish_pending'):FEED.index('pub async fn session')]
        self.assertLess(s.index('depth.apply(&delta)?'),s.index('tx.send_replace(Some(bk))'))
        self.assertIn('latest = Some(bk);',s)
    def test_old_event_not_fresh(self):
        self.assertIn('bk.at.checked_sub',FEED); self.assertIn('no synchronized fresh book',FEED)

class A05FeedQualification(unittest.TestCase):
    def test_good(self): self.assertTrue(a.qualify(BASE,CFG,ARGS)[0])
    def test_sparse_depth(self): self.assertFalse(a.qualify(dict(BASE,books=2),CFG,ARGS)[0])
    def test_no_trade(self): self.assertFalse(a.qualify(dict(BASE,sells=0),CFG,ARGS)[0])
    def test_stale(self): self.assertFalse(a.qualify(dict(BASE,latest_age_ms=2501),CFG,ARGS)[0])
    def test_gap(self): self.assertFalse(a.qualify(dict(BASE,max_gap_ms=5000),CFG,ARGS)[0])
    def test_reset(self): self.assertFalse(a.qualify(dict(BASE,generation=2),CFG,ARGS)[0])
    def test_lag(self): self.assertFalse(a.qualify(dict(BASE,lagged=1),CFG,ARGS)[0])
    def test_missing(self): self.assertFalse(a.qualify(dict(BASE,first_update_ms=None),CFG,ARGS)[0])
    def test_no_warmup(self): self.assertFalse(a.qualify(dict(BASE,warmed=0),CFG,ARGS)[0])

class A06FinancialMath(unittest.TestCase):
    def test_decimal_fee_math(self): self.assertAlmostEqual(a.estimated_net(D('100'),D('.001')),D('79.82017982017982017982017982'))
    def test_low_net(self): self.assertFalse(a.qualify(dict(BASE,p10_spread_bps='22'),CFG,ARGS)[0])
    def test_high_spread(self): self.assertFalse(a.qualify(dict(BASE,p90_spread_bps='110'),CFG,ARGS)[0])
    def test_depth(self): self.assertFalse(a.qualify(dict(BASE,p10_depth_usdt='29.99'),CFG,ARGS)[0])
    def test_invalid_budget(self):
        with self.assertRaises(ValueError): a.validate_config(dict(CFG,order_usdt='51'))
    def test_bad_fee(self):
        with self.assertRaises(ValueError): a.validate_config(dict(CFG,maker_fee_paper='NaN'))
    def test_normal_config(self): a.validate_config(CFG)
    def test_public_fee_floor(self):
        self.assertEqual(a.effective_fees(dict(BASE,maker_public='0',taker_public='0.002'),CFG),(D('0.001'),D('0.002')))
    def test_high_public_fee_rejects(self):
        self.assertFalse(a.qualify(dict(BASE,maker_public='0.01'),CFG,ARGS)[0])
    def test_invalid_public_fee_rejects(self):
        self.assertFalse(a.qualify(dict(BASE,maker_public='NaN'),CFG,ARGS)[0])

class A07ScanRank(unittest.TestCase):
    def test_parse(self):
        s='header\nGOODUSDT 99.56 79.38 1251.88 151454\n18 candidates; paper validation required; fees are estimates\n';self.assertEqual(list(a.parse_scan(s)),['GOODUSDT'])
    def test_bad_rows(self): self.assertEqual(a.parse_scan('XUSDT NaN 12 3 4\n../USDT 30 25 6 8\nXUSDT 20 5 -1 8'),{})
    def test_intersection(self):
        row=(D(50),D(30),D(100),D(1000)); self.assertEqual(a.stable_candidates([{'AUSDT':row,'BUSDT':row},{'BUSDT':row},{'BUSDT':row}]),['BUSDT'])
    def test_worst_case_rank(self):
        r=lambda n:(D(50),D(n),D(100),D(1000)); self.assertEqual(a.stable_candidates([{'AUSDT':r(100),'BUSDT':r(30)},{'AUSDT':r(5),'BUSDT':r(30)}]),['BUSDT','AUSDT'])
    def test_no_candidates(self): self.assertEqual(a.stable_candidates([{},{}]),[])
    def test_probe_wrong_symbol(self):
        with self.assertRaises(ValueError): a.parse_probe('PROBE_JSON '+json.dumps(BASE),'BADUSDT')

class A08IntegrationMock(unittest.TestCase):
    def test_auto_picks_only_valid(self):
        def fake(binary,args,timeout):
            if args[0]=='scan': return 'GOODUSDT 65 45 100 100000\nQUIETUSDT 99 79 100 100000'
            r=dict(BASE,symbol=args[1]);
            if args[1]=='QUIETUSDT': r['books']=2
            return 'PROBE_JSON '+json.dumps(r)
        with patch.object(a,'run_public',side_effect=fake), patch.object(a.time,'sleep'):
            self.assertEqual(a.pick(Path('mock'),Path('config'),dict(CFG),ARGS),'GOODUSDT')
    def test_none_does_not_relax(self):
        with patch.object(a,'run_public',return_value='0 candidates'),patch.object(a.time,'sleep'):
            self.assertIsNone(a.pick(Path('mock'),Path('config'),CFG,ARGS))
    def test_subprocess_failure(self):
        with patch.object(a,'run_public',side_effect=RuntimeError('rate limited')):
            self.assertFalse(a.probe_one(Path('mock'),'GOODUSDT',CFG,ARGS)[2])
    def test_public_env(self):
        with patch.dict(os.environ,{'MEXC_API_KEY':'secret','MEXC_API_SECRET':'secret'}):
            env=a.safe_env();self.assertNotIn('MEXC_API_KEY',env);self.assertNotIn('MEXC_API_SECRET',env)
    def test_paper_process_and_state(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d); binary=root/'mock-bot'; binary.write_text('#!/usr/bin/env python3\nimport os,sys,json\nfrom pathlib import Path\nassert sys.argv[1]=="paper"\nassert "MEXC_API_KEY" not in os.environ\nassert json.load(open(sys.argv[2]))["symbol"]=="GOODUSDT"\nPath("test-state").write_text("ok")\n');binary.chmod(0o700)
            with patch.object(a,'ROOT',root),patch.dict(os.environ,{'MEXC_API_KEY':'secret'}):
                self.assertEqual(a.paper(binary,CFG,'GOODUSDT',2),0)
                self.assertEqual(a.paper(binary,CFG,'GOODUSDT',2),0)
            self.assertEqual(len(list((root/'paper-runs').glob('*/test-state'))),2)

class A09DeploymentIsolation(unittest.TestCase):
    def source(self,root):
        src=root/'old'; (src/'src').mkdir(parents=True)
        (src/'Cargo.toml').write_text('[package]\nversion = "0.3.0"\n')
        (src/'src/api.rs').write_text(FIX)
        (src/'src/replay.rs').write_text('sim.last.as_ref()')
        (src/'src/feed.rs').write_text('struct Envelope {}\npub fn start(){}\npub async fn session() {}\n#[cfg(test)]\nmod tests {}')
        (src/'src/main.rs').write_text('async fn main() -> Result<()> { Ok(()) }')
        (src/'src/l2.rs').touch(); (src/'src/model.rs').touch();(src/'config.json').write_text(json.dumps(CFG))
        (src/'.env').write_text('SECRET');(src/'state').mkdir();(src/'state/old').touch()
        return src
    def test_copy_no_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);src=self.source(root);dest=root/'new';u.copy_and_patch(src,dest)
            self.assertEqual((src/'src/api.rs').read_text(),FIX);self.assertFalse((dest/'.env').exists());self.assertFalse((dest/'state').exists())
            self.assertIn('0.4.0-rc.1',(dest/'Cargo.toml').read_text());self.assertIn('live disabled',(dest/'src/main.rs').read_text())
            with self.assertRaises(ValueError): u.copy_and_patch(src,dest)
    def test_invalid_source_no_destination(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);src=self.source(root);(src/'src/main.rs').write_text('bad');dest=root/'new'
            with self.assertRaises(ValueError):u.copy_and_patch(src,dest)
            self.assertFalse(dest.exists())
    def test_reject_secrets_in_paper_config(self):
        with self.assertRaises(ValueError):a.validate_config(dict(CFG,api_key='x'))
    def test_build_checksum(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);b=root/'bin';m=root/'marker';b.write_bytes(b'old');m.write_text(hashlib.sha256(b'old').hexdigest()+'  bin\n');self.assertTrue(a.build_verified(b,m));b.write_bytes(b'new');self.assertFalse(a.build_verified(b,m))

class A10Packaging(unittest.TestCase):
    def test_python_syntax(self):
        for file in ('upgrade.py','auto_paper.py'):compile((HERE.parent/file).read_text(),file,'exec')
    def test_shell_syntax(self): subprocess.run(['bash','-n',str(HERE.parent/'build-and-check.sh')],check=True)
    def test_build_gate_order(self):
        s=(HERE.parent/'build-and-check.sh').read_text();self.assertLess(s.index('cargo test'),s.index('cargo build'));self.assertLess(s.index('cargo clippy'),s.index('sha256sum'))
    def test_no_live_cli_in_supervisor(self):
        s=(HERE.parent/'auto_paper.py').read_text();self.assertIn("[str(binary),'paper',str(config)]",s);self.assertNotIn("[str(binary),'live'",s)
    def test_probe_limits(self):
        self.assertIn('(5..=120)',FEED);self.assertIn('max_message_size: Some(1024 * 1024)',FEED)

if __name__=='__main__': unittest.main()
