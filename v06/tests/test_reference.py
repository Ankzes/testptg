"""Independent Python reference checks, NOT tests of compiled Rust."""
from decimal import Decimal as D, ROUND_FLOOR, ROUND_CEILING
from pathlib import Path
import unittest, random, json, hmac, hashlib
ROOT = Path(__file__).resolve().parents[1]
C=json.loads((ROOT/'config.json').read_text())
def floor(x,s): return (x/s).to_integral_value(rounding=ROUND_FLOOR)*s
def ceil(x,s): return (x/s).to_integral_value(rounding=ROUND_CEILING)*s
def net(b,a,f): return a*(1-f)/(b*(1+f))-1
def reserve(): return D(C['order_usdt'])*(D(C['position_stop_bps'])/10000+D(C['maker_fee_paper'])+D(C['taker_fee_paper'])+D(C['slippage_bps_paper'])/10000)
def halt(p): return p<=-D(C['daily_stop']) or p>=D(C['daily_target'])
def settlement(before,after,done,quote,fee,buy):
    cash,base=(before[0]-after[0],after[1]-before[1]) if buy else (after[0]-before[0],before[1]-after[1])
    if done==0:return before==after
    if cash<=0 or base<=0:return False
    ct=min(quote*D('.0001'),D('.0001'));bt=done*D('.0001')
    if buy:return quote-ct<=cash<=quote*(1+fee)+ct and done*(1-fee)-bt<=base<=done+bt
    return quote*(1-fee)-ct<=cash<=quote+ct and done-bt<=base<=done*(1+fee)+bt
class Reference(unittest.TestCase):
    def test_hmac(self):
        q=b'symbol=BTCUSDT&side=BUY&type=LIMIT&quantity=1&price=11&recvWindow=5000&timestamp=1644489390087'
        self.assertEqual(hmac.new(b'45d0b3c26f2644f19bfb98b07741b2f5',q,hashlib.sha256).hexdigest(),'fd3e4e8543c5188531eb7279d68ae7d26a573d0fc5ab0d18eb692451654d837a')
    def test_round_floor(self):self.assertEqual(floor(D('1.239'),D('.01')),D('1.23'))
    def test_round_ceil(self):self.assertEqual(ceil(D('1.231'),D('.01')),D('1.24'))
    def test_positive_edge(self):self.assertGreater(net(D(100),D('100.5'),D('.001')),D('.0012'))
    def test_negative_edge(self):self.assertLess(net(D(100),D('100.5'),D('.003')),0)
    def test_stop_exact(self):self.assertTrue(halt(D('-2.50')))
    def test_stop_above(self):self.assertFalse(halt(D('-2.49')))
    def test_target(self):self.assertTrue(halt(D('10')))
    def test_reserve(self):self.assertEqual(reserve(),D('.13'))
    def test_risk_budget(self):self.assertLessEqual(D('-2.38')-reserve(),-D(C['daily_stop']))
    def test_buy_quote_fee(self):self.assertTrue(settlement((D(50),D(0)),(D('39.99'),D('.1')),D('.1'),D(10),D('.001'),True))
    def test_buy_base_fee(self):self.assertTrue(settlement((D(50),D(0)),(D(40),D('.0999')),D('.1'),D(10),D('.001'),True))
    def test_sell(self):self.assertTrue(settlement((D(40),D('.1')),(D('49.99'),D(0)),D('.1'),D(10),D('.001'),False))
    def test_stale(self):self.assertFalse(settlement((D(50),D(0)),(D(50),D(0)),D('.1'),D(10),D('.001'),True))
    def test_partial(self):self.assertTrue(settlement((D(50),D(0)),(D('47.997'),D('.02')),D('.02'),D(2),D('.002'),True))
    def test_wrong_inventory(self):self.assertFalse(settlement((D(50),D(0)),(D('39.99'),D('.05')),D('.1'),D(10),D('.001'),True))
    def test_zero_cancel(self):self.assertTrue(settlement((D(50),D(0)),(D(50),D(0)),D(0),D(0),D('.001'),True))
    def test_zero_cancel_changed(self):self.assertFalse(settlement((D(50),D(0)),(D(49),D(0)),D(0),D(0),D('.001'),True))
    def test_budget_random_10000(self):
        rng=random.Random(20261212)
        for _ in range(10000):
            p=D(rng.randrange(1,100000000))/1000;step=D(10)**(-rng.randrange(1,9));f=D(rng.randrange(0,100))/10000;cash=D(rng.randrange(1,5000))/100
            cap=min(D(10),cash);q=floor(cap/(1+f)/p,step)
            self.assertLessEqual(q*p*(1+f),cap);self.assertGreaterEqual(q,0)
    def test_exit_random_10000(self):
        rng=random.Random(7)
        for _ in range(10000):
            cost=D(rng.randrange(1,100000000))/1000;tick=D(10)**(-rng.randrange(1,9));f=D(rng.randrange(0,100))/10000;edge=D('.0012')
            px=ceil(cost*(1+edge)/(1-f),tick)
            self.assertGreaterEqual(px*(1-f),cost*(1+edge))
    def test_paper_roundtrip(self):
        q=D('.099');cash=D(50)-q*100*D('1.001')+q*D('100.5')*D('.999');self.assertGreater(cash,50)
    def test_gap_loss_exceeds_stop(self):
        # Illustrates why a $3 max loss cannot be promised.
        cash=D(40)+D('.1')*D(50)*D('.999');self.assertLess(cash-50,-D(3))
    def test_config(self):
        self.assertLessEqual(D(C['daily_stop']),3);self.assertLessEqual(D(C['order_usdt']),D(C['capital'])/2)
    def test_source_guards(self):
        m=(ROOT/'src/main.rs').read_text();a=(ROOT/'src/api.rs').read_text();self.assertIn('ensure!(!matches!(mode, "live" | "check"), "paper only")',m);self.assertIn('let live = false;',m);self.assertIn('cumulativeQuoteQty',a);self.assertIn('cummulativeQuoteQty',a);self.assertIn('settlement_matches',m)
if __name__=='__main__':unittest.main()
