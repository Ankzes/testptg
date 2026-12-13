"""Independent model checks, NOT execution of Rust or real exchange."""
import unittest, random
from decimal import Decimal as D

class Book:
    def __init__(self):
        self.v=10;self.bridged=False;self.bids={D(100):D(2),D(99):D(3)};self.asks={D(101):D(2)}
    def update(self, a,b, bids=(), asks=()):
        if a<1 or b<a: raise ValueError('range')
        if b<=self.v:return False
        if (self.bridged and a!=self.v+1) or (not self.bridged and a>self.v+1):raise ValueError('gap')
        for side,updates in ((self.bids,bids),(self.asks,asks)):
            for p,q in updates:
                if p<=0 or q<0: raise ValueError('level')
                if q==0:side.pop(p,None)
                else:side[p]=q
        self.v=b;self.bridged=True
        if not self.bids or not self.asks or max(self.bids)>=min(self.asks):raise ValueError('cross')
        return True

class Queue:
    def __init__(self,price=100,ahead=4,earliest=1100):self.p=D(price);self.a=None if ahead is None else D(ahead);self.earliest=earliest
    def fill(self,price,qty,ts,remaining,side='sell'):
        price,qty,remaining=map(D,(price,qty,remaining))
        if ts<self.earliest or side!='sell' or qty<=0 or remaining<=0:return D(0)
        if price<self.p:self.a=D(0);return min(qty,remaining)
        if price!=self.p or self.a is None:return D(0)
        used=min(self.a,qty);self.a-=used;return min(remaining,qty-used)

def allows(warm,imb,momentum):return warm and D(imb)>=D('-.35') and D(momentum)>=D('-8')

class L2Tests(unittest.TestCase):
    def test_old_ignored(self):self.assertFalse(Book().update(8,10))
    def test_bridge(self):b=Book();self.assertTrue(b.update(9,11));self.assertEqual(b.v,11)
    def test_gap(self):
        with self.assertRaises(ValueError):Book().update(12,13)
    def test_overlap_after_bridge(self):
        b=Book();b.update(11,12)
        with self.assertRaises(ValueError):b.update(12,14)
    def test_delete_replace(self):
        b=Book();b.update(11,11,[(D(100),D(0)),(D(99),D(4))]);self.assertEqual(max(b.bids),D(99));self.assertEqual(b.bids[D(99)],D(4))
    def test_crossed(self):
        with self.assertRaises(ValueError):Book().update(11,11,[(D(102),D(1))])
    def test_bad_qty(self):
        with self.assertRaises(ValueError):Book().update(11,11,[(D(100),D(-1))])
    def test_random_sequences(self):
        rng=random.Random(310)
        for _ in range(5000):
            b=Book();b.update(11,11);n=rng.randint(1,10)
            if n==1:self.assertTrue(b.update(12,12))
            else:
                with self.assertRaises(ValueError):b.update(11+n,12+n)

class QueueTests(unittest.TestCase):
    def test_latency(self):self.assertEqual(Queue().fill(100,9,1099,1),0)
    def test_wrong_side(self):self.assertEqual(Queue().fill(100,9,1100,1,'buy'),0)
    def test_consume_once(self):
        q=Queue();self.assertEqual(q.fill(100,3,1100,1),0);self.assertEqual(q.fill(100,2,1101,1),1)
    def test_through_volume(self):self.assertEqual(Queue().fill(99,'0.1',1100,1),D('.1'))
    def test_no_guess_off_best(self):self.assertEqual(Queue(ahead=None).fill(100,100,1100,1),0)
    def test_random_conservation(self):
        rng=random.Random(311)
        for _ in range(10000):
            ahead=D(rng.randint(0,100));q=Queue(ahead=ahead);rem=D(rng.randint(1,100));initial=rem;vol=D(0)
            for i in range(5):
                v=D(rng.randint(0,40));vol+=v;f=q.fill(100,v,1100+i,rem);self.assertTrue(0<=f<=min(v,rem));rem-=f
            self.assertEqual(initial-rem,min(initial,max(D(0),vol-ahead)))

class SignalTests(unittest.TestCase):
    def test_warmup(self):self.assertFalse(allows(False,'0','0'))
    def test_sell_pressure(self):self.assertFalse(allows(True,'-.36','0'))
    def test_drop(self):self.assertFalse(allows(True,'0','-8.01'))
    def test_boundary(self):self.assertTrue(allows(True,'-.35','-8'))

if __name__=='__main__':unittest.main()
