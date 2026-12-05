import unittest
from live_paper24 import LiveModel, report
from strategy import Bar, M, MODELS

def sig(side=1):
    return {s:{**{n:s==side for n in MODELS},"signal_price":100,"risk":1} for s in (1,-1)}
def bar(t,o=100,h=100.1,l=99.9,c=100):
    return Bar(t,o,h,l,c,200000,500,100000)
class TestLivePaper(unittest.TestCase):
    def test_forward_entry_and_stop(self):
        m=LiveModel();m.admit("A",0,sig());m.process(M,{"A":bar(M)})
        self.assertEqual(m.entered_total,0)
        m.process(2*M,{"A":bar(2*M)})
        self.assertEqual(m.entered_total,1)
        m.process(3*M,{"A":bar(3*M,h=100.2,l=98,c=99)})
        self.assertEqual(len(m.closed),1)
        self.assertEqual(m.closed[0]["stop_type"],"INITIAL")
        self.assertAlmostEqual(m.closed[0]["initial_stop_approach_pct"],100)
    def test_tp_and_trailing(self):
        m=LiveModel();m.admit("A",0,sig())
        for i in range(2,5):m.process(i*M,{"A":bar(i*M)})
        m.process(5*M,{"A":bar(5*M,h=103.2,l=100,c=102)})
        self.assertEqual(m.positions["A"].tiers,3)
        m.process(6*M,{"A":bar(6*M,o=102,h=102.1,l=101,c=101.5)})
        self.assertEqual(m.closed[0]["stop_type"],"TRAIL")
        self.assertEqual(m.closed[0]["tp3_approach_pct"],100)
        self.assertEqual(m.entered_total,1)
    def test_missing_and_ambiguity(self):
        for bars in ({},{"A":bar(3*M,h=103,l=98,c=100)}):
            m=LiveModel();m.admit("A",0,sig());m.process(2*M,{"A":bar(2*M)});m.process(3*M,bars)
            self.assertEqual(len(m.unresolved),1);self.assertFalse(m.closed)
            self.assertIsNone(m.unresolved[0]["net_r_before_funding"])
    def test_open_not_closed(self):
        m=LiveModel();m.admit("A",0,sig());m.process(2*M,{"A":bar(2*M)})
        r=report(m,{},["A"],{},0,1440*M,2*M,"COMPLETE")
        self.assertEqual(r["open"],1);self.assertEqual(r["closed"],0)
        self.assertEqual(r["real_orders"],0)
if __name__=="__main__":unittest.main()
