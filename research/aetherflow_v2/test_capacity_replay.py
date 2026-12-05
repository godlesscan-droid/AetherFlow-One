import unittest
from capacity_replay import CapacityModel, same, summarize
from paper_replay import Model
from strategy import MODELS

def signal(side=1):
    return {s:{**{n:s==side for n in MODELS},"signal_price":100,"risk":1} for s in (1,-1)}

class TestCapacity(unittest.TestCase):
    def test_reference_matches(self):
        a=Model("BASELINE");b=CapacityModel("BASELINE",5)
        for i in range(8):
            for m in (a,b):m.admit(str(i),0,signal())
        self.assertEqual(a.count,b.count)
        self.assertEqual(a.positions,b.positions)
        self.assertEqual(b.peak_slots,5)
    def test_limits(self):
        for cap in (5,10,20,None):
            m=CapacityModel("BASELINE",cap)
            for i in range(30):m.admit(str(i),0,signal())
            self.assertEqual(len(m.positions),cap or 30)
            self.assertEqual(m.count["capacity"],30-(cap or 30))
    def test_one_position_and_conflict(self):
        m=CapacityModel("BASELINE",None)
        m.admit("A",0,signal());m.admit("A",0,signal())
        d=signal();d[-1]["BASELINE"]=True
        m.admit("B",0,d)
        self.assertEqual(len(m.positions),1)
        self.assertEqual(m.count["busy"],1)
        self.assertEqual(m.count["direction_conflict"],1)
    def test_reference_comparison(self):
        self.assertTrue(same({"x":1.0},{"x":1.000000000001}))
        self.assertFalse(same({"x":1},{"x":2}))
        self.assertEqual(summarize(CapacityModel("BASELINE",10))["status"],"INCOMPLETE")
if __name__=="__main__":unittest.main()
