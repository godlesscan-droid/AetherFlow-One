import unittest, tempfile, sqlite3
from pathlib import Path
from strategy import Bar, History, Position, P, M, boundary, decide, pattern, MODELS
from paper_replay import Model, metrics, verify, replay_minutes
from live_data_audit import Store, wire
from data_probe import normalize

def b(t,o=100,h=101,l=99.5,c=100.5,q=200000,n=500,buy=120000):
    return Bar(t,o,h,l,c,q,n,buy)
def pos(side=1):
    return Position("BTCUSDT",side,0,100,1,2*M)
def signal(side=1):
    return {s:{**{n:s==side for n in MODELS},"signal_price":100,"risk":1} for s in (1,-1)}

class StrategyTests(unittest.TestCase):
    def test_no_incomplete_aggregation(self):
        h=History()
        for i in (0,1,3,4):h.add(b(i*M))
        self.assertFalse(h.five);self.assertIsNone(decide(h))
    def test_complete_aggregation(self):
        h=History()
        for i in range(60):h.add(b(i*M))
        self.assertEqual((len(h.five),len(h.fifteen),len(h.hour)),(12,4,1))
        self.assertEqual(h.five[-1].q,1000000)
    def test_warmup_reset(self):
        h=History()
        for i in range(21*60):h.add(b(i*M))
        self.assertTrue(h.ready());h.add(b(21*60*M+M));self.assertFalse(h.ready())
    def test_touches_need_retracement(self):
        bars=[b(i*60*M,h=101,c=100.9) for i in range(6)]
        self.assertEqual(boundary(bars,1,.2,.5)[1],1)
        bars=[b(i*60*M,h=101 if i%2==0 else 100.5,c=100) for i in range(5)]
        self.assertEqual(boundary(bars,1,.2,.5)[1],3)
    def test_future_hour_not_used(self):
        h=History()
        for i in range(21*60):h.add(b(i*M))
        self.assertFalse(pattern(h,1)[0])
    def test_conflict(self):
        m=Model("BASELINE");s=signal()
        s[-1]["BASELINE"]=True;m.admit("BTCUSDT",0,s)
        self.assertFalse(m.positions);self.assertEqual(m.count["direction_conflict"],1)
    def test_entry_not_same_minute(self):
        m=Model("BASELINE");m.admit("BTCUSDT",0,signal())
        m.process(M,{"BTCUSDT":b(M)})
        self.assertEqual(m.positions["BTCUSDT"].parts,0)
        m.process(2*M,{"BTCUSDT":b(2*M,h=100.1,l=99.9,c=100)})
        self.assertEqual(m.positions["BTCUSDT"].parts,1)
    def test_three_parts_and_fees(self):
        p=pos()
        for i in range(2,5):
            q=b(i*M,h=100.1,l=99.9,c=100);p.fill(q);self.assertIsNone(p.step(q))
        self.assertEqual(p.parts,3);self.assertAlmostEqual(p.qty,1);self.assertGreater(p.fees,0)
    def test_long_ambiguity(self):
        p=pos();p.fill(b(2*M))
        self.assertEqual(p.step(b(2*M,h=103,l=98,c=100)),"AMBIGUOUS")
    def test_short_ambiguity(self):
        p=pos(-1);p.fill(b(2*M))
        self.assertEqual(p.step(b(2*M,h=102,l=97,c=100)),"AMBIGUOUS")
    def test_partial_exit_and_trail(self):
        p=pos()
        for i in range(2,5):p.fill(b(i*M,h=100.1,l=99.9,c=100))
        self.assertIsNone(p.step(b(5*M,h=103.1,l=100,c=102)))
        self.assertEqual(p.tiers,3);self.assertAlmostEqual(p.remaining,.25)
        self.assertEqual(p.step(b(6*M,o=102,h=102.2,l=101,c=101.5)),"STOP_OR_TRAIL")
        self.assertAlmostEqual(p.remaining,0);self.assertGreater(p.pnl-p.fees,0)
    def test_gap_stop_fill_at_open(self):
        p=pos();p.fill(b(2*M))
        self.assertEqual(p.step(b(3*M,o=95,h=96,l=94,c=95)),"STOP_OR_TRAIL")
        self.assertLess(p.pnl,-1)
    def test_missing_exit_unresolved(self):
        m=Model("BASELINE");m.admit("BTCUSDT",0,signal())
        m.process(2*M,{"BTCUSDT":b(2*M,h=100.1,l=99.9,c=100)})
        m.process(3*M,{})
        self.assertEqual(len(m.closed),0);self.assertEqual(len(m.unresolved),1)
        self.assertIsNone(m.unresolved[0]["net_r_before_funding"])
    def test_no_forced_trades(self):
        self.assertEqual(metrics([])["closed"],0);self.assertIsNone(metrics([])["win_pct"])
    def test_data_gate(self):
        db=sqlite3.connect(":memory:")
        with self.assertRaises(ValueError):verify(db,{"durability_24h_passed":False})
        db.close()
    def test_recovered_data_not_signal(self):
        model=Model("BASELINE")
        row=normalize([0,"100","101","99","100","1",59999,"100",10,".5","50"])
        stats=replay_minutes([(0,"BTCUSDT",wire(row),"REST",60000)],0,M,["BTCUSDT"],[model])
        self.assertEqual(stats["late_or_recovered_minutes"],1);self.assertFalse(model.closed)
    def test_real_direction_predicates(self):
        for side in (1,-1):
            h=History()
            for i in range(14):h.five.append(b(i*5*M,o=100,h=100.5,l=99.5,c=100,q=100000,buy=50000))
            h.five.append(b(14*5*M,o=100,h=101 if side==1 else 100.1,l=99.9 if side==1 else 99,c=100+.8*side,q=200000,buy=140000 if side==1 else 60000))
            for i in range(8):
                c=100+side*(i-7)*.1
                h.fifteen.append(b(i*15*M,o=c,h=c+.5,l=c-.5,c=c))
            for i in range(21):h.hour.append(b(i*60*M))
            result=decide(h)
            self.assertTrue(result[side]["BASELINE"])
            self.assertFalse(result[-side]["BASELINE"])
    def test_three_touch_breakout_positive(self):
        h=History()
        for i in range(21):h.hour.append(b(i*60*M,o=100,h=101 if i%2==0 else 100.5,l=99,c=100))
        h.fifteen.append(b((21*60-30)*M,o=100,h=100.8,l=99.5,c=100))
        h.fifteen.append(b((21*60-15)*M,o=100,h=101.8,l=99.9,c=101.7))
        ok,detail=pattern(h,1)
        self.assertTrue(ok);self.assertGreaterEqual(detail["touches"],3)
    def test_no_archive_without_explicit_proxy(self):
        row=normalize([0,"100","101","99","100","1",59999,"100",10,".5","50"])
        rows=[(0,"BTCUSDT",wire(row),"ARCHIVE",None)]
        self.assertEqual(replay_minutes(rows,0,M,["BTCUSDT"],[Model("BASELINE")])["late_or_recovered_minutes"],1)
        self.assertEqual(replay_minutes(rows,0,M,["BTCUSDT"],[Model("BASELINE")],archive_proxy=True).get("late_or_recovered_minutes",0),0)
if __name__=="__main__":unittest.main()
