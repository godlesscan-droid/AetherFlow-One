import unittest
from trade_diagnostics import diagnose

class TestDiagnostics(unittest.TestCase):
    def test_groups(self):
        rows=[{"side":"LONG","reason":"STOP_OR_TRAIL","tp_steps":1,"entry_volume_ratio":2.0},{"side":"LONG","reason":"STOP_OR_TRAIL","tp_steps":0,"stop_type":"INITIAL","entry_volume_ratio":1.5,"mfe_r":.8,"duration_minutes":3},{"side":"SHORT","reason":"TIME_EXIT","tp_steps":0}]
        d=diagnose(rows,[{}])
        self.assertEqual(d["outcomes"],{"TP_REACHED":1,"STOP_WITHOUT_TP":1,"OTHER_NO_TP":1})
        self.assertEqual(d["unresolved_excluded"],1)
        self.assertEqual(d["tp_vs_stop"]["features"]["entry_volume_ratio"]["median_difference_tp_minus_stop"],.5)
        self.assertEqual(d["stop_tags_nonexclusive"]["FAVORABLE_BUT_BELOW_TP1"],1)
        self.assertEqual(d["by_side"]["SHORT"]["stop_count"],0)
    def test_empty(self):
        self.assertEqual(diagnose([],[])["closed"],0)
if __name__=="__main__":unittest.main()
