import json, sqlite3, tempfile, unittest
from pathlib import Path
from unittest.mock import patch
from preview_replay import snapshot, warmup
from data_probe import MINUTE, normalize
from live_data_audit import wire
from paper_replay import write_report,Model
from strategy import MODELS

class TestPreview(unittest.TestCase):
    def test_snapshot_excludes_latest_minute_and_does_not_mutate_source(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);src=root/"source.db";dest=root/"copy.db";log=root/"audit.log"
            start=60*MINUTE
            log.write_text(json.dumps({"start_utc_ms":start,"eligible_symbols":1})+"\n")
            with sqlite3.connect(src) as db:
                db.execute("CREATE TABLE bars(symbol TEXT,minute INTEGER,payload TEXT,source TEXT,event_ms INTEGER,receipt_ms INTEGER)")
                db.execute("CREATE TABLE conflicts(minute INTEGER)")
                for i in range(63):
                    t=start+i*MINUTE
                    r=normalize([t,"1","2","1","2","10",t+MINUTE-1,"20",10,"5","10"])
                    db.execute("INSERT INTO bars VALUES(?,?,?,?,?,?)",("BTCUSDT",t,wire(r),"WS",t+MINUTE,t+MINUTE))
            a,b,q=snapshot(src,log,dest,["BTCUSDT"],start+65*MINUTE)
            self.assertEqual(b,start+62*MINUTE);self.assertEqual(q["received"],62)
            with sqlite3.connect(src) as db:self.assertEqual(db.execute("SELECT COUNT(*) FROM bars").fetchone()[0],63)
    def test_warmup_chunking(self):
        class Fake:
            def get(self,method,**kw):
                return [[t,"1","2","1","2","10",t+MINUTE-1,"20",10,"5","10"] for t in range(kw["startTime"],kw["endTime"]+1,MINUTE)]
        with patch("preview_replay.time.sleep"):
            r=warmup(Fake(),"BTCUSDT",1001*MINUTE,0)
        self.assertEqual(len(r),1001)
        self.assertEqual(r[-1][0],1000*MINUTE)
    def test_preview_label(self):
        with tempfile.TemporaryDirectory() as d:
            with patch("builtins.print"):
                r=write_report([Model(n) for n in MODELS],[],d,preview=True)
            self.assertEqual(r["mode"],"PRELIMINARY_LIVE_SNAPSHOT_REPLAY")
            self.assertFalse(r["durability_gate_passed"])
            self.assertEqual(r["real_orders"],0)
if __name__=="__main__":unittest.main()
