import tempfile, unittest
from pathlib import Path
from live_data_audit import Store, parse_ws, ranges, catalog, MINUTE

def event():
    return {"stream":"btcusdt@kline_1m","data":{"s":"BTCUSDT","E":120000,"k":{"s":"BTCUSDT","i":"1m","t":60000,"T":119999,"o":"2","h":"3","l":"1","c":"2.5","v":"10","q":"25","n":4,"V":"4","Q":"10","x":True}}}

class TestAudit(unittest.TestCase):
    def test_closed_only(self):
        m=event();self.assertEqual(parse_ws(m,{"BTCUSDT"})[1][0],60000)
        m["data"]["k"]["x"]=False;self.assertIsNone(parse_ws(m,{"BTCUSDT"}))
    def test_wrong_symbol(self):
        with self.assertRaises(ValueError):parse_ws(event(),{"ETHUSDT"})
    def test_duplicate_conflict(self):
        with tempfile.TemporaryDirectory() as d:
            store=Store(Path(d)/"audit.db")
            s,r,e=parse_ws(event(),{"BTCUSDT"})
            store.add(s,r,"WS",e,e+10);store.add(s,r,"REST",None,e+100)
            m=event();m["data"]["k"]["c"]="2.4"
            store.add(s,parse_ws(m,{s})[1],"REST",None,e+100)
            self.assertEqual(store.minutes(s),{60000});self.assertEqual(store.duplicates,1);self.assertEqual(store.conflicts,1);store.close()
    def test_ranges(self):
        self.assertEqual(list(ranges({0,MINUTE,3*MINUTE})),[(0,MINUTE,2),(3*MINUTE,3*MINUTE,1)])
        self.assertEqual([n for _,_,n in ranges(set(range(0,200*MINUTE,MINUTE)))],[99,99,2])
    def test_catalog(self):
        class API:
            def get(self,*args):
                def item(s,b,typ="COIN"):return dict(symbol=s,baseAsset=b,underlyingType=typ,status="TRADING",contractType="PERPETUAL",quoteAsset="USDT")
                return {"symbols":[item("BTCUSDT","BTC"),item("USDCUSDT","USDC"),item("INDEXUSDT","INDEX","INDEX")]}
        symbols,excluded=catalog(API());self.assertEqual(symbols,["BTCUSDT"]);self.assertEqual(len(excluded),2)
if __name__=="__main__":unittest.main()
