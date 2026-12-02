import unittest
import pandas as pd
from stop33_long_v3_research import aggregate, trend, breakout, long_gate, levels, resolve

class Tests(unittest.TestCase):
    def setUp(self):
        self.t=pd.Timestamp('2026-10-12T02:00:00Z')
        self.q=pd.DataFrame([dict(open=99,high=101,low=98,close=100,volume=100,ema20=100,ema50=98,relvol=1.3,buyshare=.6,atr=1,swinglow=99)]*100).astype(float)
        self.q.loc[99,['open','high','low','close']]=[100,102.2,99.9,102]
        self.h=self.q.copy(); self.h.loc[99,['ema20','ema50']]=[101,98]
        self.bq=self.q.copy();self.bh=self.h.copy()
    def test_long_gate(self): self.assertTrue(long_gate(self.q,self.h,self.bq,self.bh))
    def test_downtrend_reject(self):
        self.h.loc[99,'ema50']=103;self.assertFalse(long_gate(self.q,self.h,self.bq,self.bh))
    def test_btc_trend_reject(self):
        self.bh.loc[99,'ema20']=99;self.assertFalse(long_gate(self.q,self.h,self.bq,self.bh))
    def test_buyer_pressure_reject(self):
        self.q.loc[99,'buyshare']=.51;self.assertFalse(long_gate(self.q,self.h,self.bq,self.bh))
    def test_missing_buyer_data_reject(self):
        self.q.loc[99,'buyshare']=float('nan');self.assertFalse(long_gate(self.q,self.h,self.bq,self.bh))
    def test_incomplete_trend_reject(self): self.assertFalse(trend(self.h.iloc[1:]))
    def test_breakout_reject(self):
        self.q.loc[99,'close']=100.5;self.assertFalse(breakout(self.q))
    def test_structural_stop(self):
        sig=self.q.iloc[-1].copy();sig.swinglow=100.5
        e,s,t=levels(sig,102);self.assertAlmostEqual(s,100.25);self.assertAlmostEqual((t-e)/(e-s),1.5)
    def test_negative_entry_drift(self): self.assertIsNone(levels(self.q.iloc[-1],101.9))
    def test_excess_entry_drift(self): self.assertIsNone(levels(self.q.iloc[-1],102.3))
    def test_large_stop_reject(self): self.assertIsNone(levels(self.q.iloc[-1],102))
    def bar(self,o,h,l): return pd.DataFrame([dict(open=o,high=h,low=l)],index=[self.t])
    def test_tp(self): self.assertEqual(resolve(self.bar(100,102,99.5),self.t,100,99,101.5)[0],'TP')
    def test_sl(self): self.assertEqual(resolve(self.bar(100,101,98),self.t,100,99,101.5)[0],'SL')
    def test_ambiguous(self): self.assertEqual(resolve(self.bar(100,102,98),self.t,100,99,101.5)[0],'AMBIGUOUS')
    def test_gap(self): self.assertEqual(resolve(self.bar(100,102,98).set_axis([self.t+pd.Timedelta(minutes=1)]),self.t,100,99,101.5)[0],'UNKNOWN_GAP')
    def test_aggregation(self):
        df=pd.DataFrame([dict(open=1,high=1.1,low=.9,close=1,volume=1,taker_buy_volume=.6)]*15,index=pd.date_range(self.t,periods=15,freq='min'))
        self.assertEqual(aggregate(df,15).index[0],self.t+pd.Timedelta(minutes=15))
        self.assertAlmostEqual(aggregate(df,15).iloc[0].buyshare if 'buyshare' in aggregate(df,15) else aggregate(df,15).iloc[0].taker_buy_volume,9)
        self.assertTrue(pd.isna(aggregate(df.iloc[:-1],15).iloc[0].close))
        df.loc[self.t,'taker_buy_volume']=float('nan');self.assertTrue(pd.isna(aggregate(df,15).iloc[0].taker_buy_volume))
if __name__=='__main__':unittest.main(verbosity=2)
