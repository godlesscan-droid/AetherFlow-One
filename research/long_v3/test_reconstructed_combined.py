import unittest, tempfile
from pathlib import Path
import pandas as pd
import numpy as np
from stop33_long_v3_research import indicators, long_gate
import polars as pl
from rinng.store.schemas import OHLCV
from rinng.analysis.types import check_ohlcv
from reconstructed_combined_replay import original_functions, shape_ok, short_levels, resolve, arbitrate, START, sec, REASONS, rate, window, frame, COL, normalize_catalog, verify_overlap, END, polars_bars, indicators5, long_reject_reason

class ReconstructedTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.g=original_functions(Path(self.temp.name))
        self.t=sec(START)+120
        REASONS.clear()
    def tearDown(self): self.temp.cleanup()
    def test_original_route(self):
        self.assertEqual(self.g['route']({'Approach Acceleration':-.3,'Volume Exhaustion':1}), (1.25,2.3))
        self.assertEqual(self.g['route']({}), (1.,1.9))
    def test_no_capital_shape(self):
        self.assertTrue(shape_ok(-1,100,101,98))
        self.assertFalse(shape_ok(-1,100,104,95))
    def test_short_tp(self):
        bars={self.t:dict(o=100,h=100.5,l=97,c=98,v=100)}
        self.assertEqual(resolve('SHORT',bars,self.t,(100,101,98),self.g)[0],'TP')
    def test_short_ambiguous(self):
        bars={self.t:dict(o=100,h=102,l=97,c=98,v=100)}
        self.assertEqual(resolve('SHORT',bars,self.t,(100,101,98),self.g)[0],'AMBIGUOUS')
    def test_missing_bar_not_stop(self):
        self.assertEqual(resolve('SHORT',{},self.t,(100,101,98),self.g)[0],'UNKNOWN_DATA')
    def test_rate_no_future(self):
        u=self.t*1000000
        d=pd.DataFrame([dict(timestamp=u-1000000,local_timestamp=u-500000,funding_rate=.0001),dict(timestamp=u,local_timestamp=u+1,funding_rate=.5)])
        self.assertEqual(rate(d,pd.Timestamp(self.t,unit='s',tz='UTC')),.0001)
    def test_stale_rate_rejected(self):
        u=self.t*1000000
        d=pd.DataFrame([dict(timestamp=u-1801000000,local_timestamp=u-1801000000,funding_rate=.0001)])
        with self.assertRaises(ValueError):rate(d,pd.Timestamp(self.t,unit='s',tz='UTC'))
    def test_missing_closed_window(self):
        rows=[[START,100,101,99,100,1,100,1,.6]]
        d=frame(rows)
        with self.assertRaises(ValueError):window(d,START+pd.Timedelta(minutes=10),300,2)
    def proposals(self):
        long=dict(side='LONG',formed=self.t,due=self.t,expires=self.t+900,signal=pd.Series(dict(close=100,swinglow=99,atr=1)))
        short=dict(side='SHORT',formed=self.t,due=self.t,expires=self.t+900,context=dict(ref=100,atr_pct=.7,high8=100.6,low8=99.5),features={})
        return long,short
    def test_direction_conflict(self):
        a,b=self.proposals()
        bars={self.t:dict(o=100,h=100.5,l=99.5,c=100,v=100)}
        self.assertIsNotNone(short_levels(b,100,self.g))
        self.assertEqual(arbitrate([a,b],{'LONG':[],'SHORT':[]},bars,self.g,'TESTUSDT'),[])
        self.assertEqual(REASONS['direction_conflict'],1)
    def test_unknown_opposite_blocks(self):
        a,_=self.proposals()
        bars={self.t:dict(o=100,h=101,l=99,c=100,v=1)}
        self.assertEqual(arbitrate([a],{'LONG':[],'SHORT':[(self.t,self.t+60)]},bars,self.g,'TESTUSDT'),[])
        self.assertEqual(REASONS['unknown_opposite_LONG'],1)
    def test_future_opposite_not_veto(self):
        a,b=self.proposals();b['formed']=self.t+180;b['due']=self.t+180
        bars={self.t:dict(o=100,h=103,l=99.5,c=102,v=100)}
        rows=arbitrate([a,b],{'LONG':[],'SHORT':[]},bars,self.g,'TESTUSDT')
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['status'],'TP')


    def test_lowercase_binance_catalog(self):
        d=dict(id='binance-futures',availableSymbols=[
            dict(id='btcusdt',type='perpetual',availableSince='2020-01-01T00:00:00Z'),
            dict(id='ethusdt',type='perpetual',availableSince='2020-01-01T00:00:00Z'),
            dict(id='btcusdt_261225',type='future',availableSince='2020-01-01T00:00:00Z'),
            dict(id='lateusdt',type='perpetual',availableSince='2026-11-02T00:00:00Z'),
            dict(id='oldusdt',type='perpetual',availableSince='2020-01-01T00:00:00Z',availableTo='2026-10-01T00:00:00Z')])
        self.assertEqual(normalize_catalog(d,'binance-futures',START,END),{'BTCUSDT','ETHUSDT'})
    def test_okx_catalog_case_and_identity(self):
        d=dict(id='okex-swap',availableSymbols=[
            dict(id='btc-usdt-swap',type='perpetual',availableSince='2020-01-01T00:00:00Z'),
            dict(id='BTC-USD-SWAP',type='perpetual',availableSince='2020-01-01T00:00:00Z')])
        self.assertEqual(normalize_catalog(d,'okex-swap',START,END),{'BTC-USDT-SWAP'})
    def test_zero_overlap_fails(self):
        with self.assertRaises(ValueError):
            verify_overlap({'BTCUSDT'},{'ETHUSDT'},{'BTC-USDT-SWAP'})
    def test_positive_overlap_no_false_absence(self):
        d=verify_overlap({'BTCUSDT','ETHUSDT'},{'BTCUSDT','ETHUSDT'},{'BTC-USDT-SWAP'})
        self.assertEqual(d['archive_binance_overlap'],2)
        self.assertEqual(d['dual_positive_matches'],1)


    def test_binance_schema_native_identity(self):
        d=frame([[START,100,101,99,100,1,100,10,.6]])
        x=polars_bars(d,'BTC-USDT-PERP','5m')
        self.assertEqual(dict(x.schema),OHLCV.schema)
        self.assertEqual(check_ohlcv(x),('BTC-USDT-PERP','5m'))
        self.assertEqual(x['exchange'][0],'binance')
        self.assertEqual(x['trades'][0],10)
        self.assertTrue(x['is_closed'][0])
    def test_okx_schema_nullable_original_fields(self):
        d=frame([[START,100,101,99,100,1,100,None,None]])
        x=polars_bars(d,'BTC-USDT-PERP','1h','okx')
        self.assertEqual(dict(x.schema),OHLCV.schema)
        self.assertEqual(check_ohlcv(x),('BTC-USDT-PERP','1h'))
        self.assertEqual(x['exchange'][0],'okx')
        self.assertIsNone(x['taker_buy_volume'][0])
        self.assertIsNone(x['trades'][0])


    def test_zero_volume_and_null_okx_buy_volume(self):
        d=frame([[START+pd.Timedelta(minutes=5*i),100,101,99,100,0.,0.,None,None] for i in range(45)])
        h=frame([[START+pd.Timedelta(hours=i),100,101,99,100,0.,0.,None,None] for i in range(101)])
        q,hr=indicators5(d,h)
        self.assertTrue(q.buyshare.isna().all())
        self.assertTrue(q.relvol.isna().all())
        self.assertTrue(hr.buyshare.isna().all())
        self.assertTrue(hr.relvol.isna().all())
        self.assertTrue(q.taker_buy_volume.isna().all())
    def test_object_dtype_zero_volume_ratio(self):
        d=pd.DataFrame(dict(open=[100.]*15,high=[101.]*15,low=[99.]*15,close=[100.]*15,volume=[0.]*14+[2.],taker_buy_volume=[None]*14+[1.]))
        d['taker_buy_volume']=d.taker_buy_volume.astype(object)
        q=indicators(d)
        self.assertTrue(q.buyshare.iloc[:-1].isna().all())
        self.assertEqual(q.buyshare.iloc[-1],.5)
        self.assertTrue(pd.isna(q.relvol.iloc[-1]))
    def test_long_diagnostics_equal_gate(self):
        q=pd.DataFrame(dict(open=np.arange(100.)+100,high=np.arange(100.)+101,low=np.arange(100.)+99,close=np.arange(100.)+100.5,volume=100.,taker_buy_volume=60.))
        q=indicators(q)
        self.assertEqual(long_reject_reason(q,q,q,q) is None,long_gate(q,q,q,q))
        q2=q.copy();q2.loc[99,'close']=1.
        self.assertEqual(long_reject_reason(q,q2,q,q),'long_symbol_trend_reject')

if __name__=='__main__':unittest.main(verbosity=2)
