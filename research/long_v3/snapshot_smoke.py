"""End-to-end archive-to-RINNG smoke test; no order or account access."""
import json
import pandas as pd
from reconstructed_combined_replay import DAY,START,daily,binance,okx,funding,rate,verdict,window

def main():
    cut=START
    b5=daily('BTCUSDT','5m',DAY-pd.Timedelta(days=4),DAY+pd.Timedelta(days=1))
    b1=pd.concat([binance('BTCUSDT','1h',['2026-10'],monthly=True),daily('BTCUSDT','1h',DAY,DAY+pd.Timedelta(days=1))]).sort_index()
    o5=okx('BTC-USDT-SWAP','5m',DAY-pd.Timedelta(days=4),cut)
    o1=okx('BTC-USDT-SWAP','1H',DAY-pd.Timedelta(days=31),cut.floor('h'))
    for ex,series5,series1,provider,inst in [
        ('binance',b5,b1,'binance-futures','BTCUSDT'),
        ('okx',o5,o1,'okex-swap','BTC-USDT-SWAP')]:
        f=rate(funding(provider,inst),cut)
        q=window(series5,cut,300,864)
        h=window(series1,cut.floor('h'),3600,720)
        v,votes,plans=verdict(series5,series1,cut,f,'BTC-USDT-PERP',ex)
        if len(votes)==0 or v['lean'] not in ('long','short','none'):
            raise RuntimeError('BTC native RINNG verdict was not computed: '+ex)
        print(json.dumps(dict(exchange=ex,symbol=inst,cut=cut.isoformat(),bars_5m=len(q),bars_1h=len(h),vote_count=len(votes),lean=v['lean'],scenarios=len(plans))),flush=True)
if __name__=='__main__':main()
