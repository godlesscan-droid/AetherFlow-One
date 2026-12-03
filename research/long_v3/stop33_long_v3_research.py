"""Experimental standalone LONG replay; no orders, no capital, no repository mutation.
Input 1m candles: venue,symbol,time,open,high,low,close,volume,taker_buy_volume.
Time is UTC minute OPEN. Binance taker_buy_volume is base volume (same units as volume).
Catalog CSV: symbol,asof,verified,okx_listed (point-in-time records; asof <= signal).
SHORT CSV: symbol,minute,eligible (explicit complete eligibility per candidate entry minute).
OKX candles must use the same canonical USDT perpetual symbol as Binance; direction
confirmation here is positive 1h trend and 15m breakout, not the original RINNG verdict.
Research hypothesis only; thresholds not fitted/approved. Missing evidence fails closed.
"""
import argparse
import math
import pandas as pd

OHLCV=['open','high','low','close','volume']
R_TARGET=1.5
SLIP=.0002

def aggregate(df,minutes):
    rule=f'{minutes}min'
    a=df.resample(rule,label='right',closed='left').agg({'open':'first','high':'max','low':'min','close':'last','volume':'sum','taker_buy_volume':'sum'})
    n=df['close'].resample(rule,label='right',closed='left').count()
    a=a.where(n.eq(minutes),axis=0)
    buys=df['taker_buy_volume'].resample(rule,label='right',closed='left').count()
    a.loc[buys.ne(minutes),'taker_buy_volume']=float('nan')
    return a

def indicators(df):
    q=df.copy()
    for k in OHLCV+['taker_buy_volume']:
        q[k]=pd.to_numeric(q[k],errors='raise').astype('float64')
    c=q.close
    for n in (20,50):
        q[f'ema{n}']=c.ewm(span=n,adjust=False,min_periods=n).mean()
    tr=pd.concat([q.high-q.low,(q.high-c.shift()).abs(),(q.low-c.shift()).abs()],axis=1).max(axis=1,skipna=False)
    q['atr']=tr.ewm(alpha=1/14,adjust=False,min_periods=14).mean()
    prior_volume=q.volume.shift().rolling(12).mean()
    q['relvol']=q.volume/prior_volume.where(prior_volume.gt(0))
    q['buyshare']=q.taker_buy_volume/q.volume.where(q.volume.gt(0))
    q['swinglow']=q.low.rolling(5).min()
    return q

def trend(hour):
    if len(hour)<100 or hour.iloc[-100:][OHLCV].isna().any().any(): return False
    a,b=hour.iloc[-2],hour.iloc[-1]
    return bool(b.close>b.ema20>b.ema50 and b.ema20>a.ema20)

def breakout(q):
    if len(q)<100 or q.iloc[-100:][OHLCV].isna().any().any(): return False
    a,b=q.iloc[-2],q.iloc[-1]
    return bool(a.low<=a.ema20 and b.close>max(b.ema20,a.high,b.open) and b.high>b.low and (b.close-b.low)/(b.high-b.low)>=.65)

def long_gate(q,h,bq,bh):
    if not (trend(h) and trend(bh) and breakout(q)): return False
    if len(bq)<5 or bq.iloc[-5:].close.isna().any(): return False
    a,b=q.iloc[-2],q.iloc[-1]
    return bool(bq.close.iloc[-1]>bq.close.iloc[-2] and bq.close.iloc[-1]>bq.close.iloc[-5] and b.relvol>=1.2 and b.buyshare>=.55 and b.buyshare<=1 and math.isfinite(b.atr) and b.atr>0)

def levels(signal,raw):
    e=raw*(1+SLIP)
    drift=e/signal.close-1
    if not (0<=drift<.002): return None
    stop=signal.swinglow-.25*signal.atr
    d=e-stop
    if not (0<stop<e and 0.75*signal.atr<=d<=3*signal.atr and d/e<=.03): return None
    return e,stop,e+R_TARGET*d

def resolve(bars,start,entry,stop,target):
    expected=start
    for t,b in bars.loc[start:].iterrows():
        if t!=expected: return 'UNKNOWN_GAP',None,None
        expected+=pd.Timedelta(minutes=1)
        if b.open<=stop: return 'SL',t,b.open*(1-SLIP)
        if b.open>=target: return 'TP',t,b.open*(1-SLIP)
        if b.low<=stop and b.high>=target: return 'AMBIGUOUS',t,None
        if b.low<=stop: return 'SL',t,stop*(1-SLIP)
        if b.high>=target: return 'TP',t,target*(1-SLIP)
    return 'OPEN',None,None

def parse_bool(x):
    v=str(x).strip().lower()
    if v in ('true','1'): return True
    if v in ('false','0'): return False
    raise ValueError(f'Invalid boolean: {x}')

def load_candles(path):
    d=pd.read_csv(path); d['time']=pd.to_datetime(d.time,utc=True)
    if not d.time.eq(d.time.dt.floor('min')).all(): raise ValueError('Timestamp must be UTC minute open')
    if d.duplicated(['venue','symbol','time']).any(): raise ValueError('Duplicate candle')
    for k in OHLCV+['taker_buy_volume']: d[k]=pd.to_numeric(d[k],errors='raise')
    if not ((d.low>0)&(d.low<=d[['open','close']].min(axis=1))&(d.high>=d[['open','close']].max(axis=1))&(d.volume>=0)).all(): raise ValueError('Invalid OHLCV')
    if not d[OHLCV].map(math.isfinite).all().all(): raise ValueError('Nonfinite OHLCV')
    valid_buy=d.taker_buy_volume.notna()
    if not ((d.loc[valid_buy,'taker_buy_volume']>=0)&(d.loc[valid_buy,'taker_buy_volume']<=d.loc[valid_buy,'volume'])).all(): raise ValueError('Invalid taker buy volume')
    return {(v,s):g.set_index('time').sort_index()[OHLCV+['taker_buy_volume']] for (v,s),g in d.groupby(['venue','symbol'])}

def run(candles,catalog,short,start,end):
    data=load_candles(candles); cat=pd.read_csv(catalog); cat['asof']=pd.to_datetime(cat['asof'],utc=True)
    for k in ['verified','okx_listed']: cat[k]=cat[k].map(parse_bool)
    if cat.duplicated(['symbol','asof']).any(): raise ValueError('Duplicate catalog row')
    sh=pd.read_csv(short); sh.minute=pd.to_datetime(sh.minute,utc=True); sh.eligible=sh.eligible.map(parse_bool)
    if sh.duplicated(['symbol','minute']).any(): raise ValueError('Duplicate SHORT eligibility')
    sh=sh.set_index(['symbol','minute']).eligible.to_dict()
    frames={key:(indicators(aggregate(x,15)),indicators(aggregate(x,60))) for key,x in data.items()}
    bq,bh=frames[('binance','BTCUSDT')]; rows=[]
    for (venue,s),bars in data.items():
        if venue!='binance' or not s.endswith('USDT') or '_' in s or s[:-4] in {'USDC','FDUSD','USDE','DAI','TUSD','USDP','USD1','USDD','BUSD','PYUSD','EUR','EURI'}: continue
        q,h=frames[(venue,s)]; busy=None
        cs=cat[cat.symbol.eq(s)].sort_values('asof')
        for t in q.loc[start:end].index:
            if t>=end or (busy is not None and t<=busy): continue
            if not long_gate(q.loc[:t],h.loc[:t],bq.loc[:t],bh.loc[:t]): continue
            row=dict(symbol=s,signal_utc=t,entry_utc=t,status='')
            c=cs[cs['asof'].le(t)]
            if c.empty or not c.iloc[-1].verified or t-c.iloc[-1]['asof']>pd.Timedelta(days=1): row['status']='UNKNOWN_CATALOG'
            elif c.iloc[-1].okx_listed:
                other=frames.get(('okx',s))
                if other is None or t not in other[0].index or other[0].loc[t,OHLCV].isna().any() or len(other[1].loc[:t])<100 or other[1].loc[:t].iloc[-100:][OHLCV].isna().any().any(): row['status']='UNKNOWN_OKX'
                elif not (trend(other[1].loc[:t]) and breakout(other[0].loc[:t])): row['status']='OKX_REJECT'
            if not row['status']:
                # Entry at first available scheduled minute; never use its future volume to admit.
                if t not in bars.index: row['status']='UNKNOWN_ENTRY'
                else:
                    lv=levels(q.loc[t],bars.loc[t,'open'])
                    if lv is None: row['status']='ENTRY_GEOMETRY_REJECT'
                    elif (s,t) not in sh: row['status']='UNKNOWN_SHORT_ELIGIBILITY'
                    elif sh[(s,t)]: row['status']='DIRECTION_CONFLICT'
                    else:
                        e,st,tp=lv; status,xt,xp=resolve(bars,t,e,st,tp)
                        row.update(entry=e,stop=st,target=tp,status=status,exit_utc=xt,exit_price=xp,price_R=(xp-e)/(e-st) if xp is not None else None)
                        busy=xt if xt is not None else pd.Timestamp.max.tz_localize('UTC')
            rows.append(row)
    return pd.DataFrame(rows,columns=['symbol','signal_utc','entry_utc','status','entry','stop','target','exit_utc','exit_price','price_R']).sort_values(['entry_utc','symbol'])

def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--candles',required=True); p.add_argument('--catalog',required=True); p.add_argument('--short-eligibility',required=True); p.add_argument('--start',required=True); p.add_argument('--end',required=True); p.add_argument('--out',required=True); p.add_argument('--n',type=int,default=100); a=p.parse_args()
    d=run(a.candles,a.catalog,a.short_eligibility,pd.to_datetime(a.start,utc=True),pd.to_datetime(a.end,utc=True))
    closed=d[d.status.isin(['TP','SL'])].sort_values(['exit_utc','entry_utc','symbol']).head(a.n)
    d['selected_first_n_closed']=d.index.isin(closed.index); d.to_csv(a.out,index=False)
    print('statuses',d.status.value_counts().to_dict()); print('closed',len(closed),'target',a.n,'TP',int(closed.status.eq('TP').sum()),'SL',int(closed.status.eq('SL').sum()),'mean_price_R',closed.price_R.mean()); print('COMPLETE' if len(closed)==a.n else 'INCOMPLETE')
if __name__=='__main__': main()
