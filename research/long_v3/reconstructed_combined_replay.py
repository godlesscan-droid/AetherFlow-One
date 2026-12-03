"""Offline reconstructed STOP33 + independent LONG V3. No account/order access.
Public archival candles and historical ticker updates only. A reconstructed
clock and upstream RINNG are NOT proof of the deleted Oracle runtime.
Strict original-runtime result remains unverified. No missing-data TP/SL.
"""
import argparse, ast, csv, datetime as dt, gzip, hashlib, io, json, math, re, sqlite3, sys, tempfile, time, zipfile, shutil, traceback
from pathlib import Path
from collections import Counter
import numpy as np
import pandas as pd
import polars as pl
import requests
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'ops'))
import six_portfolios as core
import matrix_research as matrix
from stop33_long import is_stable_symbol
from stop33_long_v3_research import indicators, trend, breakout, long_gate, levels as long_levels
from full_universe_preflight import archive_symbols
from rinng.analysis import agents
from rinng.store.schemas import OHLCV

DAY=pd.Timestamp('2026-11-01T00:00:00Z')
START=DAY+pd.Timedelta(hours=2)
END=DAY+pd.Timedelta(days=1)
TAIL=DAY+pd.Timedelta(days=7)
COL=['open','high','low','close','volume','quote_volume','trades','taker_buy_volume']
BASE='https://data.binance.vision/data/'
REASONS=Counter()
ERRORS=Counter()
def record_error(stage,e):
    msg=f'{stage}: {type(e).__name__}: {str(e).splitlines()[0][:180]}'
    ERRORS[msg]+=1
    if ERRORS[msg]==1:
        print(msg,flush=True)
        traceback.print_exception(type(e),e,e.__traceback__,limit=5)
def sec(t):return int(pd.Timestamp(t).timestamp())
def ts(x):return pd.Timestamp(x,unit='s',tz='UTC')
def fetch(url,params=None):
    last=None
    for i in range(3):
        try:
            r=requests.get(url,params=params,timeout=30)
            if r.status_code==404:raise FileNotFoundError(url)
            r.raise_for_status();return r.content
        except FileNotFoundError:raise
        except requests.RequestException as e:
            last=e;time.sleep(1.5*(i+1))
    raise RuntimeError(str(last))
def normalize_catalog(d,exchange,start,end):
    """Use native symbols for identity and normalize case for archive/CSV IDs.
    Data availability is not a definitive exchange listing record."""
    if d.get('id')!=exchange or not d.get('availableSymbols'):raise ValueError('catalog response')
    active=set()
    for x in d['availableSymbols']:
        if x.get('type')!='perpetual':continue
        a=pd.Timestamp(x['availableSince']);b=pd.Timestamp(x['availableTo']) if x.get('availableTo') else None
        if a<=start and (b is None or b>=end):
            symbol=str(x['id']).strip().upper()
            if exchange=='binance-futures' and re.fullmatch('[A-Z0-9]+USDT',symbol):
                active.add(symbol)
            elif exchange=='okex-swap' and re.fullmatch('[A-Z0-9]+-USDT-SWAP',symbol):
                active.add(symbol)
    if not active:raise ValueError('empty normalized historical provider catalog: '+exchange)
    return active
def catalog(exchange):
    d=json.loads(fetch('https://api.tardis.dev/v1/exchanges/'+exchange))
    active=normalize_catalog(d,exchange,START,END)
    print(json.dumps(dict(catalog=exchange,raw_count=len(d['availableSymbols']),normalized_count=len(active),sample=sorted(active)[:10])),flush=True)
    return active
def verify_overlap(archive,bcat,ocat):
    overlap=archive&bcat
    dual={s for s in overlap if s[:-4]+'-USDT-SWAP' in ocat}
    counts=dict(archive_count=len(archive),binance_catalog_count=len(bcat),okx_catalog_count=len(ocat),archive_binance_overlap=len(overlap),dual_positive_matches=len(dual))
    print(json.dumps(counts),flush=True)
    if 'BTCUSDT' not in overlap or 'BTCUSDT' not in dual:
        raise ValueError('historical catalog identity sanity check failed: '+json.dumps(counts))
    return counts
def read_zip(url,step):
    blob=fetch(url);digest=fetch(url+'.CHECKSUM').decode().split()[0].lower()
    if hashlib.sha256(blob).hexdigest()!=digest:raise ValueError('checksum')
    rows=[]
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        names=[n for n in z.namelist() if n.endswith('.csv')]
        if len(names)!=1:raise ValueError('archive members')
        for r in csv.reader(io.TextIOWrapper(z.open(names[0]),encoding='utf-8-sig')):
            if not r or not r[0].isdigit():continue
            t=int(r[0]);close=int(r[6]);scale=1000 if t>10**14 else 1
            if t%(step*1000*scale) or close!=t+step*1000*scale-1:raise ValueError('candle alignment')
            o,h,l,c,v,q,n,b=map(float,[*r[1:6],r[7],r[8],r[9]])
            if not all(map(math.isfinite,(o,h,l,c,v,q,n,b))) or not(0<l<=min(o,c)<=max(o,c)<=h and 0<=b<=v and q>=0 and n>=0):raise ValueError('invalid OHLCV')
            rows.append([pd.Timestamp(t//scale,unit='ms',tz='UTC'),o,h,l,c,v,q,int(n),b])
    return frame(rows)
def frame(rows):
    d=pd.DataFrame(rows,columns=['time']+COL).set_index('time').sort_index()
    if d.index.has_duplicates:raise ValueError('duplicate bars')
    for k in COL:
        d[k]=pd.to_numeric(d[k],errors='raise').astype('float64')
    return d
def binance(sym,tf,dates,spot=False,monthly=False):
    step={'1m':60,'5m':300,'1h':3600}[tf];parts=[]
    for date in dates:
        period='monthly' if monthly else 'daily'
        prefix='spot/' if spot else 'futures/um/'
        d=str(date)
        try:parts.append(read_zip(f'{BASE}{prefix}{period}/klines/{sym}/{tf}/{sym}-{tf}-{d}.zip',step))
        except FileNotFoundError:
            REASONS['missing_archive_'+tf]+=1
    if not parts:raise ValueError('no Binance '+tf)
    out=pd.concat(parts).sort_index()
    if out.index.has_duplicates:raise ValueError('duplicate archive')
    return out
def daily(sym,tf,first,last,spot=False):
    return binance(sym,tf,[d.date().isoformat() for d in pd.date_range(first,last-pd.Timedelta(days=1),freq='D')],spot)
def okx(inst,tf,start,end):
    step={'5m':300,'1H':3600}[tf];cursor=sec(end)*1000;start_ms=sec(start)*1000;rows={}
    while cursor>start_ms:
        obj=json.loads(fetch('https://www.okx.com/api/v5/market/history-candles',{'instId':inst,'bar':tf,'after':str(cursor),'limit':'300'}))
        if obj.get('code')!='0':raise ValueError('OKX '+str(obj.get('msg')))
        raw=obj.get('data',[])
        if not raw:break
        oldest=min(int(r[0]) for r in raw)
        if oldest>=cursor:raise ValueError('OKX pagination')
        for r in raw:
            t=int(r[0])
            if not start_ms<=t<sec(end)*1000 or r[8]!='1':continue
            o,h,l,c,v,q=map(float,[*r[1:5],r[6],r[7]])
            if t%(step*1000) or not all(map(math.isfinite,(o,h,l,c,v,q))) or not(0<l<=min(o,c)<=max(o,c)<=h and v>=0 and q>=0):raise ValueError('invalid OKX candle')
            val=[pd.Timestamp(t,unit='ms',tz='UTC'),o,h,l,c,v,q,None,None]
            if t in rows and rows[t]!=val:raise ValueError('conflicting OKX candle')
            rows[t]=val
        cursor=oldest;time.sleep(.24)
    if not rows:raise ValueError('no OKX history')
    return frame(list(rows.values()))
def funding(exchange,symbol):
    date=DAY.strftime('%Y/%m/%d')
    raw=fetch(f'https://datasets.tardis.dev/v1/{exchange}/derivative_ticker/{date}/{symbol}.csv.gz')
    d=pd.read_csv(io.BytesIO(raw),compression='gzip',usecols=['exchange','symbol','timestamp','local_timestamp','funding_rate'])
    if not d.exchange.eq(exchange).all() or not d.symbol.eq(symbol).all():raise ValueError('ticker identity')
    d=d.dropna(subset=['funding_rate','timestamp','local_timestamp']).sort_values(['timestamp','local_timestamp'])
    return d
def rate(d,cut):
    u=sec(cut)*1000000
    s=d[(d.timestamp<=u)&(d.local_timestamp<=u)&(d.timestamp>u-1800*1000000)]
    if s.empty:raise ValueError('funding not observed within 30m')
    r=float(s.iloc[-1].funding_rate)
    if not math.isfinite(r):raise ValueError('funding invalid')
    return r
def window(d,cut,step,n):
    idx=pd.date_range(cut-pd.Timedelta(seconds=step*n),periods=n,freq=f'{step}s')
    x=d.reindex(idx)
    if x[['open','high','low','close','volume','quote_volume']].isna().any().any():raise ValueError('incomplete closed window')
    return x
def polars_bars(d,symbol,timeframe,exchange='binance'):
    x=d.reset_index(names='open_time')
    f=pl.from_pandas(x).with_columns(
        pl.lit(symbol).alias('symbol'),
        pl.lit(timeframe).alias('timeframe'),
        pl.lit(exchange).alias('exchange'),
        pl.lit(True).alias('is_closed'))
    return f.select([pl.col(k).cast(dtype).alias(k) for k,dtype in OHLCV.schema.items()])
def verdict(five,hour,cut,fund,symbol,exchange='binance'):
    q=window(five,cut,300,864)
    h=window(hour,cut.floor('h'),3600,720)
    if q.quote_volume.tail(288).sum()<2000000:return {'lean':'none'},[],[]
    s=agents.snapshot(polars_bars(q,symbol,'5m',exchange),polars_bars(h,symbol,'1h',exchange),derivs={'funding':{'rate_pct':100*fund}},price_chg_24h=100*(q.close.iloc[-1]/q.close.iloc[-289]-1))
    votes=agents.votes(s);v=agents.verdict(votes)
    return v,[x.to_json() for x in votes],agents.scenarios(s,votes,v['lean'])
def indicators5(d,h):
    q=d.resample('15min',closed='left',label='right').agg(dict(open='first',high='max',low='min',close='last',volume='sum',taker_buy_volume='sum'))
    count=d.close.resample('15min',closed='left',label='right').count()
    q=q.where(count.eq(3),axis=0)
    q.loc[d.taker_buy_volume.resample('15min',closed='left',label='right').count().ne(3),'taker_buy_volume']=np.nan
    h=h.copy();h.index=h.index+pd.Timedelta(hours=1)
    h=h.reindex(pd.date_range(h.index.min(),h.index.max(),freq='h'))
    return indicators(q),indicators(h)
def complete_long(q,h,cut,require_buy):
    a=q.loc[:cut].tail(100);b=h.loc[:cut].tail(100)
    cols=['open','high','low','close','volume']
    return len(a)==100 and len(b)==100 and a.index[-1]==cut and b.index[-1]==cut.floor('h') and not a[cols].isna().any().any() and not b[cols].isna().any().any() and (not require_buy or pd.notna(a.iloc[-1].taker_buy_volume))
def long_reject_reason(q,h,bq,bh):
    if not trend(h):return 'long_symbol_trend_reject'
    if not trend(bh):return 'long_btc_trend_reject'
    if not breakout(q):return 'long_breakout_reject'
    if not (len(bq)>=5 and pd.notna(bq.close.iloc[-5:]).all() and bq.close.iloc[-1]>bq.close.iloc[-2] and bq.close.iloc[-1]>bq.close.iloc[-5]):
        return 'long_btc_momentum_reject'
    b=q.iloc[-1]
    if not b.relvol>=1.2:return 'long_relative_volume_reject'
    if not .55<=b.buyshare<=1:return 'long_buyshare_reject'
    if not (math.isfinite(b.atr) and b.atr>0):return 'long_atr_reject'
    # Guard against divergence of instrumentation from actual strategy.
    if not long_gate(q,h,bq,bh):raise AssertionError('LONG V3 diagnostic disagrees with gate')
    return None
def points(d):
    return {sec(t):dict(o=float(r.open),h=float(r.high),l=float(r.low),c=float(r.close),v=float(r.volume)) for t,r in d.iterrows()}
def original_functions(temp):
    # Compile the original definitions verbatim, without top-level live runtime assertions.
    tree=ast.parse((ROOT/'data/stop33-paper-4h.1xwU2lKH/run.py').read_text())
    wanted={'num','route','hurst_rs','hist','acceleration','features','position_exit_bar'}
    nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in wanted or isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='ANCHOR' for t in n.targets)]
    g=dict(np=np,pl=pl,math=math,sqlite3=sqlite3,json=json,core=core,D=temp)
    exec(compile(ast.Module(body=nodes,type_ignores=[]),'original_stop33_definitions','exec'),g)
    return g
def write5(temp,s,d):
    p=temp/'rinng_history'/'binance'/s/'5m.parquet';p.parent.mkdir(parents=True,exist_ok=True)
    polars_bars(d,s,'5m').write_parquet(p)
def shape_ok(sign,raw,stop,target):
    p=dict(sign=sign,stop=stop,target=target)
    return all(core.distance(p,v) is not None for v in (raw,raw*(1+sign*core.BUFFER),raw*(1+sign*core.SLIP)))
def short_levels(candidate,raw,g):
    e=raw*(1-core.SLIP);lv,err=matrix.levels({'sign':-1},e,'HYBRID',candidate['context'])
    if err:return None
    mult,reward=g['route'](candidate['features']);dist=(lv[0]-e)*mult
    stop=e+dist;target=e-reward*dist
    return (e,stop,target) if target>0 and shape_ok(-1,raw,stop,target) else None
def resolve(side,bars,t,lv,g):
    e,st,tp=lv;sign=1 if side=='LONG' else -1
    p=dict(sign=sign,entry=e,stop=st,target=tp,level=st,last_mark=e)
    for u in range(t,sec(TAIL),60):
        b=bars.get(u)
        if b is None:return 'UNKNOWN_DATA',None,None
        if side=='SHORT':
            res=g['position_exit_bar'](p,b)
            if res:return ('AMBIGUOUS' if res[2] else res[0]),u+60,None if res[2] else res[1]
        else:
            if b['o']<=st:return 'SL',u+60,b['o']*(1-core.SLIP)
            if b['o']>=tp:return 'TP',u+60,b['o']*(1-core.SLIP)
            if b['l']<=st and b['h']>=tp:return 'AMBIGUOUS',u+60,None
            if b['l']<=st:return 'SL',u+60,st*(1-core.SLIP)
            if b['h']>=tp:return 'TP',u+60,tp*(1-core.SLIP)
    return 'OPEN',None,None
def arbitrate(candidates,unknown,bars,g,s):
    out=[];busy={};veto=set()
    def getlv(c,t):
        if t not in bars:return None
        return long_levels(c['signal'],bars[t]['o']) if c['side']=='LONG' else short_levels(c,bars[t]['o'],g)
    for i,c in enumerate(candidates):c['id']=i
    for c in sorted(candidates,key=lambda x:(x['due'],x['side'],x['id'])):
        t=c['due'];side=c['side'];opp='SHORT' if side=='LONG' else 'LONG'
        if c['id'] in veto:continue
        if t>=c['expires'] or not sec(START)<=t<sec(END):continue
        if t not in bars:REASONS['unknown_entry']+=1;continue
        lv=getlv(c,t)
        if lv is None:REASONS['entry_geometry_reject_'+side]+=1;continue
        if any(a<=t<b for a,b in unknown[opp]):REASONS['unknown_opposite_'+side]+=1;continue
        # The opposite setup must already have been formed, not a future signal.
        conflicts=[x for x in candidates if x['side']==opp and x['formed']<=t<x['expires'] and x['id'] not in veto and getlv(x,t) is not None]
        if conflicts:
            veto.add(c['id']);veto.update(x['id'] for x in conflicts);REASONS['direction_conflict']+=1;continue
        if t<busy.get(side,0):REASONS['busy_'+side]+=1;continue
        status,xt,xp=resolve(side,bars,t,lv,g);e,st,tp=lv
        busy[side]=xt if xt is not None and status in ('TP','SL') else sec(TAIL)
        out.append(dict(symbol=s,side=side,entry_utc=ts(t).isoformat(),exit_utc=ts(xt).isoformat() if xt else None,entry=e,stop=st,target=tp,exit_price=xp,status=status,source='RECONSTRUCTED_ARCHIVAL_CLOCK'))
    return out
def work(s,listed,b5,bh,bq,bhr,temp,g):
    canonical=s[:-4]+'-USDT-PERP'
    f5=daily(s,'5m',DAY-pd.Timedelta(days=4),DAY+pd.Timedelta(days=1))
    f1h=pd.concat([binance(s,'1h',['2026-10'],monthly=True),daily(s,'1h',DAY,DAY+pd.Timedelta(days=1))]).sort_index()
    q,h=indicators5(f5,f1h)
    # Positive listing corroboration: the venue's own historical closed bars.
    o5=oh=oq=orh=None
    if listed:
        inst=s[:-4]+'-USDT-SWAP'
        o5=okx(inst,'5m',DAY-pd.Timedelta(days=4),END)
        oh=okx(inst,'1H',DAY-pd.Timedelta(days=31),END.ceil('h'))
        oq,orh=indicators5(o5,oh)
    fr=funding('binance-futures',s);of=funding('okex-swap',inst) if listed else None
    candidates=[];unknown={'LONG':[],'SHORT':[]};short_plans=[]
    for cut in pd.date_range(START-pd.Timedelta(minutes=15),END-pd.Timedelta(minutes=15),freq='15min'):
        t=sec(cut);until=t+1260
        REASONS['long_checks']+=1
        if not complete_long(q,h,cut,True) or not complete_long(bq,bhr,cut,True) or (listed and not complete_long(oq,orh,cut,False)):
            unknown['LONG'].append((t,t+900));REASONS['long_data_incomplete']+=1
        else:
            # First failing condition, in the same order as the independent V3 gate.
            reason=long_reject_reason(q.loc[:cut],h.loc[:cut],bq.loc[:cut],bhr.loc[:cut])
            if reason:
                REASONS[reason]+=1
            elif listed and not (trend(orh.loc[:cut]) and breakout(oq.loc[:cut])):
                REASONS['long_okx_reject']+=1
            else:
                REASONS['long_candidate']+=1
                candidates.append(dict(side='LONG',formed=t+120,due=t+120,expires=t+900,signal=q.loc[cut]))
        try:
            v,_,plans=verdict(f5,f1h,cut,rate(fr,cut),canonical)
            if v['lean']!='short':continue
            votes=[]
            if listed:
                ov,votes,_=verdict(o5,oh,cut,rate(of,cut),canonical,'okx')
                if ov['lean']!='short':continue
            scenarios=[p for p in plans if p['side']=='short' and p.get('aligned')]
            if scenarios:
                REASONS['short_plan']+=1
                short_plans.append((cut,scenarios[0],votes))
        except Exception as e:
            unknown['SHORT'].append((t,until));REASONS['short_snapshot_incomplete']+=1;record_error('short_snapshot',e)
    if not candidates and not short_plans:return []
    # Actual one-minute exchange archive used for all entries and exits, with no fill across gaps.
    one=daily(s,'1m',DAY,TAIL)
    bars=points(one);core.load_bars=lambda symbols,start,end:{sym:{t:b for t,b in bars.items() if start<=t<end} for sym in symbols}
    write5(temp,canonical,f5)
    spot=None
    if short_plans:
        try:spot=daily(s,'5m',DAY-pd.Timedelta(days=1),DAY+pd.Timedelta(days=1),True)
        except Exception:pass
    def basis(sym,cut,fut):
        if spot is None or re.match(r'^\d{3,}',sym):return None
        t=ts(cut-300)
        if t not in spot.index:return None
        p=float(spot.loc[t,'close'])
        return 10000*(fut/p-1) if p>0 else None
    g['basis']=basis
    matrix.DATA=temp;core.DATA=temp
    for cut,plan,votes in short_plans:
        t=sec(cut);published=t+60;start=t+300;expiry=t+1260
        p=dict(sign=-1,side='short',lo=float(plan['zone'][0]),hi=float(plan['zone'][1]),stop=float(plan['stop']),target=float(plan['target']),start=start,tag=f'{canonical}:{t}')
        if not all(math.isfinite(p[k]) and p[k]>0 for k in ('lo','hi','stop','target')) or p['lo']>p['hi']:continue
        for end in (t+600,t+900):
            if not all(u in bars for u in range(start,end,60)):
                unknown['SHORT'].append((t,expiry));REASONS['missing_signal_minutes']+=1;break
            sig=core.signal(p,bars,end)
            if sig is None:continue
            opened=sig['due'];due=opened+180
            if opened not in bars:unknown['SHORT'].append((t,expiry));break
            try:
                ctx=matrix.context15(canonical,t)
                chop=core.chop14(canonical,t)
                if ctx is None or chop is None:raise ValueError('context missing')
                if chop>=61.8:break
                raw=bars[opened]['o'];e=raw*(1-core.SLIP);lv,err=matrix.levels({'sign':-1},e,'HYBRID',ctx)
                if err or not shape_ok(-1,raw,lv[0],lv[1]):break
                with sqlite3.connect(temp/'paper-audit.sqlite') as db:
                    db.execute('INSERT OR REPLACE INTO snapshots VALUES(?,?,?,?)',(p['tag'],ts(t).isoformat(),ts(published).isoformat(),json.dumps(dict(symbol=canonical,side='short',okx={'agents':votes}))))
                f,_,_,errors=g['features'](dict(tag=p['tag'],symbol=canonical,opened=opened))
                required=[k for k,_,_ in g['ANCHOR'] if listed or k!='OKX Agent Momentum']+['Approach Acceleration','Volume Exhaustion']
                missing=[k for k in required if not g['num'](f.get(k))]
                if errors or missing:
                    for k in missing:REASONS['short_missing_'+k]+=1
                    raise ValueError('original feature missing: '+','.join(missing)+'; '+str(errors))
                if any(g['num'](f.get(k)) and not(f[k]<v if op=='<' else f[k]>=v) for k,op,v in g['ANCHOR']):break
                candidates.append(dict(side='SHORT',formed=opened+120,due=due,expires=min(expiry,opened+900),context=ctx,features=f))
                break
            except Exception as e:
                unknown['SHORT'].append((t,expiry));REASONS['short_feature_incomplete']+=1;record_error('short_feature',e);break
    return arbitrate(candidates,unknown,bars,g,s)
def main():
    p=argparse.ArgumentParser();p.add_argument('--shard',type=int,required=True);p.add_argument('--shards',type=int,default=16);p.add_argument('--out',type=Path,required=True);a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
    bcat=catalog('binance-futures');ocat=catalog('okex-swap')
    archive={s for s in archive_symbols() if re.fullmatch('[A-Z0-9]+USDT',s)}
    catalog_counts=verify_overlap(archive,bcat,ocat)
    universe=sorted(s for s in (archive|bcat) if re.fullmatch('[A-Z0-9]+USDT',s) and not is_stable_symbol(s))
    shard=universe[a.shard::a.shards]
    rows=[];audit=[]
    with tempfile.TemporaryDirectory() as tmp:
        temp=Path(tmp);g=original_functions(temp);matrix.DATA=temp;core.DATA=temp
        with sqlite3.connect(temp/'paper-audit.sqlite') as db:db.execute('CREATE TABLE snapshots(tag TEXT PRIMARY KEY,cutoff TEXT,published TEXT,payload TEXT)')
        b5=daily('BTCUSDT','5m',DAY-pd.Timedelta(days=4),DAY+pd.Timedelta(days=1))
        bh=pd.concat([binance('BTCUSDT','1h',['2026-10'],monthly=True),daily('BTCUSDT','1h',DAY,DAY+pd.Timedelta(days=1))]).sort_index()
        bq,bhr=indicators5(b5,bh);write5(temp,'BTC-USDT-PERP',b5)
        for s in shard:
            if s not in bcat:
                audit.append(dict(symbol=s,status='UNKNOWN_HISTORICAL_LISTING'));continue
            # Provider metadata dates are coverage evidence, not the original exchange catalog.
            # Only a positive same-contract OKX match can be used as a dual confirmation.
            listed=s[:-4]+'-USDT-SWAP' in ocat
            if not listed:
                audit.append(dict(symbol=s,status='UNKNOWN_OKX_ABSENCE',okx_metadata_match=False));continue
            try:
                result=work(s,listed,b5,bh,bq,bhr,temp,g)
                rows.extend(result);audit.append(dict(symbol=s,status='SCANNED_RECONSTRUCTED',okx_metadata_match=listed,rows=len(result)))
            except Exception as e:
                audit.append(dict(symbol=s,status='DATA_INCOMPLETE',okx_metadata_match=listed,error=str(e)[:250]));record_error('symbol_data',e)
            if s!='BTCUSDT':
                shutil.rmtree(temp/'rinng_history'/'binance'/(s[:-4]+'-USDT-PERP'),ignore_errors=True)
            (a.out/'trades.json').write_text(json.dumps(rows,indent=2))
            (a.out/'audit.json').write_text(json.dumps(audit,indent=2))
    (a.out/'trades.json').write_text(json.dumps(rows,indent=2))
    (a.out/'audit.json').write_text(json.dumps(audit,indent=2))
    result=dict(shard=a.shard,catalog_counts=catalog_counts,universe_digest=hashlib.sha256('\n'.join(universe).encode()).hexdigest(),universe_count=len(universe),shard_count=len(shard),scanned=sum(r['status']=='SCANNED_RECONSTRUCTED' for r in audit),data_incomplete=sum(r['status']!='SCANNED_RECONSTRUCTED' for r in audit),reasons=dict(REASONS),errors=dict(ERRORS),strict_original_verified=False,provider_catalog_only=True,clock_reconstructed=True,entry_start=START.isoformat(),entry_end=END.isoformat(),exit_tail=TAIL.isoformat())
    (a.out/'summary.json').write_text(json.dumps(result,indent=2));print(json.dumps(result))
if __name__=='__main__':main()
