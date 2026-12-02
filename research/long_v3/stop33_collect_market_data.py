"""Download public Binance USD-M and OKX USDT swap 1m candles. No credentials/orders.
Output raw normalized candles, request ledger and per-symbol coverage. Does NOT infer
historical catalog verification or SHORT eligibility from missing/closed trade data.
Dates: UTC, start inclusive/end exclusive; include warmup and exit tail in requested range.
"""
import argparse, concurrent.futures, csv, datetime as dt, gzip, hashlib, io, json, re, time, zipfile
from pathlib import Path
import requests
UTC=dt.timezone.utc
MIN=60000
HEAD=['venue','symbol','time','open','high','low','close','volume','taker_buy_volume']

def stamp(t):return dt.datetime.fromtimestamp(t/1000,UTC).isoformat()
def msec(d):return int(dt.datetime.combine(d,dt.time(),UTC).timestamp()*1000)
def get(url,params=None):
    last=None
    for i in range(3):
        try:
            r=requests.get(url,params=params,timeout=25)
            if r.status_code==404:return None
            r.raise_for_status();return r.content
        except requests.RequestException as e:
            last=e;time.sleep(2**i)
    raise RuntimeError(str(last))

def parse_binance(blob,checksum,symbol,day):
    expected=checksum.decode().split()[0].lower()
    if not re.fullmatch('[a-f0-9]{64}',expected) or hashlib.sha256(blob).hexdigest()!=expected:raise ValueError('SHA256 mismatch')
    start=msec(day);end=start+86400000;out={}
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        names=[n for n in z.namelist() if n.endswith('.csv')]
        if len(names)!=1:raise ValueError('Expected one CSV')
        for r in csv.reader(io.TextIOWrapper(z.open(names[0]),encoding='utf-8-sig')):
            if not r:continue
            if r[0].lower().replace('_',' ').strip()=='open time':continue
            t=int(r[0]);close=int(r[6]);
            if t%MIN or not start<=t<end or close!=t+MIN-1 or t in out:raise ValueError('Timestamp / duplicate error')
            o,h,l,c,v,buy=map(float,[*r[1:6],r[9]])
            if not (0<l<=min(o,c)<=max(o,c)<=h and 0<=buy<=v):raise ValueError('OHLCV error')
            out[t]=['binance',symbol,stamp(t),o,h,l,c,v,buy]
    return out

def binance_day(symbol,day):
    name=f'{symbol}-1m-{day.isoformat()}.zip'
    url=f'https://data.binance.vision/data/futures/um/daily/klines/{symbol}/1m/{name}'
    b=get(url);s=get(url+'.CHECKSUM') if b is not None else None
    if b is None or s is None:raise ValueError('archive or checksum missing')
    return parse_binance(b,s,symbol,day),url

def okx_symbol(symbol,start,end):
    inst=symbol[:-4]+'-USDT-SWAP';url='https://www.okx.com/api/v5/market/history-candles';cursor=end;out={};calls=0
    while cursor>start:
        b=get(url,{'instId':inst,'bar':'1m','after':str(cursor),'limit':'300'});calls+=1
        if b is None:raise ValueError('OKX endpoint not found')
        x=json.loads(b)
        if x.get('code')!='0':raise ValueError(str(x.get('msg')))
        rows=x.get('data',[])
        if not rows:break
        oldest=min(int(r[0]) for r in rows)
        if oldest>=cursor:raise ValueError('OKX pagination stalled')
        for r in rows:
            t=int(r[0]);
            if not start<=t<end or r[8]!='1':continue
            o,h,l,c,v=map(float,r[1:6]);
            if t%MIN or not (0<l<=min(o,c)<=max(o,c)<=h and v>=0):raise ValueError('OKX OHLCV error')
            a=['okx',symbol,stamp(t),o,h,l,c,v,'']
            if t in out and out[t]!=a:raise ValueError('Conflicting OKX duplicate')
            out[t]=a
        cursor=oldest;time.sleep(.25)
    return out,f'{url} ({inst}; {calls} requests)'

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--symbols',nargs='+',required=True);p.add_argument('--start',type=dt.date.fromisoformat,required=True);p.add_argument('--end',type=dt.date.fromisoformat,required=True);p.add_argument('--out',type=Path,required=True);p.add_argument('--binance-only',action='store_true',help='Data-only diagnostic; not full dual-venue replay');a=p.parse_args()
    if a.end<=a.start: p.error('end must follow start')
    symbols=sorted(set(a.symbols)|{'BTCUSDT'})
    if not all(re.fullmatch('[A-Z0-9]+USDT',x) for x in symbols):p.error('Use canonical USDT perpetual symbols')
    a.out.mkdir(parents=True,exist_ok=True);days=[a.start+dt.timedelta(days=i) for i in range((a.end-a.start).days)];start,end=msec(a.start),msec(a.end);expected=(end-start)//MIN;ledger=[];coverage=[]
    with gzip.open(a.out/'candles.csv.gz','wt',newline='') as f,concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        w=csv.writer(f);w.writerow(HEAD)
        for sym in symbols:
            count=0
            jobs={pool.submit(binance_day,sym,d):d for d in days}
            for future in concurrent.futures.as_completed(jobs):
                d=jobs[future]
                try:
                    rows,url=future.result();w.writerows(rows[t] for t in sorted(rows));count+=len(rows);ledger.append(dict(venue='binance',symbol=sym,day=str(d),rows=len(rows),source=url,sha256_verified=True,error=None))
                except Exception as e:ledger.append(dict(venue='binance',symbol=sym,day=str(d),rows=0,sha256_verified=False,error=str(e)))
            coverage.append(dict(venue='binance',symbol=sym,expected=expected,received=count,missing=expected-count))
            if not a.binance_only:
                count=0
                try:
                    rows,url=okx_symbol(sym,start,end);w.writerows(rows[t] for t in sorted(rows));count=len(rows);ledger.append(dict(venue='okx',symbol=sym,rows=count,source=url,error=None))
                except Exception as e:ledger.append(dict(venue='okx',symbol=sym,rows=0,error=str(e)))
                coverage.append(dict(venue='okx',symbol=sym,expected=expected,received=count,missing=expected-count))
    report=dict(start=str(a.start),end_exclusive=str(a.end),symbols=symbols,coverage=coverage,requests=ledger,full_candle_coverage=all(r['missing']==0 for r in coverage),historical_catalog_verified=False,short_eligibility_verified=False,full_replay_ready=False)
    (a.out/'data_manifest.json').write_text(json.dumps(report,indent=2));print(json.dumps({k:v for k,v in report.items() if k!='requests'},indent=2))
    if not report['full_candle_coverage']:raise SystemExit(2)
if __name__=='__main__':main()
