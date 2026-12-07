"""Public data preflight; no trading credentials, execution or simulated PnL."""
import argparse, csv, datetime as dt, hashlib, io, json, time, urllib.parse, urllib.request, zipfile
from decimal import Decimal
from pathlib import Path

SAMPLE=("BTCUSDT","ETHUSDT","BNBUSDT","SOLUSDT","XRPUSDT","ADAUSDT")
ARCHIVE="https://data.binance.vision/data/futures/um/daily/klines"
REST="https://fapi.binance.com/fapi/v1"
MINUTE=60000

def fetch(url):
    req=urllib.request.Request(url,headers={"User-Agent":"AetherFlow-V2-data-audit/1"})
    with urllib.request.urlopen(req,timeout=25) as r:return r.read()

def rest(path,**params):
    return json.loads(fetch(REST+"/"+path+"?"+urllib.parse.urlencode(params)))

def normalize(row):
    if len(row)<11:raise ValueError("missing fields")
    t,end=int(row[0]),int(row[6])
    if t%MINUTE or end!=t+MINUTE-1:raise ValueError("invalid minute boundaries")
    o,h,l,c,v,q,b,bq=[Decimal(str(row[i])) for i in (1,2,3,4,5,7,9,10)]
    n=int(row[8])
    if not all(x.is_finite() for x in (o,h,l,c,v,q,b,bq)):raise ValueError("nonfinite data")
    if not (0<l<=min(o,c)<=max(o,c)<=h and 0<=b<=v and 0<=bq<=q and n>=0):
        raise ValueError("invalid price or volume")
    return (t,o,h,l,c,v,end,q,n,b,bq)

def require_grid(rows,start,count):
    times=[r[0] for r in rows]
    if times!=list(range(start,start+count*MINUTE,MINUTE)):raise ValueError("missing, duplicate or out-of-order minutes")
    return rows

def archive(symbol,day):
    encoded=urllib.parse.quote(symbol,safe="")
    url=f"{ARCHIVE}/{encoded}/1m/{encoded}-1m-{day}.zip"
    blob=fetch(url)
    expected=fetch(url+".CHECKSUM").decode().split()[0].lower()
    if hashlib.sha256(blob).hexdigest()!=expected:raise ValueError("checksum mismatch")
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        names=z.namelist()
        if len(names)!=1 or not names[0].endswith(".csv"):raise ValueError("unexpected archive layout")
        with z.open(names[0]) as f:
            raw=list(csv.reader(io.TextIOWrapper(f,encoding="utf-8-sig")))
    if raw and raw[0][0].lower() in ("open_time","open time","opentime"):raw=raw[1:]
    start=int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
    return require_grid([normalize(r) for r in raw],start,1440),expected

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--mode",choices=("archive","rest"),required=True)
    p.add_argument("--day",default="2026-11-01")
    p.add_argument("--out",required=True)
    a=p.parse_args()
    report={"mode":a.mode,"sample_only":True,"day":a.day,"symbols":{},"orders":0}
    try:
        if a.mode=="rest":
            t=int(rest("time")["serverTime"])
            catalog=rest("exchangeInfo")
            active={s["symbol"] for s in catalog["symbols"] if s.get("status")=="TRADING" and s.get("contractType")=="PERPETUAL" and s.get("quoteAsset")=="USDT"}
            report["active_usdt_perpetual_before_stablecoin_filter"]=len(active)
            report["request_weight_limits"]=[r for r in catalog.get("rateLimits",[]) if r.get("rateLimitType")=="REQUEST_WEIGHT"]
        for s in SAMPLE:
            try:
                rows,sha=archive(s,a.day)
                item={"verified_archive_minutes":len(rows),"sha256":sha}
                if a.mode=="rest":
                    if s not in active:raise ValueError("sample not active")
                    start=rows[0][0]
                    rr=rest("klines",symbol=s,interval="1m",startTime=start,endTime=start+9*MINUTE+MINUTE-1,limit=10)
                    other=require_grid([normalize(r) for r in rr],start,10)
                    if rows[:10]!=other:raise ValueError("archive/REST conflict")
                    recent_start=(int(rest("time")["serverTime"])//MINUTE-3)*MINUTE
                    current=rest("klines",symbol=s,interval="1m",startTime=recent_start,endTime=recent_start+3*MINUTE-1,limit=3)
                    require_grid([normalize(r) for r in current],recent_start,3)
                    item.update(rest_archive_matched=10,recent_closed_minutes=3)
                    time.sleep(.5)
                item["status"]="PASS";report["symbols"][s]=item
            except Exception as e:
                report["symbols"][s]={"status":"FAIL","error":f"{type(e).__name__}: {e}"}
                # Never continue hammering REST after throttling or access restriction.
                if getattr(e,"code",None) in (418,429,403,451):break
    except Exception as e:report["fatal_error"]=f"{type(e).__name__}: {e}"
    report["passed"]=len(report["symbols"])==len(SAMPLE) and all(v["status"]=="PASS" for v in report["symbols"].values()) and "fatal_error" not in report
    Path(a.out).write_text(json.dumps(report,indent=2));print(json.dumps(report,indent=2))
    if not report["passed"]:raise SystemExit(1)

if __name__=="__main__":main()
