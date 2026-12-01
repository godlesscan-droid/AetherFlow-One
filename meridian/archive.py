#!/usr/bin/env python3
"""Public USD-M candle archive loader, checksum verified; no keys, no order API.
Only fixed historical universe/months. Raw files live in temporary runner storage."""
import calendar
import csv
import datetime as dt
import hashlib
import io
import json
import math
import re
import sys
import time
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SYMBOLS=("BTCUSDT","ETHUSDT","SOLUSDT","XRPUSDT","ADAUSDT","BNBUSDT","DOGEUSDT")
MONTHS=("2025-01","2025-02","2025-03","2025-04")
BASE="https://data.binance.vision/data/futures/um/monthly/klines"
MAX_BYTES=25_000_000

def read_url(url,limit):
    for retry in range(3):
        try:
            req=urllib.request.Request(url,headers={"User-Agent":"Meridian-public-research/1.0"})
            with urllib.request.urlopen(req,timeout=30) as r:
                b=r.read(limit+1)
            if len(b)>limit: raise ValueError("download exceeds limit")
            return b
        except Exception:
            if retry==2: raise
            time.sleep(2**retry)

def load_one(task):
    symbol,month=task
    filename=f"{symbol}-1m-{month}.zip"
    url=f"{BASE}/{symbol}/1m/{filename}"
    chk=read_url(url+".CHECKSUM",2048).decode("ascii").split()
    if not chk or not re.fullmatch(r"[0-9a-fA-F]{64}",chk[0]): raise ValueError("bad checksum")
    raw=read_url(url,MAX_BYTES)
    if hashlib.sha256(raw).hexdigest()!=chk[0].lower(): raise ValueError("checksum mismatch")
    y,m=map(int,month.split("-"))
    start=int(dt.datetime(y,m,1,tzinfo=dt.timezone.utc).timestamp()*1000)
    minutes=calendar.monthrange(y,m)[1]*1440
    rows=[]
    seen=set()
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        names=z.infolist()
        if len(names)!=1 or names[0].filename!=filename[:-4]+".csv" or names[0].file_size>100_000_000:
            raise ValueError("unexpected archive structure")
        with z.open(names[0]) as f:
            for line in csv.reader(io.TextIOWrapper(f,encoding="utf-8")):
                if line and line[0] in ("open_time","openTime"): continue
                if len(line)!=12: raise ValueError("invalid column count")
                t=int(line[0]); close=int(line[6])
                if t<start or t>=start+minutes*60000 or (t-start)%60000 or close!=t+59999 or t in seen:
                    raise ValueError("timestamp or duplicate")
                vals=[float(line[j]) for j in (1,2,3,4,7,10)]
                o,h,l,c,v,b=vals
                if not all(map(math.isfinite,vals)) or l<=0 or h<max(o,c) or l>min(o,c) or v<0 or b<0 or b>v+1e-7*max(1,v):
                    raise ValueError("invalid OHLC/volume")
                seen.add(t)
                rows.append([t,*vals])
    print(json.dumps({"symbol":symbol,"month":month,"rows":len(rows),"expected":minutes,"sha256":chk[0].lower()}),flush=True)
    return symbol,rows

def main():
    if len(sys.argv)!=2: raise SystemExit("usage: archive.py /tmp/meridian-bars.json")
    target=Path(sys.argv[1])
    result={s:[] for s in SYMBOLS}
    with ThreadPoolExecutor(max_workers=4) as pool:
        for symbol,rows in pool.map(load_one,[(s,m) for s in SYMBOLS for m in MONTHS]):
            result[symbol].extend(rows)
    tmp=target.with_suffix(".tmp")
    with tmp.open("w") as f: json.dump(result,f,separators=(",",":"),allow_nan=False)
    tmp.replace(target)

if __name__=="__main__": main()
