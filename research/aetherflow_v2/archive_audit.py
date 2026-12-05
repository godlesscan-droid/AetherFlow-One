"""Archive-only universe audit. No live API calls, orders or strategy signals."""
import argparse, csv, datetime as dt, hashlib, io, json, re, time, urllib.error, urllib.parse, xml.etree.ElementTree as ET, zipfile
from collections import Counter
from pathlib import Path
from data_probe import fetch, normalize, MINUTE, ARCHIVE

BUCKET="https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
PREFIX="data/futures/um/daily/klines/"
NS={"s":"http://s3.amazonaws.com/doc/2006-03-01/"}
DAYS=("2026-10-12","2026-11-01","2026-12-01")
# Explicit research exclusion list; update separately if catalog discovers other pegged assets.
STABLE={"USDC","FDUSD","USDE","DAI","TUSD","USDP","USD1","USDD","BUSD","PYUSD","EUR","EURI","FRAX","USDS","USDG","USDT","USDQ","USDX","USDJ","UST","USTC","USN","USDL","USDU","RLUSD","AUSD","EURC","XUSD","DOLA","SUSD","GUSD","CUSD","USDK","PAX","LUSD","USDB","USDA","USDD","USDH","USDM","USDR","USDO","USDF","USYC","USDTB","USDE","SUSDE","SUSDS","SDAI","SUSDC","USAT","USDT0"}
class AccessStop(Exception):pass

def bounded_fetch(url):
    for attempt in range(3):
        try:return fetch(url)
        except urllib.error.HTTPError as e:
            if e.code in (403,418,451):raise AccessStop(f"HTTP {e.code}; halted") from e
            if e.code==429:
                # Stop, rather than multiply retries across workers.
                raise AccessStop("HTTP 429; halted") from e
            if e.code<500 or attempt==2:raise
        except (urllib.error.URLError,TimeoutError):
            if attempt==2:raise
        time.sleep(2**attempt)

def inventory(path):
    token=None;seen=set();all_symbols=set()
    while True:
        params={"list-type":"2","prefix":PREFIX,"delimiter":"/"}
        if token:params["continuation-token"]=token
        root=ET.fromstring(bounded_fetch(BUCKET+"?"+urllib.parse.urlencode(params)))
        for node in root.findall("s:CommonPrefixes/s:Prefix",NS):
            all_symbols.add(node.text.removeprefix(PREFIX).rstrip("/"))
        if root.findtext("s:IsTruncated",namespaces=NS)!="true":break
        token=root.findtext("s:NextContinuationToken",namespaces=NS)
        if not token or token in seen:raise RuntimeError("inventory pagination")
        seen.add(token)
    shaped=sorted(s for s in all_symbols if re.fullmatch("[A-Z0-9]+USDT",s))
    excluded=[s for s in shaped if s[:-4] in STABLE]
    symbols=[s for s in shaped if s not in excluded]
    if not all_symbols or "BTCUSDT" not in symbols:raise RuntimeError("empty inventory")
    result={"archive_prefixes":len(all_symbols),"usdt_shaped":len(shaped),"stable_excluded":excluded,"symbols":symbols,"days":list(DAYS),"historical_listing_verified":False}
    Path(path).write_text(json.dumps(result,indent=2))
    print(json.dumps({k:v for k,v in result.items() if k!="symbols"}),flush=True)

def audit(symbol,day):
    item={"symbol":symbol,"day":day,"status":"UNKNOWN","minutes":0}
    url=f"{ARCHIVE}/{symbol}/1m/{symbol}-1m-{day}.zip"
    try:blob=bounded_fetch(url)
    except urllib.error.HTTPError as e:
        item.update(status="ABSENT_ARCHIVE" if e.code==404 else "ACCESS_ERROR",error=str(e));return item
    try:
        checksum=bounded_fetch(url+".CHECKSUM").decode().split()[0].lower()
        if hashlib.sha256(blob).hexdigest()!=checksum:raise ValueError("checksum mismatch")
        item["sha256"]=checksum
        with zipfile.ZipFile(io.BytesIO(blob)) as z:
            names=z.namelist()
            if len(names)!=1 or not names[0].endswith(".csv"):raise ValueError("archive layout")
            with z.open(names[0]) as f:raw=list(csv.reader(io.TextIOWrapper(f,encoding="utf-8-sig")))
        if raw and raw[0][0].lower() in ("open_time","open time","opentime"):raw=raw[1:]
        rows=[normalize(r) for r in raw]
        start=int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
        expected=set(range(start,start+1440*MINUTE,MINUTE));times=[r[0] for r in rows];actual=set(times)
        item.update(minutes=len(actual&expected),duplicate_rows=len(times)-len(actual),missing_minutes=len(expected-actual),out_of_day=len(actual-expected),positive_trade_minutes=sum(r[8]>0 for r in rows))
        if len(actual)!=len(times) or times!=sorted(times) or actual-expected:
            item["status"]="INVALID_GRID"
        elif not rows or actual!=expected:item["status"]="PARTIAL_DAY"
        elif not item["positive_trade_minutes"]:item["status"]="NO_POSITIVE_TRADES"
        else:item["status"]="VERIFIED_FULL_DAY"
    except AccessStop:raise
    except Exception as e:item.update(status="INVALID_OR_UNAVAILABLE",error=f"{type(e).__name__}: {e}"[:250])
    return item

def shard(infile,index,count,out):
    inv=json.loads(Path(infile).read_text())
    tasks=[(s,d) for s in inv["symbols"][index::count] for d in inv["days"]]
    rows=[];halt=None
    out=Path(out);out.mkdir(parents=True,exist_ok=True)
    for s,d in tasks:
        try:row=audit(s,d)
        except AccessStop as e:halt=str(e);break
        except Exception as e:row={"symbol":s,"day":d,"status":"ACCESS_ERROR","minutes":0,"error":str(e)[:250]}
        rows.append(row)
        if len(rows)%25==0:print(f"shard {index}: {len(rows)}/{len(tasks)}",flush=True)
        time.sleep(.10)
    (out/"rows.json").write_text(json.dumps(rows))
    meta={"shard":index,"expected":len(tasks),"actual":len(rows),"halt":halt,"inventory_sha256":hashlib.sha256(Path(infile).read_bytes()).hexdigest()}
    (out/"shard.json").write_text(json.dumps(meta));print(json.dumps(meta),flush=True)
    if halt or len(rows)!=len(tasks):raise SystemExit(1)

def summarize(infile,root,out,count):
    inv=json.loads(Path(infile).read_text());root=Path(root);out=Path(out);out.mkdir(parents=True,exist_ok=True)
    rows=[];metas=[]
    for p in root.rglob("rows.json"):rows.extend(json.loads(p.read_text()))
    for p in root.rglob("shard.json"):metas.append(json.loads(p.read_text()))
    expected={(s,d) for s in inv["symbols"] for d in inv["days"]}
    keys=[(r["symbol"],r["day"]) for r in rows]
    complete=set(keys)==expected and len(keys)==len(expected) and len(metas)==count and {m["shard"] for m in metas}==set(range(count)) and all(m["inventory_sha256"]==hashlib.sha256(Path(infile).read_bytes()).hexdigest() and m["expected"]==m["actual"] and not m["halt"] for m in metas)
    statuses=Counter(r["status"] for r in rows)
    by_day={d:dict(Counter(r["status"] for r in rows if r["day"]==d)) for d in inv["days"]}
    verified=statuses["VERIFIED_FULL_DAY"]
    report={"audit_complete":complete,"archive_prefixes":inv["archive_prefixes"],"eligible_shaped_prefixes":len(inv["symbols"]),"stable_excluded":inv["stable_excluded"],"expected_symbol_days":len(expected),"audited_symbol_days":len(rows),"statuses":dict(statuses),"by_day":by_day,"verified_full_day_minutes":verified*1440,"historical_listing_verified":False,"live_access_verified":False,"strategy_ready":False,"orders":0,"note":"Missing archive is not proof of historical nonlisting; full-day archive coverage is not full market coverage. REST/WS validation remains a separate gate."}
    (out/"summary.json").write_text(json.dumps(report,indent=2))
    with (out/"audit.csv").open("w",newline="") as f:
        cols=sorted({k for r in rows for k in r}|{"symbol","day","status"});w=csv.DictWriter(f,fieldnames=cols);w.writeheader();w.writerows(rows)
    print(json.dumps(report,indent=2),flush=True)
    if not complete:raise SystemExit(1)

if __name__=="__main__":
    p=argparse.ArgumentParser();sub=p.add_subparsers(dest="cmd",required=True)
    a=sub.add_parser("inventory");a.add_argument("--out",required=True)
    b=sub.add_parser("shard");b.add_argument("--inventory",required=True);b.add_argument("--index",type=int,required=True);b.add_argument("--count",type=int,default=8);b.add_argument("--out",required=True)
    c=sub.add_parser("summary");c.add_argument("--inventory",required=True);c.add_argument("--root",required=True);c.add_argument("--out",required=True);c.add_argument("--count",type=int,default=8)
    a=p.parse_args()
    if a.cmd=="inventory":inventory(a.out)
    elif a.cmd=="shard":shard(a.inventory,a.index,a.count,a.out)
    else:summarize(a.inventory,a.root,a.out,a.count)
