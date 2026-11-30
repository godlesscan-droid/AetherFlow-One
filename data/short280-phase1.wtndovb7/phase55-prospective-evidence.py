import json,math,hashlib,time,ast
import gzip,os,re,fcntl
from pathlib import Path
from datetime import datetime,timezone
from collections import Counter

import numpy as np
import polars as pl

D=Path("data")
P=D/"short280-phase1.wtndovb7"
Q=P/"prospective-evidence"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

Q.mkdir(exist_ok=True)

lock=open(Q/"capture.lock","a")

fcntl.flock(
    lock,fcntl.LOCK_EX|fcntl.LOCK_NB
)

def epoch(x):

    if isinstance(x,(int,float)):
        return x/1000 if x>1e12 else x

    if isinstance(x,datetime):
        dt=x
    else:
        dt=datetime.fromisoformat(
            str(x).replace("Z","+00:00")
        )

    if dt.tzinfo is None:
        dt=dt.replace(tzinfo=timezone.utc)

    return dt.timestamp()

def save(path,obj):

    tmp=path.with_suffix(".tmp")

    tmp.write_text(json.dumps(
        obj,indent=2,allow_nan=False
    ))

    tmp.replace(path)

def number(x):

    try:
        v=float(x)

        return v if math.isfinite(v) else None

    except (ValueError,TypeError):
        return None

def status(name,**fields):

    x={
        "status":name,
        "observed":time.time(),
        "research_only":True,
        "actual_fill":False,
        "real_orders":False,
        **fields
    }

    save(Q/"latest-status.json",x)

    print(json.dumps(x),flush=True)

start=json.load(open(
    Q/"start.json"
))["start"]

# Protect the verified model and engine.

frozen=json.load(open(
    P/"short200-phase45-frozen-evaluator.json"
))

assert len(frozen["models"])==4

for model in frozen["models"]:

    sha=hashlib.sha256(
        json.dumps(
            model["rule"],
            sort_keys=True,
            separators=(",",":")
        ).encode()
    ).hexdigest()

    assert sha==model["rule_sha256"]

verified=json.load(open(
    P/"short200-phase47-feature-parity.json"
))

assert hashlib.sha256(
    (P/"frozen_feature_engine.py").read_bytes()
).hexdigest()==verified["engine_sha256"]

tech=json.load(open(
    P/"short200-phase53-technical-parity.json"
))

assert tech["stop7_technical_parity"]
assert tech["stop7_decision_parity"]

usage=sum(
    p.stat().st_size
    for p in Q.glob("scan-*.json.gz")
)

if usage>=512*1024*1024:

    status("STORAGE_LIMIT_REACHED")
    raise SystemExit(0)

path=D/"rinng-scan.json"

before=path.stat()

raw=path.read_bytes()

after=path.stat()
observed=time.time()

if (
    before.st_mtime_ns!=after.st_mtime_ns
    or before.st_size!=after.st_size
):

    status("SCAN_CHANGED_DURING_READ")
    raise SystemExit(0)

if len(raw)>32*1024*1024:

    status("SCAN_TOO_LARGE")
    raise SystemExit(0)

r=json.loads(raw)

cut=int(epoch(r["cutoff"]))
published=epoch(r["completed_at"])

if published<=start:

    status("WAIT_NEW_SCAN",cut=cut)
    raise SystemExit(0)

if not cut<=published<=observed:

    status("SCAN_TIME_INVALID")
    raise SystemExit(0)

if observed-published>=1200 \
   or observed-cut>1800:

    status("SCAN_STALE",cut=cut)
    raise SystemExit(0)

if r.get("catalogs_verified") is not True:

    status("CATALOG_NOT_VERIFIED")
    raise SystemExit(0)

target=Q/f"scan-{cut}.json.gz"

if target.exists():
    raise SystemExit(0)

binance=r["venues"]["binance"]["analyzed"]

okx=r["venues"].get(
    "okx",{}
).get("analyzed",{})

plans={}

for a in r.get("direction_agreement",[]):

    sym=a.get("symbol")

    if a.get("lean")!="short":
        continue

    if not isinstance(sym,str) \
       or not re.fullmatch(
           r"[A-Za-z0-9_-]+",sym
       ):

        continue

    candidates=[
        p for p in binance.get(
            sym,{}
        ).get("scenarios",[])
        if p.get("side")=="short"
        and p.get("aligned")
    ]

    if not candidates:
        continue

    plans[sym]=candidates[0]

symbols=sorted(
    set(plans)|{"BTC-USDT-PERP"}
)

if len(symbols)>400:

    status("CANDIDATE_LIMIT_EXCEEDED",
           symbols=len(symbols))

    raise SystemExit(0)

# Recover the exact original formulas.
# No historical research runner is executed.

source=(
    P/"phase53-recovered-technical.py"
).read_text()

tree=ast.parse(source)

env={"np":np,"math":math}

for n in tree.body:

    if isinstance(n,ast.FunctionDef) \
       and n.name in (
           "hurst_rs","technical","lead_lag"
       ):

        exec(
            ast.get_source_segment(source,n),
            env
        )

bars={}
arrays={}
counts=Counter()
errors={}

for symbol in symbols:

    p=D/"rinng_history/binance" \
        /symbol/"5m.parquet"

    try:

        st=p.stat()

        schema=pl.read_parquet_schema(p)

        cols=[
            "open_time","high","low",
            "close","volume"
        ]

        cols += [
            k for k in (
                "open","taker_buy_volume",
                "is_closed"
            ) if k in schema
        ]

        df=pl.read_parquet(
            p,columns=cols
        )

        if "is_closed" in cols:

            df=df.filter(
                pl.col("is_closed")==True
            )

        rows=[]

        for b in df.to_dicts():

            t=int(epoch(b["open_time"]))

            if not cut-303*300<=t<cut:
                continue

            row={"t":t}

            for k,v in b.items():

                if k in (
                    "open_time","is_closed"
                ):
                    continue

                row[k]=number(v)

            rows.append(row)

        rows.sort(key=lambda b:b["t"])

        times=[b["t"] for b in rows]

        if len(times)!=len(set(times)):
            raise ValueError("DUPLICATE_CANDLE")

        end=p.stat()

        if st.st_mtime_ns!=end.st_mtime_ns \
           or st.st_size!=end.st_size:

            raise ValueError(
                "PARQUET_CHANGED_DURING_READ"
            )

        captured=time.time()

        bars[symbol]={
            "observed":captured,
            "source_mtime_ns":end.st_mtime_ns,
            "receipt_verified":False,
            "closed_flag_available":
                "is_closed" in cols,
            "rows":rows
        }

        arrays[symbol]=(
            np.array(times,dtype=np.int64),
            np.array([
                b["close"] for b in rows
            ],dtype=float),
            np.array([
                b["volume"] for b in rows
            ],dtype=float),
            np.array([
                b["taker_buy_volume"]
                for b in rows
            ],dtype=float)
            if "taker_buy_volume" in cols
            else None
        )

        counts["CAPTURED"]+=1

    except (
        OSError,ValueError,KeyError,
        TypeError,pl.exceptions.PolarsError
    ) as exc:

        errors[symbol]=type(exc).__name__
        counts["SOURCE_ERROR"]+=1

env["load5"]=lambda sym:arrays.get(sym)

technical=env["technical"]
lead_lag=env["lead_lag"]

btc=technical("BTC-USDT-PERP",cut)

features={}

for sym in plans:

    x=technical(sym,cut)

    lead=lead_lag(x,btc)

    if lead is not None:
        x["BTC Lead-Lag"]=lead

    x.pop("returns48",None)

    votes=[
        number(v.get("score"))
        for v in (
            okx.get(sym,{}).get("agents") or []
        )
        if v.get("id")=="momentum"
    ]

    if len(votes)==1 \
       and votes[0] is not None:

        x["OKX Agent Momentum"]=-votes[0]

    features[sym]=x

    for name in (
        "Flow Absorption",
        "Return Autocorrelation",
        "Volatility Jump",
        "Volume Exhaustion",
        "Hurst Exponent",
        "BTC Lead-Lag",
        "OKX Agent Momentum"
    ):

        if name in x:
            counts[name+"_AVAILABLE"]+=1
        else:
            counts[name+"_MISSING"]+=1

record={
    "version":"stop7-prospective-evidence-v1",
    "cut":cut,
    "published":published,
    "scan_observed":observed,
    "capture_completed":time.time(),
    "scan_sha256":
        hashlib.sha256(raw).hexdigest(),
    "scan_source":raw.decode("utf-8"),
    "plans":plans,
    "bars5m":bars,
    "technical_features":features,
    "errors":errors,
    "counts":dict(counts),
    "model_hashes":{
        m["name"]:m["rule_sha256"]
        for m in frozen["models"]
    },
    "parquet_historical_receipt_verified":False,
    "spot_basis_connected":False,
    "flow_live_connected":False,
    "entry_execution_connected":False,
    "prospective_trade_test_started":False,
    "research_only":True,
    "real_orders":False
}

payload=gzip.compress(
    json.dumps(
        record,
        allow_nan=False,
        separators=(",",":")
    ).encode(),
    compresslevel=3
)

if usage+len(payload)>512*1024*1024:

    status("STORAGE_LIMIT_REACHED")
    raise SystemExit(0)

tmp=target.with_suffix(".tmp")

tmp.write_bytes(payload)
tmp.replace(target)

status(
    "NEW_SCAN_EVIDENCE_SAVED",
    cut=cut,
    short_candidates=len(plans),
    counts=dict(counts),
    file=str(target),
    bytes=len(payload)
)
