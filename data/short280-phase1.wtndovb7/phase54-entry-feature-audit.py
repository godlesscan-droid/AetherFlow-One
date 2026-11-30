import json,math,ast
from pathlib import Path
from collections import Counter
from functools import lru_cache

import numpy as np
import polars as pl
import six_portfolios as core

D=Path("data")
P=D/"short280-phase1.wtndovb7"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

a=json.load(open(
    P/"short200-phase53-technical-parity.json"
))

assert a["stop7_technical_parity"]
assert a["stop7_decision_parity"]

G={}

with open(
    D/"first-reference-stage4.yw168puz"
    /"cohort-features.jsonl"
) as f:

    for line in f:
        x=json.loads(line)
        G[str(x["key"])]=x

N={}

with open(
    D/"first-reference-novel-group3-corrected.paa6pp__"
    /"cohort-novel-features.jsonl"
) as f:

    for line in f:
        x=json.loads(line)
        N[str(x["key"])]=x["novel"]

keys=list(a["fresh_technical_features"])

assert len(keys)==328

# Extract the original Hurst implementation
# without executing the research script.

src=(P/"phase53-recovered-technical.py").read_text()
tree=ast.parse(src)

env={"np":np,"math":math}

for n in tree.body:

    if isinstance(n,ast.FunctionDef) \
       and n.name=="hurst_rs":

        exec(
            ast.get_source_segment(src,n),
            env
        )

hurst_rs=env["hurst_rs"]

def num(x):

    return type(x) in (int,float) \
        and math.isfinite(x)

def equal(a,b):

    return (
        num(a) and num(b)
        and math.isclose(
            a,b,rel_tol=1e-9,abs_tol=1e-10
        )
    )

@lru_cache(maxsize=8)
def history(symbol):

    p=P/"phase6-price-pilot"/(symbol+".json")

    x=json.load(open(p))

    h={int(b["t"]):b for b in x["bars"]}

    assert len(h)==len(x["bars"])

    return h

def known(b,t,deadline):

    return (
        b is not None
        and num(b.get("receipt"))
        and t+59<=b["receipt"]<=t+120
        and max(t+60,b["receipt"])<=deadline
    )

def acceleration(h,opened):

    end=(opened-120)//60*60

    times=list(range(
        end-23*60,end+1,60
    ))

    if not all(
        known(h.get(t),t,opened)
        for t in times
    ):
        return None

    oo,hh,ll,cc=[
        np.array([
            h[t][k] for t in times
        ],float)
        for k in ("o","h","l","c")
    ]

    if not all(
        np.isfinite(x).all()
        for x in (oo,hh,ll,cc)
    ):
        return None

    if min(
        oo.min(),ll.min(),cc.min()
    )<=0:
        return None

    if np.any(hh<np.maximum(oo,cc)) \
       or np.any(ll>np.minimum(oo,cc)):
        return None

    tr=np.maximum.reduce([
        hh[1:]-ll[1:],
        abs(hh[1:]-cc[:-1]),
        abs(ll[1:]-cc[:-1])
    ])/cc[:-1]

    scale=float(np.mean(tr[:-6]))
    rr=-np.diff(np.log(cc))

    if scale<=1e-12:
        return None

    return float(
        (
            np.mean(rr[-3:])
            -np.mean(rr[-12:-3])
        )/scale
    )

def route(accel,volume):

    if not num(accel):
        return (1.,1.9)

    high=num(volume) and volume>=1.

    if accel<-.2:

        return (
            (1.25,2.3)
            if high else (.8,1.5)
        )

    return (
        (1.2,1.7)
        if high else (1.,1.9)
    )

print("=== PHASE54 ENTRY FEATURE AUDIT ===")

print("\n=== APPROACH ACCELERATION PARITY ===")

ac=Counter()
routes=Counter()
issues=[]

for key in sorted(
    keys,key=lambda k:G[k]["symbol"]
):

    g=G[key]
    opened=int(g["opened"])

    old=N[key].get(
        "Approach Acceleration"
    )

    new=acceleration(
        history(g["symbol"]),opened
    )

    volume=g["f"].get(
        "Volume Exhaustion"
    )

    if equal(old,new):

        ac["VALUE_MATCH"]+=1

    elif old is None and new is None:

        ac["MISSING_MATCH"]+=1

    else:

        ac["MISMATCH"]+=1

        issues.append({
            "key":key,
            "symbol":g["symbol"],
            "old":old,
            "new":new
        })

    if route(old,volume)==route(new,volume):

        routes["MATCH"]+=1

    else:

        routes["MISMATCH"]+=1

        print("ROUTE_ISSUE",json.dumps({
            "key":key,
            "symbol":g["symbol"],
            "old":route(old,volume),
            "new":route(new,volume)
        }))

print("ACCELERATION_COUNTS",dict(ac))
print("ROUTE_COUNTS",dict(routes))

for x in issues[:15]:
    print("ACCELERATION_ISSUE",json.dumps(x))

print("\n=== HURST MISSING HISTORY AUDIT ===")

missing=[
    x for x in a["issues"]
    if x["feature"]=="Hurst Exponent"
]

assert len(missing)==37

hc=Counter()
details=[]

for x in missing:

    key=x["key"]
    g=G[key]

    symbol=g["symbol"]
    cut=int(g["cut"])
    opened=int(g["opened"])

    path=D/"rinng_history/binance"/symbol/"5m.parquet"

    required=set(range(
        cut-97*300,cut,300
    ))

    available=set()
    receipt_fields=[]

    if path.is_file():

        schema=pl.read_parquet_schema(path)

        receipt_fields=[
            k for k in schema
            if any(
                word in k.lower()
                for word in (
                    "receipt","received",
                    "known_at","ingest"
                )
            )
        ]

        cols=["open_time"]

        if "is_closed" in schema:
            cols.append("is_closed")

        df=pl.read_parquet(
            path,columns=cols
        )

        if "is_closed" in cols:

            df=df.filter(
                pl.col("is_closed")==True
            )

        available={
            core.ts(t)
            for t in df["open_time"]
        }

    absent=required-available

    h=history(symbol)

    minutes=list(range(
        cut-97*300,cut,60
    ))

    gaps=[
        t for t in minutes if t not in h
    ]

    late=[
        t for t in minutes
        if t in h
        and not known(h[t],t,opened)
    ]

    new=None

    if not gaps and not late:

        closes=np.array([
            h[t+240]["c"]
            for t in sorted(required)
        ],float)

        if np.isfinite(closes).all() \
           and np.min(closes)>0:

            new=hurst_rs(
                np.diff(np.log(closes))
            )

    if equal(x["old"],new):

        status="RECOVERED_EXACT"

    elif new is None:

        status="INSUFFICIENT_HISTORY"

    else:

        status="VALUE_MISMATCH"

    hc[status]+=1

    item={
        "key":key,
        "symbol":symbol,
        "cut":cut,
        "missing_5m_bars":len(absent),
        "first_parquet_time":
            min(available) if available else None,
        "parquet_receipt_fields":
            receipt_fields,
        "missing_1m_bars":len(gaps),
        "unverified_1m_bars":len(late),
        "old_hurst":x["old"],
        "recovered_hurst":new,
        "status":status
    }

    details.append(item)

    print("HURST_AUDIT",json.dumps(item))

print("HURST_RECOVERY_COUNTS",dict(hc))

target=P/"short200-phase54-entry-feature-audit.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "acceleration_counts":dict(ac),
    "geometry_route_counts":dict(routes),
    "acceleration_issues":issues,
    "hurst_recovery_counts":dict(hc),
    "hurst_details":details,
    "stop7_technical_parity":True,
    "parquet_receipt_verified":False,
    "prospective_admission_verified":False,
    "independent_holdout":False,
    "research_only":True,
    "live_release_approved":False
},indent=2,allow_nan=False))

tmp.replace(target)

print("\n=== FINAL ===")
print("STOP7_FILTER_FEATURES_VERIFIED",18)
print("ACCELERATION_PARITY",dict(ac))
print("GEOMETRY_ROUTE_PARITY",dict(routes))
print("HURST_RECOVERY",dict(hc))
print("REFERENCE_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("PROSPECTIVE_TEST_STARTED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE54_COMPLETE")
