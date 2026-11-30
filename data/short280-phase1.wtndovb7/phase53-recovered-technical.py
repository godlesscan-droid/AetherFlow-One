import json,math,hashlib,runpy
from pathlib import Path
from collections import Counter,defaultdict
from functools import lru_cache

import numpy as np
import polars as pl
import six_portfolios as core

D=Path("data")
P=D/"short280-phase1.wtndovb7"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

def hurst_rs(x):

    scales=[]
    ratios=[]

    for n in (8,16,32):

        vals=[]

        for a in x[-(len(x)//n)*n:].reshape(-1,n):

            sd=float(np.std(a,ddof=1))

            if sd<=1e-12:
                continue

            y=np.cumsum(a-a.mean())
            rr=float(np.ptp(y))/sd

            if rr>0:
                vals.append(rr)

        if len(vals)<2:
            return None

        scales.append(n)
        ratios.append(float(np.mean(vals)))

    h=float(np.polyfit(
        np.log(scales),np.log(ratios),1
    )[0])

    return h if math.isfinite(h) else None


@lru_cache(maxsize=8)
def load5(symbol):

    p=D/"rinng_history/binance"/symbol/"5m.parquet"

    if not p.is_file():
        return None

    schema=pl.read_parquet_schema(p)

    cols=["open_time","close","volume"]

    cols += [
        k for k in (
            "taker_buy_volume","is_closed"
        ) if k in schema
    ]

    df=pl.read_parquet(p,columns=cols)

    if "is_closed" in cols:
        df=df.filter(pl.col("is_closed")==True)

    df=df.sort("open_time")

    t=np.array([
        core.ts(x) for x in df["open_time"]
    ],dtype=np.int64)

    if len(t)<15 or np.any(np.diff(t)<=0):
        return None

    c=np.array(df["close"],dtype=float)
    v=np.array(df["volume"],dtype=float)

    b=(
        np.array(df["taker_buy_volume"],dtype=float)
        if "taker_buy_volume" in cols else None
    )

    return t,c,v,b


def technical(symbol,cut):

    data=load5(symbol)

    if data is None:
        return {}

    t,c,v,b=data

    j=int(np.searchsorted(t,cut-300))

    if j>=len(t) or t[j]!=cut-300:
        return {}

    def ok(n):

        return (
            j>=n-1
            and t[j]-t[j-n+1]==(n-1)*300
            and np.all(
                np.diff(t[j-n+1:j+1])==300
            )
            and np.isfinite(c[j-n+1:j+1]).all()
            and np.min(c[j-n+1:j+1])>0
        )

    if not ok(13):
        return {}

    ret15=100*(c[j]/c[j-3]-1)

    f={}

    if ok(49):
        f["returns48"]=np.diff(
            np.log(c[j-48:j+1])
        )

    # Original SHORT Flow Absorption formula.

    if b is not None and ok(4):

        vv=v[j-2:j+1]
        bb=b[j-2:j+1]

        if (
            np.isfinite(vv).all()
            and np.isfinite(bb).all()
            and np.min(vv)>=0
            and np.min(bb)>=0
            and np.all(bb<=vv+1e-9)
            and vv.sum()>0
        ):

            flow=float(
                (2*bb-vv).sum()/vv.sum()
            )

            f["Flow Absorption"]=(
                max(0.,-flow)
                if -ret15<=0 else 0.
            )

    if ok(26):

        hist=c[j-25:j+1]
        rr=np.diff(np.log(hist))

        sd=np.std(rr[:-1],ddof=1)

        if sd>1e-12:

            jump=float(
                (rr[-1]-rr[:-1].mean())/sd
            )

            f["Volatility Jump"]=max(0.,jump)

        # Original lag-1 autocorrelation.

        if (
            np.std(rr[:-1])>1e-12
            and np.std(rr[1:])>1e-12
        ):

            f["Return Autocorrelation"]=float(
                np.corrcoef(
                    rr[:-1],rr[1:]
                )[0,1]
            )

        vv=v[j-14:j+1]

        if (
            np.isfinite(vv).all()
            and np.min(vv)>=0
            and vv[:-3].mean()>0
        ):

            f["Volume Exhaustion"]=float(
                vv[-3:].mean()/vv[:-3].mean()
            )

    if ok(97):

        h=hurst_rs(np.diff(
            np.log(c[j-96:j+1])
        ))

        if h is not None:
            f["Hurst Exponent"]=h

    return f


def lead_lag(a,b):

    if "returns48" not in a \
       or "returns48" not in b:
        return None

    cr=a["returns48"]
    bt=b["returns48"]

    pairs=[]

    for lag in (1,2,3):

        x=bt[:45-lag]
        y=cr[lag:45]

        if np.std(x)>1e-12 \
           and np.std(y)>1e-12:

            pairs.append((
                float(np.corrcoef(x,y)[0,1]),
                lag
            ))

    if not pairs:
        return None

    corr,lag=max(pairs)

    adverse=100*float(
        np.expm1(bt[-lag:].sum())
    )

    own=100*float(
        np.expm1(cr[-lag:].sum())
    )

    return (
        max(0.,adverse-own)
        if corr>=.30 and adverse>0
        else 0.
    )


G={}

with open(
    D/"first-reference-stage4.yw168puz"
    /"cohort-features.jsonl"
) as f:

    for line in f:

        x=json.loads(line)
        G[str(x["key"])]=x

price=json.load(open(
    P/"short200-phase35-stop27-research.json"
))["new_features"]

flow=json.load(open(
    P/"short200-phase15-flow-features.json"
))["features"]

keys=list(price)

assert len(keys)==328

names=(
    "Flow Absorption",
    "Return Autocorrelation",
    "Volatility Jump",
    "Volume Exhaustion",
    "Hurst Exponent",
    "BTC Lead-Lag"
)

counts=defaultdict(Counter)
issues=[]
fresh={}

print("=== PHASE53 RECOVERED TECHNICAL SOURCE ===")

for key in sorted(
    keys,key=lambda k:G[k]["symbol"]
):

    g=G[key]

    assert g["side"]=="short"

    cut=int(g["cut"])

    x=technical(g["symbol"],cut)
    btc=technical("BTC-USDT-PERP",cut)

    lead=lead_lag(x,btc)

    if lead is not None:
        x["BTC Lead-Lag"]=lead

    fresh[key]={}

    for name in names:

        old=g["f"].get(name)
        new=x.get(name)

        if new is not None:
            fresh[key]["TECH_"+name]=new

        if old is None and new is None:

            counts[name]["MISSING_MATCH"]+=1

        elif old is not None and new is not None \
             and math.isclose(
                 old,new,
                 rel_tol=1e-9,abs_tol=1e-10
             ):

            counts[name]["VALUE_MATCH"]+=1

        else:

            counts[name]["MISMATCH"]+=1

            issues.append({
                "key":key,
                "symbol":g["symbol"],
                "feature":name,
                "old":old,
                "new":new
            })

for name in names:

    print("TECH_PARITY",
          name,dict(counts[name]))

for item in issues[:20]:
    print("ISSUE",json.dumps(item))

print("\n=== STOP7 DECISION PARITY ===")

a=json.load(open(
    P/"short200-phase45-frozen-evaluator.json"
))

model=next(
    m for m in a["models"]
    if m["name"]=="STOP7_FULL"
)

reference=next(
    r for r in a["results"]
    if r["model"]=="STOP7_FULL"
)

evaluate=runpy.run_path(
    str(P/"phase45-frozen-evaluator.py")
)["evaluate"]

decision_counts=Counter()

for d in reference["decisions"]:

    key=d["key"]

    features={
        **price[key],
        **{
            "FLOW_"+k:v
            for k,v in flow[key].items()
        },
        **fresh[key]
    }

    r=evaluate(model["rule"],features)

    decision=(
        "REJECT" if r["matched"]
        else "PASS_FILTER"
    )

    if decision==d["decision"]:

        decision_counts["MATCH"]+=1

    else:

        decision_counts["MISMATCH"]+=1

        print("DECISION_ISSUE",json.dumps({
            "key":key,
            "symbol":d["symbol"],
            "expected":d["decision"],
            "actual":decision
        }))

critical=(
    "Flow Absorption",
    "Return Autocorrelation"
)

tech_match=all(
    counts[n]["VALUE_MATCH"]==328
    and not counts[n]["MISMATCH"]
    for n in critical
)

target=P/"short200-phase53-technical-parity.json"

target.write_text(json.dumps({
    "counts":{
        k:dict(v) for k,v in counts.items()
    },
    "issues":issues,
    "fresh_technical_features":fresh,
    "decision_counts":dict(decision_counts),
    "stop7_technical_parity":tech_match,
    "stop7_decision_parity":
        decision_counts["MATCH"]==328,
    "parquet_receipt_verified":False,
    "independent_holdout":False,
    "research_only":True,
    "live_release_approved":False
},indent=2))

print("\n=== FINAL ===")
print("TECHNICAL_SOURCE_RECOVERED",True)
print("STOP7_TECHNICAL_PARITY",tech_match)
print("STOP7_DECISIONS",dict(decision_counts))
print("PARQUET_RECEIPT_VERIFIED",False)
print("PROSPECTIVE_ADMISSION_VERIFIED",False)
print("REFERENCE_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE53_COMPLETE")
