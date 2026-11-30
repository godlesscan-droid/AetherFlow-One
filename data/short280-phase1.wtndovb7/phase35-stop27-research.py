import json,math,statistics,io
from pathlib import Path
from contextlib import redirect_stdout
from datetime import datetime
from collections import Counter
from itertools import product

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

source=P/"phase33-stop-root-cause.py"

marker="# Thresholds are generated from training data only."

src=source.read_text()

assert src.count(marker)==1

e={"__name__":"__main__"}

with redirect_stdout(io.StringIO()):

    exec(compile(
        src.split(marker)[0],
        str(source),"exec"
    ),e)

ns=e["ns"]
F=e["F"]
geo=e["geo"]
keys=e["keys"]
execute=e["execute"]
report=e["report"]
members=e["members"]

tp=e["tp"]
sl=e["sl"]
ep=e["ep"]

assert len(tp)==168
assert len(sl)==38

data=json.load(open(
    P/"short200-phase34-stop-combinations.json"
))

champion=data["safe_results"][0]
rule=champion["rule"]

def matches(row,r):

    if r[0]=="AND":
        return all(
            matches(row,x) for x in r[1:]
        )

    if r[0]=="OR":
        return any(
            matches(row,x) for x in r[1:]
        )

    name,op,value=r

    if name not in row:
        return False

    if op=="LE":
        return row[name]<=value

    assert op=="GE"

    return row[name]>=value

def rejected(r):

    return {
        i for i,row in enumerate(F)
        if matches(row,r)
    }

reject=rejected(rule)

rows=execute(geo,reject)
base=report(rows)

assert base["TP"]==168
assert base["STOP"]==27
assert base["EARLY_PROFIT"]==35
assert base["EARLY_LOSS"]==4

assert tp<=members(rows,1)
assert ep<=members(rows,10)

assert math.isclose(
    base["NET"],539.84753013,
    abs_tol=1e-6
)

print("=== SHORT168/27 VERIFIED ===")

print("REFERENCE",json.dumps(base))
print("CHAMPION_RULE",json.dumps(rule))

remaining=members(rows,2)

assert len(remaining)==27

print("\n=== FILTER CONTRIBUTION ===")

for label,r in (
    ("FILTER_A",rule[1]),
    ("FILTER_B",rule[2]),
    ("A_OR_B",rule)
):

    rr=rejected(r)
    x=execute(geo,rr)

    train=execute(geo,rr,True)

    forward={
        i:v for i,v in x.items()
        if not ns["train"][i]
    }

    print("CONTRIBUTION",json.dumps({
        "filter":label,
        "full":report(x),
        "train":report(train),
        "forward":report(forward),
        "original_tp_lost":
            len(tp-members(x,1)),
        "original_stop_rejected":
            len(sl&rr)
    }))

print("\n=== THRESHOLD STABILITY ===")

assert rule[0]=="OR"
assert len(rule)==3
assert all(
    x[0]=="AND" and len(x)==3
    for x in rule[1:]
)

atoms=[
    rule[1][1],rule[1][2],
    rule[2][1],rule[2][2]
]

stability=[]

for shifts in product(
    (-.1,0.,.1),repeat=4
):

    adjusted=[
        [a[0],a[1],a[2]*(1+s)]
        for a,s in zip(atoms,shifts)
    ]

    r=[
        "OR",
        ["AND",*adjusted[:2]],
        ["AND",*adjusted[2:]]
    ]

    x=execute(geo,rejected(r))
    full=report(x)

    stability.append({
        "shifts":shifts,
        "TP":full["TP"],
        "STOP":full["STOP"],
        "NET":full["NET"],
        "TP_LOST":len(tp-members(x,1)),
        "EARLY_PROFIT_LOST":
            len(ep-members(x,10)),
        "EARLY_LOSS":full["EARLY_LOSS"]
    })

stable=[
    x for x in stability
    if x["TP_LOST"]==0
    and x["EARLY_PROFIT_LOST"]==0
    and x["STOP"]<=29
    and x["EARLY_LOSS"]<=4
    and x["NET"]>=516.97627832-1e-7
]

print("STABILITY_SCENARIOS",len(stability))
print("STABILITY_TARGET_PASSED",len(stable))

print("STABILITY_STOP_RANGE",min(
    x["STOP"] for x in stability
),max(
    x["STOP"] for x in stability
))

print("STABILITY_MAX_TP_LOSS",max(
    x["TP_LOST"] for x in stability
))

print("\n=== NEW PRE_ENTRY PRICE FEATURES ===")

def epoch(x):

    if isinstance(x,(int,float)):
        return float(x)/1000 if x>1e12 \
            else float(x)

    try:
        return epoch(float(x))

    except (TypeError,ValueError):

        dt=datetime.fromisoformat(
            x.replace("Z","+00:00")
        )

        assert dt.tzinfo is not None
        return dt.timestamp()

gpath=(
    Path("data")
    /"first-reference-stage4.yw168puz"
    /"cohort-features.jsonl"
)

G={}

with gpath.open() as f:

    for line in f:

        x=json.loads(line)
        G[str(x["key"])]=x

def known_bars(symbol,cut):

    h=ns["history"](symbol)

    end=(int(cut)//60-1)*60

    for delay in range(4):

        t=end-delay*60
        b=h.get(t)

        if b is not None and max(
            t+60,epoch(b["receipt"])
        )<=cut:

            end=t
            break

    else:
        return []

    out=[]

    for t in range(end,end-121*60,-60):

        b=h.get(t)

        if b is None:
            break

        known=max(
            t+60,epoch(b["receipt"])
        )

        if known>cut:
            break

        out.append(b)

    return list(reversed(out))

def metrics(bars):

    out={}

    for w in (5,15,30,60):

        if len(bars)<w+1:
            continue

        a=bars[-w:]
        previous=bars[-w-1]

        c=[float(b["c"]) for b in a]
        o=[float(b["o"]) for b in a]
        h=[float(b["h"]) for b in a]
        l=[float(b["l"]) for b in a]
        v=[float(b["v"]) for b in a]

        start=float(previous["c"])

        ret=c[-1]/start-1

        tr=[]

        for i in range(w):

            pc=start if i==0 else c[i-1]

            tr.append(max(
                h[i]-l[i],
                abs(h[i]-pc),
                abs(l[i]-pc)
            ))

        atr=statistics.mean(tr)

        path=sum(
            abs(y-x)
            for x,y in zip(
                [start]+c[:-1],c
            )
        )

        prefix="PRICE_"+str(w)+"_"

        out[prefix+"RETURN"]=ret

        out[prefix+"ATR_PCT"]=atr/c[-1]

        out[prefix+"EFFICIENCY"]=(
            (c[-1]-start)/path
            if path>0 else 0.
        )

        out[prefix+"CLOSE_LOCATION"]=(
            (c[-1]-min(l))/(max(h)-min(l))
            if max(h)>min(l) else .5
        )

        total_range=sum(
            y-x for x,y in zip(l,h)
        )

        if total_range>0:

            out[prefix+"UPPER_WICK"]=sum(
                hi-max(op,cl)
                for hi,op,cl in zip(h,o,c)
            )/total_range

            out[prefix+"LOWER_WICK"]=sum(
                min(op,cl)-lo
                for lo,op,cl in zip(l,o,c)
            )/total_range

            out[prefix+"BODY_PRESSURE"]=sum(
                cl-op for cl,op in zip(c,o)
            )/total_range

        if atr>0:

            out[prefix+"DISTANCE_LOW_ATR"]=(
                c[-1]-min(l)
            )/atr

            out[prefix+"DISTANCE_HIGH_ATR"]=(
                max(h)-c[-1]
            )/atr

        if len(bars)>=2*w:

            old=bars[-2*w:-w]

            old_volume=sum(
                float(b["v"]) for b in old
            )

            if old_volume>0:

                out[prefix+"VOLUME_RATIO"]=(
                    sum(v)/old_volume
                )

            old_range=sum(
                float(b["h"])-float(b["l"])
                for b in old
            )

            if old_range>0:

                out[prefix+"RANGE_EXPANSION"]=(
                    total_range/old_range
                )

            old_return=(
                float(old[-1]["c"])
                /float(old[0]["o"])-1
            )

            out[prefix+"RETURN_CHANGE"]=(
                ret-old_return
            )

    return out

new=[]
coverage=Counter()

for i,key in enumerate(keys):

    row=G.get(str(key))

    x={}

    if row is None:

        coverage["MISSING_COHORT"]+=1
        new.append(x)
        continue

    cut=epoch(row["cut"])
    opened=epoch(row["opened"])

    if cut>opened:

        coverage["INVALID_CUT"]+=1
        new.append(x)
        continue

    bars=known_bars(
        ns["symbols"][i],cut
    )

    btc=known_bars(
        "BTC-USDT-PERP",cut
    )

    x=metrics(bars)
    b=metrics(btc)

    for w in (5,15,30,60):

        k="PRICE_"+str(w)+"_RETURN"

        if k in x and k in b:

            x["REL_BTC_"+str(w)]=(
                x[k]-b[k]
            )

            x["BTC_RETURN_"+str(w)]=b[k]

    if x:
        coverage["AVAILABLE"]+=1
    else:
        coverage["NO_TIMELY_HISTORY"]+=1

    new.append(x)

names=sorted({
    k for row in new for k in row
})

print("NEW_FEATURES",len(names))
print("COVERAGE",dict(coverage))

print("\n=== REMAINING STOP27 ===")

for i in sorted(remaining):

    print("REMAINING_STOP",json.dumps({
        "key":str(keys[i]),
        "symbol":ns["symbols"][i],
        "features":new[i],
        "flow_features":F[i]
    }))

print("\n=== NEW FEATURE DIFFERENCES ===")

diffs=[]

for name in names:

    a=[
        new[i][name] for i in tp
        if name in new[i]
    ]

    b=[
        new[i][name] for i in remaining
        if name in new[i]
    ]

    if len(a)<30 or len(b)<8:
        continue

    sd=math.sqrt(
        (statistics.pvariance(a)
         +statistics.pvariance(b))/2
    )

    diffs.append({
        "feature":name,
        "tp_coverage":len(a),
        "stop_coverage":len(b),
        "tp_median":statistics.median(a),
        "stop_median":statistics.median(b),
        "effect":(
            (statistics.mean(b)
             -statistics.mean(a))/sd
            if sd>1e-12 else 0.
        )
    })

diffs.sort(
    key=lambda x:abs(x["effect"]),
    reverse=True
)

for x in diffs[:25]:

    print("NEW_FEATURE_DIFF",json.dumps(x))

target=P/"short200-phase35-stop27-research.json"

target.write_text(json.dumps({
    "champion":champion,
    "verified_baseline":base,
    "stability":stability,
    "remaining_stop_keys":[
        str(keys[i]) for i in sorted(remaining)
    ],
    "new_features":{
        str(k):v for k,v in zip(keys,new)
    },
    "new_feature_differences":diffs,
    "coverage":dict(coverage),
    "research_only":True,
    "independent_holdout":False
},indent=2))

print("\n=== FINAL ===")
print("REFERENCE_VERIFIED",True)
print("TP",168)
print("STOP",27)
print("REMAINING_STOP_ANALYZED",27)
print("NEW_FEATURES",len(names))
print("STABILITY_PASSED",len(stable),"/",81)
print("INDEPENDENT_HOLDOUT",False)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE35_COMPLETE")
