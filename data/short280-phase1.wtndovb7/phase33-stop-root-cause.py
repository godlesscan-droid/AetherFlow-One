import json,math,statistics
from pathlib import Path
from datetime import datetime,timezone

D=Path("data")
P=D/"short280-phase1.wtndovb7"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

print("=== STOP38 ROOT CAUSE RESEARCH ===")

source=P/"phase18-capital-audit.py"
src=source.read_text()

marker="\nresults=[]\n"
assert src.count(marker)==1

ctx={"__name__":"__main__"}

exec(compile(
    src.split(marker)[0],
    str(source),"exec"
),ctx)

ns=ctx["ns"]
positions=ctx["positions"]

keys=ns["keys"]
symbols=ns["symbols"]
geo=dict(ns["models"])["REFERENCE"]

execute=ns["execute"]
report=ns["report"]

base=execute(geo,set())
baseline=report(base)

assert baseline["TP"]==168
assert baseline["STOP"]==38
assert baseline["EARLY_PROFIT"]==35
assert baseline["EARLY_LOSS"]==4
assert math.isclose(
    baseline["NET"],516.97627832,
    abs_tol=1e-6
)

print("REFERENCE_VERIFIED",
      json.dumps(baseline))

def members(rows,status):

    return {
        i for i,x in rows.items()
        if x[0]==status
    }

tp=members(base,1)
sl=members(base,2)
ep=members(base,10)
el=members(base,11)

assert len(tp)==168
assert len(sl)==38

train_base=execute(geo,set(),True)
train_report=report(train_base)

train_tp=members(train_base,1)
train_sl=members(train_base,2)
train_ep=members(train_base,10)

print("TRAIN_TP",len(train_tp))
print("TRAIN_STOP",len(train_sl))

print("\n=== ALL 38 STOP TRADES ===")

stop_details=[]

for i in sorted(sl):

    j=geo[i]
    p=positions[i,j]

    status,pnl,et,ct=ns["rec"][i,j]

    assert status==2

    entry=p["entry"]
    stop=p["stop"]
    target=p["target"]
    risk=stop-entry

    assert risk>0

    h=ns["history"](symbols[i])

    times=list(range(et,ct,60))

    assert times
    assert all(t in h for t in times)

    before=times[:-1]

    mfe=max(
        [0.]+[
            (entry-h[t]["l"])/risk
            for t in before
        ]
    )

    mae=max(
        [0.]+[
            (h[t]["h"]-entry)/risk
            for t in before
        ]
    )

    item={
        "key":str(keys[i]),
        "symbol":symbols[i],
        "entry_utc":datetime.fromtimestamp(
            et,timezone.utc
        ).isoformat(),
        "exit_utc":datetime.fromtimestamp(
            ct,timezone.utc
        ).isoformat(),
        "duration_minutes":(ct-et)/60,
        "entry":entry,
        "stop":stop,
        "target":target,
        "stop_distance_pct":
            100*risk/entry,
        "prior_favorable_R":mfe,
        "prior_adverse_R":mae,
        "exit_bar_open":h[times[-1]]["o"],
        "exit_bar_high":h[times[-1]]["h"],
        "pnl":pnl,
        "train":bool(ns["train"][i])
    }

    stop_details.append(item)

    print("STOP_DETAIL",json.dumps(item))

# Load existing research features.
# Never use outcome, future price path,
# or realized PnL as entry features.

features={str(k):{} for k in keys}

def add(key,prefix,obj):

    dst=features.get(str(key))

    if dst is None:
        return

    if not isinstance(obj,dict):
        return

    for name,value in obj.items():

        if (
            isinstance(value,(int,float))
            and not isinstance(value,bool)
            and math.isfinite(value)
        ):

            dst[prefix+name]=float(value)

gpath=(
    D/"first-reference-stage4.yw168puz"
    /"cohort-features.jsonl"
)

npath=(
    D/"first-reference-novel-group3-corrected.paa6pp__"
    /"cohort-novel-features.jsonl"
)

for path,prefix,field in (
    (gpath,"TECH_","f"),
    (npath,"NOVEL_","novel")
):

    with path.open() as f:

        for line in f:

            x=json.loads(line)

            add(x["key"],prefix,x[field])

flow=json.load(open(
    P/"short200-phase15-flow-features.json"
))

for key,obj in flow["features"].items():

    add(key,"FLOW_",obj)

F=[
    features[str(k)]
    for k in keys
]

names=sorted({
    name
    for row in F
    for name in row
})

print("\n=== FEATURE COVERAGE ===")
print("COHORT",len(keys))
print("FEATURE_COUNT",len(names))

def values(group,name):

    return [
        F[i][name]
        for i in group
        if name in F[i]
    ]

comparison=[]

for name in names:

    a=values(tp,name)
    b=values(sl,name)

    if len(a)<30 or len(b)<8:
        continue

    # Descriptive comparison only.
    # Not proof of a causal relationship.

    denom=math.sqrt(
        (statistics.pvariance(a)
         +statistics.pvariance(b))/2
    )

    effect=(
        (statistics.mean(b)
         -statistics.mean(a))/denom
        if denom>1e-12 else 0.
    )

    comparison.append({
        "feature":name,
        "tp_coverage":len(a),
        "stop_coverage":len(b),
        "tp_median":statistics.median(a),
        "stop_median":statistics.median(b),
        "standardized_difference":effect
    })

comparison.sort(
    key=lambda x:abs(
        x["standardized_difference"]
    ),
    reverse=True
)

print("\n=== TP VS STOP DIFFERENCES ===")

for x in comparison[:40]:

    print("FEATURE_DIFF",json.dumps(x))

# Thresholds are generated from training data only.
# Missing observations pass, not automatic rejection.

protected_train=train_tp|train_ep
protected_full=tp|ep

candidates={}
tested=0

print("\n=== ENTRY FILTER RESEARCH ===")

for name in names:

    a=values(train_tp,name)
    b=values(train_sl,name)

    if len(a)<30 or len(b)<8:
        continue

    vals=sorted(a+b)

    thresholds={
        vals[round(
            (len(vals)-1)*q/100
        )]
        for q in range(5,100,5)
    }

    for threshold in thresholds:

        for op in ("LE","GE"):

            tested+=1

            rejected=frozenset(
                i for i,row in enumerate(F)
                if name in row
                and (
                    row[name]<=threshold
                    if op=="LE"
                    else row[name]>=threshold
                )
            )

            if rejected&protected_train:
                continue

            if not rejected&train_sl:
                continue

            if rejected in candidates:
                continue

            rows=execute(
                geo,set(rejected),True
            )

            if not train_tp<=members(rows,1):
                continue

            if not train_ep<=members(rows,10):
                continue

            r=report(rows)

            if r["STOP"]>=train_report["STOP"]:
                continue

            if r["NET"]<train_report["NET"]-1e-7:
                continue

            candidates[rejected]={
                "feature":name,
                "operator":op,
                "threshold":threshold,
                "train":r,
                "train_stop_reduction":
                    train_report["STOP"]-r["STOP"],
                "train_net_gain":
                    r["NET"]-train_report["NET"]
            }

ranked=sorted(
    candidates.items(),
    key=lambda x:(
        x[1]["train_stop_reduction"],
        x[1]["train_net_gain"]
    ),
    reverse=True
)

# Select the shortlist before inspecting full results.
shortlist=ranked[:50]

print("SINGLE_RULES_TESTED",tested)
print("TRAIN_VALID_MASKS",len(ranked))
print("TRAIN_SELECTED",len(shortlist))

results=[]

for rejected,rule in shortlist:

    rows=execute(geo,set(rejected))

    r=report(rows)

    new_tp=members(rows,1)
    new_sl=members(rows,2)
    new_ep=members(rows,10)
    new_el=members(rows,11)

    tp_lost=tp-new_tp
    ep_lost=ep-new_ep
    stops_removed=sl-new_sl
    stops_added=new_sl-sl

    filtered_stops=sl&rejected

    qualified=(
        not tp_lost
        and not ep_lost
        and len(new_el)<=4
        and r["STOP"]<=29
        and r["LOSING_TRADES"]<=33
        and r["NET"]>=baseline["NET"]-1e-7
        and r["PF"]>=baseline["PF"]-1e-7
    )

    item={
        **rule,
        "full":r,
        "tp_lost":len(tp_lost),
        "early_profit_lost":len(ep_lost),
        "original_stops_filtered":
            len(filtered_stops),
        "original_stops_removed":
            len(stops_removed),
        "new_stops":len(stops_added),
        "net_gain":
            r["NET"]-baseline["NET"],
        "qualified_research_target":qualified,
        "feature_time_integrity_verified":False
    }

    results.append(item)

    print("FILTER_RESULT",json.dumps(item))

target=P/"short200-phase33-stop-root-cause.json"

target.write_text(json.dumps({
    "baseline":baseline,
    "stop_details":stop_details,
    "feature_comparison":comparison,
    "filter_results":results,
    "research_only":True,
    "feature_time_integrity_verified":False,
    "independent_holdout":False
},indent=2))

print("\n=== FINAL ===")
print("REFERENCE_TP",168)
print("REFERENCE_STOP",38)
print("STOP_TRADES_ANALYZED",len(stop_details))
print("FEATURES_COMPARED",len(comparison))
print("SINGLE_RULES_TESTED",tested)
print("TRAIN_VALID_MASKS",len(ranked))

print("ZERO_ORIGINAL_TP_LOSS",sum(
    r["tp_lost"]==0 for r in results
))

print("ZERO_PROFITABLE_TRADE_LOSS",sum(
    r["tp_lost"]==0
    and r["early_profit_lost"]==0
    for r in results
))

print("TARGET_REACHED",sum(
    r["qualified_research_target"]
    for r in results
))

print("REFERENCE_MODIFIED",False)
print("EXIT_RULES_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE33_COMPLETE")
