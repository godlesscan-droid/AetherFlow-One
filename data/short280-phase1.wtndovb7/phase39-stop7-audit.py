import json,math,io,copy,hashlib
from pathlib import Path
from contextlib import redirect_stdout
from datetime import datetime,timezone

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

src=(P/"phase38-stop13-optimize.py").read_text()

marker='print("=== SHORT168/13 RESEARCH ===")'

assert src.count(marker)==1

e={"__name__":"__main__"}

with redirect_stdout(io.StringIO()):
    exec(compile(
        src.split(marker)[0],
        "phase38","exec"
    ),e)

F=e["F"]
ns=e["ns"]
geo=e["geo"]
keys=e["keys"]
execute=e["execute"]
report=e["report"]
members=e["members"]
indices=e["indices"]
rule_mask=e["rule_mask"]

tp=e["tp"]
ep=e["ep"]

original=execute(geo,set())
original_stops=members(original,2)

assert len(tp)==168
assert len(ep)==35
assert len(original_stops)==38

data=json.load(open(
    P/"short200-phase38-stop13-optimize.json"
))

best=data["safe_results"][0]

def flatten(r):

    if r[0]=="OR":
        return [
            x for child in r[1:]
            for x in flatten(child)
        ]

    return [r]

groups=flatten(best["rule"])

assert len(groups)==9

labels="ABCDEFGHI"

def run(rule):

    rejected=indices(rule_mask(rule))
    rows=execute(geo,rejected)

    r=report(rows)

    return rows,rejected,{
        **r,
        "TP_LOST":len(
            tp-members(rows,1)
        ),
        "EARLY_PROFIT_LOST":len(
            ep-members(rows,10)
        ),
        "NEW_STOPS":len(
            members(rows,2)-original_stops
        )
    }

rows,rejected,base=run(best["rule"])

for k,v in best["full"].items():
    assert base[k]==v,(k,base[k],v)

assert base["TP"]==168
assert base["STOP"]==7
assert base["EARLY_PROFIT"]==35
assert base["EARLY_LOSS"]==3
assert base["TP_LOST"]==0
assert base["EARLY_PROFIT_LOST"]==0

print("=== SHORT168/7 VERIFIED ===")
print("REFERENCE",json.dumps(base))

remaining=members(rows,2)

print("\n=== NINE FILTERS ===")

for label,g in zip(labels,groups):

    x,reject,r=run(g)

    print("FILTER",label,json.dumps({
        "rule":g,
        "standalone_STOP":r["STOP"],
        "standalone_NET":r["NET"],
        "TP_LOST":r["TP_LOST"],
        "STOP_REJECTED":len(
            original_stops&reject
        ),
        "FEATURE_COVERAGE":sum(
            all(a[0] in row for a in g[1:])
            for row in F
        )
    }))

print("\n=== FILTER SUBSETS ===")

subsets=[]

for n in range(512):

    selected=[
        i for i in range(9)
        if n&(1<<i)
    ]

    rule=["OR",*[
        groups[i] for i in selected
    ]]

    x,reject,r=run(rule)

    item={
        "FILTERS":"".join(
            labels[i] for i in selected
        ) or "OFF",
        "FILTER_COUNT":len(selected),
        **r
    }

    subsets.append(item)

safe=[
    r for r in subsets
    if r["TP_LOST"]==0
    and r["EARLY_PROFIT_LOST"]==0
    and r["NEW_STOPS"]==0
    and r["EARLY_LOSS"]<=4
]

for count in range(10):

    candidates=[
        r for r in safe
        if r["FILTER_COUNT"]==count
    ]

    if candidates:

        winner=min(
            candidates,
            key=lambda r:(
                r["STOP"],
                r["LOSING_TRADES"],
                -r["NET"]
            )
        )

        print("BEST_SUBSET",json.dumps(winner))

print("\n=== UNIQUE CONTRIBUTIONS ===")

for i,label in enumerate(labels):

    rule=["OR",*[
        g for j,g in enumerate(groups)
        if i!=j
    ]]

    x,reject,r=run(rule)

    print("WITHOUT_FILTER",label,json.dumps({
        "STOP":r["STOP"],
        "STOP_INCREASE":r["STOP"]-7,
        "NET_CONTRIBUTION":
            base["NET"]-r["NET"],
        "TP_LOST":r["TP_LOST"]
    }))

print("\n=== THRESHOLD SENSITIVITY ===")

stress=[]

for i,g in enumerate(groups):

    assert g[0]=="AND"
    assert len(g)==3

    for j in (1,2):

        for shift in (-.10,-.05,.05,.10):

            adjusted=copy.deepcopy(groups)
            adjusted[i][j][2]*=1+shift

            x,reject,r=run(
                ["OR",*adjusted]
            )

            stress.append({
                "FILTER":labels[i],
                "CONDITION":j,
                "SHIFT":shift,
                **r
            })

stable=[
    r for r in stress
    if r["TP_LOST"]==0
    and r["EARLY_PROFIT_LOST"]==0
    and r["NEW_STOPS"]==0
    and r["EARLY_LOSS"]<=3
    and r["STOP"]<=9
    and r["NET"]>=570.67131965-1e-7
]

print("SENSITIVITY_TESTED",len(stress))
print("SENSITIVITY_PASSED",len(stable))
print("STOP_RANGE",
      min(r["STOP"] for r in stress),
      max(r["STOP"] for r in stress))

print("MAX_TP_LOSS",max(
    r["TP_LOST"] for r in stress
))

print("\n=== REMAINING SEVEN STOP ===")

details=[]

for i in sorted(remaining):

    item={
        "key":str(keys[i]),
        "symbol":ns["symbols"][i],
        "pnl":rows[i][1],
        "entry_features":F[i]
    }

    details.append(item)

    print("REMAINING",item["symbol"],
          item["key"],item["pnl"])

print("\n=== PERIOD RESULTS ===")

for name,rule in (
    ("ORIGINAL",["OR"]),
    ("STOP13",e["champion"]),
    ("STOP7",best["rule"])
):

    x,reject,r=run(rule)

    train=report(
        execute(geo,reject,True)
    )

    forward=report({
        i:v for i,v in x.items()
        if not ns["train"][i]
    })

    print("PERIOD",json.dumps({
        "model":name,
        "train":train,
        "forward":forward
    }))

print("\n=== FEATURE SOURCE METADATA ===")

flow=json.load(open(
    P/"short200-phase15-flow-features.json"
))

print("FLOW_METADATA_KEYS",
      sorted(flow))

for k,v in flow.items():

    if isinstance(v,(str,int,float,bool)) \
       or v is None:

        print("FLOW_METADATA",k,v)

required=sorted({
    a[0]
    for g in groups
    for a in g[1:]
})

snapshot={
    "model":"SHORT168_7_EXPLORATORY",
    "recorded_utc":datetime.now(
        timezone.utc
    ).isoformat(),
    "rule":best["rule"],
    "full":base,
    "required_features":required,
    "missing_feature_policy":
        "MISSING_CONDITION_FALSE",
    "research_only":True,
    "feature_time_integrity_verified":False,
    "independent_holdout":False,
    "live_release_approved":False
}

encoded=json.dumps(
    snapshot["rule"],
    sort_keys=True,
    separators=(",",":")
).encode()

snapshot["rule_sha256"]=(
    hashlib.sha256(encoded).hexdigest()
)

target=P/"short200-phase39-stop7-audit.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "snapshot":snapshot,
    "subsets":subsets,
    "sensitivity":stress,
    "remaining_stops":details
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("REFERENCE_VERIFIED",True)
print("SUBSETS_TESTED",len(subsets))
print("REMAINING_STOP",len(remaining))
print("RULE_SHA256",snapshot["rule_sha256"])
print("FEATURE_TIME_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE39_COMPLETE")
