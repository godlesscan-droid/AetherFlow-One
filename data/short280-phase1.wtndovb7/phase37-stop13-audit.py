import json,math,io,copy
from pathlib import Path
from contextlib import redirect_stdout

P=Path("data/short280-phase1.wtndovb7")

src=(P/"phase36-stop27-optimize.py").read_text()

marker='print("\\n=== CHECK 26 STOP THRESHOLDS ===")'

assert src.count(marker)==1

e={"__name__":"__main__"}

with redirect_stdout(io.StringIO()):
    exec(compile(
        src.split(marker)[0],
        "phase36","exec"
    ),e)

execute=e["execute"]
report=e["report"]
members=e["members"]
geo=e["geo"]
keys=e["keys"]
tp=e["tp"]
ep=e["ep"]
ns=e["ns"]

data=json.load(open(
    P/"short200-phase36-stop27-optimize.json"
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

assert len(groups)==6

labels="ABCDEF"

def run(rule):

    rejected=e["indices"](
        e["rule_mask"](rule)
    )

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
            members(rows,2)-e["e"]["sl"]
        )
    }

base_rows,base_rejected,base=run(
    best["rule"]
)

assert base["TP"]==168
assert base["STOP"]==13
assert base["EARLY_PROFIT"]==35
assert base["EARLY_LOSS"]==3
assert base["TP_LOST"]==0
assert base["EARLY_PROFIT_LOST"]==0

assert math.isclose(
    base["NET"],570.67131965,
    abs_tol=1e-6
)

print("=== SHORT168/13 VERIFIED ===")
print("BASELINE",json.dumps(base))

print("\n=== EXACT FILTER RULES ===")

for label,g in zip(labels,groups):
    print("FILTER",label,json.dumps(g))

print("\n=== ALL FILTER SUBSETS ===")

subsets=[]

for n in range(64):

    selected=[
        i for i in range(6)
        if n&(1<<i)
    ]

    rule=["OR",*[
        groups[i] for i in selected
    ]]

    rows,rejected,r=run(rule)

    item={
        "FILTERS":"".join(
            labels[i] for i in selected
        ) or "OFF",
        **r,
        "ORIGINAL_STOPS_REJECTED":len(
            e["e"]["sl"]&rejected
        )
    }

    subsets.append(item)

    print("SUBSET",json.dumps(item))

print("\n=== UNIQUE FILTER CONTRIBUTION ===")

for i,label in enumerate(labels):

    without=["OR",*[
        g for j,g in enumerate(groups)
        if i!=j
    ]]

    rows,rejected,r=run(without)

    print("REMOVE_FILTER",label,json.dumps({
        "STOP_WITHOUT":r["STOP"],
        "ADDITIONAL_STOP":
            r["STOP"]-base["STOP"],
        "NET_CONTRIBUTION":
            base["NET"]-r["NET"],
        "TP_LOST":r["TP_LOST"]
    }))

print("\n=== THRESHOLD SENSITIVITY ===")

stress=[]

# Alter one threshold at a time.
# Do not replace the saved champion.

for i,g in enumerate(groups):

    assert g[0]=="AND"

    for j in range(1,len(g)):

        for shift in (-.10,-.05,.05,.10):

            adjusted=copy.deepcopy(groups)

            adjusted[i][j][2]*=1+shift

            rows,rejected,r=run(
                ["OR",*adjusted]
            )

            item={
                "FILTER":labels[i],
                "CONDITION":j,
                "SHIFT":shift,
                **r
            }

            stress.append(item)

            print("SENSITIVITY",
                  json.dumps(item))

safe=[
    x for x in stress
    if x["TP_LOST"]==0
    and x["EARLY_PROFIT_LOST"]==0
    and x["NEW_STOPS"]==0
    and x["EARLY_LOSS"]<=4
    and x["STOP"]<=19
    and x["NET"]>=539.84753013-1e-7
]

print("\n=== REMAINING 13 STOP ===")

remaining=members(base_rows,2)

details={
    x["key"]:x
    for x in e["e"]["stop_details"]
}

remaining_details=[]

for i in sorted(remaining):

    key=str(keys[i])

    item={
        **details[key],
        "entry_features":e["F"][i]
    }

    remaining_details.append(item)

    # Compact terminal output.
    print("REMAINING_STOP",json.dumps({
        k:v for k,v in item.items()
        if k!="entry_features"
    }))

print("\n=== PERIOD COMPARISON ===")

for name,r in (
    ("ORIGINAL",["OR"]),
    ("STOP27",e["champion"]),
    ("STOP13",best["rule"])
):

    rows,rejected,full=run(r)

    train=report(
        execute(geo,rejected,True)
    )

    forward=report({
        i:x for i,x in rows.items()
        if not ns["train"][i]
    })

    print("PERIOD",json.dumps({
        "MODEL":name,
        "TRAIN":train,
        "FORWARD":forward
    }))

target=P/"short200-phase37-stop13-audit.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "champion":best,
    "subsets":subsets,
    "sensitivity":stress,
    "remaining_stops":remaining_details,
    "research_only":True,
    "feature_time_integrity_verified":False,
    "independent_holdout":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("REFERENCE_VERIFIED",True)
print("SUBSETS_TESTED",len(subsets))
print("SENSITIVITY_TESTED",len(stress))
print("SENSITIVITY_PASSED",len(safe))

print("MAX_TP_LOSS",max(
    r["TP_LOST"] for r in stress
))

print("STOP_RANGE",min(
    r["STOP"] for r in stress
),max(
    r["STOP"] for r in stress
))

print("REMAINING_STOP",len(remaining))
print("REFERENCE_MODIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE37_COMPLETE")
