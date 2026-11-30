import json,math
from pathlib import Path
from collections import Counter
from itertools import combinations

P=Path("data/short280-phase1.wtndovb7")

source=P/"phase33-stop-root-cause.py"
src=source.read_text()

marker="# Thresholds are generated from training data only."

assert src.count(marker)==1

e={"__name__":"__main__"}

exec(compile(
    src.split(marker)[0],
    str(source),"exec"
),e)

F=e["F"]
names=e["names"]
geo=e["geo"]
keys=e["keys"]
execute=e["execute"]
report=e["report"]
members=e["members"]

tp=e["tp"]
sl=e["sl"]
ep=e["ep"]

train_tp=e["train_tp"]
train_sl=e["train_sl"]
train_ep=e["train_ep"]

baseline=e["baseline"]
train_report=e["train_report"]

assert len(tp)==168
assert len(sl)==38

def mask(indices):

    result=0

    for i in indices:
        result|=1<<i

    return result

def indices(m):

    result=set()

    while m:

        bit=m&-m
        result.add(bit.bit_length()-1)
        m^=bit

    return result

train_protected=mask(train_tp|train_ep)
full_protected=mask(tp|ep)

train_stops=mask(train_sl)
full_stops=mask(sl)

train_cohort=mask(
    i for i,v in enumerate(e["ns"]["train"])
    if v
)

print("\n=== FEATURE GROUP COVERAGE ===")

print(dict(Counter(
    name.split("_")[0]
    for name in names
)))

print("ALL_FEATURE_NAMES",json.dumps(names))

# Thresholds from training observations only.
# Missing observations do not reject a trade.

atoms={}

for name in names:

    a=[
        F[i][name] for i in train_tp
        if name in F[i]
    ]

    b=[
        F[i][name] for i in train_sl
        if name in F[i]
    ]

    if len(a)<30 or len(b)<8:
        continue

    vals=sorted(a+b)

    thresholds={
        vals[round(
            (len(vals)-1)*q/100
        )]
        for q in range(5,100,5)
    }

    for v in thresholds:

        for op in ("LE","GE"):

            m=mask(
                i for i,row in enumerate(F)
                if name in row and (
                    row[name]<=v
                    if op=="LE"
                    else row[name]>=v
                )
            )

            if not m&train_stops \
               and not m&full_stops:
                continue

            atoms.setdefault(
                m,[name,op,v]
            )

atoms=list(atoms.items())

print("\n=== COMBINATION SEARCH ===")

print("UNIQUE_ATOMIC_RULES",len(atoms))

train_masks={}
exploratory_masks={}

tested=0

for n,(a,ra) in enumerate(atoms):

    for b,rb in atoms[n+1:]:

        tested+=1

        m=a&b

        if not m:
            continue

        rule=["AND",ra,rb]

        # Training-selected candidates.
        if (
            m&train_stops
            and not m&train_protected
        ):

            train_masks.setdefault(m,rule)

        # Retrospective discovery only.
        # Never call this independent validation.
        if (
            m&full_stops
            and not m&full_protected
        ):

            exploratory_masks.setdefault(m,rule)

    if (n+1)%500==0:

        print(
            "PAIR_PROGRESS",n+1,len(atoms),
            "TESTED",tested
        )

print("PAIR_RULES_TESTED",tested)
print("TRAIN_SAFE_PAIR_MASKS",len(train_masks))
print("FULL_SAFE_PAIR_MASKS",
      len(exploratory_masks))

def train_rank(m):

    return (
        (m&train_stops).bit_count(),
        -(m&train_cohort).bit_count()
    )

def full_rank(m):

    return (
        (m&full_stops).bit_count(),
        -m.bit_count()
    )

def validate_train(m,rule):

    rows=execute(geo,indices(m),True)

    r=report(rows)

    if not train_tp<=members(rows,1):
        return None

    if not train_ep<=members(rows,10):
        return None

    if r["STOP"]>=train_report["STOP"]:
        return None

    if r["NET"]<train_report["NET"]-1e-7:
        return None

    return r

# Bound the expensive portfolio replays,
# not the pair enumeration.

train_valid=[]

ordered=sorted(
    train_masks,
    key=train_rank,
    reverse=True
)

for m in ordered[:3000]:

    rule=train_masks[m]

    r=validate_train(m,rule)

    if r is not None:

        train_valid.append((m,rule,r))

train_valid.sort(
    key=lambda x:(
        -x[2]["STOP"],
        x[2]["NET"]
    ),
    reverse=True
)

print("TRAIN_REPLAYED",min(
    3000,len(ordered)
))

print("TRAIN_VALID",len(train_valid))

# Combine valid AND filters using OR.
# This lets different STOP mechanisms
# be handled by separate entry filters.

union_masks={}
union_tested=0

for (a,ra,_),(b,rb,_) in combinations(
    train_valid[:100],2
):

    union_tested+=1

    m=a|b

    if m in train_masks:
        continue

    union_masks.setdefault(
        m,["OR",ra,rb]
    )

union_valid=[]

for m in sorted(
    union_masks,
    key=train_rank,
    reverse=True
)[:1500]:

    rule=union_masks[m]

    r=validate_train(m,rule)

    if r is not None:
        union_valid.append((m,rule,r))

print("UNION_RULES_TESTED",union_tested)
print("UNION_TRAIN_VALID",len(union_valid))

train_valid+=union_valid

train_valid.sort(
    key=lambda x:(
        -x[2]["STOP"],
        x[2]["NET"]
    ),
    reverse=True
)

results=[]

def evaluate(m,rule,selection):

    rejected=indices(m)

    rows=execute(geo,rejected)
    r=report(rows)

    lost_tp=tp-members(rows,1)
    lost_ep=ep-members(rows,10)

    new_stops=members(rows,2)

    filtered=sl&rejected

    qualified=(
        not lost_tp
        and not lost_ep
        and r["TP"]>=168
        and r["EARLY_PROFIT"]>=35
        and r["STOP"]<=29
        and r["EARLY_LOSS"]<=4
        and r["LOSING_TRADES"]<=33
        and r["NET"]>=baseline["NET"]-1e-7
        and r["PF"]>=baseline["PF"]-1e-7
    )

    item={
        "selection":selection,
        "rule":rule,
        "full":r,
        "original_tp_lost":len(lost_tp),
        "original_early_profit_lost":len(lost_ep),
        "original_stops_filtered":len(filtered),
        "new_stops":len(new_stops-sl),
        "filtered_stop_keys":[
            str(keys[i])
            for i in sorted(filtered)
        ],
        "lost_tp_keys":[
            str(keys[i])
            for i in sorted(lost_tp)
        ],
        "net_gain":
            r["NET"]-baseline["NET"],
        "target_reached":qualified,
        "independent_holdout":False
    }

    results.append(item)

    return item

print("\n=== TRAIN SELECTED RESULTS ===")

for m,rule,r in train_valid[:200]:

    evaluate(m,rule,"TRAIN_SELECTED")

print("\n=== FULL PERIOD EXPLORATORY RESULTS ===")

explore_ordered=sorted(
    exploratory_masks,
    key=full_rank,
    reverse=True
)

# Combine retrospective safe pairs.
# These are discovery results, not
# forward-tested trading rules.

explore_unions={}

for a,b in combinations(
    explore_ordered[:150],2
):

    m=a|b

    if m in exploratory_masks:
        continue

    explore_unions.setdefault(
        m,["OR",
           exploratory_masks[a],
           exploratory_masks[b]]
    )

for m in explore_ordered[:500]:

    evaluate(
        m,exploratory_masks[m],
        "FULL_EXPLORATORY"
    )

for m in sorted(
    explore_unions,
    key=full_rank,
    reverse=True
)[:500]:

    evaluate(
        m,explore_unions[m],
        "FULL_EXPLORATORY_UNION"
    )

safe=[
    r for r in results
    if r["original_tp_lost"]==0
    and r["original_early_profit_lost"]==0
    and r["full"]["EARLY_LOSS"]<=4
    and r["full"]["NET"]>=baseline["NET"]-1e-7
]

safe.sort(
    key=lambda r:(
        -r["full"]["STOP"],
        -r["full"]["LOSING_TRADES"],
        r["full"]["NET"]
    ),
    reverse=True
)

print("\n=== BEST ZERO TP LOSS COMBINATIONS ===")

for r in safe[:20]:

    print("BEST_COMBINATION",json.dumps(r))

target=P/"short200-phase34-stop-combinations.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "baseline":baseline,
    "results":results,
    "safe_results":safe,
    "pair_rules_tested":tested,
    "train_safe_masks":len(train_masks),
    "exploratory_safe_masks":
        len(exploratory_masks),
    "research_only":True,
    "feature_time_integrity_verified":False,
    "independent_holdout":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("REFERENCE_TP",168)
print("REFERENCE_STOP",38)
print("ATOMIC_RULES",len(atoms))
print("PAIR_RULES_TESTED",tested)
print("TRAIN_UNION_TESTED",union_tested)
print("EXPLORATORY_UNION_MASKS",
      len(explore_unions))
print("REPLAYED_COMBINATIONS",len(results))
print("ZERO_PROFITABLE_TRADE_LOSS",len(safe))

print("TARGET_REACHED",sum(
    r["target_reached"] for r in results
))

print("TRAIN_SELECTED_TARGET_REACHED",sum(
    r["target_reached"]
    and r["selection"]=="TRAIN_SELECTED"
    for r in results
))

if safe:

    print("BEST_TP",safe[0]["full"]["TP"])
    print("BEST_STOP",safe[0]["full"]["STOP"])
    print("BEST_NET",safe[0]["full"]["NET"])

print("REFERENCE_MODIFIED",False)
print("EXIT_RULES_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("INDEPENDENT_HOLDOUT",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE34_COMPLETE")
