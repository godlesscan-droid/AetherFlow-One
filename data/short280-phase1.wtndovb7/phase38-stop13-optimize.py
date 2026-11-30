import json,math,io
from pathlib import Path
from contextlib import redirect_stdout
from itertools import combinations

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

src=(P/"phase36-stop27-optimize.py").read_text()

marker='print("\\n=== CHECK 26 STOP THRESHOLDS ===")'

assert src.count(marker)==1

e={"__name__":"__main__"}

with redirect_stdout(io.StringIO()):
    exec(compile(
        src.split(marker)[0],
        "phase36","exec"
    ),e)

F=e["F"]
ns=e["ns"]
keys=e["keys"]
geo=e["geo"]
execute=e["execute"]
report=e["report"]
members=e["members"]
mask=e["mask"]
indices=e["indices"]
rule_mask=e["rule_mask"]

tp=e["tp"]
ep=e["ep"]

data=json.load(open(
    P/"short200-phase37-stop13-audit.json"
))

champion=data["champion"]["rule"]

fixed=rule_mask(champion)

rows=execute(geo,indices(fixed))
base=report(rows)

assert base["TP"]==168
assert base["STOP"]==13
assert base["EARLY_PROFIT"]==35
assert base["EARLY_LOSS"]==3

assert tp<=members(rows,1)
assert ep<=members(rows,10)

assert math.isclose(
    base["NET"],570.67131965,
    abs_tol=1e-6
)

remaining=members(rows,2)
protected=mask(tp|ep)
stops=mask(remaining)

print("=== SHORT168/13 RESEARCH ===")
print("REFERENCE",json.dumps(base))

names=sorted(
    n for n in e["new_names"]
    if n.startswith((
        "PRICE_","REL_BTC_","BTC_RETURN_"
    ))
)

print("PRICE_FEATURES",len(names))

# Thresholds based on archive observations.
# Full-period outcome selection is exploratory.

train_indices=[
    i for i,v in enumerate(ns["train"])
    if v
]

atoms={}

for name in names:

    vals=sorted(
        F[i][name]
        for i in train_indices
        if name in F[i]
    )

    if len(vals)<50:
        continue

    thresholds={
        vals[round((len(vals)-1)*q/100)]
        for q in range(2,100,2)
    }

    for v in thresholds:

        for op in ("LE","GE"):

            rule=[name,op,v]
            m=rule_mask(rule)&~fixed

            if not m&stops:
                continue

            atoms.setdefault(m,rule)

atoms=list(atoms.items())

print("ATOMIC_RULES",len(atoms))

safe_masks={}

def keep(m,rule):

    if not m&stops:
        return

    if m&protected:
        return

    safe_masks.setdefault(m,rule)

for m,r in atoms:
    keep(m,r)

tested=0

for n,(a,ra) in enumerate(atoms):

    for b,rb in atoms[n+1:]:

        tested+=1
        keep(a&b,["AND",ra,rb])

    if (n+1)%500==0:

        print("PAIR_PROGRESS",
              n+1,len(atoms),tested)

print("PAIRS_TESTED",tested)
print("SAFE_PRICE_MASKS",len(safe_masks))

def rank(m):

    return (
        (m&stops).bit_count(),
        -m.bit_count()
    )

results=[]

def evaluate(m,rule):

    combined=fixed|m

    rejected=indices(combined)

    x=execute(geo,rejected)
    r=report(x)

    lost_tp=tp-members(x,1)
    lost_ep=ep-members(x,10)

    new_stops=members(x,2)-remaining

    valid=(
        not lost_tp
        and not lost_ep
        and not new_stops
        and r["EARLY_LOSS"]<=3
        and r["STOP"]<13
        and r["NET"]>=base["NET"]-1e-7
        and r["PF"]>=base["PF"]-1e-7
    )

    item={
        "rule":["OR",champion,rule],
        "additional_rule":rule,
        "full":r,
        "tp_lost":len(lost_tp),
        "early_profit_lost":len(lost_ep),
        "new_stops":len(new_stops),
        "removed_stops":[
            {
                "key":str(keys[i]),
                "symbol":ns["symbols"][i]
            }
            for i in sorted(
                remaining&rejected
            )
        ],
        "delta_net":r["NET"]-base["NET"],
        "valid":valid,
        "independent_holdout":False
    }

    results.append(item)

    return item

# Replay single rules and AND pairs.
# Preserve diversity of rejected STOP identities.

ordered=sorted(
    safe_masks,key=rank,reverse=True
)

seeds=[]
seen=set()

for m in ordered[:4000]:

    rule=safe_masks[m]
    result=evaluate(m,rule)

    if not result["valid"]:
        continue

    signature=m&stops

    if signature in seen:
        continue

    seen.add(signature)
    seeds.append((m,rule))

print("VALID_DISTINCT_STOP_GROUPS",len(seeds))

# OR unions of complementary entry filters.
# Search up to three additional filter groups.

beam=seeds[:200]
checked=set(safe_masks)

for depth in (2,3):

    unions={}

    for a,ra in beam:

        for b,rb in seeds:

            m=a|b

            if m==a or m==b:
                continue

            if m in checked:
                continue

            unions.setdefault(
                m,["OR",ra,rb]
            )

    beam=[]
    diversity=set()

    for m in sorted(
        unions,key=rank,reverse=True
    )[:2000]:

        checked.add(m)
        rule=unions[m]

        result=evaluate(m,rule)

        if not result["valid"]:
            continue

        signature=m&stops

        if signature in diversity:
            continue

        diversity.add(signature)
        beam.append((m,rule))

        if len(beam)>=200:
            break

    print("UNION_DEPTH",depth,
          "VALID",len(beam))

    if not beam:
        break

safe=[
    r for r in results if r["valid"]
]

safe.sort(
    key=lambda r:(
        r["full"]["STOP"],
        r["full"]["LOSING_TRADES"],
        -r["full"]["NET"]
    )
)

print("\n=== BEST PRICE FILTERS ===")

for r in safe[:10]:
    print("BEST",json.dumps(r))

target=P/"short200-phase38-stop13-optimize.json"
tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "baseline":base,
    "champion_rule":champion,
    "results":results,
    "safe_results":safe,
    "research_only":True,
    "independent_holdout":False,
    "feature_time_integrity_verified":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("PAIRS_TESTED",tested)
print("REPLAYS",len(results))
print("VALID_IMPROVEMENTS",len(safe))

for limit in (12,11,10,9,5,0):

    print("STOP_AT_MOST",limit,sum(
        r["full"]["STOP"]<=limit
        for r in safe
    ))

if safe:

    print("BEST_TP",safe[0]["full"]["TP"])
    print("BEST_STOP",safe[0]["full"]["STOP"])
    print("BEST_NET",safe[0]["full"]["NET"])
    print("BEST_PF",safe[0]["full"]["PF"])

else:

    print("KEEP_REFERENCE_168_13")

print("REFERENCE_MODIFIED",False)
print("EXIT_RULES_MODIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE38_COMPLETE")
