import json,math,io
from pathlib import Path
from contextlib import redirect_stdout
from itertools import product

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

src=(P/"phase33-stop-root-cause.py").read_text()
marker="# Thresholds are generated from training data only."

assert src.count(marker)==1

e={"__name__":"__main__"}

with redirect_stdout(io.StringIO()):
    exec(compile(
        src.split(marker)[0],
        "phase33","exec"
    ),e)

ns=e["ns"]
geo=e["geo"]
keys=e["keys"]
execute=e["execute"]
report=e["report"]
members=e["members"]

tp=e["tp"]
ep=e["ep"]

data=json.load(open(
    P/"short200-phase35-stop27-research.json"
))

champion=data["champion"]["rule"]

new=data["new_features"]

F=[
    {**old,**new[str(k)]}
    for k,old in zip(keys,e["F"])
]

new_names={
    name for row in new.values()
    for name in row
}

names=sorted({
    name for row in F
    for name in row
})

def mask(items):
    m=0
    for i in items:
        m|=1<<i
    return m

def indices(m):
    out=set()
    while m:
        bit=m&-m
        out.add(bit.bit_length()-1)
        m^=bit
    return out

def match(row,r):

    if r[0]=="AND":
        return all(match(row,x) for x in r[1:])

    if r[0]=="OR":
        return any(match(row,x) for x in r[1:])

    name,op,v=r

    if name not in row:
        return False

    if op=="LE":
        return row[name]<=v

    assert op=="GE"
    return row[name]>=v

def rule_mask(r):
    return mask(
        i for i,row in enumerate(F)
        if match(row,r)
    )

base_mask=rule_mask(champion)

base_rows=execute(
    geo,indices(base_mask)
)

base=report(base_rows)

assert base["TP"]==168
assert base["STOP"]==27
assert base["EARLY_PROFIT"]==35
assert base["EARLY_LOSS"]==4

assert math.isclose(
    base["NET"],539.84753013,
    abs_tol=1e-6
)

assert tp<=members(base_rows,1)
assert ep<=members(base_rows,10)

remaining=members(base_rows,2)

train_rows=execute(
    geo,indices(base_mask),True
)

train_base=report(train_rows)

train_tp=members(train_rows,1)
train_ep=members(train_rows,10)
train_sl=members(train_rows,2)

protected=mask(tp|ep)
train_protected=mask(train_tp|train_ep)

stop_mask=mask(remaining)
train_stop_mask=mask(train_sl)

print("=== SHORT168/27 OPTIMIZATION ===")
print("BASELINE",json.dumps(base))
print("FEATURE_COUNT",len(names))
print("NEW_FEATURE_COUNT",len(new_names))

results=[]

def evaluate(m,rule,selection):

    rejected=indices(m)

    rows=execute(geo,rejected)
    r=report(rows)

    lost_tp=tp-members(rows,1)
    lost_ep=ep-members(rows,10)

    new_stops=members(rows,2)-remaining

    valid=(
        not lost_tp
        and not lost_ep
        and not new_stops
        and r["EARLY_LOSS"]<=4
        and r["NET"]>=base["NET"]-1e-7
        and r["PF"]>=base["PF"]-1e-7
    )

    item={
        "selection":selection,
        "rule":rule,
        "full":r,
        "tp_lost":len(lost_tp),
        "early_profit_lost":len(lost_ep),
        "new_stops":len(new_stops),
        "additional_stops_filtered":len(
            remaining&rejected
        ),
        "filtered_stop_symbols":[
            ns["symbols"][i]
            for i in sorted(remaining&rejected)
        ],
        "filtered_stop_keys":[
            str(keys[i])
            for i in sorted(remaining&rejected)
        ],
        "delta_net":r["NET"]-base["NET"],
        "valid":valid,
        "independent_holdout":False
    }

    results.append(item)

    return item

print("\n=== CHECK 26 STOP THRESHOLDS ===")

atoms0=[
    champion[1][1],champion[1][2],
    champion[2][1],champion[2][2]
]

for shifts in product(
    (-.1,0.,.1),repeat=4
):

    adjusted=[
        [a[0],a[1],a[2]*(1+s)]
        for a,s in zip(atoms0,shifts)
    ]

    r=[
        "OR",
        ["AND",*adjusted[:2]],
        ["AND",*adjusted[2:]]
    ]

    item=evaluate(
        rule_mask(r),r,"STABILITY"
    )

    if item["valid"] \
       and item["full"]["STOP"]<27:

        print("STABILITY_IMPROVEMENT",
              json.dumps(item))

print("\n=== BUILD ENTRY FILTERS ===")

atoms={}

# New features first, preserving a new
# feature when two rules have identical masks.

for name in sorted(
    names,key=lambda n:(n not in new_names,n)
):

    a=[
        F[i][name] for i in train_tp
        if name in F[i]
    ]

    b=[
        F[i][name] for i in train_sl
        if name in F[i]
    ]

    if len(a)<25 or len(b)<5:
        continue

    vals=sorted(a+b)

    thresholds={
        vals[round((len(vals)-1)*q/100)]
        for q in range(2,100,2)
    }

    for v in thresholds:

        for op in ("LE","GE"):

            r=[name,op,v]

            m=rule_mask(r)&~base_mask

            if not m&(
                stop_mask|train_stop_mask
            ):
                continue

            atoms.setdefault(m,r)

atoms=list(atoms.items())

print("ATOMIC_RULES",len(atoms))

new_atoms=[
    (m,r) for m,r in atoms
    if r[0] in new_names
]

print("NEW_ATOMIC_RULES",len(new_atoms))

def search(mode):

    retrospective=mode=="FULL_EXPLORATORY"

    stops=(
        stop_mask if retrospective
        else train_stop_mask
    )

    protect=(
        protected if retrospective
        else train_protected
    )

    candidates={}

    def keep(m,r):

        if m&protect or not m&stops:
            return

        candidates.setdefault(m,r)

    for m,r in new_atoms:
        keep(m,r)

    tested=0

    for n,(a,ra) in enumerate(new_atoms):

        for b,rb in atoms:

            tested+=1

            m=a&b

            keep(m,["AND",ra,rb])

        if (n+1)%250==0:
            print("PAIR_PROGRESS",
                  mode,n+1,len(new_atoms))

    def rank(m):
        return (
            (m&stops).bit_count(),
            -m.bit_count()
        )

    ordered=sorted(
        candidates,
        key=rank,
        reverse=True
    )

    print("SEARCH",mode,
          "PAIRS",tested,
          "SAFE_MASKS",len(ordered))

    def replay(m,r):

        combined=base_mask|m

        if not retrospective:

            rows=execute(
                geo,indices(combined),True
            )

            x=report(rows)

            if not train_tp<=members(rows,1):
                return False

            if not train_ep<=members(rows,10):
                return False

            if x["STOP"]>=train_base["STOP"]:
                return False

            if x["NET"]<train_base["NET"]-1e-7:
                return False

        return True

    valid=[]

    for m in ordered[:2500]:

        r=candidates[m]

        if replay(m,r):
            valid.append((m,r))

    print("REPLAY_VALID",mode,len(valid))

    # Join distinct STOP rejection rules.
    # Keep search bounded and report the cap.

    seeds=valid[:250]

    beam=seeds[:100]
    checked=set()

    for depth in (2,3,4):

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

        for m in sorted(
            unions,key=rank,reverse=True
        )[:1000]:

            checked.add(m)

            r=unions[m]

            if replay(m,r):
                beam.append((m,r))

            if len(beam)>=100:
                break

        valid.extend(beam)

        print("UNION_DEPTH",mode,depth,
              "VALID",len(beam))

        if not beam:
            break

    unique=dict(valid)

    for m in sorted(
        unique,key=rank,reverse=True
    )[:600]:

        evaluate(
            base_mask|m,
            ["OR",champion,unique[m]],
            mode
        )

search("TRAIN_SELECTED")
search("FULL_EXPLORATORY")

safe=[
    x for x in results
    if x["valid"]
]

safe.sort(
    key=lambda x:(
        -x["full"]["STOP"],
        -x["full"]["LOSING_TRADES"],
        x["full"]["NET"]
    ),
    reverse=True
)

print("\n=== BEST COMBINATIONS ===")

for x in safe[:10]:
    print("BEST",json.dumps(x))

print("\n=== BEST TRAIN SELECTED ===")

for x in [
    r for r in safe
    if r["selection"]=="TRAIN_SELECTED"
][:5]:
    print("TRAIN_BEST",json.dumps(x))

target=P/"short200-phase36-stop27-optimize.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "baseline":base,
    "results":results,
    "safe_results":safe,
    "research_only":True,
    "feature_time_integrity_verified":False,
    "independent_holdout":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("FEATURES",len(names))
print("TESTED_REPLAYS",len(results))
print("SAFE_COMBINATIONS",len(safe))

for limit in (26,24,19,14,9):

    print("STOP_AT_MOST",limit,sum(
        x["full"]["STOP"]<=limit
        for x in safe
    ))

if safe:

    print("BEST_TP",safe[0]["full"]["TP"])
    print("BEST_STOP",safe[0]["full"]["STOP"])
    print("BEST_NET",safe[0]["full"]["NET"])
    print("BEST_PF",safe[0]["full"]["PF"])

print("REFERENCE_MODIFIED",False)
print("EXIT_RULES_MODIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE36_COMPLETE")
