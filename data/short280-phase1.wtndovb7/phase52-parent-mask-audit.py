import json,csv,io,math
from pathlib import Path
from collections import Counter,defaultdict
from contextlib import redirect_stdout

D=Path("data")
P=D/"short280-phase1.wtndovb7"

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

ns=e["ns"]
G=ns["G"]
V=ns["V"]

cohort={
    k for k,g in G.items()
    if g["A"] and g["side"]=="short"
}

print("=== PHASE52 PARENT MASK AUDIT ===")
print("ORIGINAL_SHORT_A",len(cohort))

assert len(cohort)==336

root=D/"first-reference-stop47-dual-refine.z2eqcpbh"

with open(root/"refine-trade-audit.csv") as f:

    expected={
        r["key"]
        for r in csv.DictReader(f)
        if r["objective"]=="CHAMPION_ALL"
    }

assert len(expected)==273

current=set(map(str,e["keys"]))

print("ORIGINAL_LEDGER",len(expected))
print("CURRENT_COHORT",len(current))
print("EXCLUDED_FROM_CURRENT_COHORT",
      len(expected-current))

parent_dir=D/"first-reference-stop47-dynamic.dxzwwg46"

parent_meta=json.load(open(
    parent_dir/"metadata.json"
))

print("PARENT_METADATA",
      json.dumps(parent_meta))

assert parent_meta["admitted"]==288

groups=defaultdict(dict)

with open(parent_dir/"winner-trades.jsonl") as f:

    for line in f:

        x=json.loads(line)

        groups[x["label"]][x["key"]]=x

print("\n=== PARENT LEDGER MEMBERSHIP ===")

masks={}

for label,rows in sorted(groups.items()):

    mask=set(rows)

    masks[label]=mask

    print("PARENT_LABEL",json.dumps({
        "label":label,
        "keys":len(mask),
        "inside_short_a":len(mask&cohort),
        "missing_champion_keys":
            len(expected-mask),
        "additional_keys":
            len(mask-expected)
    }))

unique={
    frozenset(m)
    for m in masks.values()
    if len(m)==288 and m<=cohort
}

print("DISTINCT_288_MASKS",len(unique))

result={
    "parent_labels":{
        k:len(v) for k,v in masks.items()
    },
    "distinct_288_masks":len(unique),
    "research_only":True,
    "prospective_admission_verified":False,
    "live_release_approved":False
}

if len(unique)!=1:

    print("PARENT_MASK_NOT_UNIQUE")

else:

    parent=set(next(iter(unique)))

    print("\n=== PARENT TO CHAMPION ===")

    print("PARENT_ADMISSION",len(parent))
    print("CHAMPION_ADMISSION",len(expected))

    print("CHAMPION_NOT_IN_PARENT",
          sorted(expected-parent))

    # Historical diagnostic replay.
    # The old policy uses period + symbol locks.
    busy={}
    accepted=set()
    counts=Counter()
    details=[]
    pnl=[]

    for key in sorted(
        parent,
        key=lambda k:(
            G[k]["period"],
            G[k]["opened"],k
        )
    ):

        g=G[key]

        _,scale,rr=ns["route"](key)

        bk=(g["period"],g["symbol"])
        et=int(g["opened"])

        if et<busy.get(bk,0):

            counts["OVERLAP"]+=1

            details.append({
                "key":key,
                "symbol":g["symbol"],
                "reason":"OVERLAP"
            })

            continue

        r=V.get(
            (key,("SCALE",scale,rr))
        )

        if r is None:

            counts["MISSING"]+=1
            continue

        st=r["status"]

        if st=="INELIGIBLE":

            counts["INELIGIBLE"]+=1

            details.append({
                "key":key,
                "symbol":g["symbol"],
                "reason":r.get("reason")
            })

            continue

        if st=="OPEN":

            counts["OPEN"]+=1
            busy[bk]=int(parent_meta["cursor"])

        elif st=="CLOSED":

            if r.get("ambiguous"):

                counts["AMBIGUOUS"]+=1

            else:

                reason=r["reason"]
                counts[reason]+=1

                pnl.append(float(r["pnl"]))

            busy[bk]=int(r["closed"])

        else:

            counts["UNVERIFIED_STATUS"]+=1
            continue

        accepted.add(key)

    print("REPLAY_COUNTS",dict(counts))
    print("REPLAY_NET",math.fsum(pnl))
    print("REPLAY_ACCEPTED",len(accepted))

    print("FALSE_ADMIT",
          sorted(accepted-expected))

    print("FALSE_REJECT",
          sorted(expected-accepted))

    print("FULL_LEDGER_PARITY",
          accepted==expected)

    for item in details:
        print("EXCLUDED",json.dumps(item))

    print("\n=== FOUR REMAINING CANDIDATES ===")

    previous=json.load(open(
        P/"short200-phase51-admission-lineage.json"
    ))

    unresolved=[
        x for x in previous["overlaps"]
        if not x["prior_open_positions"]
    ]

    for x in unresolved:

        print("PARENT_MEMBERSHIP",json.dumps({
            "key":x["key"],
            "symbol":x["symbol"],
            "in_parent":x["key"] in parent,
            "in_champion":x["key"] in expected
        }))

    result.update({
        "parent_keys":sorted(parent),
        "accepted_keys":sorted(accepted),
        "replay_counts":dict(counts),
        "replay_net":math.fsum(pnl),
        "full_ledger_parity":
            accepted==expected,
        "false_admit":
            sorted(accepted-expected),
        "false_reject":
            sorted(expected-accepted),
        "excluded":details
    })

target=P/"short200-phase52-parent-mask-audit.json"

target.write_text(json.dumps(
    result,indent=2
))

print("\n=== FINAL ===")

print("FULL_LEDGER_PARITY",
      result.get("full_ledger_parity",False))

print("PROSPECTIVE_ADMISSION_VERIFIED",False)
print("REFERENCE_MODIFIED",False)
print("PROSPECTIVE_TEST_STARTED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE52_COMPLETE")
