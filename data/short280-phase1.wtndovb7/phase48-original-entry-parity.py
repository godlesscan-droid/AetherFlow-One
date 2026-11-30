import json,math,io,csv
from pathlib import Path
from collections import Counter
from contextlib import redirect_stdout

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

ns=e["ns"]
keys=[str(k) for k in e["keys"]]
geo=e["geo"]
G=ns["G"]
N=ns["N"]
V=ns["V"]

assert len(keys)==328

print("=== PHASE48 ORIGINAL ENTRY PARITY ===")

ledger=Path(
    "data/first-reference-stop47-dual-refine.z2eqcpbh"
    "/refine-trade-audit.csv"
)

with ledger.open() as f:

    records=list(csv.DictReader(f))

historical={
    str(r["key"])
    for r in records
    if r["objective"]=="CHAMPION_ALL"
}

expected={
    keys[i]
    for i,j in enumerate(geo)
    if j>=0
}

assert len(expected)==265

print("ORIGINAL_LEDGER_KEYS",len(historical))
print("CURRENT_COHORT",len(keys))
print("EXPECTED_ADMISSION",len(expected))
print("LEDGER_INSIDE_COHORT",
      len(historical&set(keys)))

print("LEDGER_MEMBERSHIP_PARITY",
      historical&set(keys)==expected)

print("LEDGER_COLUMNS",
      sorted(records[0]))

print("\n=== ORIGINAL ADMISSION FIELDS ===")

for name in ("A","B"):

    c=Counter(
        str(G[k].get(name))
        for k in keys
    )

    print("FIELD",name,json.dumps(dict(c)))

print("TECHNICAL_FIELDS",
      sorted({
          name
          for k in keys
          for name in G[k]["f"]
      }))

print("NOVEL_FIELDS",
      sorted({
          name
          for k in keys
          for name in N.get(k,{})
      }))

def compare(name,selected):

    fp=selected-expected
    fn=expected-selected

    print("ADMISSION",json.dumps({
        "rule":name,
        "selected":len(selected),
        "expected":len(expected),
        "false_admit":len(fp),
        "false_reject":len(fn),
        "exact":selected==expected
    }))

# Test explicit recorded A/B flags,
# without using trade outcomes.

if all(
    type(G[k].get(n)) is bool
    for k in keys
    for n in ("A","B")
):

    for name,fn in (
        ("A",lambda x:x["A"]),
        ("B",lambda x:x["B"]),
        ("A_AND_B",lambda x:x["A"] and x["B"]),
        ("A_OR_B",lambda x:x["A"] or x["B"])
    ):

        compare(name,{
            k for k in keys if fn(G[k])
        })

else:

    print("A_B_SCHEMA_REQUIRES_INSPECTION")

print("\n=== ANCHOR FEATURE COVERAGE ===")

for name in (
    "BTC Lead-Lag",
    "Volatility Jump",
    "Hurst Exponent",
    "Spot-Futures Basis",
    "OKX Agent Momentum",
    "Volume Exhaustion",
    "Approach Acceleration"
):

    print("ANCHOR_FEATURE",name,json.dumps({
        "technical":sum(
            name in G[k]["f"]
            for k in keys
        ),
        "novel":sum(
            name in N.get(k,{})
            for k in keys
        )
    }))

print("\n=== DYNAMIC GEOMETRY PARITY ===")

counts=Counter()
issues=[]
branches=Counter()

def equal(a,b):

    return math.isclose(
        a,b,rel_tol=1e-9,abs_tol=1e-12
    )

for i,j in enumerate(geo):

    if j<0:
        continue

    key=keys[i]

    method,scale,rr=ns["route"](key)

    assert method=="SAVED"

    branches[f"{scale}:{rr}"]+=1

    base=V.get(
        (key,("SCALE",1.,1.9))
    )

    chosen=V.get(
        (key,("SCALE",scale,rr))
    )

    if base is None or chosen is None:

        counts["MISSING_GEOMETRY"]+=1
        continue

    entry_time=int(G[key]["opened"])

    h=ns["history"](G[key]["symbol"])

    if entry_time not in h:

        counts["MISSING_ENTRY"]+=1
        continue

    entry=h[entry_time]["o"]*(
        1-ns["core"].SLIP
    )

    original_distance=float(
        base["stop"]
    )-entry

    distance=original_distance*scale

    stop=entry+distance
    target=entry-distance*rr

    counts["GEOMETRY_CHECKED"]+=1

    if original_distance>0 \
       and equal(stop,float(chosen["stop"])) \
       and equal(target,float(chosen["target"])):

        counts["GEOMETRY_MATCH"]+=1

    else:

        counts["GEOMETRY_MISMATCH"]+=1

        issues.append({
            "key":key,
            "symbol":G[key]["symbol"],
            "scale":scale,
            "rr":rr,
            "expected_stop":chosen["stop"],
            "computed_stop":stop,
            "expected_target":chosen["target"],
            "computed_target":target
        })

print("ROUTE_COUNTS",dict(branches))
print("GEOMETRY_COUNTS",dict(counts))

for item in issues[:10]:

    print("GEOMETRY_ISSUE",
          json.dumps(item))

rows=e["execute"](geo,set())
report=e["report"](rows)

assert report["TP"]==168
assert report["STOP"]==38
assert report["EARLY_PROFIT"]==35
assert report["EARLY_LOSS"]==4

assert math.isclose(
    report["NET"],516.97627832,
    abs_tol=1e-6
)

print("ORIGINAL_REPLAY",json.dumps(report))

target=P/"short200-phase48-original-entry-parity.json"

target.write_text(json.dumps({
    "ledger_membership_parity":
        historical&set(keys)==expected,
    "geometry_counts":dict(counts),
    "route_counts":dict(branches),
    "geometry_issues":issues,
    "original_replay":report,
    "prospective_admission_verified":False,
    "prospective_geometry_verified":False,
    "research_only":True,
    "live_release_approved":False
},indent=2))

print("\n=== FINAL ===")
print("REFERENCE_VERIFIED",True)
print("PROSPECTIVE_ADMISSION_VERIFIED",False)
print("PROSPECTIVE_TEST_STARTED",False)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE48_COMPLETE")
