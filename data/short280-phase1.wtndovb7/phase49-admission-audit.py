import json,math,csv,sqlite3,io,ast
from pathlib import Path
from collections import Counter
from contextlib import redirect_stdout
from datetime import datetime

P=Path("data/short280-phase1.wtndovb7")
D=Path("data")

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
G=ns["G"]
N=ns["N"]
V=ns["V"]

expected={
    keys[i]
    for i,j in enumerate(e["geo"])
    if j>=0
}

assert len(keys)==328
assert len(expected)==265

def num(x):
    return type(x) in (float,int) \
        and math.isfinite(x)

def epoch(x):
    if num(x):
        return x/1000 if x>1e12 else x
    dt=datetime.fromisoformat(
        x.replace("Z","+00:00")
    )
    assert dt.tzinfo is not None
    return dt.timestamp()

anchor=[
    ("BTC Lead-Lag","LT",.5),
    ("Volatility Jump","LT",2.5),
    ("Hurst Exponent","GE",.5),
    ("Spot-Futures Basis","LT",10.),
    ("OKX Agent Momentum","GE",0.)
]

print("=== PHASE49 ADMISSION AUDIT ===")

print("COHORT",len(keys))
print("EXPECTED_ADMISSION",len(expected))

snapshots={}
counts=Counter()

dbpath=D/"paper-audit.sqlite"

if dbpath.exists():

    with sqlite3.connect(
        dbpath.resolve().as_uri()+"?mode=ro",
        uri=True,timeout=2
    ) as db:

        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA busy_timeout=2000")

        tags=sorted({
            str(G[k]["tag"])
            for k in keys
        })

        for tag in tags:

            records=db.execute(
                """SELECT cutoff,published,payload
                   FROM snapshots
                   WHERE tag=?
                   LIMIT 2""",
                (tag,)
            ).fetchall()

            if len(records)!=1:

                counts[
                    "SNAPSHOT_MISSING"
                    if not records
                    else "SNAPSHOT_AMBIGUOUS"
                ]+=1
                continue

            cut,pub,payload=records[0]

            try:

                x=json.loads(payload)

                snapshots[tag]={
                    "cut":epoch(cut),
                    "published":epoch(pub),
                    "symbol":x.get("symbol"),
                    "side":x.get("side"),
                    "agents":(
                        x.get("okx") or {}
                    ).get("agents") or []
                }

            except (
                ValueError,TypeError,KeyError
            ):

                counts["INVALID_SNAPSHOT"]+=1

else:

    print("SNAPSHOT_DATABASE_MISSING")

features={}

for key in keys:

    g=G[key]
    f=dict(g["f"])

    x=snapshots.get(str(g["tag"]))

    valid=(
        x is not None
        and x["cut"]==epoch(g["cut"])
        and x["cut"]<=x["published"]
        <=epoch(g["opened"])
        and x["symbol"]==g["symbol"]
        and x["side"]=="short"
    )

    if valid:

        counts["SNAPSHOT_VALID"]+=1

        votes=[
            a["score"]
            for a in x["agents"]
            if a.get("id")=="momentum"
            and num(a.get("score"))
        ]

        if len(votes)==1:

            f["OKX Agent Momentum"]=-votes[0]
            counts["OKX_MOMENTUM_FOUND"]+=1

        else:

            counts["OKX_MOMENTUM_MISSING"]+=1

    else:

        counts["SNAPSHOT_NOT_VERIFIED"]+=1

    features[key]=f

print("SNAPSHOT_COUNTS",dict(counts))

def check(key,rules,strict=False):

    f=features[key]
    missing=[]
    failed=[]

    for name,op,threshold in rules:

        value=f.get(name)

        if not num(value):

            missing.append(name)
            continue

        passed=(
            value<threshold
            if op=="LT"
            else value>=threshold
        )

        if not passed:

            failed.append(name)

    accepted=(
        not failed
        and (not strict or not missing)
    )

    return accepted,missing,failed

results={}

def compare(name,rules,strict=False):

    chosen=set()

    fail_counts=Counter()
    missing_counts=Counter()

    for key in keys:

        ok,missing,failed=check(
            key,rules,strict
        )

        missing_counts.update(missing)
        fail_counts.update(failed)

        if ok:
            chosen.add(key)

    fp=chosen-expected
    fn=expected-chosen

    item={
        "rule":name,
        "selected":len(chosen),
        "expected":len(expected),
        "false_admit":len(fp),
        "false_reject":len(fn),
        "exact":chosen==expected,
        "missing_counts":dict(missing_counts),
        "failed_counts":dict(fail_counts),
        "false_admit_keys":sorted(fp),
        "false_reject_keys":sorted(fn)
    }

    results[name]=item

    print("ADMISSION",json.dumps({
        k:v for k,v in item.items()
        if not k.endswith("_keys")
    }))

    return chosen

print("\n=== FIXED ANCHOR COMPARISON ===")

four=compare(
    "FOUR_ANCHOR_MISSING_PASS",
    anchor[:4]
)

five=compare(
    "FIVE_ANCHOR_MISSING_PASS",
    anchor
)

compare(
    "FIVE_ANCHOR_STRICT",
    anchor,True
)

print("\n=== ADMISSION DIFFERENCES ===")

differences=[]

for key in sorted(five^expected):

    accepted,missing,failed=check(
        key,anchor
    )

    method,scale,rr=ns["route"](key)

    saved=V.get(
        (key,("SCALE",scale,rr))
    )

    item={
        "key":key,
        "symbol":G[key]["symbol"],
        "expected_admission":key in expected,
        "anchor_pass":accepted,
        "missing":missing,
        "failed":failed,
        "anchor_values":{
            name:features[key].get(name)
            for name,_,_ in anchor
        },
        "saved_geometry_exists":
            saved is not None,
        "saved_status":
            saved.get("status")
            if saved else None,
        "saved_reason":
            saved.get("reason")
            if saved else None,
        "scale":scale,
        "rr":rr
    }

    differences.append(item)

    print("DIFFERENCE",json.dumps(item))

print("\n=== SAVED STATUS DIAGNOSTIC ===")

for label,selected in (
    ("EXPECTED",expected),
    ("ANCHOR_PASS_NOT_IN_LEDGER",five-expected),
    ("LEDGER_NOT_PASSING_ANCHOR",expected-five)
):

    c=Counter()

    for key in selected:

        _,scale,rr=ns["route"](key)

        saved=V.get(
            (key,("SCALE",scale,rr))
        )

        if saved is None:

            c["NO_SAVED_GEOMETRY"]+=1

        else:

            c[str(saved.get("status"))]+=1

    print(label,dict(c))

# Diagnostic only: outcome status is never
# used to define an entry filter.

print("\n=== ORIGINAL RESEARCH FILES ===")

root=D/"first-reference-stop47-dual-refine.z2eqcpbh"

for p in sorted(root.iterdir()):

    if p.is_file():

        print("REFERENCE_FILE",
              p.name,p.stat().st_size)

        if p.suffix==".json" \
           and p.stat().st_size<5000000:

            obj=json.load(open(p))

            if isinstance(obj,dict):
                print("JSON_KEYS",
                      p.name,sorted(obj))

print("\n=== PREVIOUS FEATURE FORMULAS ===")

old=D/"stop33-paper-4h.1xwU2lKH"/"run.py"

src=old.read_text()
tree=ast.parse(src)

for n in tree.body:

    if isinstance(n,ast.FunctionDef) \
       and n.name in (
           "acceleration","hurst_rs","basis"
       ):

        print("\nFUNCTION",n.name)
        print(ast.get_source_segment(src,n))

target=P/"short200-phase49-admission-audit.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "expected_admission":len(expected),
    "snapshot_counts":dict(counts),
    "results":results,
    "differences":differences,
    "prospective_admission_verified":False,
    "research_only":True,
    "independent_holdout":False,
    "live_release_approved":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("ANCHOR4_MATCH",four==expected)
print("ANCHOR5_MATCH",five==expected)
print("EXPECTED_ADMISSION",len(expected))
print("ANCHOR5_ADMISSION",len(five))
print("SNAPSHOT_OKX_FOUND",
      counts["OKX_MOMENTUM_FOUND"])
print("OUTCOME_BASED_FILTER_ADDED",False)
print("REFERENCE_MODIFIED",False)
print("PROSPECTIVE_TEST_STARTED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE49_COMPLETE")
