import json,math,io,csv
from pathlib import Path
from collections import Counter
from contextlib import redirect_stdout

D=Path("data")
P=D/"short280-phase1.wtndovb7"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

print("=== PHASE50 ORIGINAL POLICY AUDIT ===")

root=D/"first-reference-stop47-dual-refine.z2eqcpbh"

meta=json.load(open(root/"metadata.json"))

print("\n=== ORIGINAL CHAMPION PARAMETERS ===")
print(json.dumps(meta,indent=2))

print("\n=== ORIGINAL BEST MODEL ROWS ===")

with open(root/"refine-best.csv") as f:

    reader=csv.DictReader(f)

    print("COLUMNS",reader.fieldnames)

    for i,row in enumerate(reader):

        if i>=5:
            break

        print("BEST_ROW",json.dumps(row))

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
core=ns["core"]

expected={
    keys[i]
    for i,j in enumerate(geo)
    if j>=0
}

assert len(expected)==265

audit=json.load(open(
    P/"short200-phase49-admission-audit.json"
))

r=audit["results"][
    "FIVE_ANCHOR_MISSING_PASS"
]

anchor=(
    expected-set(r["false_reject_keys"])
)|set(r["false_admit_keys"])

assert len(anchor)==284
assert expected<=anchor

print("\n=== ENTRY RISK RECONSTRUCTION ===")

risk_pass=set()
risk_rejected=set()
unknown=set()
details=[]
counts=Counter()

for key in sorted(anchor):

    g=G[key]

    _,scale,rr=ns["route"](key)

    saved=V.get(
        (key,("SCALE",scale,rr))
    )

    h=ns["history"](g["symbol"])
    et=int(g["opened"])

    if saved is None or et not in h:

        unknown.add(key)
        continue

    raw=float(h[et]["o"])
    stop=saved.get("stop")
    target=saved.get("target")

    if not all(
        type(x) in (float,int)
        and math.isfinite(x)
        for x in (raw,stop,target)
    ):

        unknown.add(key)
        continue

    # Use only entry price, levels and
    # the original fixed risk balance.

    pos=core.position(
        dict(
            sign=-1,
            stop=float(stop),
            target=float(target)
        ),
        raw,500.,et
    )

    accepted=(
        pos is not None
        and target>0
    )

    if accepted:

        risk_pass.add(key)

    else:

        risk_rejected.add(key)

    counts[
        "PASS" if accepted else "REJECT"
    ]+=1

    item={
        "key":key,
        "symbol":g["symbol"],
        "expected_admission":key in expected,
        "risk_pass":accepted,
        "raw":raw,
        "stop":stop,
        "target":target,
        "geometry":[scale,rr],
        "qty":pos["qty"] if pos else None
    }

    details.append(item)

    if not accepted or key not in expected:

        print("RISK_CHECK",json.dumps(item))

print("RISK_COUNTS",dict(counts))
print("UNKNOWN",len(unknown))

print("\n=== ADMISSION AFTER RISK ===")

fp=risk_pass-expected
fn=expected-risk_pass

print("SELECTED",len(risk_pass))
print("EXPECTED",len(expected))
print("FALSE_ADMIT",len(fp))
print("FALSE_REJECT",len(fn))
print("EXACT_MATCH",risk_pass==expected)

print("\n=== REMAINING POLICY DIFFERENCES ===")

differences=[]

for key in sorted(fp|fn|unknown):

    g=G[key]

    item={
        "key":key,
        "symbol":g["symbol"],
        "tag":g["tag"],
        "cut":g["cut"],
        "opened":g["opened"],
        "expected":key in expected,
        "risk_pass":key in risk_pass,
        "risk_unknown":key in unknown,
        "A":g.get("A"),
        "B":g.get("B"),
        "technical":g["f"],
        "novel":N.get(key,{}),
        "geometry":ns["route"](key)
    }

    differences.append(item)

    print("REMAINING",json.dumps(item))

print("\n=== BASE STOP DISTANCE DIAGNOSTIC ===")

base_counts=Counter()

for key in sorted(anchor):

    base=V.get(
        (key,("SCALE",1.,1.9))
    )

    g=G[key]
    h=ns["history"](g["symbol"])
    et=int(g["opened"])

    if base is None or et not in h:

        base_counts["MISSING"]+=1
        continue

    stop=base.get("stop")
    target=base.get("target")

    if not all(
        type(x) in (int,float)
        and math.isfinite(x)
        for x in (stop,target)
    ):

        base_counts["MISSING"]+=1
        continue

    raw=h[et]["o"]

    pos=core.position(
        dict(
            sign=-1,
            stop=stop,
            target=target
        ),
        raw,500.,et
    )

    base_counts[
        "PASS" if pos else "REJECT"
    ]+=1

print("BASE_RISK_COUNTS",dict(base_counts))

print("\n=== EARLIER POLICY METADATA ===")

for folder in sorted(
    D.glob("first-reference-*")
):

    p=folder/"metadata.json"

    if not p.is_file():
        continue

    if p==root/"metadata.json":
        continue

    if p.stat().st_size>1000000:
        continue

    x=json.load(open(p))

    if not isinstance(x,dict):
        continue

    print("POLICY_FILE",str(p))
    print("METADATA_KEYS",sorted(x))

    selected={
        k:v for k,v in x.items()
        if any(
            term in k.lower()
            for term in (
                "champion","anchor",
                "filter","policy",
                "threshold","rule"
            )
        )
    }

    if selected:

        print("POLICY_METADATA",
              json.dumps(selected)[:10000])

target=P/"short200-phase50-original-policy-audit.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "original_metadata":meta,
    "anchor_admitted":len(anchor),
    "risk_pass":len(risk_pass),
    "risk_rejected":len(risk_rejected),
    "risk_unknown":len(unknown),
    "false_admit":sorted(fp),
    "false_reject":sorted(fn),
    "exact_match":risk_pass==expected,
    "risk_details":details,
    "remaining_differences":differences,
    "research_only":True,
    "prospective_admission_verified":False,
    "live_release_approved":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("ORIGINAL_ADMISSION",len(expected))
print("ANCHOR_ADMISSION",len(anchor))
print("RISK_REJECTED",len(risk_rejected))
print("AFTER_RISK_ADMISSION",len(risk_pass))
print("FALSE_ADMIT",len(fp))
print("FALSE_REJECT",len(fn))
print("EXACT_MATCH",risk_pass==expected)
print("OUTCOME_BASED_FILTER_ADDED",False)
print("REFERENCE_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("PROSPECTIVE_TEST_STARTED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE50_COMPLETE")
