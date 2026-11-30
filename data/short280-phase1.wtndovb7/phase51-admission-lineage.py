import json,math,io,csv
from pathlib import Path
from datetime import datetime
from collections import Counter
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
N=ns["N"]
core=ns["core"]

a=json.load(open(
    P/"short200-phase50-original-policy-audit.json"
))

root=D/"first-reference-stop47-dual-refine.z2eqcpbh"
meta=json.load(open(root/"metadata.json"))

with open(root/"refine-trade-audit.csv") as f:

    full={
        str(r["key"]):r
        for r in csv.DictReader(f)
        if r["objective"]=="CHAMPION_ALL"
    }

assert len(full)==273

def epoch(x):

    if x is None:
        return None

    try:

        v=float(x)
        return v/1000 if v>1e12 else v

    except (ValueError,TypeError):

        dt=datetime.fromisoformat(
            x.replace("Z","+00:00")
        )

        assert dt.tzinfo is not None
        return dt.timestamp()

print("=== PHASE51 ADMISSION LINEAGE ===")
print("FULL_LEDGER",len(full))
print("COHORT_FEATURES",len(G))
print("LEDGER_FEATURE_MATCH",
      len(set(full)&set(G)))

print("\n=== RECONSTRUCT 12 RISK REJECTS ===")

risk=[]
counts=Counter()

for x in a["remaining_differences"]:

    if not x["risk_unknown"]:
        continue

    key=x["key"]
    g=G[key]
    _,scale,rr=ns["route"](key)

    base=V.get(
        (key,("SCALE",1.,1.9))
    )

    h=ns["history"](g["symbol"])
    et=int(epoch(g["opened"]))

    if base is None or et not in h:
        counts["UNKNOWN"]+=1
        continue

    raw=h[et]["o"]
    entry=raw*(1-core.SLIP)

    if base.get("stop") is None:
        counts["UNKNOWN"]+=1
        continue

    d0=base["stop"]-entry
    distance=d0*scale

    stop=entry+distance
    target=entry-distance*rr

    pos=core.position(
        dict(
            sign=-1,
            stop=stop,
            target=target
        ),
        raw,500.,et
    )

    rejected=(
        pos is None
        or target<=0
        or distance<=0
    )

    counts[
        "RISK_REJECT"
        if rejected else "RISK_PASS"
    ]+=1

    item={
        "key":key,
        "symbol":g["symbol"],
        "base_distance_pct":
            100*d0/entry,
        "scaled_distance_pct":
            100*distance/entry,
        "stop":stop,
        "target":target,
        "risk_rejected":rejected
    }

    risk.append(item)

    print("RECONSTRUCTED",
          json.dumps(item))

print("RISK_RECONSTRUCTION",dict(counts))

print("\n=== FULL LEDGER LOCK AUDIT ===")

positions=[]
lock_unknown=[]

for key in full:

    if key not in G:

        lock_unknown.append(key)
        continue

    g=G[key]

    _,scale,rr=ns["route"](key)

    v=V.get(
        (key,("SCALE",scale,rr))
    )

    if v is None:

        lock_unknown.append(key)
        continue

    status=v.get("status")

    if status=="OPEN":

        closed=epoch(meta["cursor"])

    elif status=="CLOSED" \
         and v.get("closed") is not None:

        closed=epoch(v["closed"])

    else:

        lock_unknown.append(key)
        continue

    positions.append({
        "key":key,
        "symbol":g["symbol"],
        "tag":g["tag"],
        "opened":epoch(g["opened"]),
        "closed":closed,
        "status":status
    })

print("LOCK_INTERVALS",len(positions))
print("UNKNOWN_INTERVALS",len(lock_unknown))

overlaps=[]

for key in a["false_admit"]:

    g=G[key]
    et=epoch(g["opened"])

    prior=[
        p for p in positions
        if p["opened"]<=et<p["closed"]
        and p["key"]!=key
        and (
            p["symbol"]==g["symbol"]
            or p["tag"]==g["tag"]
        )
    ]

    item={
        "key":key,
        "symbol":g["symbol"],
        "entry":et,
        "prior_open_positions":prior
    }

    overlaps.append(item)

    print("LOCK_CHECK",json.dumps(item))

print("OVERLAP_EXPLAINED",sum(
    bool(x["prior_open_positions"])
    for x in overlaps
))

print("\n=== PARENT POLICY FILES ===")

for folder in sorted(
    D.glob("first-reference-stop47-*")
):

    print("FOLDER",str(folder))

    for p in sorted(folder.iterdir()):

        if not p.is_file():
            continue

        print("FILE",p.name,p.stat().st_size)

        if p.name=="metadata.json":

            x=json.load(open(p))

            selected={
                k:v for k,v in x.items()
                if k in (
                    "parent","parent_rule",
                    "parent_variant","admitted",
                    "selected","default_variant",
                    "missing_policy","short_a",
                    "new_anchor","scope"
                )
            }

            print("PARENT_METADATA",
                  json.dumps(selected)[:5000])

        if p.suffix==".csv":

            with p.open() as f:

                reader=csv.DictReader(f)

                print("CSV_FIELDS",
                      p.name,reader.fieldnames)

                if "best" in p.name:

                    for i,row in enumerate(reader):

                        if i>=2:
                            break

                        print("PARENT_BEST",
                              json.dumps(row)[:3000])

        elif p.suffix==".jsonl":

            with p.open() as f:

                first=f.readline()

            if first.strip():

                x=json.loads(first)

                print("JSONL_FIELDS",
                      p.name,sorted(x))

                if "winner" in p.name:

                    print("WINNER_EXAMPLE",
                          json.dumps(x)[:4000])

target=P/"short200-phase51-admission-lineage.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "full_ledger_count":len(full),
    "risk_reconstruction":risk,
    "risk_counts":dict(counts),
    "overlaps":overlaps,
    "unknown_lock_intervals":lock_unknown,
    "prospective_admission_verified":False,
    "research_only":True,
    "live_release_approved":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("RISK_REJECT_VERIFIED",
      counts["RISK_REJECT"])
print("RISK_PASS",
      counts["RISK_PASS"])
print("RISK_UNKNOWN",
      counts["UNKNOWN"])
print("LOCK_MATCHES",sum(
    bool(x["prior_open_positions"])
    for x in overlaps
))
print("UNKNOWN_LOCK_INTERVALS",
      len(lock_unknown))
print("REFERENCE_MODIFIED",False)
print("PROSPECTIVE_TEST_STARTED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE51_COMPLETE")
