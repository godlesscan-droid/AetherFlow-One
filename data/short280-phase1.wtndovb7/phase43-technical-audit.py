import json,math,io,os,re
from pathlib import Path
from contextlib import redirect_stdout
from collections import Counter

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

snapshot=json.load(open(
    P/"short200-phase39-stop7-audit.json"
))["snapshot"]

required=snapshot["required_features"]

price_names=[
    n for n in required
    if n.startswith((
        "PRICE_","BTC_RETURN_","REL_BTC_"
    ))
]

assert len(price_names)==11

source=P/"phase35-stop27-research.py"

src=source.read_text()

marker='target=P/"short200-phase35-stop27-research.json"'

assert src.count(marker)==1

e={"__name__":"__main__"}

with redirect_stdout(io.StringIO()):

    exec(compile(
        src.split(marker)[0],
        str(source),"exec"
    ),e)

saved=json.load(open(
    P/"short200-phase35-stop27-research.json"
))["new_features"]

keys=e["keys"]
new=e["new"]
ns=e["ns"]
geo=e["geo"]
G=e["G"]
epoch=e["epoch"]

assert len(keys)==328

print("=== PHASE43 TECHNICAL AUDIT ===")

counts=Counter()
issues=[]

print("\n=== PRICE FEATURE PARITY ===")

for name in price_names:

    c=Counter()

    for key,row in zip(keys,new):

        key=str(key)

        old=saved[key].get(name)
        actual=row.get(name)

        if old is None and actual is None:

            c["MISSING_MATCH"]+=1

        elif old is None or actual is None:

            c["MISSING_MISMATCH"]+=1

        elif math.isclose(
            old,actual,
            rel_tol=1e-9,
            abs_tol=1e-10
        ):

            c["VALUE_MATCH"]+=1

        else:

            c["VALUE_MISMATCH"]+=1

            issues.append({
                "key":key,
                "feature":name,
                "old":old,
                "actual":actual
            })

    counts.update(c)

    print("PRICE_FEATURE",
          name,dict(c))

print("\n=== EXACT MODEL REPLAY ===")

F=[
    {**old,**fresh}
    for old,fresh in zip(e["F"],new)
]

rejected={
    i for i,row in enumerate(F)
    if e["matches"](
        row,snapshot["rule"]
    )
}

rows=e["execute"](geo,rejected)
r=e["report"](rows)

for k,v in r.items():

    assert snapshot["full"][k]==v,(
        k,snapshot["full"][k],v
    )

assert r["TP"]==168
assert r["STOP"]==7
assert r["EARLY_PROFIT"]==35
assert r["EARLY_LOSS"]==3

print("REPLAY",json.dumps(r))

print("\n=== PRICE SOURCE TIME AUDIT ===")

timing=Counter()
lead=[]

for i,key in enumerate(keys):

    key=str(key)

    cut=epoch(G[key]["cut"])
    opened=epoch(G[key]["opened"])

    for symbol in (
        ns["symbols"][i],
        "BTC-USDT-PERP"
    ):

        bars=e["known_bars"](
            symbol,cut
        )

        for b in bars:

            known=max(
                b["t"]+60,
                epoch(b["receipt"])
            )

            timing["PRICE_BARS_CHECKED"]+=1

            if known>cut:

                timing["AFTER_CUT"]+=1

            if known>=opened:

                timing["NOT_BEFORE_ENTRY"]+=1

    if rows.get(i,(0,))[0] in (
        1,2,10,11
    ):

        j=geo[i]

        st,pnl,entry,closed=ns["rec"][i,j]

        timing["CLOSED_TRADES_CHECKED"]+=1

        if cut>=entry:

            timing["CUT_NOT_BEFORE_ENTRY"]+=1

        lead.append(entry-cut)

        if opened!=entry:

            timing["REPLAY_ENTRY_DIFFERS"]+=1

print("TIMING",dict(timing))

if lead:

    print("MIN_ENTRY_LEAD",min(lead))

print("\n=== CVD FEATURE DEADLINE AUDIT ===")

flow=json.load(open(
    P/"short200-phase41-flow-parity.json"
))

flow_time=Counter()

for f in flow["results"]:

    for x in f["matching_records"]:

        flow_time["CHECKED"]+=1

        known=x["latest_cached_decision"]

        if known>x["cut"]:

            flow_time["AFTER_CUT"]+=1

        if known>=x["opened"]:

            flow_time["NOT_BEFORE_ENTRY"]+=1

print("FLOW_TIMING",dict(flow_time))

print("\n=== TECH FEATURE SOURCE DISCOVERY ===")

pattern=re.compile(
    r"Flow Absorption|"
    r"Return Autocorrelation|"
    r"flow_absorption|"
    r"return_autocorr",
    re.I
)

found=[]
scanned=0

for root in (
    Path("ops"),
    Path("data/first-reference-stage4.yw168puz"),
    Path("data/first-reference-novel-group3-corrected.paa6pp__"),
    Path("/opt/aetherflow/repository/ops"),
    Path("/opt/aetherflow/repository/aetherflow")
):

    if not root.is_dir():
        continue

    for directory,dirs,files in os.walk(root):

        dirs[:]=[
            d for d in dirs
            if d not in (
                ".git",".venv","venv",
                "__pycache__","node_modules"
            )
        ]

        for filename in files:

            if not filename.endswith(
                (".py",".sh")
            ):
                continue

            path=Path(directory)/filename

            if path.stat().st_size>2000000:
                continue

            lines=path.read_text(
                errors="replace"
            ).splitlines()

            scanned+=1

            for n,line in enumerate(lines):

                if not pattern.search(line):
                    continue

                item={
                    "file":str(path),
                    "line":n+1,
                    "context":"\n".join(
                        lines[max(0,n-4):n+5]
                    )
                }

                found.append(item)

for item in found[:40]:

    print("SOURCE_MATCH",
          json.dumps(item))

print("SOURCE_FILES_SCANNED",scanned)
print("SOURCE_MATCHES",len(found))

target=P/"short200-phase43-technical-audit.json"

target.write_text(json.dumps({
    "price_parity":dict(counts),
    "price_time":dict(timing),
    "flow_time":dict(flow_time),
    "issues":issues,
    "source_matches":found,
    "model":r,
    "research_only":True,
    "independent_holdout":False,
    "raw_trade_dedup_verified":False,
    "database_commit_time_verified":False,
    "feature_time_integrity_verified":False
},indent=2))

print("\n=== FINAL ===")

print("PRICE_FEATURES",len(price_names))
print("PRICE_PARITY",dict(counts))
print("PRICE_TIMING",dict(timing))
print("FLOW_TIMING",dict(flow_time))
print("TECH_SOURCE_MATCHES",len(found))
print("REFERENCE_VERIFIED",True)
print("REFERENCE_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE43_COMPLETE")
