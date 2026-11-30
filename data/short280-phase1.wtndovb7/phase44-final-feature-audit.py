import json,hashlib,os,re
from pathlib import Path
from collections import Counter

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

a=json.load(open(
    P/"short200-phase39-stop7-audit.json"
))

snapshot=a["snapshot"]

def digest(rule):
    return hashlib.sha256(
        json.dumps(
            rule,sort_keys=True,
            separators=(",",":")
        ).encode()
    ).hexdigest()

assert digest(snapshot["rule"]) \
    ==snapshot["rule_sha256"]

def flatten(rule):

    if rule[0]=="OR":
        return [
            g for child in rule[1:]
            for g in flatten(child)
        ]

    return [rule]

groups=dict(zip(
    "ABCDEFGHI",
    flatten(snapshot["rule"])
))

assert len(groups)==9

print("=== PHASE44 FINAL FEATURE AUDIT ===")

models=[]

for name,labels in (
    ("ORIGINAL_STOP38",""),
    ("PRICE_ONLY","DGHI"),
    ("WITHOUT_UNVERIFIED_TECH","ACDFGHI"),
    ("STOP7_FULL","ABCDEFGHI")
):

    row=next(
        r for r in a["subsets"]
        if r["FILTERS"]==(labels or "OFF")
    )

    rule=["OR",*[
        groups[c] for c in labels
    ]]

    required=sorted({
        atom[0]
        for c in labels
        for atom in groups[c][1:]
    })

    item={
        "name":name,
        "filters":labels,
        "rule":rule,
        "rule_sha256":digest(rule),
        "required_features":required,
        "full":row,
        "research_only":True,
        "independent_holdout":False,
        "live_release_approved":False
    }

    models.append(item)

    print("MODEL",name,json.dumps(row))

print("\n=== EXPANDED SOURCE SEARCH ===")

pattern=re.compile(
    r"flow[ _-]*absorption|"
    r"return[ _-]*autocorr|"
    r"\bautocorr(?:elation)?\b",
    re.I
)

skip={
    ".git",".venv","venv","environments",
    "__pycache__","node_modules",
    "site-packages",".cache"
}

roots=[
    Path("/opt/aetherflow-one"),
    Path("/opt/aetherflow/repository"),
    Path("/tmp")
]

found=[]
scanned=0
seen=set()

for root in roots:

    if not root.is_dir():
        continue

    for directory,dirs,files in os.walk(
        root,followlinks=False
    ):

        dirs[:]=[
            d for d in dirs
            if d not in skip
            and not d.startswith(".")
        ]

        for filename in files:

            if not filename.endswith(
                (".py",".sh",".bak",".ipynb")
            ):
                continue

            path=Path(directory)/filename

            try:

                real=path.resolve()

                if real in seen:
                    continue

                seen.add(real)

                if path.stat().st_size>3000000:
                    continue

                lines=path.read_text(
                    errors="replace"
                ).splitlines()

            except OSError:
                continue

            scanned+=1

            for n,line in enumerate(lines):

                if not pattern.search(line):
                    continue

                item={
                    "file":str(path),
                    "line":n+1,
                    "research_phase_file":
                        filename.startswith("phase")
                }

                found.append(item)

print("SCANNED_FILES",scanned)
print("SOURCE_MATCHES",len(found))

by_file=Counter(
    r["file"] for r in found
)

for filename,n in by_file.most_common(60):
    print("SOURCE_FILE",filename,n)

for item in [
    r for r in found
    if not r["research_phase_file"]
][:80]:

    print("SOURCE_LOCATION",
          json.dumps(item))

target=P/"short200-phase44-final-feature-audit.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "models":models,
    "source_matches":found,
    "scanned_files":scanned,
    "original_rule_sha256":
        snapshot["rule_sha256"],
    "technical_features_verified":False,
    "research_only":True,
    "independent_holdout":False,
    "live_release_approved":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("MODELS_SAVED",len(models))
print("STOP7_RULE_PRESERVED",True)
print("SOURCE_MATCHES",len(found))
print("TECHNICAL_FEATURES_VERIFIED",False)
print("REFERENCE_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE44_COMPLETE")
