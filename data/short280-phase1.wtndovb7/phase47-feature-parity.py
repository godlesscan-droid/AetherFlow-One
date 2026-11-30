import json,math,runpy,hashlib
from pathlib import Path
from collections import Counter,defaultdict
from functools import lru_cache

from frozen_feature_engine import (
    epoch,price_features,flow_features
)

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

a=json.load(open(
    P/"short200-phase45-frozen-evaluator.json"
))

models=a["models"]

price=json.load(open(
    P/"short200-phase35-stop27-research.json"
))["new_features"]

flow=json.load(open(
    P/"short200-phase15-flow-features.json"
))["features"]

G={}

with open(
    "data/first-reference-stage4.yw168puz/"
    "cohort-features.jsonl"
) as f:

    for line in f:

        x=json.loads(line)
        G[str(x["key"])]=x

assert len(price)==328
assert set(price)==set(flow)

@lru_cache(maxsize=8)
def history(symbol):

    x=json.load(open(
        P/"phase6-price-pilot"
        /(symbol+".json")
    ))

    return {
        int(b["t"]):b for b in x["bars"]
    }


@lru_cache(maxsize=12)
def source(venue,symbol):

    x=json.load(open(
        P/"phase13-flow-cache"
        /(venue+"_"+symbol+".json")
    ))

    raw=defaultdict(list)

    for r in x["rows"]:

        if r["channel"]=="trades":

            raw[int(r["t"])].append(r)

    bars={
        int(b["t"]):b
        for b in x["volume_bars"]
    }

    return raw,bars


required=set(models[-1]["required_features"])

names=sorted(
    n for n in required
    if not n.startswith("TECH_")
)

assert len(names)==16

counts=Counter()
issues=[]
fresh={}

btc="BTC-USDT-PERP"

print("=== PHASE47 STANDALONE FEATURE ENGINE ===")

for key in price:

    g=G[key]
    cut=epoch(g["cut"])
    symbol=g["symbol"]

    x=price_features(
        cut,history(symbol),history(btc)
    )

    x.update(flow_features(
        cut,
        source("BINANCE_FUTURES",symbol),
        source("BINANCE_FUTURES",btc),
        source("OKX",symbol)
    ))

    fresh[key]=x

    for name in names:

        old=(
            flow[key].get(name[5:])
            if name.startswith("FLOW_")
            else price[key].get(name)
        )

        new=x.get(name)

        if old is None and new is None:

            counts["MISSING_MATCH"]+=1

        elif old is not None \
             and new is not None \
             and math.isclose(
                 old,new,
                 rel_tol=1e-9,
                 abs_tol=1e-10
             ):

            counts["VALUE_MATCH"]+=1

        else:

            counts["MISMATCH"]+=1

            issues.append({
                "key":key,
                "feature":name,
                "old":old,
                "new":new
            })

print("FEATURE_PARITY",dict(counts))

for issue in issues[:20]:
    print("ISSUE",json.dumps(issue))

assert not issues
assert counts["VALUE_MATCH"]==4736
assert counts["MISSING_MATCH"]==512

ev=runpy.run_path(
    str(P/"phase45-frozen-evaluator.py")
)["evaluate"]

verified=0

for model in models:

    name=model["name"]

    if any(
        n.startswith("TECH_")
        for n in model["required_features"]
    ):

        print("MODEL_BLOCKED",name,
              "TECHNICAL_SOURCE_UNVERIFIED")
        continue

    old=next(
        r for r in a["results"]
        if r["model"]==name
    )

    for d in old["decisions"]:

        result=ev(
            model["rule"],fresh[d["key"]]
        )

        decision=(
            "REJECT"
            if result["matched"]
            else "PASS_FILTER"
        )

        assert decision==d["decision"],(
            name,d["key"],
            decision,d["decision"]
        )

    verified+=1

    print("MODEL_DECISION_PARITY",
          name,328,True)

assert verified==3

engine_hash=hashlib.sha256(
    (P/"frozen_feature_engine.py").read_bytes()
).hexdigest()

target=P/"short200-phase47-feature-parity.json"

target.write_text(json.dumps({
    "engine_sha256":engine_hash,
    "features_checked":len(names),
    "counts":dict(counts),
    "models_verified":verified,
    "research_only":True,
    "live_data_connected":False,
    "independent_holdout":False,
    "raw_trade_dedup_verified":False,
    "database_commit_time_verified":False,
    "live_release_approved":False
},indent=2))

print("\n=== FINAL ===")
print("FEATURES_VERIFIED",len(names))
print("CANDIDATES",len(price))
print("MODELS_VERIFIED",verified)
print("ENGINE_SHA256",engine_hash)
print("STOP7_PRESERVED",True)
print("LIVE_DATA_CONNECTED",False)
print("PROSPECTIVE_TEST_STARTED",False)
print("REFERENCE_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE47_COMPLETE")
