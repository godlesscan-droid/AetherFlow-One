import json,math
from pathlib import Path
from functools import lru_cache
from itertools import product
from collections import Counter,defaultdict

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

source=json.load(open(
    P/"short200-phase15-flow-features.json"
))

G={}

with open(
    "data/first-reference-stage4.yw168puz/"
    "cohort-features.jsonl"
) as f:
    for line in f:
        x=json.loads(line)
        G[str(x["key"])]=x

features=source["features"]
keys=list(features)

assert len(keys)==328
assert all(k in G for k in keys)

@lru_cache(maxsize=12)
def cache(venue,symbol):

    x=json.load(open(
        P/"phase13-flow-cache"
        /(venue+"_"+symbol+".json")
    ))

    assert x["exchange"]==venue
    assert x["symbol"]==symbol

    flow={}

    for delay,rows in x["flow"].items():

        flow[delay]={
            int(r["t"]):r for r in rows
        }

        assert len(flow[delay])==len(rows)

    return flow,x["rows"]

def window(flow,end,w):

    times=list(range(
        end-w*60,end,300
    ))

    if not all(t in flow for t in times):
        return None

    return [flow[t] for t in times]

def normalized(rows,method):

    if not rows:
        return None

    if method=="TRADE_WEIGHTED":

        buy=sum(r["buy"] for r in rows)
        sell=sum(r["sell"] for r in rows)

        return (
            (buy-sell)/(buy+sell)
            if buy+sell>0 else None
        )

    if method=="VOLUME_WEIGHTED":

        v=sum(r["volume"] for r in rows)

        return (
            sum(
                r["normalized_delta"]*r["volume"]
                for r in rows
            )/v if v>0 else None
        )

    return sum(
        r["normalized_delta"]
        for r in rows
    )/len(rows)

specs=[
    ("BIN_10_CVD_CHANGE_15",
     "BINANCE_FUTURES",10,15,"CHANGE"),

    ("BIN_15_CVD_CHANGE_30",
     "BINANCE_FUTURES",15,30,"CHANGE"),

    ("BIN_7_CVD_60",
     "BINANCE_FUTURES",7,60,"CVD"),

    ("BIN_7_REL_BTC_15",
     "BINANCE_FUTURES",7,15,"REL"),

    ("OKX_7_CVD_5",
     "OKX_FUTURES",7,5,"CVD")
]

print("=== PHASE41 FLOW PARITY ===")
print("CANDIDATES",len(keys))

available={
    p.name for p in
    (P/"phase13-flow-cache").glob("*.json")
}

# Resolve actual OKX cache naming.
if not any(
    n.startswith("OKX_FUTURES_")
    for n in available
):
    specs[-1]=(
        specs[-1][0],"OKX",
        *specs[-1][2:]
    )

results=[]

for name,venue,delay,w,kind in specs:

    score=defaultdict(Counter)

    details={}

    methods=(
        "TRADE_WEIGHTED",
        "VOLUME_WEIGHTED",
        "BLOCK_MEAN"
    )

    shifts=(5,w) if kind=="CHANGE" else (0,)

    options=list(product(
        ("cut","opened"),
        range(-1200,601,300),
        methods,
        sorted(set(shifts))
    ))

    for key in keys:

        g=G[key]
        symbol=g["symbol"]

        expected=features[key].get(name)

        flow,_=cache(venue,symbol)
        flow=flow[str(delay)]

        btc=None

        if kind=="REL":

            b,_=cache(
                venue,"BTC-USDT-PERP"
            )
            btc=b[str(delay)]

        for anchor,offset,method,shift in options:

            opt=(anchor,offset,method,shift)

            end=(
                int(g[anchor])//300*300
                +offset
            )

            rows=window(flow,end,w)

            used=list(rows or [])
            actual=normalized(rows,method)

            if actual is not None \
               and kind=="CHANGE":

                prev=window(
                    flow,end-shift*60,w
                )

                previous=normalized(
                    prev,method
                )

                if previous is None:
                    actual=None
                else:
                    actual-=previous
                    used+=prev

            if actual is not None \
               and kind=="REL":

                br=window(btc,end,w)
                relative=normalized(br,method)

                if relative is None:
                    actual=None
                else:
                    actual-=relative
                    used+=br

            c=score[opt]

            if expected is None:

                if actual is None:
                    c["MISSING_MATCH"]+=1
                else:
                    c["UNEXPECTED_VALUE"]+=1

                continue

            c["EXPECTED"]+=1

            if actual is None:

                c["MISSING_REPLAY"]+=1
                continue

            equal=math.isclose(
                float(expected),actual,
                rel_tol=1e-9,abs_tol=1e-10
            )

            if equal:

                c["VALUE_MATCH"]+=1

                latest=max(
                    float(r["decision"])
                    for r in used
                )

                if latest>float(g["opened"]):

                    c["AFTER_ENTRY"]+=1

                elif latest==float(g["opened"]):

                    c["AT_ENTRY"]+=1

                else:

                    c["BEFORE_ENTRY"]+=1

                details.setdefault(opt,[]).append({
                    "key":key,
                    "symbol":symbol,
                    "cut":g["cut"],
                    "opened":g["opened"],
                    "window_end":end,
                    "latest_cached_decision":latest,
                    "expected":expected,
                    "recomputed":actual
                })

            else:

                c["VALUE_MISMATCH"]+=1

    ranked=sorted(
        score,
        key=lambda opt:(
            -score[opt]["VALUE_MATCH"],
            score[opt]["UNEXPECTED_VALUE"],
            score[opt]["AFTER_ENTRY"],
            score[opt]["AT_ENTRY"]
        )
    )

    exact=[
        opt for opt in ranked
        if score[opt]["EXPECTED"]>0
        and score[opt]["VALUE_MATCH"]
            ==score[opt]["EXPECTED"]
        and not score[opt]["UNEXPECTED_VALUE"]
    ]

    print("\nFEATURE",name)

    for opt in ranked[:3]:

        print("FORMULA",json.dumps({
            "anchor":opt[0],
            "offset_seconds":opt[1],
            "aggregation":opt[2],
            "change_shift_minutes":opt[3],
            **dict(score[opt])
        }))

    print("EXACT_FORMULAS",len(exact))

    selected=ranked[0]

    results.append({
        "feature":name,
        "best_formula":selected,
        "counts":dict(score[selected]),
        "exact_formulas":[
            list(o) for o in exact
        ],
        "matching_records":
            details.get(selected,[])
    })

target=P/"short200-phase41-flow-parity.json"

target.write_text(json.dumps({
    "results":results,
    "research_only":True,
    "original_generator_verified":False,
    "raw_aggregation_verified":False,
    "feature_time_integrity_verified":False,
    "independent_holdout":False
},indent=2))

print("\n=== FINAL ===")

print("FEATURES_CHECKED",len(results))

print("EXACT_PARITY_FEATURES",sum(
    bool(x["exact_formulas"])
    for x in results
))

print("ORIGINAL_GENERATOR_VERIFIED",False)
print("RAW_AGGREGATION_VERIFIED",False)
print("FEATURE_TIME_VERIFIED",False)
print("REFERENCE_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE41_COMPLETE")
