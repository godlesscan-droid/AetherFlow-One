import json,math,sys
from pathlib import Path
from collections import Counter
from functools import lru_cache

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

sys.path.insert(0,"ops")
import matrix_research as m

core=m.core

assert core.INITIAL==500
assert core.LEVERAGE==10
assert core.RISK==.005

data=json.load(open(
    P/"short200-phase27-rounded-replay.json"
))

assert len(data["results"])==16

funding={}

for path in (
    P/"phase24-full-funding-history"
).glob("*.json"):

    x=json.load(open(path))
    funding[x["symbol"]]=x["records"]

assert len(funding)==196

@lru_cache(maxsize=32)
def history(symbol):

    x=json.load(open(
        P/"phase6-price-pilot"/(symbol+".json")
    ))

    assert x["exchange"]=="BINANCE_FUTURES"

    return {
        int(b["t"]):b
        for b in x["bars"]
    }

maintenance=(.005,.01,.025)
shocks=(0.,.01,.03,.05)

results=[]

print("=== SHORT200 PHASE28 LIQUIDATION STRESS ===")

for r in data["results"]:

    name=r["MODEL"]
    label=r["SCENARIO"]

    ledger=json.load(open(
        P/("phase27-ledger-"+name
           +"-"+label+".json")
    ))

    assert len(ledger)==r["ALL_CLOSED"]
    assert r["OPEN"]==0

    counts=Counter()
    stress=Counter()
    details=[]
    max_adverse=0.
    max_loss_pct=0.
    min_stop_buffer=None

    for x in ledger:

        sym=x["symbol"]
        et=int(x["et"])
        ct=int(x["ct"])

        h=history(sym)

        qty=float(x["qty"])
        entry=float(x["entry"])
        stop=float(x["stop"])

        assert qty>0
        assert stop>entry>0

        equity=x["equity_before_entry"]

        realized=x["realized_pnl"]

        actual_loss_pct=(
            max(0.,-realized)
            /equity*100
        )

        max_loss_pct=max(
            max_loss_pct,actual_loss_pct
        )

        if actual_loss_pct>.5+1e-8:
            counts["REALIZED_LOSS_ABOVE_RISK"]+=1

        if -x["trade_pnl_ex_funding"]>x["risk"]+1e-7:
            counts["LOSS_ABOVE_PLANNED_STOP"]+=1

        times=list(range(et,ct,60))

        if not times or any(
            t not in h for t in times
        ):

            counts["MISSING_PRICE_PATH"]+=1
            continue

        # Includes the full exit candle.
        # This is deliberately conservative.
        high=max(
            float(h[t]["h"])
            for t in times
        )

        if x["status"] in (10,11,12):

            if ct not in h:

                counts["MISSING_EXIT_PRICE"]+=1
                continue

            high=max(
                high,float(h[ct]["o"])
            )

        settlements=[
            f for f in funding[sym]
            if et*1000
               <=f["funding_time_ms"]
               <ct*1000
        ]

        mark_high=max(
            [high]+[
                f["mark_price"]
                for f in settlements
            ]
        )

        adverse=max(
            0.,mark_high/entry-1
        )*100

        max_adverse=max(
            max_adverse,adverse
        )

        # Conservative assumption:
        # charge all negative funding from entry.
        # Do not credit positive funding.
        negative_funding=sum(
            min(
                0.,
                qty*f["mark_price"]*f["rate"]
            )
            for f in settlements
        )

        margin=qty*entry/core.LEVERAGE

        entry_fee=qty*entry*core.FEE

        trade_tests={}

        for mmr in maintenance:

            # Hypothetical isolated-margin threshold.
            # Not an exchange liquidation quote.
            threshold=(
                margin/qty
                +entry
                -entry_fee/qty
                +negative_funding/qty
            )/(1.+mmr+core.FEE)

            stop_buffer=(
                threshold/stop-1
            )*100

            if min_stop_buffer is None:
                min_stop_buffer=stop_buffer
            else:
                min_stop_buffer=min(
                    min_stop_buffer,
                    stop_buffer
                )

            if threshold<=stop:
                counts[
                    "STOP_BEYOND_THRESHOLD_"+str(mmr)
                ]+=1

            for shock in shocks:

                key=(
                    "MMR_"+str(mmr)
                    +"_MARK_SHOCK_"+str(shock)
                )

                breached=(
                    mark_high*(1+shock)
                    >=threshold
                )

                if breached:
                    stress[key]+=1

                trade_tests[key]={
                    "threshold":threshold,
                    "stressed_high":
                        mark_high*(1+shock),
                    "breached":breached
                }

        details.append({
            "key":x["key"],
            "symbol":sym,
            "status":x["status"],
            "entry":entry,
            "stop":stop,
            "maximum_price_proxy":mark_high,
            "adverse_pct":adverse,
            "realized_loss_pct":actual_loss_pct,
            "stress":trade_tests
        })

        counts["TESTED"]+=1

    assert counts["TESTED"]+sum(
        counts[k] for k in (
            "MISSING_PRICE_PATH",
            "MISSING_EXIT_PRICE"
        )
    )==len(ledger)

    result={
        "MODEL":name,
        "SCENARIO":label,
        "CLOSED":len(ledger),
        "TESTED":counts["TESTED"],
        "NET":r["REALIZED_NET"],
        "MAX_ADVERSE_PCT":
            round(max_adverse,6),
        "MAX_REALIZED_LOSS_PCT":
            round(max_loss_pct,6),
        "MIN_STOP_LIQUIDATION_BUFFER_PCT":
            round(min_stop_buffer,6)
            if min_stop_buffer is not None
            else None,
        "COUNTS":dict(counts),
        "STRESS_BREACHES":{
            "MMR_"+str(a)+"_MARK_SHOCK_"+str(b):
            stress[
                "MMR_"+str(a)+"_MARK_SHOCK_"+str(b)
            ]
            for a in maintenance
            for b in shocks
        }
    }

    results.append(result)

    print("LIQUIDATION_STRESS",
          json.dumps(result))

    path=P/(
        "phase28-stress-"+name
        +"-"+label+".json"
    )

    tmp=path.with_suffix(".tmp")
    tmp.write_text(json.dumps(details))
    tmp.replace(path)

target=P/"short200-phase28-liquidation-stress.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "results":results,
    "research_only":True,
    "isolated_margin_assumption":True,
    "historical_mark_high_verified":False,
    "exchange_maintenance_brackets_verified":False,
    "actual_liquidation_verified":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")

print("PORTFOLIOS",len(results))
print("TESTED_POSITIONS",sum(
    r["TESTED"] for r in results
))

for key in (
    "MISSING_PRICE_PATH",
    "MISSING_EXIT_PRICE",
    "REALIZED_LOSS_ABOVE_RISK",
    "LOSS_ABOVE_PLANNED_STOP"
):

    print(key,sum(
        r["COUNTS"].get(key,0)
        for r in results
    ))

for a in maintenance:

    for b in shocks:

        key=(
            "MMR_"+str(a)
            +"_MARK_SHOCK_"+str(b)
        )

        print(key,sum(
            r["STRESS_BREACHES"][key]
            for r in results
        ))

print("ACTUAL_LIQUIDATION_VERIFIED",False)
print("HISTORICAL_MARK_HIGH_VERIFIED",False)
print("MAINTENANCE_BRACKETS_VERIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)

print("\n=== PREVIOUS RECORD CANDIDATES ===")

old=json.load(open(
    P/"short200-phase10-failed-progress.json"
))

targets=[
    (174,60),
    (166,40),
    (163,37)
]

for tp,sl in targets:

    matches=[
        x for x in old
        if x["FULL"]["TP"]==tp
        and x["FULL"]["STOP"]==sl
    ]

    print("RECORD_MATCHES",tp,sl,len(matches))

    for x in sorted(
        matches,
        key=lambda x:x["FULL"]["NET"],
        reverse=True
    )[:3]:

        print(json.dumps(x))

print("SHORT200_PHASE28_COMPLETE")
