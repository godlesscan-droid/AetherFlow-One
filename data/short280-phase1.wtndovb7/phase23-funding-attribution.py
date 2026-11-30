import json,math
from pathlib import Path
from collections import Counter

P=Path("data/short280-phase1.wtndovb7")
CACHE=P/"phase22-funding-history"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

audit=json.load(open(
    P/"short200-phase22-funding-audit.json"
))

assert not audit["remaining"]
assert not audit["empty"]
assert not audit["unbracketed"]

data=json.load(open(
    P/"short200-phase19-dynamic-equity.json"
))

assert len(data["results"])==16

hist={}
intervals=Counter()
variable=[]
issues=[]

print("=== SHORT200 PHASE23 FUNDING ATTRIBUTION ===")

for path in sorted(CACHE.glob("*.json")):

    x=json.load(open(path))
    symbol=x["symbol"]

    assert x["exchange"]=="BINANCE_FUTURES"
    assert x["start_ms"]==audit["start_ms"]
    assert x["end_ms"]==audit["end_ms"]

    assert x["source"]==(
        "https://fapi.binance.com/fapi/v1/fundingRate"
    )

    records=x["records"]
    raw=x["raw_response"]

    assert records
    assert len(records)==len(raw)
    assert symbol not in hist

    market=symbol.removesuffix(
        "-PERP"
    ).replace("-","")

    raw_map={}

    for r in raw:

        assert r["symbol"]==market

        t=int(r["fundingTime"])

        assert t not in raw_map

        raw_map[t]=(
            float(r["fundingRate"]),
            float(r["markPrice"])
        )

    previous=None
    gaps=set()

    for r in records:

        t=r["funding_time_ms"]
        rate=r["rate"]
        mark=r["mark_price"]

        assert math.isfinite(rate)
        assert math.isfinite(mark)
        assert mark>0

        assert raw_map[t]==(rate,mark)

        if previous is not None:

            assert t>previous

            gap=round((t-previous)/3600000)

            error=abs(
                t-previous-gap*3600000
            )

            if gap not in (1,2,4,8) or error>5000:

                issues.append({
                    "symbol":symbol,
                    "previous":previous,
                    "current":t,
                    "gap_hours":gap,
                    "error_ms":error
                })

            gaps.add(gap)

        previous=t

    for gap in gaps:
        intervals[gap]+=1

    if len(gaps)>1:
        variable.append(symbol)

    hist[symbol]=records

assert len(hist)==170
assert sum(map(len,hist.values()))==2868

print("SYMBOLS_VERIFIED",len(hist))
print("RECORDS_VERIFIED",2868)
print("INTERVAL_COUNTS",dict(intervals))
print("VARIABLE_INTERVAL_SYMBOLS",variable)
print("INTERVAL_ANOMALIES",json.dumps(issues))

assert not issues

results=[]

for r in data["results"]:

    name=r["MODEL"]
    scenario=r["SCENARIO"]

    ledger=json.load(open(
        P/("phase19-ledger-"+name
           +"-"+scenario+".json")
    ))

    assert len(ledger)==r["ALL_CLOSED"]

    income=0.
    expense=0.
    lower=0.
    upper=0.

    counts=Counter()
    details=[]

    for x in ledger:

        symbol=x["symbol"]

        et=int(x["et"])*1000
        ct=int(x["ct"])*1000

        qty=float(x["qty"])

        assert qty>0
        assert ct>=et

        records=hist[symbol]

        assert records[0]["funding_time_ms"]<et
        assert records[-1]["funding_time_ms"]>ct

        trade_net=0.
        trade_events=[]

        for f in records:

            t=f["funding_time_ms"]

            if not et-60000<=t<=ct+60000:
                continue

            amount=(
                qty*f["mark_price"]*f["rate"]
            )

            nominal=et<=t<ct

            boundary=(
                abs(t-et)<=60000
                or abs(t-ct)<=60000
            )

            if not nominal and not boundary:
                continue

            if nominal:

                counts["PAYMENTS"]+=1

                income+=max(amount,0.)
                expense+=max(-amount,0.)

                trade_net+=amount

            if boundary:

                counts["BOUNDARY_EVENTS"]+=1

                lower+=min(amount,0.)
                upper+=max(amount,0.)

            elif nominal:

                lower+=amount
                upper+=amount

            trade_events.append({
                "funding_time_ms":t,
                "rate":f["rate"],
                "mark_price":f["mark_price"],
                "amount":amount,
                "included":nominal,
                "boundary_uncertain":boundary
            })

        if any(e["included"] for e in trade_events):
            counts["TRADES_WITH_FUNDING"]+=1

        details.append({
            "key":x["key"],
            "symbol":symbol,
            "funding_net":trade_net,
            "events":trade_events
        })

    funding=income-expense
    net=r["REALIZED_NET"]

    assert lower-1e-8<=funding<=upper+1e-8

    result={
        "MODEL":name,
        "SCENARIO":scenario,
        "TP":r["TP"],
        "STOP":r["STOP"],
        "NET_BEFORE_FUNDING":net,
        "FUNDING_INCOME":round(income,8),
        "FUNDING_EXPENSE":round(expense,8),
        "NET_FUNDING":round(funding,8),
        "NET_AFTER_FUNDING":round(net+funding,8),
        "BALANCE_AFTER_FUNDING":
            round(500+net+funding,8),
        "BOUNDARY_LOW_NET":round(net+lower,8),
        "BOUNDARY_HIGH_NET":round(net+upper,8),
        "PAYMENTS":counts["PAYMENTS"],
        "TRADES_WITH_FUNDING":
            counts["TRADES_WITH_FUNDING"],
        "BOUNDARY_EVENTS":
            counts["BOUNDARY_EVENTS"]
    }

    results.append(result)

    print("FUNDING_RESULT",json.dumps(result))

    path=P/(
        "phase23-funding-ledger-"+name
        +"-"+scenario+".json"
    )

    tmp=path.with_suffix(".tmp")
    tmp.write_text(json.dumps(details))
    tmp.replace(path)

print("\n=== BEST FUNDING ADJUSTED MODELS ===")

for r in sorted(
    results,
    key=lambda r:r["NET_AFTER_FUNDING"],
    reverse=True
)[:6]:

    print(json.dumps(r))

print("\n=== DYNAMIC REPLAY COVERAGE ===")

price_audit=json.load(open(
    P/"short200-phase7-cache-audit.json"
))

all_symbols=set(price_audit["symbols"])

missing=sorted(all_symbols-set(hist))

print("PRICE_SYMBOLS",len(all_symbols))
print("FUNDING_SYMBOLS",len(hist))
print("ADDITIONAL_SYMBOLS_REQUIRED",len(missing))
print("MISSING_SYMBOLS",json.dumps(missing))

print("PRICE_HISTORY_END",price_audit["end"])
print("FUNDING_HISTORY_END_MS",audit["end_ms"])

target=P/"short200-phase23-funding-attribution.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "results":results,
    "missing_symbols":missing,
    "interval_anomalies":issues,
    "research_only":True,
    "settled_rates_used":True,
    "fixed_ledger_attribution":True,
    "dynamic_funding_replay":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("PORTFOLIOS",len(results))
print("FUNDING_RECORDS_VERIFIED",2868)
print("FIXED_LEDGER_FUNDING_APPLIED",True)
print("DYNAMIC_EQUITY_REPLAYED",False)
print("FULL_HISTORY_PROVEN",False)
print("ACTUAL_ACCOUNT_PAYMENT_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE23_COMPLETE")
