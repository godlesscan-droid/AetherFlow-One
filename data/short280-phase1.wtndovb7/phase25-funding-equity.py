import json,math
from pathlib import Path
from collections import defaultdict

P=Path("data/short280-phase1.wtndovb7")
CACHE=P/"phase24-full-funding-history"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

audit=json.load(open(
    P/"short200-phase24-full-funding-audit.json"
))

assert audit["candidate_replay_ready"] is True

for key in (
    "remaining","empty","interval_issues",
    "overlap_mismatch","coverage_review"
):
    assert not audit[key]

previous=json.load(open(
    P/"short200-phase19-dynamic-equity.json"
))

attribution=json.load(open(
    P/"short200-phase23-funding-attribution.json"
))

old={
    (r["MODEL"],r["SCENARIO"]):r
    for r in previous["results"]
}

old_funding={
    (r["MODEL"],r["SCENARIO"]):r
    for r in attribution["results"]
}

assert len(old)==len(old_funding)==16

history={}
payments=defaultdict(list)

for path in sorted(CACHE.glob("*.json")):

    x=json.load(open(path))
    symbol=x["symbol"]

    assert x["exchange"]=="BINANCE_FUTURES"
    assert x["start_ms"]==audit["start_ms"]
    assert x["end_ms"]==audit["end_ms"]
    assert not x["interval_issues"]

    assert symbol not in history

    rows=x["records"]
    assert rows

    times=[r["funding_time_ms"] for r in rows]

    assert times==sorted(set(times))

    history[symbol]=rows

    for r in rows:

        ms=r["funding_time_ms"]

        assert math.isfinite(r["rate"])
        assert math.isfinite(r["mark_price"])
        assert r["mark_price"]>0

        # First minute at or after settlement.
        minute=((ms+59999)//60000)*60

        payments[minute].append((symbol,r))

assert len(history)==196
assert sum(map(len,history.values()))==4158

print("=== SHORT200 PHASE25 FUNDING EQUITY ===")
print("FUNDING_SYMBOLS",len(history))
print("FUNDING_RECORDS",4158)

print("\n=== FIXED LEDGER PARITY ===")

for (name,scenario),r in old_funding.items():

    ledger=json.load(open(
        P/("phase19-ledger-"+name
           +"-"+scenario+".json")
    ))

    total=0.

    for x in ledger:

        for f in history[x["symbol"]]:

            t=f["funding_time_ms"]

            if x["et"]*1000<=t<x["ct"]*1000:

                total+=(
                    x["qty"]
                    *f["mark_price"]
                    *f["rate"]
                )

    assert math.isclose(
        total,r["NET_FUNDING"],
        abs_tol=1e-6
    )

    print("FUNDING_PARITY",name,scenario,total)

source=P/"phase19-dynamic-equity.py"
src=source.read_text()

marker="\nresults=[]\n"
assert src.count(marker)==1

prefix=src.split(marker)[0]

ctx={"__name__":"__main__"}

exec(compile(prefix,str(source),"exec"),ctx)

base_simulate=ctx["simulate"]

ns=ctx["ns"]

assert set(ns["symbols"])==set(history)

print("\n=== BASELINE EQUITY PARITY ===")

for name,geo in ns["models"]:

    for scenario in ctx["scenarios"]:

        r,ledger=base_simulate(geo,scenario)

        expected=dict(old[name,scenario[0]])
        expected.pop("MODEL")

        assert r==expected,(
            name,scenario[0],
            "BASELINE_MISMATCH"
        )

        print("EQUITY_PARITY",name,scenario[0])

print("BASELINE_SCENARIOS_VERIFIED",16)

# Create a separate funding-aware function.
# Original source and result files remain unchanged.

function=prefix[
    prefix.index("def simulate(geo,scenario):"):
]

def replace_once(a,b):

    global function

    assert function.count(a)==1,a

    function=function.replace(a,b)

replace_once(
    "def simulate(geo,scenario):",
    "def simulate_funded(geo,scenario):"
)

replace_once(
    "    closed=[]",
    """    closed=[]
    funding_income=0.
    funding_expense=0.
    funding_count=0
    boundary_count=0

    def apply_funding(t,exact):

        nonlocal cash
        nonlocal funding_income,funding_expense
        nonlocal funding_count,boundary_count

        for sym,f in funding_payments.get(t,[]):

            ms=f["funding_time_ms"]

            if (ms==t*1000)!=exact:
                continue

            x=active.get(sym)

            if x is None:
                continue

            if not x["et"]*1000<=ms<x["ct"]*1000:
                continue

            amount=(
                x["qty"]
                *f["mark_price"]
                *f["rate"]
            )

            cash+=amount
            x["funding_net"]+=amount

            funding_income+=max(amount,0.)
            funding_expense+=max(-amount,0.)
            funding_count+=1

            if (
                abs(ms-x["et"]*1000)<=60000
                or abs(ms-x["ct"]*1000)<=60000
            ):
                boundary_count+=1

            x["funding_events"].append({
                "funding_time_ms":ms,
                "mark_price":f["mark_price"],
                "rate":f["rate"],
                "amount":amount
            })
"""
)

replace_once(
    "        # Process confirmed simulated exits.",
    """        # Apply settlements between minute boundaries.
        apply_funding(t,False)

        # Process confirmed simulated exits."""
)

replace_once(
    "            closed.append(pnl)",
    """            closed.append(
                pnl+x["funding_net"]
            )"""
)

replace_once(
    '            x["realized_pnl"]=pnl',
    '''            x["trade_pnl_ex_funding"]=pnl
            x["realized_pnl"]=(
                pnl+x["funding_net"]
            )'''
)

replace_once(
    '                "entry_fee":entry_fee,',
    '''                "entry_fee":entry_fee,
                "funding_net":0.,
                "funding_events":[],'''
)

replace_once(
    "        last_equity=observe(t)[0]",
    """        # At an exact minute boundary:
        # exits first, entries second, funding third.
        apply_funding(t,True)

        last_equity=observe(t)[0]"""
)

replace_once(
    '        "REALIZED_NET":round(sum(closed),8),',
    '''        "REALIZED_NET":round(sum(closed),8),
        "FUNDING_INCOME":round(funding_income,8),
        "FUNDING_EXPENSE":round(funding_expense,8),
        "NET_FUNDING":round(
            funding_income-funding_expense,8
        ),
        "FUNDING_PAYMENTS":funding_count,
        "INCLUDED_BOUNDARY_EVENTS":boundary_count,'''
)

replace_once(
    "    return result,ledger",
    """    expected_cash=(
        500.+sum(closed)+sum(
            x["funding_net"]-x["entry_fee"]
            for x in active.values()
        )
    )

    assert math.isclose(
        cash,expected_cash,abs_tol=1e-6
    )

    assert math.isclose(
        sum(x["funding_net"] for x in ledger),
        funding_income-funding_expense,
        abs_tol=1e-6
    )

    if not active:

        assert math.isclose(
            equity,500.+sum(closed),
            abs_tol=1e-6
        )

    return result,ledger"""
)

ctx["funding_payments"]=payments

exec(compile(
    function,"phase25-funded-engine","exec"
),ctx)

simulate=ctx["simulate_funded"]

results=[]

print("\n=== DYNAMIC FUNDING RESULTS ===")

for name,geo in ns["models"]:

    for scenario in ctx["scenarios"]:

        label=scenario[0]

        r,ledger=simulate(geo,scenario)

        base=old[name,label]

        r["MODEL"]=name

        r["PREVIOUS_NET"]=base["REALIZED_NET"]

        r["FIXED_LEDGER_NET_AFTER_FUNDING"]=(
            old_funding[name,label]["NET_AFTER_FUNDING"]
        )

        r["DELTA_EQUITY"]=round(
            r["FINAL_EQUITY"]
            -base["FINAL_EQUITY"],8
        )

        r["DELTA_TP"]=r["TP"]-base["TP"]
        r["DELTA_STOP"]=r["STOP"]-base["STOP"]

        r["DELTA_ENTERED"]=(
            r["COUNTS"]["ENTERED"]
            -base["COUNTS"]["ENTERED"]
        )

        r["DELTA_DRAWDOWN_PCT"]=round(
            r["MAX_DRAWDOWN_PCT"]
            -base["MAX_DRAWDOWN_PCT"],6
        )

        results.append(r)

        print("FUNDED_PORTFOLIO",json.dumps(r))

        target=P/(
            "phase25-ledger-"+name
            +"-"+label+".json"
        )

        tmp=target.with_suffix(".tmp")
        tmp.write_text(json.dumps(ledger))
        tmp.replace(target)

print("\n=== BEST FUNDED EQUITY ===")

for r in sorted(
    results,key=lambda r:r["FINAL_EQUITY"],
    reverse=True
)[:6]:

    print(json.dumps(r))

print("\n=== RISK CONTROLLED CANDIDATES ===")

controlled=[
    r for r in results
    if r["MAX_DAILY_LOSS_PCT"]<=3
    and r["MAX_DRAWDOWN_PCT"]<=10
]

for r in sorted(
    controlled,
    key=lambda r:r["FINAL_EQUITY"],
    reverse=True
)[:6]:

    print(json.dumps(r))

target=P/"short200-phase25-funding-equity.json"
tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "results":results,
    "research_only":True,
    "funding_applied_during_simulation":True,
    "funding_symbols":196,
    "funding_records":4158,
    "minute_boundary_accounting":True,
    "full_history_proven":False,
    "liquidation_verified":False,
    "independent_holdout":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("BASELINE_PARITY",16)
print("FUNDED_SCENARIOS",len(results))
print("RISK_CONTROLLED_SCENARIOS",len(controlled))
print("PROFITABLE_SCENARIOS",sum(
    r["FINAL_EQUITY"]>500 for r in results
))
print("FUNDING_APPLIED_TO_EQUITY",True)
print("DYNAMIC_POSITION_SIZING",True)
print("CASH_RECONCILED",True)
print("FULL_HISTORY_PROVEN",False)
print("LIQUIDATION_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE25_COMPLETE")
