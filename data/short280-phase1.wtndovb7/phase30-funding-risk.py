import json,math
from pathlib import Path
from collections import Counter

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

print("=== SHORT200 PHASE30 FUNDING RISK ===")

source=P/"phase29-record-portfolios.py"
src=source.read_text()

marker='print("\\n=== VERIFIED RECORD PORTFOLIOS ===")'

assert src.count(marker)==1

env={"__name__":"__main__"}

exec(compile(
    src.split(marker)[0],
    str(source),"exec"
),env)

assert len(env["verified"])==3
assert not env["failed"]

ctx=env["ctx"]
ns=env["ns"]

rounded_positions=env["rounded_positions"]
rounded_rec=env["rounded_rec"]

models=[
    (name,geo,rounded_rec)
    for name,geo in ns["models"]
]

for name,base,guard,geo in env["verified"]:

    records=env["build"](
        geo,rounded_positions,
        rounded_rec,guard
    )

    models.append((name,geo,records))

assert len(models)==7

old={}

for filename in (
    "short200-phase27-rounded-replay.json",
    "short200-phase29-record-portfolios.json"
):

    data=json.load(open(P/filename))

    for r in data["results"]:

        old[r["MODEL"],r["SCENARIO"]]=r

assert len(old)==28

# Copy the existing rounded funding engine.
# Do not modify earlier source files.

function=env["env"]["function"]

def replace_once(a,b):

    global function

    assert function.count(a)==1,a

    function=function.replace(a,b)

replace_once(
    "def simulate_rounded(geo,scenario):",
    "def simulate_reserved(geo,scenario):"
)

replace_once(
    "            if unit_risk<=0:",
    """            price_unit_risk=unit_risk

            funding_unit_reserve=(
                entry*funding_reserve_rate
            )

            unit_risk+=funding_unit_reserve

            if unit_risk<=0:"""
)

replace_once(
    '                "risk":qty*unit_risk,',
    '''                "risk":qty*unit_risk,
                "price_risk":qty*price_unit_risk,
                "funding_risk_reserve":
                    qty*funding_unit_reserve,'''
)

exec(compile(
    function,"phase30-risk-engine","exec"
),ctx)

simulate=ctx["simulate_reserved"]

results=[]

for name,geo,records in models:

    ctx["positions"]=rounded_positions
    ctx["rec"]=records

    for scenario in ctx["scenarios"]:

        label=scenario[0]
        base=old[name,label]

        for reserve in (0.,.0025,.005):

            ctx["funding_reserve_rate"]=reserve

            r,ledger=simulate(geo,scenario)

            bps=round(reserve*10000)

            if reserve==0:

                assert all(
                    r[k]==base[k]
                    for k in r
                ),(name,label,"BASELINE_MISMATCH")

                print("BASELINE_PARITY",name,label)

            active={}
            errors=Counter()

            max_loss=0.
            max_risk=0.
            max_group=0.

            reserve_total=0.
            ledger_net=0.
            funding_net=0.

            for x in ledger:

                et=x["et"]
                symbol=x["symbol"]

                for sym in list(active):

                    if active[sym]["ct"]<=et:
                        del active[sym]

                if symbol in active:
                    errors["COIN_LOCK"]+=1

                active[symbol]=x

                equity=x["equity_before_entry"]

                risk=x["risk"]/equity

                group=sum(
                    a["risk"]
                    for a in active.values()
                )/equity

                max_risk=max(max_risk,risk)
                max_group=max(max_group,group)

                assert math.isclose(
                    x["risk"],
                    x["price_risk"]
                    +x["funding_risk_reserve"],
                    abs_tol=1e-7
                )

                if risk>.005+1e-8:
                    errors["ENTRY_RISK"]+=1

                if "RISK5" in label \
                   and group>.05+1e-8:

                    errors["GROUP_RISK"]+=1

                reserve_total+=(
                    x["funding_risk_reserve"]
                )

                q,reason=env["env"]["round_quantity"](
                    symbol,x["qty"],
                    min(x["entry"],x["raw"])
                )

                if reason is not None \
                   or not math.isclose(
                       q,x["qty"],rel_tol=1e-9
                   ):

                    errors["ORDER_GRID"]+=1

                if "realized_pnl" not in x:
                    continue

                pnl=x["realized_pnl"]

                ledger_net+=pnl

                funding_net+=x["funding_net"]

                loss=max(0.,-pnl)/equity

                max_loss=max(max_loss,loss)

                if loss>.005+1e-8:

                    errors["REALIZED_LOSS_ABOVE_05"]+=1

                    print("LOSS_DETAIL",json.dumps({
                        "model":name,
                        "scenario":label,
                        "reserve_bps":bps,
                        "symbol":symbol,
                        "key":x["key"],
                        "loss_pct":loss*100,
                        "funding_net":x["funding_net"]
                    }))

                if -pnl>x["risk"]+1e-7:
                    errors["LOSS_ABOVE_RESERVED_RISK"]+=1

            assert math.isclose(
                ledger_net,r["REALIZED_NET"],
                abs_tol=1e-6
            )

            if r["OPEN"]==0:

                assert math.isclose(
                    funding_net,r["NET_FUNDING"],
                    abs_tol=1e-6
                )

                assert math.isclose(
                    500+ledger_net,r["FINAL_EQUITY"],
                    abs_tol=1e-6
                )

            r.update({
                "MODEL":name,
                "RESERVE_BPS":bps,
                "RESERVE_TOTAL":
                    round(reserve_total,8),
                "MAX_ENTRY_RISK_PCT":
                    round(max_risk*100,6),
                "MAX_GROUP_RISK_PCT":
                    round(max_group*100,6),
                "MAX_REALIZED_LOSS_PCT":
                    round(max_loss*100,6),
                "DELTA_NET":round(
                    r["REALIZED_NET"]
                    -base["REALIZED_NET"],8
                ),
                "DELTA_TP":r["TP"]-base["TP"],
                "DELTA_STOP":r["STOP"]-base["STOP"],
                "DELTA_LOSING_TRADES":
                    r["LOSING_TRADES"]
                    -base["LOSING_TRADES"],
                "ERRORS":dict(errors)
            })

            results.append(r)

            print("RESERVE_RESULT",json.dumps(r))

            target=P/(
                "phase30-ledger-"+name
                +"-"+label
                +"-R"+str(bps)+".json"
            )

            tmp=target.with_suffix(".tmp")
            tmp.write_text(json.dumps(ledger))
            tmp.replace(target)

assert len(results)==84

controlled=[
    r for r in results
    if r["MAX_DAILY_LOSS_PCT"]<=3
    and r["MAX_DRAWDOWN_PCT"]<=10
    and not any(
        r["ERRORS"].get(k,0)
        for k in (
            "ENTRY_RISK",
            "GROUP_RISK",
            "COIN_LOCK",
            "ORDER_GRID",
            "REALIZED_LOSS_ABOVE_05"
        )
    )
]

print("\n=== RESERVE COMPARISON ===")

for bps in (0,25,50):

    rows=[
        r for r in results
        if r["RESERVE_BPS"]==bps
    ]

    eligible=[
        r for r in controlled
        if r["RESERVE_BPS"]==bps
    ]

    print("RESERVE_SUMMARY",json.dumps({
        "bps":bps,
        "scenarios":len(rows),
        "controlled":len(eligible),
        "realized_loss_violations":sum(
            r["ERRORS"].get(
                "REALIZED_LOSS_ABOVE_05",0
            ) for r in rows
        ),
        "reserved_risk_overruns":sum(
            r["ERRORS"].get(
                "LOSS_ABOVE_RESERVED_RISK",0
            ) for r in rows
        )
    }))

    if eligible:

        best=max(
            eligible,
            key=lambda r:r["FINAL_EQUITY"]
        )

        print("BEST_RESERVE",json.dumps(best))

print("\n=== BEST RISK CONTROLLED PORTFOLIOS ===")

for r in sorted(
    controlled,
    key=lambda r:r["FINAL_EQUITY"],
    reverse=True
)[:10]:

    print(json.dumps(r))

target=P/"short200-phase30-funding-risk.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "results":results,
    "research_only":True,
    "funding_reserve_bps":[0,25,50],
    "future_funding_used_for_sizing":False,
    "historical_rules_verified":False,
    "liquidation_verified":False,
    "independent_holdout":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("MODELS",7)
print("BASELINE_PARITY",28)
print("SCENARIOS",len(results))
print("CONTROLLED_SCENARIOS",len(controlled))

print("MIN200_WIN80",sum(
    r["TP_STOP_CLOSED"]>=200
    and r["WIN_RATE"]>=80
    for r in results
))

print("MIN200_WIN85",sum(
    r["TP_STOP_CLOSED"]>=200
    and r["WIN_RATE"]>=85
    for r in results
))

print("FUTURE_FUNDING_USED_FOR_SIZING",False)
print("FUNDING_INCLUDED",True)
print("DYNAMIC_EQUITY_INCLUDED",True)
print("LIQUIDATION_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE30_COMPLETE")
