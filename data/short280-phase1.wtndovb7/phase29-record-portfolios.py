import json,math
from pathlib import Path
from collections import Counter,defaultdict

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

print("=== SHORT200 PHASE29 RECORD PORTFOLIOS ===")

source=P/"phase27-rounded-replay.py"
src=source.read_text()

marker="\nresults=[]\n"
assert src.count(marker)==1

env={"__name__":"__main__"}

exec(compile(
    src.split(marker)[0],
    str(source),"exec"
),env)

ctx=env["ctx"]
ns=env["ns"]
core=ns["core"]

original_positions=env["original_positions"]
original_rec=env["original_rec"]

rounded_positions=env["rounded_positions"]
rounded_rec=env["rounded_rec"]

models=dict(ns["models"])

execute=ns["execute"]
report=ns["report"]

assert len(original_rec)==1005
assert len(rounded_rec)==1005

previous=json.load(open(
    P/"short200-phase10-failed-progress.json"
))

targets=[
    ("RECORD_174_60","2R_MODEL_4",
     (240,.25,.5),174,60),

    ("RECORD_166_40","2R_MODEL_4",
     (60,.5,.75),166,40),

    ("RECORD_163_37","2R_MODEL_18",
     (60,.5,.75),163,37)
]

def guard_replay(i,j,geometry,outcome,guard):

    st,pnl,et,ct=outcome
    age,peak_max,adverse_min=guard

    h=ns["history"](ns["symbols"][i])

    entry=geometry["entry"]
    stop=geometry["stop"]
    target=geometry["target"]
    qty=geometry["qty"]

    risk=stop-entry
    assert risk>0

    if st in (10,11,12):
        last=ct-60

    elif st in (1,2,3):
        last=ct-60

    else:
        last=ns["END"]-60

    candles=[]

    for t in range(et,last+60,60):

        b=h.get(t)

        if b is None:
            last=t-60
            break

        known=max(
            t+60,float(b["receipt"])
        )

        candles.append((
            known,t,float(b["c"])
        ))

    peak=0.
    latest=-1

    for known,t,close in sorted(candles):

        if t<=latest:
            continue

        latest=t

        favorable=(entry-close)/risk
        adverse=(close-entry)/risk

        peak=max(peak,favorable)

        if known-et<age*60:
            continue

        if peak>peak_max:
            continue

        if adverse<adverse_min:
            continue

        fill=(int(known)//60+1)*60

        if fill>last:
            break

        if fill not in h:
            break

        raw=h[fill]["o"]

        def net(price):
            return qty*(
                entry-price
                -core.FEE*(entry+price)
            )

        if raw>=stop:

            return (
                2,net(raw*(1+core.SLIP)),
                et,fill+60
            )

        if raw<=target:

            return (
                1,net(target*(1+core.SLIP)),
                et,fill+60
            )

        value=net(raw*(1+core.SLIP))

        status=10 if value>1e-9 else (
            11 if value<-1e-9 else 12
        )

        return status,value,et,fill

    return outcome

def build(geo,positions,records,guard):

    out=dict(records)

    for i,j in enumerate(geo):

        if (i,j) not in records:
            continue

        out[i,j]=guard_replay(
            i,j,positions[i,j],
            records[i,j],guard
        )

    return out

def compare(actual,expected):

    fields=(
        "TP","STOP",
        "EARLY_PROFIT","EARLY_LOSS",
        "TP_STOP_CLOSED","ALL_CLOSED"
    )

    return (
        all(actual[k]==expected[k]
            for k in fields)
        and math.isclose(
            actual["NET"],
            expected["NET"],
            abs_tol=1e-5
        )
    )

print("\n=== RECORD REPRODUCTION ===")

verified=[]
failed=[]

for name,base,guard,tp,sl in targets:

    geo=models[base]

    matches=[
        r for r in previous
        if r["MODEL"]==base
        and tuple(r["GUARD"] or [])==guard
        and r["FULL"]["TP"]==tp
        and r["FULL"]["STOP"]==sl
    ]

    assert len(matches)==1

    expected=matches[0]

    records=build(
        geo,original_positions,
        original_rec,guard
    )

    ns["rec"]=records

    rows=execute(geo,set())

    full=report(rows)

    train=report(
        execute(geo,set(),True)
    )

    forward=report({
        i:r for i,r in rows.items()
        if not ns["train"][i]
    })

    ok=(
        compare(full,expected["FULL"])
        and compare(train,expected["TRAIN"])
        and compare(forward,expected["FORWARD"])
    )

    print("RECORD_PARITY",name,ok)

    print("REPRODUCED",json.dumps({
        "MODEL":name,
        "FULL":full,
        "TRAIN":train,
        "FORWARD":forward
    }))

    if ok:

        verified.append((
            name,base,guard,geo
        ))

    else:

        failed.append(name)

        print("EXPECTED_RECORD",
              json.dumps(expected))

ns["rec"]=original_rec

print("\n=== FUNDING LOSS ROOT CAUSE ===")

violations=[]

for path in sorted(
    P.glob("phase27-ledger-*.json")
):

    ledger=json.load(open(path))

    for x in ledger:

        equity=x["equity_before_entry"]

        price_loss=max(
            0.,-x["trade_pnl_ex_funding"]
        )

        total_loss=max(
            0.,-x["realized_pnl"]
        )

        if total_loss/equity<=.005+1e-10:
            continue

        item={
            "ledger":path.name,
            "key":x["key"],
            "symbol":x["symbol"],
            "equity":equity,
            "price_loss":price_loss,
            "funding_net":x["funding_net"],
            "total_loss":total_loss,
            "loss_pct":
                100*total_loss/equity,
            "funding_events":x["funding_events"]
        }

        violations.append(item)

        print("LOSS_DETAIL",
              json.dumps(item))

print("LOSS_RECORDS",len(violations))

print("UNIQUE_LOSS_KEYS",len({
    x["key"] for x in violations
}))

print("\n=== VERIFIED RECORD PORTFOLIOS ===")

simulate=ctx["simulate_rounded"]

results=[]

for name,base,guard,geo in verified:

    ctx["positions"]=rounded_positions

    ctx["rec"]=build(
        geo,rounded_positions,
        rounded_rec,guard
    )

    for scenario in ctx["scenarios"]:

        r,ledger=simulate(geo,scenario)

        label=scenario[0]

        r["MODEL"]=name
        r["BASE_MODEL"]=base
        r["GUARD"]=guard

        risk_errors=0
        group_errors=0
        coin_errors=0
        order_errors=0
        loss_errors=0

        active={}

        for x in ledger:

            et=x["et"]

            for sym in list(active):

                if active[sym]["ct"]<=et:
                    del active[sym]

            sym=x["symbol"]

            if sym in active:
                coin_errors+=1

            active[sym]=x

            equity=x["equity_before_entry"]

            if x["risk"]/equity>.005+1e-8:
                risk_errors+=1

            group=sum(
                a["risk"]
                for a in active.values()
            )/equity

            if "RISK5" in label \
               and group>.05+1e-8:

                group_errors+=1

            q,reason=env["round_quantity"](
                sym,x["qty"],
                min(x["entry"],x["raw"])
            )

            if reason is not None \
               or not math.isclose(
                   q,x["qty"],rel_tol=1e-9
               ):

                order_errors+=1

            realized=x.get("realized_pnl")

            if realized is not None:

                if -realized/equity>.005+1e-8:
                    loss_errors+=1

        r["TRADE_RISK_VIOLATIONS"]=risk_errors
        r["GROUP_RISK_VIOLATIONS"]=group_errors
        r["COIN_LOCK_VIOLATIONS"]=coin_errors
        r["ORDER_GRID_VIOLATIONS"]=order_errors
        r["REALIZED_LOSS_ABOVE_RISK"]=loss_errors

        results.append(r)

        print("RECORD_PORTFOLIO",
              json.dumps(r))

        target=P/(
            "phase29-ledger-"+name
            +"-"+label+".json"
        )

        tmp=target.with_suffix(".tmp")
        tmp.write_text(json.dumps(ledger))
        tmp.replace(target)

ctx["rec"]=rounded_rec

controlled=[
    r for r in results
    if r["MAX_DAILY_LOSS_PCT"]<=3
    and r["MAX_DRAWDOWN_PCT"]<=10
    and not any(r[k] for k in (
        "TRADE_RISK_VIOLATIONS",
        "GROUP_RISK_VIOLATIONS",
        "COIN_LOCK_VIOLATIONS",
        "ORDER_GRID_VIOLATIONS"
    ))
]

print("\n=== BEST CONTROLLED RECORDS ===")

for r in sorted(
    controlled,
    key=lambda r:r["FINAL_EQUITY"],
    reverse=True
):

    print(json.dumps(r))

target=P/"short200-phase29-record-portfolios.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "results":results,
    "verified":[x[0] for x in verified],
    "failed":failed,
    "loss_details":violations,
    "research_only":True,
    "exact_old_source_verified":False,
    "historical_rules_verified":False,
    "liquidation_verified":False,
    "independent_holdout":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("RECORD_PARITY",len(verified),"/ 3")
print("PARITY_FAILED",failed)
print("PORTFOLIO_SCENARIOS",len(results))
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

print("FUNDING_INCLUDED",True)
print("DYNAMIC_EQUITY_INCLUDED",True)
print("PRICE_QUANTITY_ROUNDING",True)
print("EXACT_OLD_SOURCE_VERIFIED",False)
print("LIQUIDATION_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE29_COMPLETE")
