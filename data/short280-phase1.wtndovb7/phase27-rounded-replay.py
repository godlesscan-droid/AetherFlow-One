import json,math,bisect
from pathlib import Path
from decimal import Decimal,ROUND_FLOOR
from collections import Counter

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

print("=== SHORT200 PHASE27 ROUNDED REPLAY ===")

source=P/"phase25-funding-equity.py"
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

original_positions=ctx["positions"]
original_rec=ctx["rec"]

previous=json.load(open(
    P/"short200-phase25-funding-equity.json"
))

old={
    (r["MODEL"],r["SCENARIO"]):r
    for r in previous["results"]
}

assert len(old)==16
assert len(original_positions)==1005

snapshot=json.load(open(
    P/"phase26-exchange-rules.json"
))

markets={
    x["symbol"]:x
    for x in snapshot["response"]["symbols"]
}

def dec(x):
    return Decimal(str(x))

def market_name(symbol):
    return symbol.removesuffix(
        "-PERP"
    ).replace("-","")

def floor_step(x,step):

    assert step>0

    return (
        x/step
    ).to_integral_value(
        rounding=ROUND_FLOOR
    )*step

def filters(symbol):

    m=markets[market_name(symbol)]

    if (
        m.get("status")!="TRADING"
        or m.get("contractType")!="PERPETUAL"
        or m.get("quoteAsset")!="USDT"
        or m.get("marginAsset")!="USDT"
    ):
        return None

    return {
        x["filterType"]:x
        for x in m["filters"]
    }

def quantity_grid(f):

    lots=[
        f["MARKET_LOT_SIZE"],
        f["LOT_SIZE"]
    ]

    steps=[
        dec(x["stepSize"])
        for x in lots
        if dec(x["stepSize"])>0
    ]

    if not steps:
        return None

    precision=max(
        max(0,-x.as_tuple().exponent)
        for x in steps
    )

    factor=10**precision

    step=Decimal(math.lcm(*[
        int(x*factor) for x in steps
    ]))/factor

    minimum=max(
        dec(x["minQty"]) for x in lots
    )

    maximum=min(
        dec(x["maxQty"]) for x in lots
    )

    return minimum,maximum,step

def round_quantity(symbol,qty,price):

    f=filters(symbol)

    if f is None:
        return 0.,"CONTRACT"

    grid=quantity_grid(f)

    if grid is None:
        return 0.,"GRID"

    minimum,maximum,step=grid

    q=floor_step(
        min(dec(qty),maximum),step
    )

    if q<=0 or q<minimum:
        return 0.,"MIN_QTY"

    for kind in (
        "MARKET_LOT_SIZE","LOT_SIZE"
    ):

        lot=f[kind]
        s=dec(lot["stepSize"])
        low=dec(lot["minQty"])

        if s>0 and (q-low)%s!=0:
            return 0.,"GRID_ALIGNMENT"

    notional=dec(
        f["MIN_NOTIONAL"]["notional"]
    )

    if q*dec(price)<notional:
        return 0.,"MIN_NOTIONAL"

    return float(q),None

def replay(i,j,geometry):

    symbol=ns["symbols"][i]
    h=ns["history"](symbol)

    raw=geometry["raw"]
    entry=geometry["entry"]
    stop=geometry["stop"]
    target=geometry["target"]
    qty=geometry["qty"]

    et=int(ns["E"][i,j])
    END=ns["END"]

    p=core.position({
        "sign":-1,
        "stop":stop,
        "target":target
    },raw,500.,et)

    if p is None:
        return None

    assert math.isclose(
        p["entry"],entry,rel_tol=1e-10
    )

    p["qty"]=qty

    def net(price):
        return qty*(
            entry-price
            -core.FEE*(entry+price)
        )

    natural=(0,0.,et,END)
    last=et-60

    for t in range(et,END,60):

        b=h.get(t)

        if b is None:

            natural=(4,0.,et,END)
            break

        last=t

        result=core.exit_bar(p,b,"S0")

        if result is not None:

            reason,price,amb=result

            st=3 if amb else (
                1 if reason=="TP" else 2
            )

            natural=(st,net(price),et,t+60)
            break

    times=ns["event_times"]
    events=ns["events"]

    for t in times[
        bisect.bisect_left(times,et):
    ]:

        if t>last:
            break

        if events[t]<et:
            continue

        price=h[t]["o"]

        if price>=stop:

            return (
                2,net(price*(1+core.SLIP)),
                et,t+60
            )

        if price<=target:

            return (
                1,net(target*(1+core.SLIP)),
                et,t+60
            )

        pnl=net(price*(1+core.SLIP))

        st=10 if pnl>1e-9 else (
            11 if pnl<-1e-9 else 12
        )

        return st,pnl,et,t

    return natural

print("\n=== ORIGINAL REPLAY PARITY ===")

rounded_positions={}
rounded_rec={}

changes=Counter()
ratios=[]

for n,((i,j),base) in enumerate(
    original_positions.items(),1
):

    old_result=original_rec[i,j]

    check=replay(i,j,base)

    assert check is not None
    assert check[0]==old_result[0]
    assert check[2:]==old_result[2:]

    assert math.isclose(
        check[1],old_result[1],
        abs_tol=1e-6
    )

    symbol=ns["symbols"][i]

    f=filters(symbol)

    if f is None:

        changes["CONTRACT_REJECT"]+=1
        continue

    pf=f["PRICE_FILTER"]

    tick=dec(pf["tickSize"])
    low=dec(pf["minPrice"])
    high=dec(pf["maxPrice"])

    if tick<=0:

        changes["PRICE_GRID_REJECT"]+=1
        continue

    entry=dec(base["entry"])
    stop=floor_step(dec(base["stop"]),tick)
    target=floor_step(dec(base["target"]),tick)

    if not (
        target>0 and target<entry<stop
        and target>=low and stop>=low
        and (high==0 or stop<=high)
        and (stop-low)%tick==0
        and (target-low)%tick==0
    ):

        changes["INVALID_ROUNDED_GEOMETRY"]+=1
        continue

    ratio=float(
        (entry-target)/(stop-entry)
    )

    if math.isclose(
        ns["policies"][j][2],2.
    ):

        assert ratio>=2.-1e-8
        ratios.append(ratio)

    geometry=dict(base)

    geometry.update({
        "stop":float(stop),
        "target":float(target),
        "rounded_rr":ratio
    })

    result=replay(i,j,geometry)

    if result is None:

        changes["POSITION_REJECT"]+=1
        continue

    rounded_positions[i,j]=geometry
    rounded_rec[i,j]=result

    if result[0]!=old_result[0]:

        changes["OUTCOME_CHANGED"]+=1

        changes[
            str(old_result[0])
            +"_TO_"+str(result[0])
        ]+=1

    if n%200==0:
        print("REPLAY_PROGRESS",n,1005)

print("ORIGINAL_PAIRS_VERIFIED",1005)
print("ROUNDED_PAIRS",len(rounded_rec))
print("GEOMETRY_CHANGES",dict(changes))

print("2R_GEOMETRY_COUNT",len(ratios))

if ratios:

    print("2R_MIN",min(ratios))
    print("2R_MAX",max(ratios))
    print("2R_MEAN",sum(ratios)/len(ratios))

    print("2R_WITHIN_0_01",sum(
        abs(v-2.)<=.01 for v in ratios
    ))

# Use the existing funding-aware engine,
# with rounded geometry and quantity.

function=env["function"]

needle="            scale=qty/base[\"qty\"]"

assert function.count(needle)==1

function=function.replace(
    "def simulate_funded(geo,scenario):",
    "def simulate_rounded(geo,scenario):"
)

function=function.replace(
    needle,
    '''            qty,reason=round_quantity(
                sym,qty,min(raw,entry)
            )

            if reason is not None:
                counts["EXCHANGE_"+reason]+=1
                continue

            scale=qty/base["qty"]'''
)

ctx["positions"]=rounded_positions
ctx["rec"]=rounded_rec
ctx["round_quantity"]=round_quantity

exec(compile(
    function,"phase27-rounded-engine","exec"
),ctx)

simulate=ctx["simulate_rounded"]

results=[]

print("\n=== ROUNDED PORTFOLIO RESULTS ===")

for name,geo in ns["models"]:

    for scenario in ctx["scenarios"]:

        r,ledger=simulate(geo,scenario)
        label=scenario[0]

        base=old[name,label]

        r["MODEL"]=name

        r["PREVIOUS_NET"]=base["REALIZED_NET"]

        r["DELTA_EQUITY"]=round(
            r["FINAL_EQUITY"]
            -base["FINAL_EQUITY"],8
        )

        r["DELTA_TP"]=r["TP"]-base["TP"]
        r["DELTA_STOP"]=r["STOP"]-base["STOP"]

        active={}
        max_risk=0.
        max_group=0.
        violations=Counter()

        for x in ledger:

            et=x["et"]

            for sym in list(active):

                if active[sym]["ct"]<=et:
                    del active[sym]

            sym=x["symbol"]

            if sym in active:
                violations["COIN_LOCK"]+=1

            active[sym]=x

            eq=x["equity_before_entry"]

            risk=x["risk"]/eq

            group=sum(
                a["risk"]
                for a in active.values()
            )/eq

            max_risk=max(max_risk,risk)
            max_group=max(max_group,group)

            if risk>.005+1e-8:
                violations["TRADE_RISK"]+=1

            if "RISK5" in label \
               and group>.05+1e-8:

                violations["GROUP_RISK"]+=1

            q,reason=round_quantity(
                sym,x["qty"],
                min(x["raw"],x["entry"])
            )

            if reason is not None or not math.isclose(
                q,x["qty"],rel_tol=1e-9
            ):

                violations["ORDER_GRID"]+=1

        r["MAX_ENTRY_RISK_PCT"]=round(
            100*max_risk,6
        )

        r["MAX_ENTRY_GROUP_RISK_PCT"]=round(
            100*max_group,6
        )

        r["VIOLATIONS"]=dict(violations)

        results.append(r)

        print("ROUNDED_PORTFOLIO",json.dumps(r))

        path=P/(
            "phase27-ledger-"+name
            +"-"+label+".json"
        )

        tmp=path.with_suffix(".tmp")
        tmp.write_text(json.dumps(ledger))
        tmp.replace(path)

target=P/"short200-phase27-rounded-replay.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "results":results,
    "geometry_changes":dict(changes),
    "research_only":True,
    "current_exchange_rules_used":True,
    "historical_rules_verified":False,
    "liquidation_verified":False
},indent=2))

tmp.replace(target)

controlled=[
    r for r in results
    if r["MAX_DAILY_LOSS_PCT"]<=3
    and r["MAX_DRAWDOWN_PCT"]<=10
    and not r["VIOLATIONS"]
]

print("\n=== BEST CONTROLLED RESULTS ===")

for r in sorted(
    controlled,
    key=lambda r:r["FINAL_EQUITY"],
    reverse=True
)[:6]:

    print(json.dumps(r))

print("\n=== FINAL ===")
print("ORIGINAL_PAIRS_VERIFIED",1005)
print("ROUNDED_SCENARIOS",len(results))
print("CONTROLLED_SCENARIOS",len(controlled))

print("PROFITABLE_SCENARIOS",sum(
    r["FINAL_EQUITY"]>500
    for r in results
))

print("RISK_OR_GRID_VIOLATIONS",sum(
    sum(r["VIOLATIONS"].values())
    for r in results
))

print("FUNDING_INCLUDED",True)
print("DYNAMIC_EQUITY_INCLUDED",True)
print("QUANTITY_ROUNDING_INCLUDED",True)
print("PRICE_ROUNDING_INCLUDED",True)
print("HISTORICAL_RULES_VERIFIED",False)
print("LIQUIDATION_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE27_COMPLETE")
