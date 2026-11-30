import json,math,bisect
from pathlib import Path
from collections import Counter,defaultdict

P=Path("data/short280-phase1.wtndovb7")

source=P/"phase18-capital-audit.py"
src=source.read_text()

marker="\nresults=[]\n"

assert src.count(marker)==1

ctx={"__name__":"__main__"}

print("=== SHORT200 PHASE19 DYNAMIC EQUITY ===")

exec(compile(
    src.split(marker)[0],
    str(source),"exec"
),ctx)

ns=ctx["ns"]
core=ns["core"]

keys=ns["keys"]
symbols=ns["symbols"]
positions=ctx["positions"]
rec=ns["rec"]
END=ns["END"]

assert core.INITIAL==500
assert core.LEVERAGE==10
assert core.RISK==.005
assert math.isclose(core.DAILY_LIMIT,.03)
assert math.isclose(core.DD_LIMIT,.10)

assert len(positions)==len(rec)==1005

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

print("\n=== MARK PRICE CACHE ===")

marks={}

for symbol in sorted(set(symbols)):

    h=ns["history"](symbol)

    data=sorted(
        (
            max(b["t"]+60,b["receipt"]),
            int(b["t"]),
            float(b["c"])
        )
        for b in h.values()
    )

    times=[]
    values=[]
    latest=-1

    for known,t,price in data:

        if not math.isfinite(price) or price<=0:
            continue

        if t<latest:
            continue

        latest=t
        times.append(known)
        values.append((t,price))

    marks[symbol]=(times,values)

print("MARK_SYMBOLS",len(marks))

def mark(symbol,t,et,raw):

    times,values=marks[symbol]

    idx=bisect.bisect_right(times,t)-1

    if idx<0:
        return raw,True

    bt,price=values[idx]

    if bt<et:
        return raw,t-et>180

    stale=t-(bt+60)>180

    return price,stale

scenarios=[
    ("EQUITY100",1.,None,False),
    ("EQUITY50",.5,None,False),
    ("EQUITY50_RISK5",.5,.05,False),
    ("EQUITY50_RISK5_SCALE",.5,.05,True)
]

def simulate(geo,scenario):

    label,margin_cap,risk_cap,resize=scenario

    entries=defaultdict(list)

    counts=Counter()
    cash=500.
    peak=500.
    max_dd=0.
    daily_dd=0.
    day=None
    day_start=500.
    daily_block=False
    dd_block=False
    last_equity=500.

    active={}
    ledger=[]
    closed=[]

    max_margin=0.
    max_risk=0.
    max_positions=0

    for i,j in enumerate(geo):

        if j<0:
            counts["NOT_ADMITTED"]+=1
            continue

        if (i,j) not in rec:
            counts["BASE_INELIGIBLE"]+=1
            continue

        entries[int(rec[i,j][2])].append((i,j))

    assert entries

    start=min(entries)

    def state(t):

        floating=0.
        margin=0.
        risk=0.
        stale=0

        for sym,x in active.items():

            price,bad=mark(
                sym,t,x["et"],x["raw"]
            )

            stale+=int(bad)

            # Estimate an immediate close.
            exit_mark=price*(1+core.SLIP)

            floating+=x["qty"]*(
                x["entry"]-exit_mark
                -core.FEE*exit_mark
            )

            margin+=max(
                x["margin"],
                x["qty"]*price*(1+core.BUFFER)
                /core.LEVERAGE
            )

            risk+=x["risk"]

        return cash+floating,margin,risk,stale

    def observe(t):

        nonlocal peak,max_dd,daily_dd
        nonlocal daily_block,dd_block
        nonlocal max_margin,max_risk,max_positions

        equity,margin,risk,stale=state(t)

        peak=max(peak,equity)

        dd=(peak-equity)/peak
        day_loss=(
            (day_start-equity)/day_start
            if day_start>0 else 1.
        )

        max_dd=max(max_dd,dd)
        daily_dd=max(daily_dd,day_loss)

        if day_loss>=core.DAILY_LIMIT:
            daily_block=True

        if dd>=core.DD_LIMIT:
            dd_block=True

        max_margin=max(max_margin,margin)
        max_risk=max(max_risk,risk)
        max_positions=max(
            max_positions,len(active)
        )

        return equity,margin,risk,stale

    for t in range(start,END+1,60):

        utc_day=t//86400

        if utc_day!=day:

            day=utc_day
            day_start=last_equity
            daily_block=False

        # Process confirmed simulated exits.
        for sym in list(active):

            x=active[sym]

            if x["ct"]>t:
                continue

            if x["status"] not in (1,2,3,10,11,12):
                continue

            # Ambiguous exits are booked using
            # the replay engine's conservative PnL.
            pnl=x["pnl"]

            cash+=pnl+x["entry_fee"]

            closed.append(pnl)

            x["realized_pnl"]=pnl
            x["closed_at"]=t

            counts["STATUS_"+str(x["status"])]+=1

            del active[sym]

        equity,used,risk,stale=observe(t)

        if stale:
            counts["STALE_MARK_MINUTES"]+=1

        if equity<=0:
            dd_block=True

        for i,j in sorted(
            entries.get(t,[]),
            key=lambda ij:keys[ij[0]]
        ):

            sym=symbols[i]

            if sym in active:
                counts["COIN_LOCK"]+=1
                continue

            if dd_block:
                counts["DRAWDOWN_REJECT"]+=1
                continue

            if daily_block:
                counts["DAILY_LOSS_REJECT"]+=1
                continue

            equity,used,risk,stale=state(t)

            if stale:
                counts["STALE_MARK_REJECT"]+=1
                continue

            if equity<=0 or cash<=0:
                counts["EQUITY_REJECT"]+=1
                continue

            base=positions[i,j]

            st,pnl,et,ct=rec[i,j]

            # Same entry/SL/TP geometry.
            # Position size uses current equity.
            qty=base["qty"]*equity/500.

            raw=base["raw"]
            entry=base["entry"]
            stop=base["stop"]

            stop_fill=stop*(1+core.SLIP)

            unit_risk=(
                stop_fill-entry
                +core.FEE*(entry+stop_fill)
            )

            if unit_risk<=0:
                counts["RISK_REJECT"]+=1
                continue

            qty=min(
                qty,equity*core.RISK/unit_risk
            )

            unit_margin=(
                raw*(1+core.BUFFER)
                /core.LEVERAGE
            )

            # Reserve existing margin and
            # immediate entry commission.
            capital=max(0.,min(cash,equity))

            margin_room=max(
                0.,capital*margin_cap-used
            )

            permitted=margin_room/(
                unit_margin+entry*core.FEE
            )

            if risk_cap is not None:

                risk_room=max(
                    0.,equity*risk_cap-risk
                )

                permitted=min(
                    permitted,risk_room/unit_risk
                )

            if qty>permitted+1e-9:

                if not resize:

                    counts["CAPACITY_REJECT"]+=1
                    continue

                # Do not create extremely
                # small research positions.
                if permitted<qty*.2:

                    counts["CAPACITY_REJECT"]+=1
                    continue

                qty=permitted
                counts["RESIZED"]+=1

            if qty<=0:
                counts["CAPACITY_REJECT"]+=1
                continue

            scale=qty/base["qty"]

            entry_fee=qty*entry*core.FEE

            x={
                "key":keys[i],
                "symbol":sym,
                "status":st,
                "et":et,
                "ct":ct,
                "raw":raw,
                "entry":entry,
                "stop":stop,
                "target":base["target"],
                "qty":qty,
                "entry_fee":entry_fee,
                "risk":qty*unit_risk,
                "margin":qty*unit_margin,
                "pnl":pnl*scale,
                "equity_before_entry":equity
            }

            cash-=entry_fee

            active[sym]=x
            ledger.append(x)

            counts["ENTERED"]+=1

            observe(t)

        last_equity=observe(t)[0]

    equity,margin,risk,stale=state(END)

    tp=counts["STATUS_1"]
    sl=counts["STATUS_2"]

    wins=sum(p>0 for p in closed)
    losses=sum(p<0 for p in closed)

    gp=sum(max(p,0.) for p in closed)
    gl=-sum(min(p,0.) for p in closed)

    result={
        "SCENARIO":label,
        "TP":tp,
        "STOP":sl,
        "EARLY_PROFIT":counts["STATUS_10"],
        "EARLY_LOSS":counts["STATUS_11"],
        "AMBIGUOUS":counts["STATUS_3"],
        "TP_STOP_CLOSED":tp+sl,
        "ALL_CLOSED":len(closed),
        "OPEN":len(active),
        "WIN_RATE":round(
            100*tp/(tp+sl),4
        ) if tp+sl else None,
        "ALL_PROFIT_RATE":round(
            100*wins/len(closed),4
        ) if closed else None,
        "LOSING_TRADES":losses,
        "REALIZED_NET":round(sum(closed),8),
        "CASH":round(cash,8),
        "FINAL_EQUITY":round(equity,8),
        "EQUITY_CHANGE":round(equity-500,8),
        "PF":round(gp/gl,6) if gl else None,
        "MAX_DRAWDOWN_PCT":round(max_dd*100,4),
        "MAX_DAILY_LOSS_PCT":round(daily_dd*100,4),
        "PEAK_MARGIN":round(max_margin,8),
        "PEAK_INITIAL_RISK":round(max_risk,8),
        "PEAK_POSITIONS":max_positions,
        "DRAWDOWN_LATCHED":dd_block,
        "COUNTS":dict(counts)
    }

    return result,ledger

results=[]

for name,geo in ns["models"]:

    for scenario in scenarios:

        result,ledger=simulate(geo,scenario)

        result["MODEL"]=name
        results.append(result)

        print("PORTFOLIO_RESULT",
              json.dumps(result))

        path=P/(
            "phase19-ledger-"+name
            +"-"+scenario[0]+".json"
        )

        path.write_text(json.dumps(ledger))

target=P/"short200-phase19-dynamic-equity.json"

target.write_text(json.dumps({
    "results":results,
    "research_only":True,
    "funding_cost_included":False,
    "liquidation_verified":False
},indent=2))

print("\n=== BEST EQUITY RESULTS ===")

for r in sorted(
    results,key=lambda r:r["FINAL_EQUITY"],
    reverse=True
)[:6]:

    print(json.dumps(r))

print("\n=== FINAL ===")
print("SCENARIOS",len(results))
print("DYNAMIC_EQUITY_INCLUDED",True)
print("DELAYED_CANDLE_MARK_PROXY",True)
print("DAILY_ENTRY_BLOCK_TESTED",True)
print("DRAWDOWN_ENTRY_BLOCK_TESTED",True)
print("FORCED_RISK_EXIT",False)
print("FUNDING_COST_INCLUDED",False)
print("LIQUIDATION_VERIFIED",False)
print("EXCHANGE_MIN_ORDER_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE19_COMPLETE")
