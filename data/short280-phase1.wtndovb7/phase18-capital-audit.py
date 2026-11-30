import json,math,hashlib
from pathlib import Path
from datetime import datetime,timezone

P=Path("data/short280-phase1.wtndovb7")

source=P/"phase16-flow-research.py"
src=source.read_text()

sha=hashlib.sha256(src.encode()).hexdigest()

assert sha==(
    "ddc2786f4a4b516405435f29dc899fefef"
    "b6399914adfad83281fcf7a776c752"
)

marker="# Fixed thresholds, missing observations pass."
hook="    rec[i,j]=final"

assert src.count(marker)==1
assert src.count(hook)==1

positions={}

def capture(i,j,raw,entry,stop,target,qty):

    positions[i,j]={
        "raw":float(raw),
        "entry":float(entry),
        "stop":float(stop),
        "target":float(target),
        "qty":float(qty)
    }

prefix=src.split(marker)[0]

prefix=prefix.replace(
    hook,
    "    capture(i,j,raw,entry,stop,target,p['qty'])\n"
    +hook
)

ns={
    "__name__":"__main__",
    "capture":capture
}

print("=== SHORT200 PHASE18 CAPITAL AUDIT ===")
print("SOURCE_SHA256",sha)

exec(compile(prefix,str(source),"exec"),ns)

core=ns["core"]
keys=ns["keys"]
symbols=ns["symbols"]
rec=ns["rec"]
report=ns["report"]
execute=ns["execute"]
E=ns["E"]
S=ns["S"]
END=ns["END"]

assert len(positions)==len(rec)==1005
assert core.INITIAL==500
assert core.RISK==.005
assert core.LEVERAGE==10

def utc(t):
    return (
        datetime.fromtimestamp(
            t,timezone.utc
        ).isoformat()
        if t else None
    )

def capacity(geo,cap):

    active={}
    rows={}
    ledger=[]

    peak_margin=0.
    peak_risk=0.
    peak_positions=0
    peak_time=None

    rejected=0
    over250=0
    over500=0

    for i in sorted(
        range(len(keys)),
        key=lambda i:(
            E[i,geo[i]] if geo[i]>=0 else 0,
            keys[i]
        )
    ):

        j=geo[i]

        if j<0:
            rows[i]=(9,0.)
            continue

        if (i,j) not in rec:

            st=int(S[i,j])
            assert st in (5,6,7,8)
            rows[i]=(st,0.)
            continue

        st,pnl,et,ct=rec[i,j]

        # Release positions whose simulated
        # close time has already arrived.

        for symbol in list(active):

            if active[symbol]["close"]<=et:
                del active[symbol]

        symbol=symbols[i]

        if symbol in active:

            rows[i]=(8,0.)
            continue

        p=positions[i,j]

        # Conservative initial margin estimate.
        margin=(
            p["qty"]*p["raw"]
            *(1+core.BUFFER)
            /core.LEVERAGE
        )

        stop_fill=p["stop"]*(1+core.SLIP)

        # Estimated initial stop loss including fees.
        risk=p["qty"]*(
            stop_fill-p["entry"]
            +core.FEE*(p["entry"]+stop_fill)
        )

        assert math.isfinite(margin)
        assert math.isfinite(risk)
        assert margin>0
        assert risk>0

        used=sum(
            x["margin"] for x in active.values()
        )

        required=used+margin

        if required>250+1e-8:
            over250+=1

        if required>500+1e-8:
            over500+=1

        if cap is not None and required>cap+1e-8:

            rejected+=1
            rows[i]=(14,0.)
            continue

        release=(
            ct if st in (1,2,3,10,11,12)
            else END
        )

        active[symbol]={
            "close":release,
            "margin":margin,
            "risk":risk
        }

        rows[i]=(st,pnl)

        total_margin=sum(
            x["margin"] for x in active.values()
        )

        total_risk=sum(
            x["risk"] for x in active.values()
        )

        if total_margin>peak_margin:
            peak_margin=total_margin
            peak_time=et

        peak_positions=max(
            peak_positions,len(active)
        )

        peak_risk=max(
            peak_risk,total_risk
        )

        ledger.append({
            "key":keys[i],
            "symbol":symbol,
            "entry_time":et,
            "release_time":release,
            "status":st,
            "pnl":pnl,
            "qty":p["qty"],
            "entry":p["entry"],
            "stop":p["stop"],
            "target":p["target"],
            "margin":margin,
            "initial_risk":risk,
            "portfolio_margin":total_margin,
            "portfolio_initial_risk":total_risk,
            "concurrent_positions":len(active)
        })

    stats=report(rows)

    stats.update({
        "CAPACITY_REJECTED":rejected,
        "ENTERED":len(ledger),
        "PEAK_MARGIN":round(peak_margin,8),
        "PEAK_INITIAL_RISK":round(peak_risk,8),
        "PEAK_POSITIONS":peak_positions,
        "PEAK_MARGIN_TIME_UTC":utc(peak_time),
        "ATTEMPTS_ABOVE_250":over250,
        "ATTEMPTS_ABOVE_500":over500,
        "AMBIGUOUS":sum(
            st==3 for st,pnl in rows.values()
        ),
        "UNRESOLVED":sum(
            st in (0,4) for st,pnl in rows.values()
        )
    })

    return rows,stats,ledger

results=[]

for name,geo in ns["models"]:

    original=execute(geo,set())

    base_rows,base,base_ledger=capacity(
        geo,None
    )

    assert original==base_rows

    print("\nBASELINE_CAPACITY_VERIFIED",name)

    for cap in (None,500.,250.):

        rows,stats,ledger=(
            (base_rows,base,base_ledger)
            if cap is None
            else capacity(geo,cap)
        )

        result={
            "MODEL":name,
            "CAP":cap,
            "RESULT":stats,

            "TP_LOST":sum(
                base_rows[i][0]==1
                and rows[i][0]!=1
                for i in rows
            ),

            "STOP_LOST":sum(
                base_rows[i][0]==2
                and rows[i][0]!=2
                for i in rows
            ),

            "DELTA_NET":round(
                stats["NET"]-base["NET"],8
            )
        }

        results.append(result)

        print("CAPITAL_RESULT",
              json.dumps(result))

        label="OFF" if cap is None else str(int(cap))

        path=P/(
            "phase18-ledger-"+name
            +"-"+label+".json"
        )

        tmp=path.with_suffix(".tmp")
        tmp.write_text(json.dumps(ledger))
        tmp.replace(path)

target=P/"short200-phase18-capital-audit.json"

tmp=target.with_suffix(".tmp")
tmp.write_text(json.dumps({
    "results":results,
    "source_sha256":sha,
    "initial_balance":500,
    "leverage":10,
    "risk_per_trade":.005,
    "fixed_margin_caps":[250,500],
    "research_only":True,
    "mark_to_market_included":False,
    "funding_cost_included":False,
    "dynamic_equity_included":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")
print("CAPACITY_SCENARIOS",len(results))
print("BASELINES_VERIFIED",4)
print("POSITION_GEOMETRIES",len(positions))
print("GLOBAL_COIN_LOCK",True)
print("FIXED_MARGIN_CAP_TESTED",True)
print("MARK_TO_MARKET_INCLUDED",False)
print("DYNAMIC_EQUITY_INCLUDED",False)
print("FUNDING_COST_INCLUDED",False)
print("DAILY_LOSS_LIMIT_VERIFIED",False)
print("DRAWDOWN_LIMIT_VERIFIED",False)
print("PORTFOLIO_FULLY_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE18_COMPLETE")
