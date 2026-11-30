import json
import math
import os
import re
import sqlite3
import subprocess
import sys

from collections import Counter
from datetime import datetime, UTC, timedelta
from pathlib import Path

import polars as pl

ROOT=Path("/opt/aetherflow-one")
DATA=ROOT/"data"
NOW=datetime.now(UTC)

VERSION="four-tp1-v2"
METHODS=("RINNG","FIXED","ATR15","HYBRID")

START=500.0
LEVERAGE=10
RISK=0.005
MARGIN_CAP=0.50
DAILY_LIMIT=0.03
DD_LIMIT=0.10

FEE=0.0005
SLIPPAGE=0.0002
RESERVE=0.004

HORIZON=60
FOLLOW=240

RESOLVED={"TP","TP1","SL","TIMEOUT"}

def dt(x):
    d=datetime.fromisoformat(str(x))
    return d if d.tzinfo else d.replace(tzinfo=UTC)

def floor(d,seconds):
    return datetime.fromtimestamp(
        int(d.timestamp())//seconds*seconds,UTC
    )

def dump(x):
    return json.dumps(
        x,ensure_ascii=False,
        allow_nan=False,default=str
    )

def symbol(r):
    base=r["pair"].split("/")[0]
    if not re.fullmatch(r"[A-Za-z0-9_-]+",base):
        raise ValueError("INVALID_SYMBOL")
    return base+"-USDT-PERP"

def context15(r):
    path=DATA/"rinng_history"/"binance"/symbol(r)/"5m.parquet"

    if not path.exists():
        return None

    end=floor(dt(r["open_date"]),900)
    start=end-timedelta(minutes=1500)

    f=pl.read_parquet(path).select(
        ["open_time","high","low","close"]
    )

    points={
        dt(x["open_time"]):x
        for x in f.to_dicts()
        if start<=dt(x["open_time"])<end
    }

    bars=[]

    for i in range(100):
        t=start+timedelta(minutes=15*i)

        group=[
            points.get(t+timedelta(minutes=5*j))
            for j in range(3)
        ]

        if any(x is None for x in group):
            return None

        bars.append({
            "high":max(float(x["high"]) for x in group),
            "low":min(float(x["low"]) for x in group),
            "close":float(group[-1]["close"])
        })

    tr=[]

    for i in range(1,len(bars)):
        b=bars[i]
        prev=bars[i-1]["close"]

        tr.append(max(
            b["high"]-b["low"],
            abs(b["high"]-prev),
            abs(b["low"]-prev)
        ))

    atr=sum(tr[:14])/14

    for x in tr[14:]:
        atr=(atr*13+x)/14

    ref=bars[-1]["close"]

    if ref<=0 or atr<=0 or not math.isfinite(atr):
        return None

    return {
        "atr_pct":100*atr/ref,
        "ref":ref,
        "low8":min(x["low"] for x in bars[-8:]),
        "high8":max(x["high"] for x in bars[-8:]),
        "closed_at":end.isoformat()
    }

def make_plan(r,method,c):
    e=float(r["entry"])
    sign=-1 if r["side"]=="SHORT" else 1

    if e<=0:
        return None,"INVALID_ENTRY"

    if method=="RINNG":
        sl=r.get("planned_stop")
        tp1=r.get("planned_target")
        tp2=None

        if sl is None or tp1 is None:
            return None,"MISSING_RINNG_PLAN"

        sl,tp1=float(sl),float(tp1)

    else:
        if method=="FIXED":
            pct=1.0
        else:
            if not c:
                return None,"MISSING_ATR"

            atr=c["atr_pct"]
            pct=max(1.0,1.5*atr)

            if method=="HYBRID":
                ref=c["ref"]

                structure=100*(
                    ref-c["low8"] if sign>0
                    else c["high8"]-ref
                )/ref+0.25*atr

                pct=max(pct,structure)

            if pct>3.0:
                return None,"STOP_ABOVE_3PCT"

        d=pct/100

        sl=e*(1-sign*d)
        tp1=e*(1+sign*2*d)
        tp2=e*(1+sign*4*d)

    d=sign*(e-sl)/e

    if d<=0 or sign*(tp1-e)<=0:
        return None,"INVALID_LEVELS"

    if min(sl,tp1)<=0 or (
        tp2 is not None and tp2<=0
    ):
        return None,"INVALID_PRICE"

    return {
        "entry":e,
        "sign":sign,
        "sl":sl,
        "tp1":tp1,
        "tp2":tp2,
        "stop_pct":100*d,
        "rr1":abs(tp1-e)/abs(sl-e),
        "context15":c
    },None

def get_bars(r):
    start=floor(dt(r["open_date"]),60)
    end=start+timedelta(minutes=HORIZON+FOLLOW)

    q=f"""
    SELECT coalesce(json_agg(t),'[]'::json)
    FROM (
        SELECT DISTINCT ON (candle_start)
            candle_start AS time,
            open::float8 AS o,
            high::float8 AS h,
            low::float8 AS l,
            close::float8 AS c
        FROM candles
        WHERE exchange='BINANCE_FUTURES'
          AND symbol='{symbol(r)}'
          AND interval='1m'
          AND closed=true
          AND candle_start >= '{start.isoformat()}'
          AND candle_start < '{end.isoformat()}'
        ORDER BY candle_start,receipt_timestamp DESC
    ) t
    """

    rows=json.loads(subprocess.check_output(
        ["psql","-XAt","-v","ON_ERROR_STOP=1","-c",q],
        env=dict(
            os.environ,
            PGHOST="/var/run/postgresql",
            PGDATABASE="aetherflow_one"
        ),
        text=True,timeout=30
    ))

    return start,{
        dt(b["time"]):b for b in rows
    }

def net_return(p,price):
    e=p["entry"]
    gross=p["sign"]*(price/e-1)
    costs=(FEE+SLIPPAGE)*(1+price/e)

    return gross-costs

def simulate(p,opened,start,bars):
    sign=p["sign"]
    e=p["entry"]
    sl=p["sl"]
    tp1=p["tp1"]

    def hit_tp(b,price):
        return b["h"]>=price if sign>0 else b["l"]<=price

    def hit_sl(b,price):
        return b["l"]<=price if sign>0 else b["h"]>=price

    def finish(status,t,price):
        return {
            "status":status,
            "exit_time":(
                t+timedelta(minutes=1)
            ).isoformat(),
            "exit_price":price,
            "net_return_ex_funding":net_return(p,price)
        }

    for i in range(HORIZON):
        t=start+timedelta(minutes=i)

        if NOW<t+timedelta(minutes=2):
            return {"status":"PENDING"}

        b=bars.get(t)

        if b is None:
            return {"status":"MISSING_CANDLE"}

        a=hit_sl(b,sl)
        z=hit_tp(b,tp1)

        partial=i==0 and opened>start

        if partial and (a or z):
            return {
                "status":"AMBIGUOUS_ENTRY_CANDLE",
                "time":t.isoformat()
            }

        if not partial:
            if sign*(b["o"]-sl)<=0:
                return finish("SL",t,b["o"])

            if sign*(b["o"]-tp1)>=0:
                return finish(
                    "TP1" if p["tp2"] else "TP",
                    t,tp1
                )

        if a and z:
            return {
                "status":"AMBIGUOUS_SAME_CANDLE",
                "time":t.isoformat()
            }

        if a:
            return finish("SL",t,sl)

        if z:
            return finish(
                "TP1" if p["tp2"] else "TP",
                t,tp1
            )

        if i==HORIZON-1:
            return finish("TIMEOUT",t,b["c"])

    return {"status":"PENDING"}

def follow_tp1(p,out,bars):
    start=dt(out["exit_time"])
    end=start+timedelta(minutes=FOLLOW)

    sign=p["sign"]
    entry=p["entry"]
    tp2=p["tp2"]
    sl=p["sl"]

    first={
        "tp2":None,
        "original_sl":None,
        "entry":None
    }

    expected=0
    received=0

    for i in range(FOLLOW):
        t=start+timedelta(minutes=i)

        if NOW<t+timedelta(minutes=2):
            break

        expected+=1
        b=bars.get(t)

        if b is None:
            continue

        received+=1

        hits={
            "tp2":b["h"]>=tp2 if sign>0 else b["l"]<=tp2,
            "original_sl":b["l"]<=sl if sign>0 else b["h"]>=sl,
            "entry":b["l"]<=entry if sign>0 else b["h"]>=entry
        }

        for k,v in hits.items():
            if v and first[k] is None:
                first[k]=t.isoformat()

    complete=expected==FOLLOW and received==FOLLOW

    if complete:
        status="COMPLETE"
    elif NOW<end+timedelta(minutes=2):
        status="PENDING"
    elif NOW>end+timedelta(days=1):
        status="INCOMPLETE_FINAL"
    else:
        status="INCOMPLETE"

    order=None

    if first["tp2"] and first["original_sl"]:
        if first["tp2"]==first["original_sl"]:
            order="SAME_CANDLE_UNKNOWN"
        elif received==expected:
            order=(
                "TP2_FIRST"
                if first["tp2"]<first["original_sl"]
                else "SL_FIRST"
            )

    hit_bar=bars.get(start-timedelta(minutes=1))

    same_candle_tp2=(
        hit_bar["h"]>=tp2 if sign>0 else hit_bar["l"]<=tp2
    ) if hit_bar else None

    return {
        "status":status,
        "received":received,
        "expected":expected,
        "tp2_reached":True if first["tp2"]
            else False if complete else None,
        "original_sl_reached":True if first["original_sl"]
            else False if complete else None,
        "entry_revisited":True if first["entry"]
            else False if complete else None,
        "tp2_in_tp1_candle":same_candle_tp2,
        "first_touch_windows":first,
        "observed_order":order
    }

# HOLD_TP2_RESEARCH
original_follow_tp1=follow_tp1

def hold_tp2(p,out,bars):
    start=dt(out["exit_time"])
    sign=p["sign"]
    tp2=p["tp2"]
    sl=p["sl"]

    def finish(status,t,price):
        return {
            "status":status,
            "exit_price":price,
            "exit_window":t.isoformat(),
            "net_return_ex_funding":net_return(p,price)
        }

    def touches(b):
        target=(
            b["h"]>=tp2 if sign>0
            else b["l"]<=tp2
        )
        stop=(
            b["l"]<=sl if sign>0
            else b["h"]>=sl
        )
        return target,stop

    # Also examine the candle in which TP1 was reached.
    first=start-timedelta(minutes=1)
    b=bars.get(first)

    if b is None:
        return {"status":"MISSING_TP1_CANDLE"}

    target,stop=touches(b)

    if stop:
        return {
            "status":"AMBIGUOUS_TP1_CANDLE"
        }

    if target:
        return finish("TP2",first,tp2)

    for i in range(FOLLOW):
        t=start+timedelta(minutes=i)

        if NOW<t+timedelta(minutes=2):
            return {"status":"PENDING"}

        b=bars.get(t)

        if b is None:
            return {
                "status":"MISSING_CANDLE",
                "time":t.isoformat()
            }

        # Gap through stop: use candle opening price.
        if sign*(b["o"]-sl)<=0:
            return finish("SL",t,b["o"])

        if sign*(b["o"]-tp2)>=0:
            return finish("TP2",t,tp2)

        target,stop=touches(b)

        if target and stop:
            return {
                "status":"AMBIGUOUS_SAME_CANDLE",
                "time":t.isoformat()
            }

        if stop:
            return finish("SL",t,sl)

        if target:
            return finish("TP2",t,tp2)

        if i==FOLLOW-1:
            return finish("TIMEOUT",t,b["c"])

    return {"status":"PENDING"}

def follow_tp1(p,out,bars):
    result=original_follow_tp1(p,out,bars)
    result["hold_tp2"]=hold_tp2(p,out,bars)
    return result

db=sqlite3.connect(
    DATA/"paper-audit.sqlite",timeout=30
)

db.execute("PRAGMA busy_timeout=30000")

db.execute("""
CREATE TABLE IF NOT EXISTS four_strategy_results (
    trade_id INTEGER NOT NULL,
    method TEXT NOT NULL,
    version TEXT NOT NULL,
    plan TEXT,
    result TEXT NOT NULL,
    PRIMARY KEY(trade_id,method,version)
)
""")
db.commit()

trades=[
    json.loads(raw)
    for (raw,) in db.execute(
        "SELECT payload FROM audits"
    )
]

trades.sort(
    key=lambda r:(dt(r["open_date"]),r["trade_id"])
)

def read_results():
    return {
        (i,m):(json.loads(p) if p else None,json.loads(o))
        for i,m,p,o in db.execute("""
            SELECT trade_id,method,plan,result
            FROM four_strategy_results
            WHERE version=?
        """,(VERSION,))
    }

def store(i,m,p,o):
    db.execute("""
        INSERT INTO four_strategy_results
        VALUES (?,?,?,?,?)
        ON CONFLICT(trade_id,method,version)
        DO UPDATE SET
            plan=excluded.plan,
            result=excluded.result
    """,(
        i,m,VERSION,
        dump(p) if p else None,
        dump(o)
    ))
    db.commit()

def update():
    old=read_results()

    for r in trades:
        i=r["trade_id"]
        opened=dt(r["open_date"])
        needed=[]

        for m in METHODS:
            p,o=old.get((i,m),(None,{}))
            status=o.get("status","")

            if status.startswith(("INELIGIBLE","AMBIGUOUS")):
                continue

            if status=="DATA_UNAVAILABLE":
                continue

            if status in RESOLVED:
                if status!="TP1":
                    continue

                if (
                    o.get("follow",{}).get("status") in {
                        "COMPLETE","INCOMPLETE_FINAL"
                    }
                    and "hold_tp2" in o.get("follow",{})
                ):
                    continue

            needed.append(m)

        if not needed:
            continue

        c=None

        if any(
            m in ("ATR15","HYBRID")
            and old.get((i,m),(None,{}))[0] is None
            for m in needed
        ):
            try:
                c=context15(r)
            except Exception as e:
                print("CONTEXT_ERROR",i,str(e)[:160])

        try:
            start,bars=get_bars(r)
        except Exception as e:
            print("CANDLE_QUERY_ERROR",i,str(e)[:160])
            continue

        for m in needed:
            p,o=old.get((i,m),(None,{}))

            if p is None:
                p,reason=make_plan(r,m,c)

                if p is None:
                    retry=(
                        reason=="MISSING_ATR"
                        and NOW-opened<timedelta(days=1)
                    )

                    store(i,m,None,{
                        "status":"PENDING_CONTEXT" if retry
                        else "INELIGIBLE_"+reason
                    })
                    continue

            if o.get("status") not in RESOLVED:
                o=simulate(p,opened,start,bars)

            if (
                o["status"]=="MISSING_CANDLE"
                and NOW-opened>timedelta(days=1)
            ):
                o["status"]="DATA_UNAVAILABLE"

            if o["status"]=="TP1":
                o["follow"]=follow_tp1(p,o,bars)

            store(i,m,p,o)

def portfolio(method,results):
    balance=START
    peak=START
    max_dd=0.0
    locked=False

    active=None
    uncertain=None
    history=[]

    skipped=0
    ineligible=0
    blocked=0

    day=None
    day_start=START
    daily_pnl=0.0

    def roll_day(t):
        nonlocal day,day_start,daily_pnl

        d=t.astimezone(UTC).date()

        if d!=day:
            day=d
            day_start=balance
            daily_pnl=0.0

    def settle():
        nonlocal balance,peak,max_dd,locked
        nonlocal daily_pnl,active

        roll_day(active["exit_time"])

        pnl=active["pnl"]
        balance+=pnl
        daily_pnl+=pnl

        peak=max(peak,balance)

        dd=(peak-balance)/peak
        max_dd=max(max_dd,dd)

        if dd>=DD_LIMIT:
            locked=True

        active["balance"]=balance
        history.append(active)
        active=None

    for r in trades:
        i=r["trade_id"]
        t=dt(r["open_date"])

        if active:
            if (
                active["exit_time"] is not None
                and active["exit_time"]<=t
            ):
                settle()
            else:
                skipped+=1
                continue

        roll_day(t)

        if locked or daily_pnl<=-day_start*DAILY_LIMIT:
            blocked+=1
            continue

        p,o=results.get((i,method),(None,{}))
        status=o.get("status","PENDING_DATA")

        if status.startswith("INELIGIBLE"):
            ineligible+=1
            continue

        if not p:
            uncertain={"trade_id":i,"status":status}
            break

        notional=min(
            balance*RISK/(p["stop_pct"]/100+RESERVE),
            balance*MARGIN_CAP*LEVERAGE
        )

        record={
            "trade_id":i,
            "pair":r["pair"],
            "side":r["side"],
            "status":status,
            "entry_time":t,
            "entry":p["entry"],
            "sl":p["sl"],
            "tp1":p["tp1"],
            "tp2":p["tp2"],
            "notional":notional,
            "margin":notional/LEVERAGE,
            "follow":o.get("follow")
        }

        if status in RESOLVED:
            record["exit_time"]=dt(o["exit_time"])
            record["exit_price"]=o["exit_price"]

            record["pnl"]=(
                notional*o["net_return_ex_funding"]
            )
            active=record

        elif status=="PENDING":
            record["exit_time"]=None
            record["pnl"]=None
            active=record

        else:
            uncertain={"trade_id":i,"status":status}
            break

    if active and active["exit_time"] is not None:
        settle()

    counts=Counter(r["status"] for r in history)

    gains=sum(max(0,r["pnl"]) for r in history)
    losses=sum(max(0,-r["pnl"]) for r in history)

    wins=sum(r["pnl"]>0 for r in history)

    following=[
        r["follow"] for r in history
        if r["status"]=="TP1" and r["follow"]
    ]

    return {
        "starting_balance":START,
        "balance":round(balance,6),
        "pnl_ex_funding":round(balance-START,6),
        "return_pct":round(100*(balance/START-1),4),
        "closed":len(history),
        "open":int(active is not None),
        "tp":counts["TP"],
        "tp1":counts["TP1"],
        "sl":counts["SL"],
        "timeout":counts["TIMEOUT"],
        "tp2_after_tp1":sum(
            f["tp2_reached"] is True for f in following
        ),
        "tp2_same_candle":sum(
            f["tp2_in_tp1_candle"] is True
            for f in following
        ),
        "sl_after_tp1":sum(
            f["original_sl_reached"] is True
            for f in following
        ),
        "entry_after_tp1":sum(
            f["entry_revisited"] is True
            for f in following
        ),
        "follow_complete":sum(
            f["status"]=="COMPLETE" for f in following
        ),
        "follow_pending_or_incomplete":sum(
            f["status"]!="COMPLETE" for f in following
        ),
        "win_rate_pct":round(
            100*wins/len(history),2
        ) if history else None,
        "profit_factor":round(
            gains/losses,4
        ) if losses else None,
        "max_realized_dd_pct":round(100*max_dd,4),
        "skipped_open_position":skipped,
        "ineligible":ineligible,
        "risk_blocked":blocked,
        "drawdown_locked":locked,
        "uncertain":uncertain,
        "active_position":active,
        "history":history
    }

def report():
    results=read_results()

    portfolios={
        m:portfolio(m,results)
        for m in METHODS
    }

    for method,r in portfolios.items():
        matched=[]
        outcomes=Counter()

        for h in r["history"]:
            if h["status"]!="TP1":
                continue

            f=h.get("follow") or {}
            alt=f.get("hold_tp2") or {}
            status=alt.get("status","PENDING")

            outcomes[status]+=1

            if status not in {"TP2","SL","TIMEOUT"}:
                continue

            actual=h["pnl"]
            hypothetical=(
                h["notional"]
                *alt["net_return_ex_funding"]
            )

            delta=hypothetical-actual

            comparison={
                "trade_id":h["trade_id"],
                "pair":h["pair"],
                "side":h["side"],
                "tp1_pnl_usdt":round(actual,6),
                "hold_result":status,
                "hold_exit_price":alt["exit_price"],
                "hold_pnl_usdt":round(hypothetical,6),
                "difference_usdt":round(delta,6)
            }

            h["tp2_comparison"]=comparison
            matched.append(comparison)

        actual=sum(x["tp1_pnl_usdt"] for x in matched)
        hold=sum(x["hold_pnl_usdt"] for x in matched)

        r["hold_tp2_comparison"]={
            "matched_trades":len(matched),
            "outcomes":dict(outcomes),
            "tp1_total_usdt":round(actual,6),
            "hold_total_usdt":round(hold,6),
            "difference_usdt":round(hold-actual,6),
            "hold_better":sum(
                x["difference_usdt"]>0
                for x in matched
            ),
            "tp1_better":sum(
                x["difference_usdt"]<0
                for x in matched
            )
        }

        print(
            "TP1_VS_TP2",method,
            dump(r["hold_tp2_comparison"])
        )

        for x in matched[-5:]:
            print("TRADE_COMPARISON",dump(x))

    payload={
        "version":VERSION,
        "updated_at":NOW.isoformat(),
        "initial_total_balance":2000,
        "research_only":True,
        "real_orders":False,
        "funding_included":False,
        "portfolios":portfolios
    }

    path=DATA/"four-strategies.json"
    tmp=path.with_suffix(".tmp")
    tmp.write_text(dump(payload))
    tmp.replace(path)

    print("===== FOUR STRATEGIES =====")

    for m,r in portfolios.items():
        print(
            m,
            "BALANCE",r["balance"],
            "PNL",r["pnl_ex_funding"],
            "CLOSED",r["closed"],
            "OPEN",r["open"],
            "TP",r["tp"],
            "TP1",r["tp1"],
            "SL",r["sl"],
            "TIMEOUT",r["timeout"],
            "TP2_AFTER_TP1",r["tp2_after_tp1"],
            "TP2_SAME_CANDLE",r["tp2_same_candle"],
            "SL_AFTER_TP1",r["sl_after_tp1"],
            "ENTRY_AFTER_TP1",r["entry_after_tp1"],
            "FOLLOW_COMPLETE",r["follow_complete"],
            "PF",r["profit_factor"],
            "DD_PCT",r["max_realized_dd_pct"],
            "UNCERTAIN",r["uncertain"]
        )

    print("FUNDING_INCLUDED",False)
    print("REAL_ORDERS",False)

if "--report" not in sys.argv:
    update()

report()
db.close()
