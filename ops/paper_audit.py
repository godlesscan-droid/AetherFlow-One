import json
import math
import os
import hashlib
import sqlite3
import subprocess
import sys
import re

from pathlib import Path
from datetime import UTC, datetime, timedelta

ROOT=Path("/opt/aetherflow-one")
DATA=ROOT/"data"
NOW=datetime.now(UTC)

def dt(value):
    if not value:
        return None
    d=datetime.fromisoformat(value)
    return d if d.tzinfo else d.replace(tzinfo=UTC)

def read_json(path):
    try:
        return json.loads(path.read_text())
    except (OSError,ValueError):
        return {}

def dump(value):
    return json.dumps(
        value,ensure_ascii=False,
        allow_nan=False,default=str
    )

db=sqlite3.connect(DATA/"paper-audit.sqlite",timeout=30)
db.row_factory=sqlite3.Row
db.execute("PRAGMA journal_mode=WAL")

db.executescript("""
CREATE TABLE IF NOT EXISTS snapshots (
    tag TEXT PRIMARY KEY,
    cutoff TEXT NOT NULL,
    published TEXT NOT NULL,
    payload TEXT NOT NULL,
    projection TEXT,
    projection_at TEXT
);

CREATE TABLE IF NOT EXISTS audits (
    trade_id INTEGER PRIMARY KEY,
    updated_at TEXT NOT NULL,
    finished INTEGER NOT NULL,
    payload TEXT NOT NULL
);
""")

def archive_scan():
    r=read_json(DATA/"rinng-scan.json")
    z=read_json(DATA/"rinng-projection.json")

    if not r.get("cutoff") or not r.get("completed_at"):
        return

    for a in r.get("direction_agreement",[]):
        symbol=a["symbol"]
        side=a["lean"]
        pair=symbol.removesuffix("-USDT-PERP")+"/USDT:USDT"

        tag=hashlib.sha256(
            f'{r["cutoff"]}:{pair}:{side}'.encode()
        ).hexdigest()[:24]

        payload={
            "symbol":symbol,
            "side":side,
            # CONFIRMATION_METADATA
            "confirmation_mode":a.get("confirmation_mode"),
            "confirmation_count":a.get("confirmation_count"),
            "confirming_venues":a.get("confirming_venues"),
            "universe_policy":r.get("universe_policy"),
            "binance":r["venues"]["binance"]["analyzed"].get(symbol),
            "okx":r["venues"]["okx"]["analyzed"].get(symbol),
        }

        db.execute("""
            INSERT OR IGNORE INTO snapshots
            (tag,cutoff,published,payload)
            VALUES (?,?,?,?)
        """,(tag,r["cutoff"],r["completed_at"],dump(payload)))

        if z.get("cutoff")==r["cutoff"] and z.get("completed_at"):
            projection={
                ex:z["venues"][ex]["valid"].get(symbol)
                for ex in z["venues"]
            }

            db.execute("""
                UPDATE snapshots
                SET projection=?,projection_at=?
                WHERE tag=? AND projection IS NULL
            """,(dump(projection),z["completed_at"],tag))

    db.commit()

def post_stop(t,plan):
    result={}
    close=dt(t.get("close_date"))
    target=plan.get("target")

    if close is None or target is None:
        return {"status":"missing_close_or_target"}

    base=t["pair"].split("/")[0]

    if not re.fullmatch(r"[A-Za-z0-9_-]+",base):
        return {"status":"invalid_symbol"}

    symbol=base+"-USDT-PERP"

    start=datetime.fromtimestamp(
        math.ceil(close.timestamp()/60)*60,UTC
    )

    end=start+timedelta(hours=4)

    q=f"""
    SELECT coalesce(json_agg(x),'[]'::json)
    FROM (
        SELECT DISTINCT ON (candle_start)
            candle_start AS time,
            high::float8 AS high,
            low::float8 AS low,
            close::float8 AS close
        FROM candles
        WHERE exchange='BINANCE_FUTURES'
          AND symbol='{symbol}'
          AND interval='1m'
          AND closed=true
          AND candle_start >= '{start.isoformat()}'
          AND candle_start < '{end.isoformat()}'
        ORDER BY candle_start,receipt_timestamp DESC
    ) x
    """

    try:
        rows=json.loads(subprocess.check_output(
            ["psql","-XAt","-v","ON_ERROR_STOP=1","-c",q],
            env=dict(
                os.environ,
                PGHOST="/var/run/postgresql",
                PGDATABASE="aetherflow_one"
            ),
            text=True,timeout=30
        ))
    except Exception as e:
        return {"status":"query_error","error":str(e)[:150]}

    points={dt(r["time"]):r for r in rows}
    short=bool(t["is_short"])
    entry=float(t["open_rate"])

    for minutes in (15,60,240):
        name=str(minutes)+"m"

        if NOW<start+timedelta(minutes=minutes+2):
            result[name]={"status":"pending"}
            continue

        bars=[
            points.get(start+timedelta(minutes=i))
            for i in range(minutes)
        ]

        if any(x is None for x in bars):
            result[name]={
                "status":"incomplete",
                "expected":minutes,
                "received":sum(x is not None for x in bars)
            }
            continue

        high=max(x["high"] for x in bars)
        low=min(x["low"] for x in bars)

        result[name]={
            "status":"complete",
            "high":high,
            "low":low,
            "last_close":bars[-1]["close"],
            "target_reached":(
                low<=target if short else high>=target
            ),
            "entry_revisited":(
                low<=entry if short else high>=entry
            )
        }

    return result

def analyse_trade(t):
    tag=t.get("enter_tag") or ""
    opened=dt(t.get("open_date"))
    closed=dt(t.get("close_date"))

    plan={}
    if re.fullmatch(r"[0-9a-f]{24}",tag):
        plan=read_json(DATA/"paper-plans"/(tag+".json"))

    snap=db.execute(
        "SELECT * FROM snapshots WHERE tag=?",(tag,)
    ).fetchone()

    context=None
    projection=None

    if snap and opened and dt(snap["published"])<=opened:
        context=json.loads(snap["payload"])

        if snap["projection"] and dt(snap["projection_at"])<=opened:
            projection=json.loads(snap["projection"])

    reason=t.get("exit_reason") or ""
    active=bool(t.get("is_open"))

    stop_exit=reason in {
        "stop_loss","trailing_stop_loss",
        "stoploss_on_exchange","rinng_stop"
    }

    target_exit=reason=="rinng_target"

    entry=float(t.get("open_rate") or 0)
    stop=plan.get("stop")
    target=plan.get("target")
    short=bool(t.get("is_short"))

    mfe=mae=None

    if entry>0 and t.get("max_rate") and t.get("min_rate"):
        high=float(t["max_rate"])
        low=float(t["min_rate"])

        mfe=100*max(
            0,(entry-low)/entry if short
            else (high-entry)/entry
        )

        mae=100*max(
            0,(high-entry)/entry if short
            else (entry-low)/entry
        )

    record={
        "trade_id":t["id"],
        "pair":t["pair"],
        "side":"SHORT" if short else "LONG",
        "status":"OPEN" if active else
            "SL" if stop_exit else
            "TP" if target_exit else "OTHER",
        "open_date":t.get("open_date"),
        "close_date":t.get("close_date"),
        "entry":entry,
        "exit":t.get("close_rate"),
        "planned_entry":plan.get("entry"),
        "planned_stop":stop,
        "planned_target":target,
        "active_stop":t.get("stop_loss"),
        "leverage":t.get("leverage"),
        "stake":t.get("stake_amount"),
        "net_profit":t.get("close_profit_abs"),
        "profit_ratio":t.get("close_profit"),
        "exit_reason":reason,
        "fee_open_rate":t.get("fee_open"),
        "fee_close_rate":t.get("fee_close"),
        "funding_fees":t.get("funding_fees"),
        "mfe_price_pct":mfe,
        "mae_price_pct":mae,
        "entry_context_status":
            "available" if context else "unavailable",
        "analysis":context,
        "projection_available_at_entry":projection,
        "plan":plan
    }

    if entry>0 and stop is not None:
        record["planned_stop_distance_pct"]=abs(entry-stop)/entry*100

    # Stop distance relative to the native 5m ATR.
    if context:
        atr=(
            (context.get("binance") or {})
            .get("entry_context",{}).get("atr")
        )

        if atr and stop is not None:
            record["stop_distance_atr"]=abs(entry-stop)/atr

    record["research_findings"]=[]

    if stop_exit and not active:
        after=post_stop(t,plan)
        record["post_stop"]=after

        for window,v in after.items():
            if isinstance(v,dict) and v.get("target_reached"):
                record["research_findings"].append(
                    "TARGET_REACHED_AFTER_STOP_"+window
                )

        if not context:
            record["research_findings"].append(
                "ENTRY_CONTEXT_UNAVAILABLE"
            )

    finished=False

    if not active and closed:
        if not stop_exit:
            finished=bool(context) or NOW-closed>timedelta(days=1)
        else:
            finished=(
                record.get("post_stop",{})
                .get("240m",{}).get("status")=="complete"
                or NOW-closed>timedelta(days=1)
            )

    db.execute("""
        INSERT INTO audits
        (trade_id,updated_at,finished,payload)
        VALUES (?,?,?,?)
        ON CONFLICT(trade_id) DO UPDATE SET
            updated_at=excluded.updated_at,
            finished=excluded.finished,
            payload=excluded.payload
    """,(t["id"],NOW.isoformat(),int(finished),dump(record)))

def report():
    rows=[
        json.loads(r["payload"])
        for r in db.execute(
            "SELECT payload FROM audits ORDER BY trade_id"
        )
    ]

    closed=[r for r in rows if r["status"]!="OPEN"]

    pnl=[
        float(r["net_profit"])
        for r in closed if r["net_profit"] is not None
    ]

    gain=sum(x for x in pnl if x>0)
    loss=-sum(x for x in pnl if x<0)

    print("========== PAPER PERFORMANCE ==========")
    print("TOTAL_TRADES",len(rows))
    print("OPEN",len(rows)-len(closed))
    print("CLOSED",len(closed))
    print("TP",sum(r["status"]=="TP" for r in closed))
    print("SL",sum(r["status"]=="SL" for r in closed))
    print("REALIZED_NET_USDT",round(sum(pnl),4))
    print("REALIZED_BALANCE_USDT",round(500+sum(pnl),4))
    print("PROFIT_FACTOR",round(gain/loss,3) if loss else "N/A")

    if pnl:
        print("NET_WIN_RATE_PCT",
              round(100*sum(x>0 for x in pnl)/len(pnl),2))

    # AF_RISK_REPORT_V1
    risk=[r for r in closed
          if r.get("exit_reason")=="risk_budget_exit"]
    other=[r for r in closed
           if r["status"]=="OTHER"
           and r.get("exit_reason")!="risk_budget_exit"]

    print("RISK_BUDGET_EXITS",len(risk))
    print("RISK_EXIT_NET_USDT",round(sum(
        float(r["net_profit"] or 0) for r in risk
    ),4))
    print("OTHER_EXITS",len(other))
    print("OTHER_EXIT_NET_USDT",round(sum(
        float(r["net_profit"] or 0) for r in other
    ),4))

    for r in rows[-10:]:
        print("TRADE",
            r["trade_id"],r["pair"],r["side"],
            r["status"],r["net_profit"],
            "REASON",r["exit_reason"],
            "CONTEXT",r["entry_context_status"]
        )

        if "post_stop" in r:
            print("POST_STOP",dump(r["post_stop"]))
            print("FINDINGS",r["research_findings"])

if "--report" in sys.argv:
    report()
elif "--trade" in sys.argv:
    trade_id=int(sys.argv[sys.argv.index("--trade")+1])
    row=db.execute(
        "SELECT payload FROM audits WHERE trade_id=?",
        (trade_id,)
    ).fetchone()

    if row:
        print(json.dumps(
            json.loads(row["payload"]),
            ensure_ascii=False,indent=2
        ))
    else:
        print("TRADE_NOT_FOUND")
else:
    archive_scan()

    with sqlite3.connect(
        f"file:{DATA/'paper.sqlite'}?mode=ro",
        uri=True,timeout=30
    ) as paper:
        paper.row_factory=sqlite3.Row
        trades=paper.execute(
            "SELECT * FROM trades ORDER BY id"
        ).fetchall()

    for trade in trades:
        previous=db.execute(
            "SELECT finished FROM audits WHERE trade_id=?",
            (trade["id"],)
        ).fetchone()

        if previous and previous["finished"]:
            continue

        analyse_trade(dict(trade))

    # Unused candidate snapshots are retained for 48 hours.
    # Actual trade reports are preserved.
    db.execute(
        "DELETE FROM snapshots WHERE published<?",
        ((NOW-timedelta(days=2)).isoformat(),)
    )
    db.commit()
    report()

db.close()
