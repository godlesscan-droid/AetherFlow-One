import json
import math
import sqlite3
from pathlib import Path
from datetime import UTC, datetime, timedelta

import polars as pl

ROOT=Path("/opt/aetherflow-one")
DATA=ROOT/"data"

r=json.loads((DATA/"rinng-scan.json").read_text())
p=json.loads((DATA/"rinng-projection.json").read_text())

assert r["cutoff"]==p["cutoff"], "projection_cutoff_mismatch"

cut=datetime.fromisoformat(r["cutoff"])
now=datetime.now(UTC)

db=sqlite3.connect(DATA/"ensemble.sqlite",timeout=30)
db.execute("PRAGMA journal_mode=WAL")
db.execute("""
CREATE TABLE IF NOT EXISTS samples (
    cutoff TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    known_at TEXT NOT NULL,
    features TEXT NOT NULL,
    plan TEXT NOT NULL,
    outcome TEXT,
    outcome_known_at TEXT,
    PRIMARY KEY(cutoff,symbol)
)
""")

def numeric(x):
    try:
        v=float(x)
        return v if math.isfinite(v) else None
    except (TypeError,ValueError):
        return None

def add_votes(f,prefix,rows):
    for a in rows:
        f[prefix+"_"+a["id"]+"_score"]=numeric(a["score"])
        f[prefix+"_"+a["id"]+"_confidence"]=numeric(a["confidence"])

added=0

for item in r["direction_agreement"]:
    symbol=item["symbol"]
    side=item["lean"]

    if side not in ("long","short"):
        continue

    # BINANCE_PRIMARY_ML
    mode=item.get("confirmation_mode")

    if mode not in ("binance_only","dual"):
        continue

    exchanges=(
        ("binance","okx")
        if mode=="dual"
        else ("binance",)
    )

    f={
        "direction":1 if side=="long" else -1,
        "okx_confirmed":1 if mode=="dual" else 0
    }
    plan=None
    complete=True

    for ex in exchanges:
        a=r["venues"][ex]["analyzed"].get(symbol)
        z=p["venues"][ex]["valid"].get(symbol)

        if not a or not z:
            complete=False
            break

        f[ex+"_score"]=numeric(a["verdict"]["score"])
        f[ex+"_turnover"]=numeric(a["quote_turnover_24h"])
        add_votes(f,ex,a["agents"])

        oi=a.get("research_oi") or {}
        cvd=a.get("research_cvd") or {}

        f[ex+"_oi"]=numeric(oi.get("oi_chg_24h"))
        f[ex+"_price_change"]=numeric(oi.get("price_chg_24h"))

        if ex=="binance":
            flow=(
                (a.get("entry_context") or {})
                .get("flow") or {}
            )
        elif cvd.get("status")=="valid":
            flow=cvd.get("flow") or {}
        else:
            flow={}
        f[ex+"_cvd_delta_1h"]=numeric(flow.get("delta_pct_1h"))

        stats=z.get("validation") or {}
        f[ex+"_projection_skill"]=numeric(stats.get("skill"))
        f[ex+"_projection_direction"]=numeric(stats.get("direction_hit"))

        scenario=next(
            (s for s in a["scenarios"]
             if s["side"]==side and s["aligned"]),None
        )

        proj=next(
            (s for s in z["scenarios"] if s["side"]==side),None
        )

        if not scenario or not proj:
            complete=False
            break

        for key in ("entry_touch","target_touch","stop_touch"):
            f[ex+"_"+key]=numeric(proj.get(key))

        f[ex+"_rr"]=numeric(scenario["rr"])

        # STOP_CAUSE_FEATURES
        ctx=a.get("entry_context") or {}
        ind=ctx.get("indicators") or {}
        native_flow=ctx.get("flow") or {}

        direction=1 if side=="long" else -1
        trend=numeric(ctx.get("htf_trend"))
        close=numeric(ctx.get("close"))
        atr=numeric(ctx.get("atr"))
        stop=numeric(scenario.get("stop"))

        f[ex+"_htf_trend"]=trend

        f[ex+"_trend_alignment"]=(
            direction*trend
            if trend is not None else None
        )

        for key in ("rsi","adx","stoch_k",
                    "stoch_d","willr","roc"):
            f[ex+"_"+key]=numeric(ind.get(key))

        f[ex+"_funding_pct"]=numeric(
            ctx.get("funding_pct")
        )

        f[ex+"_atr_pct"]=(
            100*atr/close
            if atr and close and close>0
            else None
        )

        hist=numeric(ind.get("macd_hist"))

        f[ex+"_macd_hist_pct"]=(
            100*hist/close
            if hist is not None and close and close>0
            else None
        )

        f[ex+"_scan_stop_distance_atr"]=(
            abs(close-stop)/atr
            if atr and atr>0 and close is not None
            and stop is not None
            else None
        )

        delta=numeric(f.get(ex+"_cvd_delta_1h"))

        f[ex+"_flow_alignment"]=(
            direction*delta
            if delta is not None else None
        )

        f[ex+"_flow_price_change"]=numeric(
            native_flow.get("price_chg")
        )

        for key in ("ema_9","ema_21",
                    "ema_50","ema_200","vwap"):
            level=numeric(ind.get(key))

            f[ex+"_"+key+"_distance_pct"]=(
                100*(close-level)/close
                if close and close>0
                and level is not None
                else None
            )


        if ex=="binance":
            plan={k:scenario[k] for k in
                  ("zone","stop","target")}

    if not complete or plan is None:
        continue

    cursor=db.execute("""
        INSERT OR IGNORE INTO samples
        (cutoff,symbol,side,known_at,features,plan)
        VALUES (?,?,?,?,?,?)
    """,(
        cut.isoformat(),symbol,side,now.isoformat(),
        json.dumps(f,allow_nan=False),
        json.dumps(plan,allow_nan=False)
    ))
    added+=cursor.rowcount

db.commit()

# Only evaluate candles occurring after feature publication.
pending=db.execute("""
SELECT cutoff,symbol,side,known_at,plan
FROM samples WHERE outcome IS NULL
""").fetchall()

resolved=0

for ts,symbol,side,known,plan in pending:
    known=datetime.fromisoformat(known)
    start=datetime.fromtimestamp(
        math.ceil(known.timestamp()/300)*300,UTC
    )

    expiry=start+timedelta(minutes=20)
    end=expiry+timedelta(hours=4)

    if cut<end:
        continue

    path=DATA/"rinng_history"/"binance"/symbol/"5m.parquet"
    outcome="missing_history"

    if path.exists():
        o=pl.read_parquet(path).filter(
            (pl.col("open_time")>=start) &
            (pl.col("open_time")<end)
        ).sort("open_time")

        expected=int((end-start).total_seconds()/300)

        if (
            o.height==expected
            and o["open_time"][0]==start
            and (o["open_time"].diff().drop_nulls()
                 ==timedelta(minutes=5)).all()
        ):
            bars=o.to_dicts()
            p=json.loads(plan)
            lo,hi=p["zone"]
            stop,target=p["stop"],p["target"]
            long=side=="long"
            touched=False
            outcome="no_entry"

            for i,b in enumerate(bars):
                if b["open_time"]>=expiry:
                    break

                if (long and b["low"]<=stop) or (
                    not long and b["high"]>=stop
                ):
                    outcome="invalidated"
                    break

                touched |= b["low"]<=hi and b["high"]>=lo

                confirm=b["close"]>hi if long else b["close"]<lo

                if not (touched and confirm):
                    continue

                entry=bars[i+1]["open"]

                risk=entry-stop if long else stop-entry
                reward=target-entry if long else entry-target

                if risk<=0 or reward<1.2*risk:
                    outcome="invalid_entry"
                    break

                outcome="timeout"

                for x in bars[i+1:i+49]:
                    sl=x["low"]<=stop if long else x["high"]>=stop
                    tp=x["high"]>=target if long else x["low"]<=target

                    if sl and tp:
                        outcome="ambiguous"
                        break
                    if sl:
                        outcome="stop"
                        break
                    if tp:
                        outcome="target"
                        break
                break

    db.execute("""
        UPDATE samples
        SET outcome=?,outcome_known_at=?
        WHERE cutoff=? AND symbol=?
    """,(outcome,now.isoformat(),ts,symbol))
    resolved+=1

# Keep a bounded 90-day dataset.
db.execute(
    "DELETE FROM samples WHERE known_at<?",
    ((now-timedelta(days=90)).isoformat(),)
)
db.commit()

print("ENSEMBLE_NEW_SAMPLES",added)
print("ENSEMBLE_RESOLVED",resolved)
print("ENSEMBLE_OUTCOMES",db.execute("""
    SELECT coalesce(outcome,'pending'),count(*)
    FROM samples GROUP BY outcome
""").fetchall())

db.close()
