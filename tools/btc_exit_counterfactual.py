#!/usr/bin/env python3
"""Fixed initial 170 BTC-exit trades: natural TP/SL without changing positions.
Read-only; no orders, no imports of running engines, no historical archive access.
"""
import ast
import json
import math
import os
import re
import sqlite3
import subprocess
import time
from collections import Counter, defaultdict
from pathlib import Path
from datetime import datetime, timezone

P=Path("data/short280-phase1.wtndovb7")
DB=P/"prospective-evidence/paper-forward.sqlite"
SNAPSHOT=1796073820.1887214
EXPECTED={"ORIGINAL_STOP38":43,"PRICE_ONLY":43,"WITHOUT_UNVERIFIED_TECH":42,"STOP7_FULL":42}
FEE=.0005
SLIP=.0002
MAX_BATCHES=80
MAX_SECONDS=180

def finite(x):
    return type(x) in (int,float) and math.isfinite(x)

def pnl(p,exit_price):
    return p["qty"]*(p["entry"]-exit_price-FEE*(p["entry"]+exit_price))

def touch(p,b):
    # Approved STOP-first policy, including the original BTC exit minute:
    # BTC exited at its open; the counterfactual remains exposed to that bar.
    if b["h"]>=p["stop"]:
        return ("SL",max(b["o"],p["stop"])*(1+SLIP),b["l"]<=p["target"])
    if b["l"]<=p["target"]:
        return ("TP",p["target"]*(1+SLIP),False)
    return None

def selftest():
    p=dict(entry=100,stop=102,target=96,qty=2)
    assert touch(p,dict(o=100,h=103,l=95))[::2]==("SL",True)
    assert touch(p,dict(o=103,h=104,l=101))[1]==103*(1+SLIP)
    assert touch(p,dict(o=100,h=101,l=95))[0]=="TP"
    assert touch(p,dict(o=100,h=101,l=99)) is None
    assert pnl(p,96*(1+SLIP))>0 and pnl(p,102*(1+SLIP))<0

def query(sql):
    env=dict(os.environ,PGHOST="/var/run/postgresql",PGDATABASE="aetherflow_one",
             PGCONNECT_TIMEOUT="3",PGAPPNAME="aetherflow-btc-counterfactual",
             PGOPTIONS="-c statement_timeout=8000 -c lock_timeout=1000 -c default_transaction_read_only=on -c max_parallel_workers_per_gather=0")
    return json.loads(subprocess.check_output(["psql","-XAt","-P","pager=off","-v","ON_ERROR_STOP=1","-c",sql],env=env,text=True,timeout=12))

def bars(symbols,start,end,asof):
    assert symbols and all(re.fullmatch(r"[A-Za-z0-9_-]+",s) for s in symbols)
    h=query("""SELECT json_build_object('clients',count(*) FILTER(WHERE backend_type='client backend'),
    'active',count(*) FILTER(WHERE backend_type='client backend' AND state='active' AND pid<>pg_backend_pid()),
    'max_connections',current_setting('max_connections')::int) FROM pg_stat_activity""")
    if h["clients"]>h["max_connections"]*.7 or h["active"]>8:
        raise RuntimeError("DATABASE_BUSY")
    nn=",".join("'"+s+"'" for s in symbols)
    rows=query(f"""SELECT coalesce(json_agg(x),'[]'::json) FROM (
    SELECT DISTINCT ON(symbol,candle_start) symbol,extract(epoch FROM candle_start)::bigint t,
      open::float8 o,high::float8 h,low::float8 l,close::float8 c,volume::float8 v,
      extract(epoch FROM receipt_timestamp)::float8 receipt
    FROM candles WHERE exchange='BINANCE_FUTURES' AND symbol IN ({nn})
    AND interval='1m' AND closed=true AND candle_start>=to_timestamp({start})
    AND candle_start<to_timestamp({end}) AND receipt_timestamp<=to_timestamp({asof})
    AND receipt_timestamp>=candle_start+interval '59 seconds'
    AND receipt_timestamp<=candle_start+interval '120 seconds'
    ORDER BY symbol,candle_start,receipt_timestamp,id) x""")
    out={}
    for b in rows:
        if (all(finite(b.get(k)) for k in ("o","h","l","c","v","receipt"))
            and min(b["o"],b["h"],b["l"],b["c"])>0 and b["v"]>=0
            and b["h"]>=max(b["o"],b["l"],b["c"]) and b["l"]<=min(b["o"],b["h"],b["c"])
            and max(b["t"]+60,b["receipt"])<=asof):
            out[b["symbol"],b["t"]]=b
    return out

def report():
    selftest()
    assert json.loads(Path("config/paper.json").read_text())["dry_run"] is True
    now=time.time()
    # Allow the full accepted receipt window to elapse for every minute.
    end=int((now-120)//60)*60+60
    started=time.monotonic()
    db=sqlite3.connect(DB.resolve().as_uri()+"?mode=ro",uri=True,timeout=3)
    db.row_factory=sqlite3.Row
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        rows=[]
        for r in db.execute("SELECT model,opportunity,symbol,opened,closed,pnl,reason,payload FROM trades WHERE status='CLOSED' AND reason IN ('BTC_EARLY_PROFIT','BTC_EARLY_LOSS','BTC_EARLY_FLAT') AND closed<=?",(SNAPSHOT,)):
            r=dict(r)
            p=json.loads(r.pop("payload"))
            if not finite(p.get("close_observed")):
                raise ValueError("missing close_observed")
            if p["close_observed"]>SNAPSHOT:
                continue
            if not all(finite(p.get(k)) for k in ("entry","stop","target","qty","exit")) or not (0<p["target"]<p["entry"]<p["stop"] and p["qty"]>0):
                raise ValueError("bad trade geometry")
            if not math.isclose(pnl(p,p["exit"]),r["pnl"],rel_tol=1e-8,abs_tol=1e-9):
                raise ValueError("stored PnL mismatch")
            if p.get("btc_exit_due")!=r["closed"]-60 or not finite(p.get("btc_exit_confirmed")) or p["btc_exit_confirmed"]>=r["closed"]-60:
                raise ValueError("unexpected BTC exit timing")
            r["p"]=p
            r["start"]=r["closed"]-60
            r["cursor"]=r["start"]
            rows.append(r)
        db.rollback()
    finally:
        db.close()
    actual=Counter(r["model"] for r in rows)
    if actual!=EXPECTED:
        print(json.dumps({"status":"COHORT_MISMATCH","expected":EXPECTED,"actual":dict(actual),"read_only":True},indent=2))
        return
    first=min(r["start"] for r in rows)
    batches=0
    blocked=None
    # Stream hour by hour, only symbols with unresolved positions.
    for hour in range(first//3600*3600,end,3600):
        active=[r for r in rows if "outcome" not in r and r["cursor"]<min(hour+3600,end)]
        if not active:
            if all("outcome" in r for r in rows): break
            continue
        symbols=sorted(set(r["symbol"] for r in active))
        for i in range(0,len(symbols),12):
            if batches>=MAX_BATCHES or time.monotonic()-started>MAX_SECONDS:
                blocked="QUERY_OR_TIME_BUDGET"
                break
            ss=symbols[i:i+12]
            batch=[r for r in active if r["symbol"] in ss]
            lo=min(r["cursor"] for r in batch)
            hi=min(hour+3600,end)
            batches+=1
            try:
                data=bars(ss,lo,hi,now)
            except (RuntimeError,subprocess.SubprocessError,ValueError,AssertionError) as e:
                blocked=str(e)[:160]
                break
            for r in batch:
                p=r["p"]
                for t in range(r["cursor"],hi,60):
                    b=data.get((r["symbol"],t))
                    if b is None:
                        r.update(outcome="DATA_GAP",gap=t)
                        break
                    result=touch(p,b)
                    r["cursor"]=t+60
                    if result:
                        reason,price,amb=result
                        value=pnl(p,price)
                        r.update(outcome=reason,natural_pnl=value,delta=value-r["pnl"],natural_closed=t+60,ambiguous=amb)
                        break
        if blocked: break
    for r in rows:
        if "outcome" not in r:
            r["outcome"]="STILL_OPEN" if r["cursor"]>=end else "UNVERIFIED_QUERY_LIMIT"
    def summarize(rr):
        matched=[r for r in rr if r["outcome"] in ("TP","SL")]
        other=[r for r in rr if r["outcome"] not in ("TP","SL")]
        def total(rs,k): return round(math.fsum(r[k] for r in rs),8)
        return {"trades":len(rr),"actual_btc_pnl_all":total(rr,"pnl"),
                "natural_outcomes":dict(Counter(r["outcome"] for r in rr)),
                "matched":len(matched),"actual_btc_pnl_matched":total(matched,"pnl"),
                "natural_pnl_matched":total(matched,"natural_pnl"),
                "natural_minus_actual_matched":total(matched,"delta"),
                "btc_helped_count":sum(r["delta"]< -1e-9 for r in matched),
                "btc_hurt_count":sum(r["delta"]>1e-9 for r in matched),
                "btc_equal_count":sum(abs(r["delta"])<=1e-9 for r in matched),
                "loss_avoided_or_gain_preserved":round(math.fsum(-r["delta"] for r in matched if r["delta"]<0),8),
                "pnl_sacrificed":round(math.fsum(r["delta"] for r in matched if r["delta"]>0),8),
                "actual_btc_pnl_unresolved":total(other,"pnl"),
                "same_bar_stop_priority":sum(bool(r.get("ambiguous")) for r in matched)}
    models={}
    for m in EXPECTED:
        rr=[r for r in rows if r["model"]==m]
        models[m]=summarize(rr)
        models[m]["by_actual_reason"]={reason:summarize([r for r in rr if r["reason"]==reason]) for reason in sorted({r["reason"] for r in rr})}
    print(json.dumps({"version":"btc-fixed-trade-counterfactual-v1","read_only":True,"real_orders":False,
      "cohort_snapshot_epoch":SNAPSHOT,"asof_utc":datetime.fromtimestamp(now,timezone.utc).isoformat(),
      "last_mature_candle_end":end,"model_trade_count":len(rows),"unique_opportunities":len({r["opportunity"] for r in rows}),
      "batches":batches,"blocked":blocked,"models":models,
      "limitations":["Matched outcomes compare identical trades and sizes, not a full BTC-off portfolio simulation.",
      "A data gap terminates the path as unknown; no skipped minute or invented timeout.",
      "Still-open trades are not valued as realized profit or loss; observation horizon is the current mature data.",
      "No changes to live code, models or balances. Funding excluded consistently. Shared opportunities across models are not independent."]},indent=2,allow_nan=False))

if __name__=="__main__":
    report()
