#!/usr/bin/env python3
"""Independent, bounded, read-only paper execution parity audit. No trading imports."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time

MODELS = ("ORIGINAL_STOP38", "PRICE_ONLY", "WITHOUT_UNVERIFIED_TECH", "STOP7_FULL")
FEE, SLIP, BUFFER, RESERVE = .0005, .0002, .001, .004
P = Path("data/short280-phase1.wtndovb7")
DB = P / "prospective-evidence/paper-forward.sqlite"

def finite(x):
    return type(x) in (int, float) and math.isfinite(x)

def near(a, b):
    return finite(a) and finite(b) and math.isclose(a, b, rel_tol=1e-8, abs_tol=1e-10)

def same_time(a,b):
    return finite(a) and finite(b) and abs(a-b)<=1e-5

def route(a, v):
    if not finite(a):
        return 1., 1.9
    high = finite(v) and v >= 1.
    if a < -.2:
        return (1.25, 2.3) if high else (.8, 1.5)
    return (1.2, 1.7) if high else (1., 1.9)

def distance(stop, target, price):
    risk, reward = stop-price, price-target
    if risk <= 0 or reward < 1.2*risk or risk/price > .03:
        return None
    return risk + price*RESERVE

def expected_geometry(raw, g, balance):
    entry = raw*(1-SLIP)
    c = g["context15"]
    atr = c["atr_pct"]
    pct = max(1., 1.5*atr, 100*(c["high8"]-c["ref"])/c["ref"]+.25*atr)
    if pct > 3.:
        raise ValueError("base STOP above 3%")
    base = entry*pct/100
    for price in (raw, raw*(1-BUFFER), entry):
        if distance(entry+base, entry-2*base, price) is None:
            raise ValueError("base risk reject")
    scale, rr = route(g.get("approach_acceleration"), g.get("volume_exhaustion"))
    stop, target = entry+base*scale, entry-base*scale*rr
    ds = [distance(stop,target,x) for x in (raw,raw*(1-BUFFER),entry)]
    if target <= 0 or any(d is None for d in ds):
        raise ValueError("scaled risk reject")
    risk_balance = min(balance,500.)
    budget = risk_balance*.005
    qty = min(budget/max(ds), risk_balance*.50*10/(raw*(1+BUFFER)))
    return dict(entry=entry, stop=stop, target=target, qty=qty,
                margin=qty*entry/10, risk_budget=budget, risk_distance=stop-entry,
                stop_scale=scale, reward_risk=rr)

def touch(p, b, t):
    stop, target = p["stop"], p["target"]
    if p.get("btc_exit_due")==t and finite(p.get("btc_exit_confirmed")) and p["btc_exit_confirmed"]<t:
        if b["o"]>=stop:
            return "SL", b["o"]*(1+SLIP), False
        if b["o"]<=target:
            return "TP", target*(1+SLIP), False
        price = b["o"]*(1+SLIP)
        pnl = net(p,price)
        return ("BTC_EARLY_PROFIT" if pnl>0 else "BTC_EARLY_LOSS" if pnl<0 else "BTC_EARLY_FLAT"),price,False
    if b["h"]>=stop:
        return "SL", max(b["o"],stop)*(1+SLIP), b["l"]<=target
    if b["l"]<=target:
        return "TP", target*(1+SLIP), False
    return None

def net(p, price):
    return p["qty"]*(p["entry"]-price-FEE*(p["entry"]+price))

def selftest():
    p=dict(entry=100.,stop=101.,target=98.,qty=1.)
    assert touch(p,dict(o=100,h=102,l=97),60)[::2]==("SL",True)
    assert touch(p,dict(o=100,h=100,l=97),60)[0]=="TP"
    assert near(touch(p,dict(o=102,h=103,l=99),60)[1],102*(1+SLIP))
    assert touch(p,dict(o=100,h=100,l=99),60) is None
    p.update(btc_exit_due=60,btc_exit_confirmed=59)
    assert touch(p,dict(o=99,h=103,l=97),60)[0]=="BTC_EARLY_PROFIT"
    assert route(-.3,1.)==(1.25,2.3) and route(-.3,.9)==(.8,1.5)
    assert route(0,1.)==(1.2,1.7) and route(None,1.)==(1.,1.9)
    g=dict(context15=dict(atr_pct=.6,ref=100.,high8=100.2),approach_acceleration=0,volume_exhaustion=0)
    a=expected_geometry(100.,g,500.)
    assert near(a["entry"],99.98) and near(a["risk_budget"],2.5)
    assert near((a["entry"]-a["target"])/(a["stop"]-a["entry"]),1.9)
    assert near(a["margin"],a["qty"]*a["entry"]/10)
    print("AUDIT_SELFTEST_PASS")

def query(sql):
    env=dict(os.environ, PGHOST="/var/run/postgresql", PGDATABASE="aetherflow_one",
             PGCONNECT_TIMEOUT="3", PGAPPNAME="aetherflow-parity-readonly",
             PGOPTIONS="-c statement_timeout=8000 -c lock_timeout=1000 -c default_transaction_read_only=on -c max_parallel_workers_per_gather=0")
    return json.loads(subprocess.check_output(["psql","-XAt","-P","pager=off","-v","ON_ERROR_STOP=1","-c",sql],env=env,text=True,timeout=12))

def bars(symbols,start,end,asof):
    assert symbols and all(re.fullmatch(r"[A-Za-z0-9_-]+",s) for s in symbols)
    health=query("""SELECT json_build_object('clients',count(*) FILTER (WHERE backend_type='client backend'),
    'active',count(*) FILTER (WHERE backend_type='client backend' AND state='active' AND pid<>pg_backend_pid()),
    'max_connections',current_setting('max_connections')::int) FROM pg_stat_activity""")
    if health["clients"]>health["max_connections"]*.7 or health["active"]>8:
        raise RuntimeError("DATABASE_BUSY")
    names=",".join("'"+s+"'" for s in symbols)
    rows=query(f"""SELECT coalesce(json_agg(x),'[]'::json) FROM (
      SELECT DISTINCT ON (symbol,candle_start) symbol, extract(epoch FROM candle_start)::bigint t,
      open::float8 o,high::float8 h,low::float8 l,close::float8 c,volume::float8 v,
      extract(epoch FROM receipt_timestamp)::float8 receipt
      FROM candles WHERE exchange='BINANCE_FUTURES' AND symbol IN ({names})
      AND interval='1m' AND closed=true AND candle_start>=to_timestamp({int(start)})
      AND candle_start<to_timestamp({int(end)}) AND receipt_timestamp<=to_timestamp({float(asof)})
      AND receipt_timestamp>=candle_start+interval '59 seconds'
      AND receipt_timestamp<=candle_start+interval '120 seconds'
      ORDER BY symbol,candle_start,receipt_timestamp,id) x""")
    out={}
    for b in rows:
        if (all(finite(b.get(k)) for k in ("o","h","l","c","v","receipt"))
            and min(b["o"],b["h"],b["l"],b["c"])>0 and b["v"]>=0
            and b["h"]>=max(b["o"],b["l"],b["c"])
            and b["l"]<=min(b["o"],b["h"],b["c"])
            and max(b["t"]+60,b["receipt"])<=asof):
            out[b["symbol"],b["t"]]=b
    return out

def audit(max_queries):
    now=time.time()
    assert json.loads(Path("config/paper.json").read_text())["dry_run"] is True
    # A short consistent SQLite read transaction; release before querying PostgreSQL.
    db=sqlite3.connect(DB.resolve().as_uri()+"?mode=ro",uri=True,timeout=3)
    db.row_factory=sqlite3.Row
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        accounts=[dict(x) for x in db.execute("SELECT * FROM accounts")]
        rows=[dict(x) for x in db.execute("SELECT * FROM trades ORDER BY opened,model,opportunity")]
        reservations={(x["model"],x["opportunity"]):dict(x) for x in db.execute("SELECT model,opportunity,due,confirmed,reserved,status,payload FROM reservations WHERE status='SIMULATED_FILLED'")}
        db.rollback()
    finally:
        db.close()
    counts=defaultdict(Counter)
    issues=[]
    def check(model, name, ok, key=None):
        counts[model][name+("_PASS" if ok else "_FAIL")]+=1
        if not ok and len(issues)<50:
            issues.append({"model":model,"check":name,"opportunity":key})
    check("SYSTEM","FOUR_ACCOUNTS",set(a["model"] for a in accounts)==set(MODELS))
    expected_sources={
        P/"frozen_feature_engine.py":"1a684b7c07cf3199a29493997a59d063353b0f5d1cfa2daf5333bba270396320",
        P/"phase70-preentry.py":"db3b7c562cce63cd632ed6b8242d3074d74ca4efba24ee04ff6698b69bbc18cb",
        P/"phase71-admission.py":"7a783f6c845f91a0888ac51e4379e1160dca96f325cdc42807bd22c8b77f2a15",
        P/"phase72-paper-ledger.py":"c8637257dbb2330f9cf705091297f972863c15028786a5d18bdf6e6b8b2f1229",
        P/"phase73-execution.py":"41065ea7e1990d85aa2f3a74fdb14687bea11a5fc959f94b5b8080e4c4226807",
        Path("ops/six_portfolios.py"):"9688b04e602c793be16fbe655bd143fe002abf4c3127d681822ac78fddb87387",
        Path("ops/matrix_research.py"):"5c2abfa9e21367fe43c48ac45a18256388a956f8834d87803d4030a06bd634e4",
    }
    for path,expected in expected_sources.items():
        check("SYSTEM","SOURCE_HASH",path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest()==expected,str(path))
    windows=defaultdict(set)
    valid=[]
    events=[]
    for r in rows:
        m,k=r["model"],r["opportunity"]
        try:
            p=json.loads(r["payload"])
            r["p"]=p
            assert m in MODELS and r["status"] in ("OPEN","CLOSED")
            assert all(finite(p.get(n)) for n in ("entry","stop","target","qty","margin","risk_budget","entry_observed"))
            assert 0<p["target"]<p["entry"]<p["stop"] and p["qty"]>0
            assert r["opened"]%60==0 and r["cursor"]%60==0
        except (KeyError,TypeError,ValueError,AssertionError):
            check(m,"PAYLOAD",False,k)
            continue
        counts[m][r["status"]]+=1
        check(m,"SIMULATION_ONLY",p.get("real_orders") is False and p.get("actual_exchange_fill") is False and p.get("simulated_fill") is True,k)
        z=reservations.get((m,k))
        ok=False
        if z:
            try:
                q=json.loads(z["payload"])
                ok=(z["due"]==r["opened"] and z["reserved"]<z["due"] and z["confirmed"]<z["due"]
                    and same_time(z["confirmed"],p.get("reservation_confirmed")) and q["observed"]<z["due"]
                    and q["parent"]["version"]=="parent-v2" and q["parent"]["decision"]=="PASS_PARENT"
                    and q["filter_decisions"][m]["decision"]=="PASS_FILTER" and q["signal"]["side"]=="short"
                    and q["geometry"]==p["geometry"])
            except (KeyError,TypeError,ValueError):
                pass
        check(m,"RESERVATION_AND_ADMISSION",ok,k)
        events.append((p["entry_observed"],0,r))
        if r["status"]=="CLOSED":
            if not finite(p.get("close_observed")) or not finite(r["pnl"]) or not finite(p.get("exit")) or r["closed"] is None:
                check(m,"CLOSED_PAYLOAD",False,k)
                continue
            events.append((p["close_observed"],1,r))
            counts[m]["REASON_"+str(r["reason"])]+=1
            check(m,"NET_PNL",near(net(p,p["exit"]),r["pnl"]) and near(p.get("pnl"),r["pnl"]) and p.get("reason")==r["reason"] and p.get("closed")==r["closed"],k)
        end=r["closed"] if r["status"]=="CLOSED" else r["cursor"]
        if not isinstance(end,int) or end<r["opened"] or end%60:
            check(m,"CURSOR",False,k)
            continue
        valid.append(r)
        # For an open position, cursor is the first not-yet-processed minute.
        for hour in range(r["opened"]//3600*3600,max(end,r["opened"]+60),3600):
            windows[hour].add(r["symbol"])
        if finite(p.get("btc_event")) and p.get("btc_exit_due") is not None:
            t=int(p["btc_event"])
            for hour in range((t-960)//3600*3600,t,3600):
                windows[hour].add("BTC-USDT-PERP")
    balances={a["model"]:a["initial"] for a in accounts}
    peak=dict(balances)
    open_positions=defaultdict(dict)
    closed=defaultdict(list)
    for observed,kind,r in sorted(events,key=lambda x:(x[0],x[1],x[2]["model"],x[2]["opportunity"])):
        m,k,p=r["model"],r["opportunity"],r["p"]
        if m not in balances:
            continue
        if kind==0:
            bal=balances[m]
            r["balance_at_entry"]=bal
            day=r["opened"]//86400*86400
            day_pnl=sum(v for t,_,v in closed[m] if day<=t<=r["opened"])
            day_start=bal-day_pnl
            check(m,"RISK_BUDGET",near(p["risk_budget"],min(bal,500.)*.005),k)
            check(m,"MARGIN_AND_SYMBOL_LOCK",p["margin"]<=bal-sum(x["p"]["margin"] for x in open_positions[m].values())+1e-8 and all(x["symbol"]!=r["symbol"] for x in open_positions[m].values()),k)
            # Drawdown peak follows chronological realized closes; compare only the approved realized-balance rules.
            check(m,"REALIZED_RISK_LIMITS",bal>0 and day_pnl>-.03*day_start and bal>peak[m]*.9,k)
            open_positions[m][k]=r
        else:
            balances[m]+=r["pnl"]
            closed[m].append((r["closed"],k,r["pnl"]))
            # Recompute peak in the engine's closed-time order.
            running=next(a["initial"] for a in accounts if a["model"]==m)
            pk=running
            for _,_,v in sorted(closed[m]):
                running+=v
                pk=max(pk,running)
            peak[m]=pk
            open_positions[m].pop(k,None)
    for a in accounts:
        m=a["model"]
        check(m,"ACCOUNT_CONFIG",near(a["initial"],500.) and a["leverage"]==10 and near(a["risk"],.005))
        check(m,"BALANCE_RECONCILIATION",near(a["balance"],a["initial"]+sum(r["pnl"] for r in rows if r["model"]==m and r["status"]=="CLOSED" and finite(r["pnl"]))))
    cache={}
    attempted=0
    blocked=None
    for h,ss in sorted(windows.items()):
        names=sorted(ss)
        for i in range(0,len(names),16):
            if attempted>=max_queries or time.time()-now>120:
                blocked="QUERY_BUDGET_OR_TIME_LIMIT"
                break
            attempted+=1
            try:
                cache.update(bars(names[i:i+16],h,h+3600,now))
            except (RuntimeError,subprocess.SubprocessError,ValueError,AssertionError) as e:
                blocked=type(e).__name__ if str(e)!="DATABASE_BUSY" else "DATABASE_BUSY"
                break
        if blocked:
            break
    for r in valid:
        m,k,p=r["model"],r["opportunity"],r["p"]
        first=cache.get((r["symbol"],r["opened"]))
        if first and "balance_at_entry" in r:
            try:
                ex=expected_geometry(first["o"],p["geometry"],r["balance_at_entry"])
                check(m,"ENTRY_GEOMETRY_QTY",all(near(p.get(f),ex[f]) for f in ("entry","stop","target","qty","margin","risk_budget","risk_distance")) and all(near(p["geometry"].get(f),ex[f]) for f in ("stop_scale","reward_risk")) and same_time(p.get("entry_candle_receipt"),first["receipt"]),k)
            except (ValueError,TypeError,KeyError,ZeroDivisionError):
                check(m,"ENTRY_GEOMETRY_QTY",False,k)
        else:
            counts[m]["ENTRY_GEOMETRY_QTY_UNVERIFIED"]+=1
        if p.get("btc_exit_due") is not None:
            try:
                t=int(p["btc_event"])
                seq=[cache.get(("BTC-USDT-PERP",x)) for x in range(t-960,t,60)]
                if all(seq):
                    move=seq[-1]["c"]/seq[0]["c"]-1
                    known=max(t,max(b["receipt"] for b in seq))
                    check(m,"BTC_RESERVATION",move>=.005 and near(move,p["btc_move"]) and same_time(known,p["btc_known"]) and known<=p["btc_observed"] and p["btc_exit_due"]==math.ceil((p["btc_observed"]+5)/60)*60 and p["btc_exit_confirmed"]<p["btc_exit_due"],k)
                else:
                    counts[m]["BTC_RESERVATION_UNVERIFIED"]+=1
            except (KeyError,TypeError,ValueError,ZeroDivisionError):
                check(m,"BTC_RESERVATION",False,k)
        end=r["closed"] if r["status"]=="CLOSED" else r["cursor"]
        found=None
        gap=False
        for t in range(r["opened"],end,60):
            b=cache.get((r["symbol"],t))
            if not b:
                gap=True
                break
            result=touch(p,b,t)
            if result is not None:
                found=(t,result)
                break
        if gap:
            counts[m]["FIRST_TOUCH_UNVERIFIED"]+=1
        elif r["status"]=="CLOSED":
            ok=False
            if found:
                t,(reason,price,amb)=found
                ok=(t+60==r["closed"] and reason==r["reason"] and near(price,p["exit"]) and bool(p.get("ambiguous"))==amb)
                if amb:
                    counts[m]["SAME_BAR_BOTH"]+=1
            check(m,"FIRST_TOUCH",ok,k)
        else:
            check(m,"OPEN_NO_PRIOR_TOUCH",found is None,k)
    result={"audit_version":"four-model-parity-v1","snapshot_epoch":now,"read_only":True,
            "real_orders":False,"counts":{m:dict(c) for m,c in counts.items()},
            "queries_attempted":attempted,"query_blocked":blocked,"issues":issues,
            "limitations":["Checks stored context and route values, not a full independent recomputation of every historical indicator.",
            "No historical archive extraction; unavailable candles remain unverified.",
            "Absent TP/BTC/same-bar cases are not evidence of successful live-case validation.",
            "Ledger event order inferred from recorded observation times; mismatches require inspection.",
            "Funding excluded under current rules. No deployment or source modification."]}
    print(json.dumps(result,indent=2,allow_nan=False))

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--self-test",action="store_true")
    parser.add_argument("--max-queries",type=int,default=36,choices=range(1,121),metavar="1..120")
    args=parser.parse_args()
    selftest()
    if not args.self_test:
        audit(args.max_queries)
