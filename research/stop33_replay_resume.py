"""Historical STOP33 SHORT research replay, Binance only; no orders or live state.
Uses pinned RINNG and original STOP33 signal, levels, risk, routing, exit functions.
Historical publication and Matrix processing times are explicit proxies.
"""
import argparse
import ast
import csv
import hashlib
import json
import math
import sqlite3
import sys
from collections import Counter
from pathlib import Path

import numpy as np
import polars as pl
from rinng.analysis import agents
from rinng.store.schemas import OHLCV, rows_to_frame

ROOT = Path(__file__).resolve().parent
if not (ROOT/"ops").exists():
    ROOT = ROOT.parent
sys.path.insert(0,str(ROOT/"ops"))
import six_portfolios as core
import matrix_research as m
from stop33_long import is_stable_symbol

# Load only audited pure functions, not the original live runner's top-level
# config assertions, filesystem state, or network loops.
src = ROOT/"data/stop33-paper-4h.1xwU2lKH/run.py"
names = {"num","route","hurst_rs","entry_chase_pct","entry_position","position_exit_bar"}
tree = ast.parse(src.read_text())
nodes = [n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
assert {n.name for n in nodes} == names
exec(compile(ast.Module(body=nodes,type_ignores=[]),str(src),"exec"),globals())

M=60000
ANCHOR=[("BTC Lead-Lag","<",.5),("Volatility Jump","<",2.5),
        ("Hurst Exponent",">=",.5),("Spot-Futures Basis","<",10.)]
REQUIRED=[x[0] for x in ANCHOR]+["Approach Acceleration","Volume Exhaustion"]

def rawrow(r):
    t=int(r[0])
    if int(r[6])<t or not all(math.isfinite(float(r[i])) for i in (1,2,3,4,5,7,9)):
        raise ValueError("Bad candle")
    o,h,l,c,v,q,b=(float(r[i]) for i in (1,2,3,4,5,7,9))
    if not 0<l<=min(o,c)<=max(o,c)<=h or v<0 or q<0 or not 0<=b<=v+1e-8:
        raise ValueError("Invalid OHLCV")
    return dict(open_time=t,open=o,high=h,low=l,close=c,volume=v,quote_volume=q,
                trades=int(r[8]),taker_buy_volume=b,is_closed=True)

def compact(r):
    return dict(o=r["open"],h=r["high"],l=r["low"],c=r["close"],v=r["volume"])

def aggregate(points,step):
    out={}
    lo=min(points); hi=max(points)+M
    for t in range((lo+step-1)//step*step,hi-step+1,step):
        batch=[points.get(x) for x in range(t,t+step,M)]
        if not all(batch): continue
        out[t]=dict(open_time=t,open=batch[0]["open"],high=max(x["high"] for x in batch),
                    low=min(x["low"] for x in batch),close=batch[-1]["close"],
                    volume=sum(x["volume"] for x in batch),quote_volume=sum(x["quote_volume"] for x in batch),
                    trades=sum(x["trades"] for x in batch),
                    taker_buy_volume=sum(x["taker_buy_volume"] for x in batch),is_closed=True)
    return out

def series(rows):
    return {int(r[0]):rawrow(r) for r in rows}

def suffix(points,cut,step,n):
    a=[]
    for t in range(cut-step,cut-(n+1)*step,-step):
        if t not in points: break
        a.append(points[t])
    return a[::-1]

def frame(rows,symbol,tf):
    return rows_to_frame(OHLCV,rows,exchange="binance",symbol=symbol,timeframe=tf)

def hist_features(a):
    c=np.array([r["close"] for r in a],float)
    v=np.array([r["volume"] for r in a],float)
    f={}
    if len(c)>=49: f["returns48"]=np.diff(np.log(c[-49:]))
    if len(c)>=26:
        rr=np.diff(np.log(c[-26:])); sd=np.std(rr[:-1],ddof=1)
        if sd>1e-12: f["Volatility Jump"]=max(0.,float((rr[-1]-rr[:-1].mean())/sd))
        vv=v[-15:]
        if vv[:-3].mean()>0: f["Volume Exhaustion"]=float(vv[-3:].mean()/vv[:-3].mean())
    if len(c)>=97:
        h=hurst_rs(np.diff(np.log(c[-97:])))
        if h is not None: f["Hurst Exponent"]=h
    return f

def context(a):
    if len(a)<300: return None,None
    a=a[-300:]
    bars=[dict(h=max(r["high"] for r in a[i:i+3]),l=min(r["low"] for r in a[i:i+3]),c=a[i+2]["close"]) for i in range(0,300,3)]
    tr=[max(b["h"]-b["l"],abs(b["h"]-p["c"]),abs(b["l"]-p["c"])) for p,b in zip(bars,bars[1:])]
    atr=sum(tr[:14])/14
    for x in tr[14:]: atr=(atr*13+x)/14
    ref=bars[-1]["c"]
    last=a[-15:]
    tr5=sum(max(b["high"]-b["low"],abs(b["high"]-p["close"]),abs(b["low"]-p["close"])) for p,b in zip(last,last[1:]))
    width=max(b["high"] for b in last[1:])-min(b["low"] for b in last[1:])
    chop=100*math.log10(tr5/width)/math.log10(14) if tr5>0 and width>0 else None
    ctx=dict(atr_pct=100*atr/ref,ref=ref,low8=min(x["l"] for x in bars[-8:]),
             high8=max(x["h"] for x in bars[-8:])) if atr>0 else None
    return ctx,chop

def feature_set(a,btc,spot,minute,opened,cut):
    f=hist_features(a)
    own=f.pop("returns48",None)
    if own is not None and btc is not None:
        pairs=[]
        for lag in (1,2,3):
            x=btc[:45-lag]; y=own[lag:45]
            if np.std(x)>1e-12 and np.std(y)>1e-12:
                pairs.append((float(np.corrcoef(x,y)[0,1]),lag))
        if pairs:
            corr,lag=max(pairs)
            adverse=100*float(np.expm1(btc[-lag:].sum()))
            change=100*float(np.expm1(own[-lag:].sum()))
            f["BTC Lead-Lag"]=max(0.,adverse-change) if corr>=.30 and adverse>0 else 0.
    # Original basis function deliberately skips multiplier contracts.
    if not (len(a)==0) and cut-5*M in spot:
        f["Spot-Futures Basis"]=10000*(a[-1]["close"]/spot[cut-5*M]["close"]-1)
    t=(opened-2*M)//M*M
    points=[minute.get(x) for x in range(t-23*M,t+M,M)]
    if all(points):
        hh,ll,cc=[np.array([p[k] for p in points],float) for k in ("h","l","c")]
        tr=np.maximum.reduce([hh[1:]-ll[1:],abs(hh[1:]-cc[:-1]),abs(ll[1:]-cc[:-1])])/cc[:-1]
        scale=float(np.mean(tr[:-6])); rr=-np.diff(np.log(cc))
        if scale>1e-12: f["Approach Acceleration"]=float((np.mean(rr[-3:])-np.mean(rr[-12:-3]))/scale)
    return f

def load(db,sym,out):
    rec=json.loads((out/"history"/(sym+".json")).read_text())
    if rec["symbol"]!=sym: raise ValueError("Wrong symbol")
    capture={}
    for t,p in db.execute("SELECT minute,payload FROM bars WHERE symbol=? ORDER BY minute",(sym,)):
        row=json.loads(p)
        if int(row[0])!=t or int(row[6])!=t+M-1: raise ValueError("Capture timestamp mismatch")
        capture[t]=rawrow(row)
    if not capture: raise ValueError("No capture")
    data=rec["data"]
    one=series(data.get("futures_1m",[])); one.update(capture)
    five=series(data.get("futures_5m",[])); five.update(aggregate(capture,5*M))
    hour=series(data.get("futures_1h",[])); hour.update(aggregate(capture,60*M))
    spot={} if __import__("re").match(r"^\d{3,}",sym) else series(data.get("spot_5m",[]))
    funding=sorted((int(r["fundingTime"]),float(r["fundingRate"])) for r in data.get("funding",[]))
    return {t:compact(r) for t,r in one.items()},five,hour,spot,funding,rec["errors"]

def replay_symbol(sym,db,out,start,end,btc5,args,counts,missing):
    canonical=sym.removesuffix("USDT")+"-USDT-PERP"
    if is_stable_symbol(canonical): counts["STABLE_EXCLUDED"]+=1; return []
    minute,five,hour,spot,funding,errors=load(db,sym,out)
    for key in errors: counts["DOWNLOAD_ERROR_"+key]+=1
    results=[]; busy_until=start
    # All cutoff snapshots use only completed candles at that cutoff.
    for cut in range(start//(15*M)*(15*M),end,15*M):
        counts["SCAN_SLOTS"]+=1
        a=suffix(five,cut,5*M,864)
        b=suffix(hour,cut//(60*M)*(60*M),60*M,720)
        if len(a)<300 or len(b)<30:
            counts["INSUFFICIENT_HISTORY_SLOTS"]+=1; continue
        if len(a)<864 or len(b)<720: counts["SHORTENED_HISTORY_SLOTS"]+=1
        if sum(r["quote_volume"] for r in a[-288:])<2_000_000:
            counts["LOW_TURNOVER"]+=1; continue
        ctx,chop=context(a)
        if ctx is None or chop is None or chop>=61.8:
            counts["CHOP_OR_CONTEXT_BLOCK"]+=1; continue
        rate=next((rate for t,rate in reversed(funding) if t<=cut),None)
        derivs={"funding":{"rate_pct":100*rate}} if rate is not None else {}
        if rate is None: counts["FUNDING_PROXY_MISSING_SLOTS"]+=1
        s=agents.snapshot(frame(a,canonical,"5m"),frame(b,canonical,"1h"),derivs=derivs,
                          price_chg_24h=100*(a[-1]["close"]/a[-289]["close"]-1))
        votes=agents.votes(s); verdict=agents.verdict(votes)
        if verdict["lean"]!="short": continue
        scenarios=[p for p in agents.scenarios(s,votes,"short") if p["side"]=="short" and p["aligned"]]
        if not scenarios: continue
        p=scenarios[0]; lo,hi=map(float,p["zone"]); stop=float(p["stop"]); target=float(p["target"])
        if not all(math.isfinite(x) and x>0 for x in (lo,hi,stop,target)) or lo>hi: continue
        counts["SHORT_PLANS"]+=1
        published=cut+args.scan_delay_min*M
        plan_start=(published+5*M-1)//(5*M)*(5*M)
        # Assume next scheduled publication supersedes previous plan.
        expiry=min(published+20*M,cut+30*M,cut+15*M+args.scan_delay_min*M)
        # Original core.signal operates in seconds.
        plan=dict(tag=str(cut),symbol=canonical,side="short",sign=-1,lo=lo,hi=hi,
                  stop=stop,target=target,start=plan_start//1000,expires=expiry//1000)
        market={t//1000:minute[t] for t in range(plan_start,min(expiry,end),M) if t in minute}
        for signal_end in range(plan_start+5*M,min(expiry,end),5*M):
            matrix_open=signal_end+M
            opened=matrix_open+args.matrix_delay_min*M
            if matrix_open<start or opened<start or opened>=min(expiry,end) or opened<busy_until: continue
            sig=core.signal(plan,market,signal_end//1000)
            if sig is None: continue
            counts["MATRIX_SIGNALS"]+=1
            if matrix_open not in minute or opened not in minute:
                counts["ENTRY_CANDLE_MISSING"]+=1; continue
            raw=minute[matrix_open]["o"]
            e=raw*(1-core.SLIP)
            levels,error=m.levels(dict(sign=-1),e,"HYBRID",ctx)
            if error or core.position(dict(sign=-1,stop=levels[0],target=levels[1]),raw,500.,matrix_open//1000) is None:
                counts["F01_HYBRID_RISK_BLOCK"]+=1; continue
            bt=hist_features(suffix(btc5,cut,5*M,97)).get("returns48")
            f=feature_set(a,bt,spot,minute,matrix_open,cut)
            absent=[k for k in REQUIRED if not num(f.get(k))]
            for k in absent: missing[k]+=1
            blocked=[k for k,op,v in ANCHOR if num(f.get(k)) and not (f[k]<v if op=="<" else f[k]>=v)]
            if blocked:
                for k in blocked: counts["FILTER_BLOCK_"+k]+=1
                continue
            setup=dict(side="short",source_entry=e,context15=ctx,geometry=route(f))
            pos,_,reason=entry_position(setup,minute[opened],opened//1000,None)
            if reason:
                counts["ENTRY_BLOCK_"+reason]+=1; continue
            counts["ENTERED"]+=1
            row=dict(symbol=sym,side="SHORT",cut_ms=cut,signal_ms=signal_end,entry_ms=opened,
                     entry=pos["entry"],stop=pos["stop"],target=pos["target"],qty=pos["qty"],
                     stop_multiplier=setup["geometry"][0],target_r=setup["geometry"][1],
                     missing_features=";".join(absent),status="OPEN",mfe_r=0.)
            for t in range(opened,end,M):
                bar=minute.get(t)
                if bar is None:
                    row["status"]="UNKNOWN"; busy_until=end; break
                result=position_exit_bar(pos,bar)
                if result is None:
                    row["mfe_r"]=max(row["mfe_r"],(pos["entry"]-bar["l"])/pos["risk_distance"])
                    continue
                why,price,amb=result
                pnl=pos["qty"]*(-(price-pos["entry"])-core.FEE*(price+pos["entry"]))
                if why=="TP" and not amb: row["mfe_r"]=max(row["mfe_r"],(pos["entry"]-pos["target"])/pos["risk_distance"])
                row.update(status="AMBIGUOUS" if amb else why,exit_ms=t+M,exit=price,pnl=pnl,
                           net_r_budget=pnl/pos["risk_budget"],net_r_price=pnl/(pos["qty"]*pos["risk_distance"]))
                busy_until=t+M
                break
            else: busy_until=end
            results.append(row)
            # One entry per original candidate plan.
            break
    return results

def atomic(path,obj):
    tmp=path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj,indent=2,allow_nan=False))
    tmp.replace(path)

def worker(task):
    sym,live,prepared,start,end,args=task
    counts=Counter(); missing=Counter()
    with sqlite3.connect((live/"live.sqlite").as_uri()+"?mode=ro",uri=True) as db:
        btc5=load(db,"BTCUSDT",prepared)[1]
        rows=replay_symbol(sym,db,prepared,start,end,btc5,args,counts,missing)
    return dict(symbol=sym,rows=rows,counts=dict(counts),missing=dict(missing))

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--live",required=True,type=Path)
    ap.add_argument("--prepared",required=True,type=Path)
    ap.add_argument("--out",required=True,type=Path)
    ap.add_argument("--scan-delay-min",type=int,default=1)
    ap.add_argument("--matrix-delay-min",type=int,default=3)
    ap.add_argument("--workers",type=int,default=2)
    args=ap.parse_args()
    if args.workers<1: ap.error("Invalid workers")
    if not 0<=args.scan_delay_min<15 or not 1<=args.matrix_delay_min<15: ap.error("Invalid delay")
    live,prepared,out=[p.resolve() for p in (args.live,args.prepared,args.out)]
    if out==live or live in out.parents or out==prepared: ap.error("Use separate output directory")
    out.mkdir(parents=True,exist_ok=True)
    checkpoints=out/"checkpoints"; checkpoints.mkdir(exist_ok=True)
    manifest=json.loads((prepared/"manifest.json").read_text())
    summary=json.loads((live/"summary.json").read_text())
    start,end=manifest["start_ms"],manifest["end_ms"]
    if (start,end)!=(summary["start_ms"],summary["end_ms"]) or summary["status"]!="COMPLETE":
        raise ValueError("Input session mismatch")
    if summary["data"]["missing_late_conflict"] or summary["data"]["conflicts"]: raise ValueError("Capture quality failed")
    symbols=manifest["symbols"]
    allrows=[]; counts=Counter(); missing=Counter(); errors={}
    with sqlite3.connect((live/"live.sqlite").as_uri()+"?mode=ro",uri=True) as db:
        if db.execute("SELECT count(*) FROM conflicts").fetchone()[0]: raise ValueError("Capture conflict")
        if db.execute("SELECT count(*) FROM bars").fetchone()[0]!=manifest["capture_rows"]: raise ValueError("Capture row count changed")
        if [x[0] for x in db.execute("SELECT DISTINCT symbol FROM bars ORDER BY symbol")]!=symbols: raise ValueError("Capture symbols changed")
    import os,time,multiprocessing
    from concurrent.futures import ProcessPoolExecutor,as_completed
    import fcntl
    lock=(out/"run.lock").open("a")
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    identity=dict(code=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  manifest=hashlib.sha256((prepared/"manifest.json").read_bytes()).hexdigest(),
                  live=str(live),prepared=str(prepared),start=start,end=end,
                  scan_delay=args.scan_delay_min,matrix_delay=args.matrix_delay_min)
    config=out/"run_config.json"
    if config.exists() and json.loads(config.read_text())!=identity:
        raise ValueError("Checkpoint configuration mismatch; choose new output")
    if not config.exists(): atomic(config,identity)
    done=set()
    began=time.monotonic()
    def consume(record):
        sym=record["symbol"]
        allrows.extend(record["rows"]);counts.update(record["counts"]);missing.update(record["missing"])
        done.add(sym)
    for sym in symbols:
        p=checkpoints/(sym+".json")
        if p.exists():
            record=json.loads(p.read_text())
            if record["symbol"]!=sym: raise ValueError("Wrong checkpoint")
            consume(record)
    initial=len(done)
    def progress():
        closed=[r for r in allrows if r["status"] in ("TP","SL")]
        elapsed=time.monotonic()-began
        remaining=len(symbols)-len(done)-len(errors)
        rate=(len(done)-initial)/max(elapsed,1e-9)
        state=dict(stage="replay",done=len(done),total=len(symbols),
                   percent=round(100*len(done)/len(symbols),2),errors=errors,
                   entered=len(allrows),closed=len(closed),
                   TP=sum(r["status"]=="TP" for r in closed),
                   SL=sum(r["status"]=="SL" for r in closed),
                   net_r_budget=sum(r["net_r_budget"] for r in closed),
                   eta_seconds=round(remaining/rate) if rate>0 else None)
        atomic(out/"progress.json",state)
        print(json.dumps(state),flush=True)
    progress()
    os.environ["POLARS_MAX_THREADS"]="1"
    os.environ["OPENBLAS_NUM_THREADS"]="1"
    os.environ["OMP_NUM_THREADS"]="1"
    with ProcessPoolExecutor(max_workers=args.workers,mp_context=multiprocessing.get_context("spawn")) as pool:
        futures={pool.submit(worker,(sym,live,prepared,start,end,args)):sym for sym in symbols if sym not in done}
        for future in as_completed(futures):
            sym=futures[future]
            try:
                record=future.result()
                atomic(checkpoints/(sym+".json"),record)
                consume(record)
            except Exception as exc:
                errors[sym]=f"{type(exc).__name__}: {exc}"
                print("SYMBOL_ERROR",sym,errors[sym],flush=True)
            progress()
    closed=sorted([r for r in allrows if r["status"] in ("TP","SL")],key=lambda r:(r["exit_ms"],r["symbol"]))
    n=len(closed); tp=sum(r["status"]=="TP" for r in closed)
    peak=equity=dd=0.
    # Combine simultaneous closures before calculating closed-trade drawdown.
    from itertools import groupby
    for _,group in groupby(closed,key=lambda r:r["exit_ms"]):
        equity+=sum(r["net_r_budget"] for r in group); peak=max(peak,equity); dd=max(dd,peak-equity)
    report=dict(status="COMPLETE_WITH_SYMBOL_ERRORS" if errors else "COMPLETE",
        mode="STOP33_BINANCE_SHORT_HISTORICAL_PROXY",symbols=len(symbols),symbol_errors=errors,
        start_ms=start,end_ms=end,entered=len(allrows),closed=n,TP=tp,SL=n-tp,
        tp_pct=100*tp/n if n else None,wins=sum(r["pnl"]>0 for r in closed),
        losses=sum(r["pnl"]<0 for r in closed),flat=sum(r["pnl"]==0 for r in closed),
        net_r_budget=sum(r["net_r_budget"] for r in closed),
        net_r_price=sum(r["net_r_price"] for r in closed),
        drawdown_r_budget=dd,other_status=dict(Counter(r["status"] for r in allrows)),
        counts=dict(counts),missing_features_candidate_counts=dict(missing),
        closed_missing_basis=sum("Spot-Futures Basis" in r["missing_features"].split(";") for r in closed),
        ambiguous_stop_first_r_budget=sum(r["net_r_budget"] for r in allrows if r["status"]=="AMBIGUOUS"),
        scan_delay_min=args.scan_delay_min,matrix_delay_min=args.matrix_delay_min,
        original_runner_sha256=hashlib.sha256(src.read_bytes()).hexdigest(),
        limitations=["No OKX or LONG or opposite-lane veto",
            "Historical publication and Matrix delay proxies; original 640-model Matrix occupancy not reproduced",
            "One independent SHORT per symbol; no real orders or portfolio capital constraint",
            "Funding input is last settled rate; funding cashflows excluded",
            "Missing optional features follow original KEEP_BASELINE policy",
            "Same-candle unresolved trades excluded from headline results; stop-first sensitivity separate",
            "Price R and original risk-budget R reported separately; baseline normalization differs",
            "No post-window candles used; open trades not force-closed"])
    fields=sorted({k for r in allrows for k in r}) or ["symbol","status"]
    with (out/"trades.csv").open("w",newline="") as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(allrows)
    atomic(out/"summary.json",report)
    print(json.dumps({k:v for k,v in report.items() if k not in ("symbol_errors","counts","limitations")}),flush=True)

if __name__=="__main__":
    main()
