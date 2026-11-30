#!/usr/bin/env python3
"""Read-only source-to-signal audit: archived prospective snapshots and stored decisions.
No historic research archive extraction, trading imports, network fetches or DB writes.
"""
import ast, gzip, hashlib, json, math, os, re, runpy, sqlite3, subprocess, time
from pathlib import Path
from collections import Counter, defaultdict
from datetime import datetime
import numpy as np

P=Path("data/short280-phase1.wtndovb7")
Q=P/"prospective-evidence"
DB=Q/"paper-forward.sqlite"
BTC="BTC-USDT-PERP"
COUNTS=Counter()
ISSUES=[]
MISSING=Counter()
COVERAGE=Counter()
START=time.monotonic()
MAX_BATCHES=80
BATCHES=0

def ck(name, ok, key=""):
    COUNTS[name+("_PASS" if ok else "_FAIL")]+=1
    if not ok and len(ISSUES)<60:
        ISSUES.append({"check":name,"key":str(key)})

def unknown(name):
    COUNTS[name+"_UNVERIFIED"]+=1

def eq(a,b):
    if type(a) in (float,int) and type(b) in (float,int):
        return math.isclose(a,b,rel_tol=1e-9,abs_tol=1e-10)
    if isinstance(a,dict) and isinstance(b,dict):
        return a.keys()==b.keys() and all(eq(v,b[k]) for k,v in a.items())
    if isinstance(a,list) and isinstance(b,list):
        return len(a)==len(b) and all(eq(x,y) for x,y in zip(a,b))
    return a==b

def load(p):
    with gzip.open(p,"rt") as f:
        return json.load(f)

def funcs(path,names,scope):
    nodes=[n for n in ast.parse(path.read_text()).body if isinstance(n,ast.FunctionDef) and n.name in names]
    assert {n.name for n in nodes}==set(names)
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),"exec"),scope)
    return scope

def digest(rule):
    return hashlib.sha256(json.dumps(rule,sort_keys=True,separators=(",",":")).encode()).hexdigest()

def chop_context(rows,cut):
    d={b["t"]:b for b in rows}
    a=[d.get(cut-i*300) for i in range(15,0,-1)]
    chop=None
    if all(a):
        tr=sum(max(b["high"]-b["low"],abs(b["high"]-p["close"]),abs(b["low"]-p["close"])) for p,b in zip(a,a[1:]))
        width=max(b["high"] for b in a[1:])-min(b["low"] for b in a[1:])
        if tr>0 and width>0:
            chop=100*math.log10(tr/width)/math.log10(14)
    end=cut//900*900
    bs=[]
    for t in range(end-900*100,end,900):
        g=[d.get(t+j*300) for j in range(3)]
        if not all(g): return chop,None
        if any(not all(type(x.get(k)) in (float,int) and math.isfinite(x[k]) and x[k]>0 for k in ("high","low","close")) or not x["low"]<=x["close"]<=x["high"] for x in g): return chop,None
        bs.append(dict(h=max(x["high"] for x in g),l=min(x["low"] for x in g),c=g[-1]["close"]))
    tr=[max(b["h"]-b["l"],abs(b["h"]-a["c"]),abs(b["l"]-a["c"])) for a,b in zip(bs,bs[1:])]
    atr=sum(tr[:14])/14
    for x in tr[14:]: atr=(13*atr+x)/14
    if atr<=0: return chop,None
    ref=bs[-1]["c"]
    return chop,dict(atr_pct=100*atr/ref,ref=ref,low8=min(x["l"] for x in bs[-8:]),high8=max(x["h"] for x in bs[-8:]),cutoff=end)

def audit():
    global BATCHES
    assert json.loads(Path("config/paper.json").read_text())["dry_run"] is True
    expected={"data/short280-phase1.wtndovb7/frozen_feature_engine.py":"1a684b7c07cf3199a29493997a59d063353b0f5d1cfa2daf5333bba270396320","data/short280-phase1.wtndovb7/phase45-frozen-evaluator.py":"c07425fc1dba98566c0b20c81f7c7cf1cde0c3076418cc1d5c43ff2cef2f7895","data/short280-phase1.wtndovb7/phase53-recovered-technical.py":"aef3ffc1d6395d6faa546bb3084cf588f2d66defa7e34999d0feb4d04199c1c3","data/short280-phase1.wtndovb7/phase54-entry-feature-audit.py":"bcfe2f2e47b5b16810efeb93adc83a8f90162acf231988ea41fab6dbe6efb301","data/short280-phase1.wtndovb7/phase55-prospective-evidence.py":"52e15181e0d4404f885bfebe128b01731280f5fd18d6f7be8882f74cdd67db64","data/short280-phase1.wtndovb7/phase70-preentry.py":"db3b7c562cce63cd632ed6b8242d3074d74ca4efba24ee04ff6698b69bbc18cb","data/short280-phase1.wtndovb7/phase71-admission.py":"7a783f6c845f91a0888ac51e4379e1160dca96f325cdc42807bd22c8b77f2a15","data/short280-phase1.wtndovb7/short200-phase45-frozen-evaluator.json":"0a65876fb3d7e763ad3d43e1f9c6eb79f2d9261b5d33123f531df93418f7edc5","ops/rinng_scan.py":"9edb654a5cafa77f30e15fee4b707212944d5144f440353c229721a3b7ef64ae","ops/six_portfolios.py":"9688b04e602c793be16fbe655bd143fe002abf4c3127d681822ac78fddb87387"}
    wrong=[p for p,h in expected.items() if not Path(p).is_file() or hashlib.sha256(Path(p).read_bytes()).hexdigest()!=h]
    if wrong:
        print(json.dumps({"version":"model-source-parity-finish-v1","read_only":True,"source_hash_mismatch":wrong,"status":"BLOCKED_SOURCE_DRIFT"},indent=2))
        return
    COUNTS["SOURCE_HASH_PASS"]=len(expected)
    model=json.loads((P/"short200-phase45-frozen-evaluator.json").read_text())["models"]
    hashes={"ORIGINAL_STOP38":"13851e34e0af955f5810afb23e95be36bf93e1a1e70354866598b82b4361c664","PRICE_ONLY":"ddff53253e5b6f60cfed3d45f2e6d544f6778bb6434fa42d75f0b5ca812d5590","WITHOUT_UNVERIFIED_TECH":"e3036e720db9d56038ee090bd67612dad45c5b381c0cea2b05a2b645dc3aa6d7","STOP7_FULL":"d800a25a7d75169ff89b1ccbdcb1f2c0a5fe8f641c741eda9edb7805a4989262"}
    assert {m["name"]:digest(m["rule"]) for m in model}==hashes
    ev=funcs(P/"phase45-frozen-evaluator.py",{"evaluate"},{"math":math})["evaluate"]
    signal=funcs(Path("ops/six_portfolios.py"),{"signal"},{})["signal"]
    geom=funcs(P/"phase54-entry-feature-audit.py",{"num","known","acceleration","route"},{"math":math,"np":np})
    adm=funcs(P/"phase71-admission.py",{"finite","admission"},{"math":math,"ANCHOR":(("BTC Lead-Lag","LT",.5),("Volatility Jump","LT",2.5),("Hurst Exponent","GE",.5),("Spot-Futures Basis","LT",10.),("OKX Agent Momentum","GE",0.))})["admission"]
    engine=runpy.run_path(str(P/"frozen_feature_engine.py"))
    env=dict(os.environ,PGHOST="/var/run/postgresql",PGDATABASE="aetherflow_one",PGCONNECT_TIMEOUT="3",PGAPPNAME="aetherflow-source-parity",PGOPTIONS="-c statement_timeout=8000 -c lock_timeout=1000 -c default_transaction_read_only=on -c max_parallel_workers_per_gather=0")
    pg=funcs(P/"phase70-preentry.py",{"finite","query","health","names","candles","rollups"},{"math":math,"json":json,"subprocess":subprocess,"env":env,"re":re,"defaultdict":defaultdict})
    # The earlier report contained only aggregate counts, not the checked IDs.
    # Reconstruct its first 223 opportunities in due/key order; do not rerun
    # technical, CHOP, ATR context, or execution tests that already passed.
    db=sqlite3.connect(DB.resolve().as_uri()+"?mode=ro",uri=True,timeout=3)
    db.row_factory=sqlite3.Row
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        total=db.execute("SELECT count(*) FROM (SELECT DISTINCT opportunity FROM decisions)").fetchone()[0]
        keys=[r[0] for r in db.execute("SELECT opportunity FROM decisions GROUP BY opportunity ORDER BY min(due),opportunity LIMIT 223")]
        assert len(keys)==223, "previous cohort not available"
        placeholders=",".join("?" for _ in keys)
        rows=[dict(r) for r in db.execute("SELECT * FROM decisions WHERE opportunity IN ("+placeholders+") ORDER BY due,opportunity,model",keys)]
        db.rollback()
    finally:
        db.close()
    rules={m["name"]:m["rule"] for m in model}
    items={}
    members=defaultdict(set)
    for r in rows:
        x=json.loads(r["payload"])
        k=r["opportunity"]
        m=r["model"]
        members[k].add(m)
        items.setdefault(k,x)
        f=ev(rules[m],x["features"])
        expected_filter="REJECT" if f["matched"] else "PASS_FILTER"
        actual=x["filter_decisions"][m]
        ck("FILTER_DECISION",expected_filter==actual["decision"] and f["missing"]==actual["missing"],m+":"+k)
        parent=x["parent"]
        a=adm(parent["chop"],parent["features"])
        status=("PARENT_REJECT" if a["decision"]!="PASS_PARENT" else "FILTER_REJECT" if expected_filter=="REJECT" else "MISSING_CONTEXT" if not x["geometry"].get("context15") else "ENTRY_CANDIDATE")
        ck("LEDGER_STATUS",r["status"]==status,m+":"+k)
        ck("DECISION_PRE_ENTRY",x["observed"]<=r["observed"]<r["due"],m+":"+k)
    for k,ms in members.items():
        ck("FOUR_MODELS_PER_OPPORTUNITY",ms==set(rules),k)
    bytag=defaultdict(list)
    for k,x in items.items():
        bytag[x["signal"]["tag"]].append((k,x))
    tags_done=set()
    price_done={}
    entry_done={}
    accel_done={}
    matched_tags=set()
    errors=[]
    def compare_features(old,new):
        same=set(old)==set(new)
        diff=[f for f in set(old)&set(new) if not eq(old[f],new[f])]
        if diff:
            return "FAIL",sorted(diff)
        if not same:
            return "UNVERIFIED_AVAILABILITY_DRIFT",sorted(set(old)^set(new))
        return "PASS",[]
    def register(bucket,key,state,details=None):
        bucket[key]=state
        if state!="PASS" and len(errors)<60:
            errors.append({"key":key,"check":("PRICE_FLOW" if bucket is price_done else "ENTRY_SIGNAL" if bucket is entry_done else "ACCELERATION"),"state":state,"detail":details})
    for path in sorted(Q.glob("preentry-*.json.gz")):
        if time.monotonic()-START>240 or BATCHES>=MAX_BATCHES:
            break
        d=load(path)
        selected={s:c for s,c in d["candidates"].items() if c["plan"]["tag"] in bytag and c["plan"]["tag"] not in tags_done}
        if not selected:
            continue
        cut=int(d["cut"])
        matched_tags.update(c["plan"]["tag"] for c in selected.values())
        sp=Q/f"scan-{cut}.json.gz"
        if not sp.is_file():
            continue
        sc=load(sp)
        if not (hashlib.sha256(sc["scan_source"].encode()).hexdigest()==sc["scan_sha256"]==d["scan_sha256"] and d["model_hashes"]==hashes):
            ck("SCAN_LINEAGE",False,cut)
            continue
        symbols=sorted(selected)
        for j in range(0,len(symbols),12):
            if time.monotonic()-START>240 or BATCHES>=MAX_BATCHES:
                break
            ss=symbols[j:j+12]
            todo=[(k,x) for sym in ss for k,x in bytag[selected[sym]["plan"]["tag"]]]
            tags_done.update(selected[sym]["plan"]["tag"] for sym in ss)
            start=min([cut-125*60]+[min(x["signal"]["start"],x["signal"]["due"]-25*60) for _,x in todo])
            end=max([cut]+[x["signal"]["due"]-60 for _,x in todo])
            asof=max([cut]+[x["observed"] for _,x in todo])
            names=sorted(set(ss)|{BTC})
            BATCHES+=1
            try:
                pg["health"]()
                h=pg["candles"](names,start,end,asof)
                raw=pg["rollups"](names,cut-125*60,cut)
            except (RuntimeError,subprocess.SubprocessError,ValueError,KeyError,TypeError) as e:
                if len(errors)<60:
                    errors.append({"check":"QUERY_BATCH","state":"UNVERIFIED","cut":cut,"error":str(e)[:140]})
                continue
            # Earliest-receipt candle selection is identical to the production
            # query. Slice by each original deadline before calling its formula.
            def before(hist,lo,hi,deadline):
                return {t:b for t,b in hist.items() if lo<=t<hi and max(t+60,b["receipt"])<=deadline}
            btc=before(h["BINANCE_FUTURES",BTC],cut-125*60,cut,cut)
            for sym in ss:
                c=selected[sym]
                tag=c["plan"]["tag"]
                coin=before(h["BINANCE_FUTURES",sym],cut-125*60,cut,cut)
                okx=before(h["OKX",sym],cut-125*60,cut,cut)
                try:
                    z=engine["price_features"](cut,coin,btc)
                    z.update(engine["flow_features"](cut,(raw["BINANCE_FUTURES",sym],coin),(raw["BINANCE_FUTURES",BTC],btc),(raw["OKX",sym],okx)))
                    old={k:v for k,v in c["features"].items() if not k.startswith("TECH_")}
                    state,detail=compare_features(old,z)
                    register(price_done,tag,state,detail)
                except (ValueError,TypeError,KeyError,ZeroDivisionError) as e:
                    register(price_done,tag,"UNVERIFIED",type(e).__name__)
                for k,item in bytag[tag]:
                    sig=item["signal"]
                    end=sig["due"]-60
                    history=before(h["BINANCE_FUTURES",sym],min(c["plan"]["start"],sig["due"]-25*60),end,item["observed"])
                    actual=signal(c["plan"],history,end)
                    complete=all(t in history for t in range(c["plan"]["start"],end,60))
                    if actual is None and not complete:
                        register(entry_done,k,"UNVERIFIED_MISSING_CANDLES")
                    else:
                        register(entry_done,k,"PASS" if eq(actual,sig) else "FAIL")
                    a=geom["acceleration"](history,sig["due"])
                    old_a=item["geometry"]["approach_acceleration"]
                    if eq(a,old_a):
                        register(accel_done,k,"PASS")
                    elif a is None or old_a is None:
                        register(accel_done,k,"UNVERIFIED_AVAILABILITY_DRIFT")
                    else:
                        register(accel_done,k,"FAIL")
    for tag in bytag:
        price_done.setdefault(tag,"UNVERIFIED_NOT_COVERED")
    for k in items:
        entry_done.setdefault(k,"UNVERIFIED_NOT_COVERED")
        accel_done.setdefault(k,"UNVERIFIED_NOT_COVERED")
    summary={"PRICE_FLOW":dict(Counter(price_done.values())),"ENTRY_SIGNAL":dict(Counter(entry_done.values())),"ACCELERATION":dict(Counter(accel_done.values()))}
    counts={**COUNTS}
    print(json.dumps({"version":"model-source-parity-finish-v1","read_only":True,"real_orders":False,"available_opportunities":total,"cohort_opportunities":len(items),"decision_rows":len(rows),"unique_plan_tags":len(bytag),"matched_plan_tags":len(matched_tags),"grouped_batches":BATCHES,"counts":counts,"remaining_checks":summary,"issues":ISSUES,"details_first_60":errors,"limitations":["Previous report lacked checked IDs; first 223 opportunities by due/key reconstruct its scope, not a cryptographic cohort identity. Some earlier raw/entry checks necessarily overlap.","Same frozen functions on retained source data; not an independent native Rinng agent/1h replay or raw trade dedup audit.","Exact entry query instant not persisted; availability differences are not treated as proven defects.","No historical archive extraction, database writes, engine import or live changes."]},indent=2,allow_nan=False))

if __name__=="__main__":
    audit()
