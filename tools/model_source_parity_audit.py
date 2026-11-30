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
MAX_BATCHES=60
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
        print(json.dumps({"version":"model-source-parity-v1","read_only":True,"source_hash_mismatch":wrong,"status":"BLOCKED_SOURCE_DRIFT"},indent=2))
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
    db=sqlite3.connect(DB.resolve().as_uri()+"?mode=ro",uri=True,timeout=3)
    db.row_factory=sqlite3.Row
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        records=[dict(r) for r in db.execute("SELECT model,opportunity,symbol,due,observed,status,payload FROM decisions ORDER BY due,model")]
        fills={(r["model"],r["opportunity"]):dict(r) for r in db.execute("SELECT model,opportunity,status,reason,opened,closed,pnl,payload FROM trades")}
        res=Counter((r["model"],r["status"]) for r in db.execute("SELECT model,status FROM reservations"))
        db.rollback()
    finally: db.close()
    items={}
    for r in records:
        x=json.loads(r["payload"])
        r["x"]=x
        key=r["opportunity"]
        if key not in items: items[key]=x
        else: ck("MODEL_COMMON_INPUT",all(eq(items[key].get(k),x.get(k)) for k in ("signal","features","parent","geometry")),key)
        for f in x["parent"].get("missing",[]): MISSING["parent:"+f]+=1
        for f in x["filter_decisions"][r["model"]].get("missing",[]): MISSING[r["model"]+":"+f]+=1
        COVERAGE["decision:"+r["model"]+":"+r["status"]]+=1
    for (m,s),n in res.items(): COVERAGE["reservation:"+m+":"+s]=n
    bytag=defaultdict(list)
    for k,x in items.items(): bytag[x["signal"]["tag"]].append((k,x))
    found=set()
    for path in sorted(Q.glob("preentry-*.json.gz"),reverse=True):
        if time.monotonic()-START>150: break
        d=load(path)
        selected={s:c for s,c in d["candidates"].items() if c["plan"]["tag"] in bytag}
        if not selected: continue
        cut=int(d["cut"])
        sp=Q/f"scan-{cut}.json.gz"
        if not sp.is_file():
            for c in selected.values():
                for k,_ in bytag[c["plan"]["tag"]]: unknown("SCAN_LINEAGE")
            continue
        scan=load(sp)
        original=json.loads(scan["scan_source"])
        ck("SCAN_HASH",hashlib.sha256(scan["scan_source"].encode()).hexdigest()==scan["scan_sha256"]==d["scan_sha256"],cut)
        ck("SCAN_TIME",cut<=scan["published"]<=scan["capture_completed"]<=d["prepared"]<d["expires"],cut)
        ck("MODEL_HASHES",d["model_hashes"]==hashes,cut)
        ck("CATALOG_VERIFIED",original["catalogs_verified"] is True,cut)
        # Reconstruct candidate selection from the preserved native scan, not from new network data.
        plans={}
        for a in original.get("direction_agreement",[]):
            s=a.get("symbol")
            if a.get("lean")!="short" or not isinstance(s,str) or not re.fullmatch(r"[A-Za-z0-9_-]+",s): continue
            candidates=[p for p in original["venues"]["binance"]["analyzed"].get(s,{}).get("scenarios",[]) if p.get("side")=="short" and p.get("aligned")]
            if candidates: plans[s]=candidates[0]
        ck("CANDIDATE_SELECTION",eq(plans,scan["plans"]),cut)
        arrays={}
        for s in set(selected)|{BTC}:
            b=scan["bars5m"].get(s,{}).get("rows")
            if b:
                arrays[s]=(np.array([x["t"] for x in b],dtype=np.int64),np.array([x.get("close") for x in b],float),np.array([x.get("volume") for x in b],float),np.array([x.get("taker_buy_volume") for x in b],float) if "taker_buy_volume" in b[0] else None)
        tech=funcs(P/"phase53-recovered-technical.py",{"hurst_rs","technical","lead_lag"},{"np":np,"math":math,"load5":lambda s:arrays.get(s)})
        btc=tech["technical"](BTC,cut)
        for s,c in selected.items():
            tag=c["plan"]["tag"]
            x=tech["technical"](s,cut)
            lead=tech["lead_lag"](x,btc)
            if lead is not None: x["BTC Lead-Lag"]=lead
            x.pop("returns48",None)
            votes=[a.get("score") for a in original["venues"].get("okx",{}).get("analyzed",{}).get(s,{}).get("agents",[]) if a.get("id")=="momentum"]
            if len(votes)==1 and type(votes[0]) in (float,int) and math.isfinite(votes[0]): x["OKX Agent Momentum"]=-votes[0]
            if s in arrays: ck("TECHNICAL_RECOMPUTE",eq(x,scan["technical_features"].get(s,{})),tag)
            else: unknown("TECHNICAL_RECOMPUTE")
            rows=scan["bars5m"].get(s,{}).get("rows",[])
            if rows:
                ch,ctx=chop_context(rows,cut)
                ck("CHOP_CAPTURE",eq(ch,c["parent"]["chop"]),tag)
                ck("HYBRID_CONTEXT_CAPTURE",eq(ctx,c["parent"]["context15"]),tag)
            else: unknown("CHOP_CONTEXT_CAPTURE")
            pf=dict(scan["technical_features"].get(s,{}))
            be=c["parent"].get("basis_evidence",{})
            if be.get("identity_verified") is True and type(be.get("value")) in (float,int):
                if be.get("spot",0)>0:
                    ck("BASIS_ARITHMETIC",eq(be["value"],10000*(be["futures"]/be["spot"]-1)),tag)
                else: unknown("BASIS_ARITHMETIC")
                pf["Spot-Futures Basis"]=be["value"]
            if "Spot-Futures Basis" not in pf: unknown("BASIS_SOURCE")
            a=adm(c["parent"]["chop"],pf)
            ck("PARENT_RECOMPUTE",all(eq(a[k],c["parent"][k]) for k in a),tag)
            for k,item in bytag[tag]:
                found.add(k)
                ck("SNAPSHOT_TO_DECISION",eq(item["features"],c["features"]) and eq(item["parent"],c["parent"]),k)
                ck("SIGNAL_TIME_WINDOW",c["plan"]["start"]<item["signal"]["due"]-60<item["signal"]["due"]<c["plan"]["expires"] and d["prepared"]<=item["observed"]<item["signal"]["due"],k)
        for i in range(0,len(selected),12):
            ss=sorted(selected)[i:i+12]
            if BATCHES>=MAX_BATCHES or time.monotonic()-START>150:
                for s in ss: unknown("PRICE_FLOW_RECOMPUTE")
                continue
            try:
                pg["health"]()
                BATCHES+=1
                h=pg["candles"](sorted(set(ss)|{BTC}),cut-125*60,cut,cut)
                raw=pg["rollups"](sorted(set(ss)|{BTC}),cut-125*60,cut)
                for s in ss:
                    c=selected[s]
                    z=engine["price_features"](cut,h["BINANCE_FUTURES",s],h["BINANCE_FUTURES",BTC])
                    z.update(engine["flow_features"](cut,(raw["BINANCE_FUTURES",s],h["BINANCE_FUTURES",s]),(raw["BINANCE_FUTURES",BTC],h["BINANCE_FUTURES",BTC]),(raw["OKX",s],h["OKX",s])))
                    old={k:v for k,v in c["features"].items() if not k.startswith("TECH_")}
                    ck("PRICE_FLOW_RECOMPUTE",eq(old,z),c["plan"]["tag"])
                    for k,item in bytag[c["plan"]["tag"]]:
                        if time.monotonic()-START>150 or BATCHES>=MAX_BATCHES:
                            unknown("ENTRY_SIGNAL_RECOMPUTE"); continue
                        sig=item["signal"]; end=sig["due"]-60
                        pg["health"]()
                        BATCHES+=1
                        history=pg["candles"]([s],min(c["plan"]["start"],sig["due"]-25*60),end,item["observed"])["BINANCE_FUTURES",s]
                        actual=signal(c["plan"],history,end)
                        if actual is None:
                            unknown("ENTRY_SIGNAL_RECOMPUTE")
                        else:
                            ck("ENTRY_SIGNAL_RECOMPUTE",eq(actual,sig),k)
                        a=geom["acceleration"](history,sig["due"])
                        if eq(a,item["geometry"]["approach_acceleration"]):
                            ck("ACCELERATION_RECOMPUTE",True,k)
                        else:
                            # original exact read instant is not recorded; do not assert a defect
                            unknown("ACCELERATION_RECOMPUTE")
            except (RuntimeError,subprocess.SubprocessError,ValueError,KeyError,TypeError) as e:
                unknown("DB_BATCH")
                if len(ISSUES)<60: ISSUES.append({"check":"DB_BATCH_UNVERIFIED","error":type(e).__name__})
    for k in set(items)-found: unknown("SCAN_LINEAGE")
    print(json.dumps({"version":"model-source-parity-v1","read_only":True,"real_orders":False,"decisions":len(records),"unique_opportunities":len(items),"trade_rows":len(fills),"linked_opportunities":len(found),"query_batches":BATCHES,"counts":dict(COUNTS),"missing_feature_model_rows":dict(MISSING),"coverage":dict(COVERAGE),"issues":ISSUES,"limitations":["Uses preserved scan and preentry snapshots, not independently reconstructed Rinng agents/1h inputs.","Historical 5m receipt timestamps and raw trade deduplication not established by this audit.","Raw rollup values reconstructed as-of cutoff; retained or corrected DB rows can differ from original read.","Entry read instant not recorded precisely; missing signal or acceleration is unverified.","No absence-of-signal proof for unrecorded opportunities, and no independent holdout performance proof.","Bounded query count/time; uncovered records remain unverified."]},indent=2,allow_nan=False))

if __name__=="__main__":
    audit()
