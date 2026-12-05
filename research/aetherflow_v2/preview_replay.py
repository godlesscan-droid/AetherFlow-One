"""Explicit preliminary replay from a consistent read-only live snapshot.
No 24h gate bypass in strict replay; REST warmup never traded. No real orders.
"""
import argparse, json, sqlite3, time, re, hashlib
from pathlib import Path
from collections import Counter
from data_probe import normalize, require_grid, MINUTE
from live_data_audit import Api, Halt, catalog, wire, decode
from paper_replay import Model, replay_minutes, write_report
from strategy import MODELS, P

def read_start(log):
    for line in Path(log).read_text().splitlines():
        try:r=json.loads(line)
        except ValueError:continue
        if isinstance(r,dict) and "start_utc_ms" in r:
            return int(r["start_utc_ms"]),int(r["eligible_symbols"])
    raise ValueError("audit start record not found")

def snapshot(source,log,dest,symbols,now):
    start,n=read_start(log)
    if n!=len(symbols) or start%MINUTE:raise ValueError("live catalog count changed or invalid start")
    with sqlite3.connect(Path(source).resolve().as_uri()+"?mode=ro",uri=True,timeout=20) as src:
        src.execute("BEGIN")
        last=src.execute("SELECT MAX(minute) FROM bars").fetchone()[0]
        if last is None:raise ValueError("no committed data")
        # Exclude newest recorded minute and allow two minutes of finalization time.
        end=min(last,(now//MINUTE-2)*MINUTE)
        if end-start<60*MINUTE:raise ValueError("need at least 60 finalized live minutes")
        if src.execute("SELECT COUNT(*) FROM conflicts WHERE minute>=? AND minute<?",(start,end)).fetchone()[0]:raise ValueError("conflicting live data")
        present={r[0] for r in src.execute("SELECT DISTINCT symbol FROM bars WHERE minute>=? AND minute<?",(start,end))}
        if present!=set(symbols):raise ValueError("catalog differs from committed live symbols")
        with sqlite3.connect(dest) as db:
            db.execute("CREATE TABLE bars(minute INTEGER,symbol TEXT,payload TEXT,source TEXT,receipt_ms INTEGER,PRIMARY KEY(minute,symbol)) WITHOUT ROWID")
            db.executemany("INSERT INTO bars VALUES(?,?,?,?,?)",src.execute("SELECT minute,symbol,payload,source,receipt_ms FROM bars WHERE minute>=? AND minute<? ORDER BY minute,symbol",(start,end)))
            total,ws,on_time=db.execute("SELECT COUNT(*),SUM(source='WS'),SUM(source='WS' AND receipt_ms-minute-59999 BETWEEN 0 AND ? ) FROM bars",(P.max_delay_ms,)).fetchone()
            expected=n*((end-start)//MINUTE)
            if total/expected<.999 or ws/expected<.99:raise ValueError("preliminary live coverage below threshold")
    return start,end,{"symbols":n,"expected":expected,"received":total,"ws_received":ws,"on_time_ws":on_time,"coverage_pct":100*total/expected,"on_time_pct":100*on_time/expected,"conflicts":0}

def warmup(api,symbol,start,warm):
    rows=[]
    for t in range(warm,start,499*MINUTE):
        n=min(499,(start-t)//MINUTE)
        # Keep the request rate conservative even if exchange headers are absent.
        time.sleep(.25)
        raw=api.get("klines",symbol=symbol,interval="1m",startTime=t,endTime=t+n*MINUTE-1,limit=n)
        rows.extend(require_grid([normalize(r) for r in raw],t,n))
    return require_grid(rows,warm,(start-warm)//MINUTE)

def run(a):
    out=Path(a.out);out.mkdir(parents=True,exist_ok=False)
    api=Api();manifest=[];db_path=out/"snapshot.sqlite"
    try:
        api.clock();symbols,excluded=catalog(api)
        start,end,quality=snapshot(a.db,a.log,db_path,symbols,api.ms())
        warm=(start//(60*MINUTE)-22)*60*MINUTE
        print(json.dumps({"stage":"snapshot","start_ms":start,"end_ms":end,"warmup_start_ms":warm,**quality}),flush=True)
        with sqlite3.connect(db_path) as db:
            for i,s in enumerate(symbols):
                try:
                    rows=warmup(api,s,start,warm)
                    # REST rows are only historical initialization, strictly before live start.
                    # The existing replay's archive-proxy input adapter accepts these with
                    # null receipt; report records their true provenance as REST_WARMUP.
                    payloads=[(r[0],s,wire(r),"REST_WARMUP",None) for r in rows]
                    db.executemany("INSERT INTO bars VALUES(?,?,?,?,?)",payloads)
                    manifest.append({"symbol":s,"status":"VERIFIED_WARMUP","minutes":len(rows),"sha256":hashlib.sha256("\n".join(x[2] for x in payloads).encode()).hexdigest()})
                except Halt:raise
                except Exception as e:manifest.append({"symbol":s,"status":"WARMUP_UNAVAILABLE","error":f"{type(e).__name__}: {e}"[:240]})
                if (i+1)%25==0 or i+1==len(symbols):
                    db.commit()
                    print(json.dumps({"stage":"warmup","checked":i+1,"total":len(symbols),"verified":sum(r["status"]=="VERIFIED_WARMUP" for r in manifest),"max_ip_weight":api.max_weight}),flush=True)
            db.commit()
            valid=[r["symbol"] for r in manifest if r["status"]=="VERIFIED_WARMUP"]
            if not valid:raise ValueError("no complete warmup symbols")
            # Preserve shared live data quality; only valid warmup symbols can enter.
            models=[Model(n) for n in MODELS]
            db.execute("CREATE TEMP TABLE eligible(symbol TEXT PRIMARY KEY)")
            db.executemany("INSERT INTO eligible VALUES(?)",((s,) for s in valid))
            rows=db.execute("SELECT b.minute,b.symbol,b.payload,CASE WHEN b.source='REST_WARMUP' AND b.minute<? THEN 'ARCHIVE' ELSE b.source END,b.receipt_ms FROM bars b JOIN eligible e ON e.symbol=b.symbol ORDER BY b.minute,b.symbol",(start,))
            funnel=replay_minutes(rows,warm,end,valid,models,archive_proxy=True,trade_start=start)
        (out/"warmup_manifest.json").write_text(json.dumps(manifest,indent=2))
        windows=[{"start_ms":start,"end_ms":end,"warmup_start_ms":warm,"warmup_source":"BINANCE_REST_CLOSED_1M","warmup_traded":False,"live_quality":quality,"catalog_excluded":excluded,"warmup_verified":len(valid),"warmup_unavailable":len(symbols)-len(valid),"warmup_statuses":dict(Counter(x["status"] for x in manifest)),"rest_requests":api.requests,"rest_errors":api.errors,"max_reported_ip_weight":api.max_weight,"funnel":funnel}]
        write_report(models,windows,out,preview=True)
    except Exception as e:
        (out/"warmup_manifest.json").write_text(json.dumps(manifest,indent=2))
        (out/"incomplete.json").write_text(json.dumps({"status":"INCOMPLETE","error":f"{type(e).__name__}: {e}","orders":0},indent=2))
        raise
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db",default="audit-24h.sqlite");p.add_argument("--log",default="audit-24h.log");p.add_argument("--out",required=True)
    run(p.parse_args())
