"""Collect a fresh 24h live window, then replay the frozen models chronologically.
No exchange orders, no account access, no modification of previous audit databases.
"""
import argparse, hashlib, json, sqlite3, subprocess, sys, time, itertools, csv
from pathlib import Path
from dataclasses import asdict
from live_data_audit import Api, Halt, catalog, wire
from preview_replay import warmup, read_start
from paper_replay import verify, replay_minutes
from capacity_replay import CapacityModel, CAPS, summarize
from strategy import P, MODELS, M

def startup(log,proc):
    for _ in range(90):
        try:return read_start(log)
        except (OSError,ValueError):pass
        if proc.poll() is not None:raise RuntimeError("collector exited before startup")
        time.sleep(1)
    raise RuntimeError("collector startup record unavailable; inspect collector.log")

def run(a):
    out=Path(a.out).resolve();out.mkdir(parents=True,exist_ok=False)
    previous=json.loads(Path(a.reference).read_text())
    policy_hash=hashlib.sha256(json.dumps(asdict(P),sort_keys=True).encode()).hexdigest()
    if previous["policy_sha256"]!=policy_hash:raise ValueError("frozen policy changed")
    prior_end=previous["windows"][0]["end_ms"]
    audit=out/"live.sqlite";report=out/"audit.json";log=out/"collector.log"
    cmd=[sys.executable,"-u",str(Path(__file__).with_name("live_data_audit.py")),"--minutes","1440","--db",str(audit),"--report",str(report)]
    with log.open("w") as f:proc=subprocess.Popen(cmd,stdout=f,stderr=subprocess.STDOUT)
    manifest=[]
    try:
        start,count=startup(log,proc)
        end=start+1440*M;warm=(start//(60*M)-22)*60*M
        if start<prior_end:raise ValueError("evaluation overlaps preview")
        print(json.dumps({"stage":"live_capture_started","collector_pid":proc.pid,"start_ms":start,"end_ms":end,"symbols":count,"policy_sha256":policy_hash}),flush=True)
        api=Api();api.clock();symbols,_=catalog(api)
        if len(symbols)!=count:raise ValueError("initial catalog count changed")
        # Only pre-window rows; never trade warmup. Prepare while live collector runs.
        with sqlite3.connect(out/"warmup.sqlite") as db:
            db.execute("CREATE TABLE bars(minute INTEGER,symbol TEXT,payload TEXT,source TEXT,receipt_ms INTEGER,PRIMARY KEY(minute,symbol)) WITHOUT ROWID")
            for i,s in enumerate(symbols):
                try:
                    rows=warmup(api,s,start,warm)
                    db.executemany("INSERT INTO bars VALUES(?,?,?,'ARCHIVE',NULL)",((r[0],s,wire(r)) for r in rows))
                    manifest.append({"symbol":s,"status":"VERIFIED","minutes":len(rows)})
                except Halt:raise
                except Exception as e:manifest.append({"symbol":s,"status":"UNAVAILABLE","error":str(e)[:200]})
                if (i+1)%25==0 or i+1==len(symbols):
                    db.commit();print(json.dumps({"stage":"warmup","checked":i+1,"total":count,"verified":sum(x["status"]=="VERIFIED" for x in manifest)}),flush=True)
        (out/"warmup_manifest.json").write_text(json.dumps(manifest,indent=2))
        print(json.dumps({"stage":"awaiting_collector_completion","end_ms":end}),flush=True)
        if proc.wait()!=0:raise RuntimeError("24h collector did not pass; inspect audit.json")
        r=json.loads(report.read_text())
        models=[CapacityModel(name,cap) for name in MODELS for cap in CAPS]
        with sqlite3.connect(audit.as_uri()+"?mode=ro",uri=True) as live, sqlite3.connect((out/"warmup.sqlite").as_uri()+"?mode=ro",uri=True) as pre:
            live.execute("BEGIN")
            a0,b0,actual=verify(live,r)
            if (a0,b0)!=(start,end) or actual!=symbols:raise ValueError("final catalog or window mismatch")
            valid=sorted(x["symbol"] for x in manifest if x["status"]=="VERIFIED")
            if not valid:raise ValueError("no eligible warmup")
            for db in (live,pre):
                db.execute("CREATE TEMP TABLE eligible(symbol TEXT PRIMARY KEY)")
                db.executemany("INSERT INTO eligible VALUES(?)",((s,) for s in valid))
            hist=pre.execute("SELECT b.minute,b.symbol,b.payload,b.source,b.receipt_ms FROM bars b JOIN eligible e ON e.symbol=b.symbol ORDER BY b.minute,b.symbol")
            observed=live.execute("SELECT b.minute,b.symbol,b.payload,b.source,b.receipt_ms FROM bars b JOIN eligible e ON e.symbol=b.symbol ORDER BY b.minute,b.symbol")
            funnel=replay_minutes(itertools.chain(hist,observed),warm,end,valid,models,archive_proxy=True,trade_start=start)
        results={}
        for m in models:
            name=m.name+"_"+("UNLIMITED" if m.cap is None else str(m.cap))
            result=summarize(m);result["status"]="100_FORWARD_WINDOW_CLOSES" if result["first100"]["closed"]==100 else "INCOMPLETE"
            results[name]=result
            for label,rows in (("closed",m.closed),("first100",m.closed[:100]),("unresolved",m.unresolved)):
                fields=["symbol","side","signal_ms","entry_ms","exit_ms","parts","tp_steps","reason","gross_r","fees_r","net_r_before_funding","risk_allocated_r"]
                with (out/(name+"_"+label+".csv")).open("w",newline="") as f:
                    writer=csv.DictWriter(f,fieldnames=fields);writer.writeheader();writer.writerows(rows)
        summary={"mode":"FRESH_24H_LIVE_CAPTURE_CHRONOLOGICAL_PAPER_REPLAY","durability_gate_passed":True,"start_ms":start,"end_ms":end,"prior_preview_end_ms":prior_end,"warmup_traded":False,"warmup_verified":len(valid),"warmup_unavailable":count-len(valid),"policy_sha256":policy_hash,"policy":asdict(P),"real_orders":0,"price_only_before_funding":True,"audit":{k:v for k,v in r.items() if k!="per_symbol"},"funnel":funnel,"scenarios":results,"limitations":"Offline replay of live-captured closed candles; not real-time execution, no funding, no equal portfolio risk across capacities."}
        (out/"summary.json").write_text(json.dumps(summary,indent=2))
        for name,s in results.items():print(name,json.dumps(s["all"]),flush=True)
        print("COMPLETE",out/"summary.json",flush=True)
    except Exception as e:
        (out/"warmup_manifest.json").write_text(json.dumps(manifest,indent=2))
        (out/"incomplete.json").write_text(json.dumps({"error":str(e),"collector_pid":proc.pid,"collector_still_running":proc.poll() is None,"real_orders":0},indent=2))
        # Keep independent collector intact even if warmup/replay fails.
        raise

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--out",required=True);p.add_argument("--reference",default="results/preview-01/summary.json");run(p.parse_args())
