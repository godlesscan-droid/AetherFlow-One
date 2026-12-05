"""Read-only capacity sensitivity experiment; frozen baseline strategy, same snapshot.
Not a strict validation or a capital allocation recommendation. No API or real orders.
"""
import argparse, csv, hashlib, json, math, sqlite3
from pathlib import Path
from dataclasses import asdict
from paper_replay import Model, replay_minutes, metrics
from strategy import Position, P, M, MODELS

CAPS=(5,10,20,None)
class CapacityModel(Model):
    def __init__(self,name,cap):
        super().__init__(name)
        self.cap=cap
        self.peak_slots=0
    def admit(self,s,t,result):
        eligible=[side for side,v in result.items() if v[self.name]]
        if len(eligible)>1:self.count["direction_conflict"]+=1;return
        if not eligible:return
        self.count["signals"]+=1
        if s in self.positions:self.count["busy"]+=1;return
        if self.cap is not None and len(self.positions)>=self.cap:
            self.count["capacity"]+=1;return
        side=eligible[0];v=result[side]
        self.positions[s]=Position(s,side,t,v["signal_price"],v["risk"],t+2*M)
        self.count["admitted"]+=1
        self.peak_slots=max(self.peak_slots,len(self.positions))

def check_snapshot(db,source):
    report=json.loads((source/"summary.json").read_text())
    if report["mode"]!="PRELIMINARY_LIVE_SNAPSHOT_REPLAY" or report["real_orders"]!=0:
        raise ValueError("not an original preliminary snapshot")
    if report["policy"]!=asdict(P):raise ValueError("original strategy policy differs")
    if report["policy_sha256"]!=hashlib.sha256(json.dumps(asdict(P),sort_keys=True).encode()).hexdigest():raise ValueError("policy hash mismatch")
    if len(report["windows"])!=1:raise ValueError("one frozen window required")
    w=report["windows"][0];start,end,warm=(w[k] for k in ("start_ms","end_ms","warmup_start_ms"))
    if not warm<start<end or any(t%M for t in (warm,start,end)):raise ValueError("invalid window")
    if db.execute("PRAGMA quick_check").fetchone()[0]!="ok":raise ValueError("snapshot integrity")
    manifest=json.loads((source/"warmup_manifest.json").read_text())
    if len({r["symbol"] for r in manifest})!=len(manifest):raise ValueError("duplicate manifest entries")
    good={r["symbol"]:r for r in manifest if r["status"]=="VERIFIED_WARMUP"}
    symbols=sorted(good)
    if len(symbols)!=w["warmup_verified"] or not symbols:raise ValueError("warmup manifest mismatch")
    if db.execute("SELECT COUNT(*) FROM bars WHERE minute%60000!=0 OR minute<? OR minute>=? OR (minute<? AND (source!='REST_WARMUP' OR receipt_ms IS NOT NULL)) OR (minute>=? AND source NOT IN ('WS','REST'))",(warm,end,start,start)).fetchone()[0]:raise ValueError("invalid snapshot provenance/window")
    actual=db.execute("SELECT COUNT(*),COUNT(DISTINCT symbol),SUM(source='WS'),SUM(source='WS' AND receipt_ms-minute-59999 BETWEEN 0 AND ?) FROM bars WHERE minute>=?",(P.max_delay_ms,start)).fetchone()
    q=w["live_quality"]
    if tuple(actual)!=(q["received"],q["symbols"],q["ws_received"],q["on_time_ws"]):raise ValueError("live counts differ from original")
    hashes={s:hashlib.sha256() for s in symbols};counts={s:0 for s in symbols}
    for t,s,payload in db.execute("SELECT minute,symbol,payload FROM bars WHERE minute<? ORDER BY minute,symbol",(start,)):
        if s not in good:continue
        n=counts[s];h=hashes[s]
        if t!=warm+n*M:raise ValueError("warmup gap")
        if n:h.update(b"\n")
        h.update(payload.encode());counts[s]+=1
    for s,r in good.items():
        n=counts[s]
        if n!=(start-warm)//M or n!=r["minutes"] or hashes[s].hexdigest()!=r["sha256"]:raise ValueError("warmup hash or count mismatch: "+s)
    return report,w,symbols

def summarize(m):
    m.closed.sort(key=lambda r:(r["exit_ms"],r["symbol"],r["side"]))
    first=m.closed[:100]
    return {"capacity":m.cap,"peak_reserved_slots":m.peak_slots,"all":metrics(m.closed),"first100":metrics(first),"by_side_all":{s:metrics([r for r in m.closed if r["side"]==s]) for s in ("LONG","SHORT")},"by_side_first100":{s:metrics([r for r in first if r["side"]==s]) for s in ("LONG","SHORT")},"unresolved":len(m.unresolved),"funnel":dict(m.count),"status":"100_PREVIEW_CLOSES" if len(first)==100 else "INCOMPLETE"}

def same(a,b):
    if isinstance(a,dict):return isinstance(b,dict) and a.keys()==b.keys() and all(same(v,b[k]) for k,v in a.items())
    if isinstance(a,float):return isinstance(b,(float,int)) and math.isclose(a,b,rel_tol=1e-10,abs_tol=1e-10)
    return a==b

def run(source,out):
    source=Path(source);out=Path(out)
    if out.resolve()==source.resolve() or source.resolve() in out.resolve().parents:raise ValueError("separate output directory required")
    models=[CapacityModel(name,cap) for name in MODELS for cap in CAPS]
    with sqlite3.connect((source/"snapshot.sqlite").resolve().as_uri()+"?mode=ro",uri=True) as db:
        db.execute("BEGIN")
        report,w,symbols=check_snapshot(db,source)
        db.execute("CREATE TEMP TABLE eligible(symbol TEXT PRIMARY KEY)")
        db.executemany("INSERT INTO eligible VALUES(?)",((s,) for s in symbols))
        print(json.dumps({"stage":"verified_snapshot","symbols":len(symbols),"scenarios":len(models),"rest_requests":0}),flush=True)
        rows=db.execute("SELECT b.minute,b.symbol,b.payload,CASE WHEN b.source='REST_WARMUP' AND b.minute<? THEN 'ARCHIVE' ELSE b.source END,b.receipt_ms FROM bars b JOIN eligible e ON e.symbol=b.symbol ORDER BY b.minute,b.symbol",(w["start_ms"],))
        funnel=replay_minutes(rows,w["warmup_start_ms"],w["end_ms"],symbols,models,archive_proxy=True,trade_start=w["start_ms"])
    if funnel!=w["funnel"]:raise ValueError("original candidate funnel not reproduced")
    scenarios={}
    for m in models:
        r=summarize(m)
        if m.cap==5:
            ref=report["models"][m.name]
            if not all(same(r[k],ref[k]) for k in ("all","first100","unresolved","funnel")) or not same(r["by_side_first100"],ref["by_side"]):
                raise ValueError("reference scenario not reproduced: "+m.name)
        scenarios[m.name+"_"+("UNLIMITED" if m.cap is None else str(m.cap))]=r
    out.mkdir(parents=True,exist_ok=False)
    fields=["symbol","side","signal_ms","entry_ms","exit_ms","parts","tp_steps","reason","gross_r","fees_r","net_r_before_funding","risk_allocated_r"]
    for m,(name,r) in zip(models,scenarios.items()):
        for label,items in (("closed",m.closed),("first100",m.closed[:100]),("unresolved",m.unresolved)):
            with (out/(name+"_"+label+".csv")).open("w",newline="") as f:
                writer=csv.DictWriter(f,fieldnames=fields);writer.writeheader();writer.writerows(items)
    result={"mode":"PRELIMINARY_CAPACITY_SENSITIVITY_SAME_WINDOW","reference_reproduced":True,"durability_gate_passed":False,"price_only_before_funding":True,"real_orders":0,"rest_requests":0,"source_summary_sha256":hashlib.sha256((source/"summary.json").read_bytes()).hexdigest(),"window":w,"original_policy":asdict(P),"capacity_overrides":list(CAPS),"tie_break":"alphabetical, same as reference","unlimited_note":"one pending/open position per symbol; no aggregate capital constraint; not comparable as equal portfolio risk","scenarios":scenarios}
    (out/"summary.json").write_text(json.dumps(result,indent=2))
    print("MODEL CAP CLOSED WINS LOSSES WIN% NET_R MEAN_R DD_R UNRESOLVED PEAK_SLOTS")
    for name,r in scenarios.items():
        a=r["all"];f=lambda v:"-" if v is None else f"{v:.3f}"
        print(name,a["closed"],a["wins"],a["losses"],f(a["win_pct"]),f(a["net_r_before_funding"]),f(a["mean_r"]),f(a["closed_trade_drawdown_r"]),r["unresolved"],r["peak_reserved_slots"],flush=True)
    print("REFERENCE_REPRODUCED; report:",out/"summary.json",flush=True)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--source",default="results/preview-01");p.add_argument("--out",required=True);a=p.parse_args();run(a.source,a.out)
