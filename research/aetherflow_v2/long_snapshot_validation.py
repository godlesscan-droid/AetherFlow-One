"""Frozen eight-model LONG validation on the earlier complete snapshot.
REST warmup is never traded. No network, keys, or orders.
"""
import argparse, csv, itertools, json, sqlite3
from pathlib import Path
from capacity_replay import check_snapshot
from long_full_replay import RULES, Model, atomic
from strategy import P, M, History, Bar, decide
from trade_diagnostics import features, market_context
from live_data_audit import decode

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--snapshot",type=Path,required=True)
    p.add_argument("--reference",type=Path,required=True)
    p.add_argument("--out",type=Path,required=True)
    a=p.parse_args()
    source=a.snapshot.resolve();out=a.out.resolve()
    if out==source or source in out.parents:raise ValueError("separate output required")
    ref=json.loads(a.reference.read_text())
    if ref["status"]!="COMPLETE" or ref["mismatch_count"] or ref["stop_r"]!=1.5 or ref["tp_r"]!=1.75:raise ValueError("invalid reference")
    rules=dict(RULES)
    rules.update({name:(("btc_return_1h_pct",1),("risk_pct",limit)) for name,limit in (("V2-D1",1.10),("V2-D2",1.20),("V2-D3",1.25),("V2-D4",1.50))})
    if set(rules)!=set(ref["models"]):raise ValueError("reference models mismatch")
    models=[Model(k,v) for k,v in rules.items()]
    with sqlite3.connect((source/"snapshot.sqlite").as_uri()+"?mode=ro",uri=True) as db:
        db.execute("BEGIN")
        _,w,symbols=check_snapshot(db,source)
        warm,start,end=(w[k] for k in ("warmup_start_ms","start_ms","end_ms"))
        if not (end<=ref["start_ms"] or start>=ref["end_ms"]):raise ValueError("reference trading window overlap")
        if len(symbols)!=516:raise ValueError("expected 516 verified symbols")
        expected=len(symbols)*((end-start)//M)
        q=w["live_quality"]
        if any(q[k]!=expected for k in ("expected","received","ws_received","on_time_ws")) or q["conflicts"]:raise ValueError("incomplete WS coverage")
        histories={s:History() for s in symbols};symbol_set=set(symbols)
        out.mkdir(parents=True,exist_ok=False)
        rows=db.execute("SELECT minute,symbol,payload,source,receipt_ms FROM bars ORDER BY minute,symbol")
        groups=iter(itertools.groupby(rows,key=lambda r:r[0]))
        seen=0
        for t in range(warm,end,M):
            g=next(groups,None)
            if g is None or g[0]!=t:raise ValueError("missing minute "+str(t))
            bars={}
            for _,s,payload,kind,receipt in g[1]:
                if s not in symbol_set or s in bars:raise ValueError("symbol mismatch")
                if t<start:
                    if kind!="REST_WARMUP" or receipt is not None:raise ValueError("warmup provenance")
                elif kind!="WS" or receipt is None or not 0<=receipt-t-59999<=P.max_delay_ms:raise ValueError("invalid WS evidence")
                b=Bar.from_row(decode(payload))
                if b.t!=t:raise ValueError("timestamp mismatch")
                bars[s]=b
            if set(bars)!=symbol_set:raise ValueError("coverage gap "+str(t))
            if t==start:
                if not all(h.ready() for h in histories.values()):raise ValueError("incomplete indicator initialization")
                print(json.dumps({"stage":"verified_warmup","symbols":len(symbols),"warmup_minutes":(start-warm)//M,"test_minutes":(end-start)//M}),flush=True)
            if t>=start:
                seen+=len(bars)
                for model in models:model.process(t,bars)
            for s,b in bars.items():histories[s].add(b)
            if t>=start and (t+M)%(5*M)==0:
                market=market_context(histories)
                for s,h in histories.items():
                    result=decide(h)
                    if result is None or not result[1]["BASELINE"] or result[-1]["BASELINE"]:continue
                    v=result[1];f=features(h,1,v["risk"],market)
                    for model in models:model.admit(s,t,v,f)
            if t>=start and ((t-start)//M%30==0 or t==end-M):
                progress={"stage":"replay","minutes":(t-start)//M+1,"total":(end-start)//M,
                          "models":{m.name:{"closed":len(m.closed),"net_r":sum(r["net_r_before_funding"] for r in m.closed)} for m in models}}
                atomic(out/"progress.json",progress);print(json.dumps(progress),flush=True)
        if next(groups,None) is not None or seen!=expected:raise ValueError("unexpected rows")
    result={"status":"COMPLETE","symbols":len(symbols),"start_ms":start,"end_ms":end,"warmup_start_ms":warm,
            "verified_ws_bars":seen,"coverage_pct":100,"reference_start_ms":ref["start_ms"],"reference_end_ms":ref["end_ms"],
            "nonoverlapping":True,"real_orders":0,"stop_r":1.5,"tp_r":1.75,"rules":rules,
            "models":{},"limitations":"Earlier nonoverlapping snapshot; not a newly collected blind holdout. REST initialization only. Original sizing, closed-position PnL before funding; no capital cap. Open and ambiguous excluded from closed results."}
    for m in models:
        r=m.report();r["first100_complete"]=r["metrics"]["closed"]>=100
        result["models"][m.name]=r
        rows=sorted(m.closed,key=lambda x:(x["exit_ms"],x["symbol"]))
        if rows:
            with (out/(m.name+".csv")).open("w",newline="") as f:
                writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    atomic(out/"summary.json",result)
    print(json.dumps(result,indent=2,allow_nan=False),flush=True)
if __name__=="__main__":main()
