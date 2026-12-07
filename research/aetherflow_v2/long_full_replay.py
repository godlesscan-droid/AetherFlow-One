"""Offline full admission replay: three LONG filters plus unfiltered fixed exits.
Warmup reconstructed from previously downloaded Binance closed 5m/1h history.
No network, real orders, or mutation of input data.
"""
import argparse,csv,json,math,sqlite3
from pathlib import Path
from collections import Counter
from dataclasses import asdict
from strategy import P,M,Bar,History,Position,decide,aggregate
from fixed_exit_long import Fixed
from live_data_audit import decode
from paper_replay import metrics
from trade_diagnostics import features,market_context

RULES={"FIXED":(),"V2-A":(("btc_return_1h_pct",1),),
       "V2-B":(("btc_return_1h_pct",1),("directional_distance_from_trend_pct",2)),
       "V2-C":(("btc_return_1h_pct",1),("risk_pct",1))}
def atomic(path,value):
    tmp=path.with_suffix(".tmp");tmp.write_text(json.dumps(value,indent=2,allow_nan=False));tmp.replace(path)
def history_row(r):
    return Bar.from_row(r)
def warm(h,record,cut):
    d=record["data"]
    # Historical aggregates cover the boundary bar; only closed bars at cut.
    for key,n,q in (("futures_5m",5,h.five),("futures_1h",60,h.hour)):
        rows={int(r[0]):history_row(r) for r in d[key] if int(r[0])+n*M<=cut}
        end=cut//(n*M)*(n*M)
        for t in range(end-q.maxlen*n*M,end,n*M):
            if t not in rows:q.clear()
            else:q.append(rows[t])
    # Rebuild 15m using complete aligned 5m groups only.
    f={int(r[0]):history_row(r) for r in d["futures_5m"] if int(r[0])+5*M<=cut}
    end=cut//(15*M)*(15*M)
    for t in range(end-40*15*M,end,15*M):
        batch=[f.get(t+j*5*M) for j in range(3)]
        if all(batch):h.fifteen.append(aggregate(batch))
        else:h.fifteen.clear()
    one={int(r[0]):history_row(r) for r in d["futures_1m"] if int(r[0])<cut}
    for t in range(cut-60*M,cut,M):
        if t in one:h.minute.append(one[t])
        else:h.minute.clear()
    h.last=cut-M
    if not h.ready():raise ValueError("incomplete warmup")
class Model:
    def __init__(self,name,rules):
        self.name=name;self.rules=rules;self.positions={};self.closed=[];self.unresolved=[];self.count=Counter()
    def process(self,t,bars):
        for s,p in list(self.positions.items()):
            if t<p.due:continue
            b=bars[s]
            forced=p.qty and (b.o<=p.stop or t-p.entered>=P.max_hold_min*M)
            if not forced:p.fill(b)
            if not p.qty:
                if p.entry_done:self.count["CHASE_REJECT"]+=1;del self.positions[s]
                continue
            reason=p.step(b)
            if reason:
                row=p.result(reason,t);self.count[reason]+=1;del self.positions[s]
                if reason=="AMBIGUOUS":
                    row["net_r_before_funding"]=None;self.unresolved.append(row)
                else:self.closed.append(row)
    def admit(self,s,t,v,f):
        self.count["signals"]+=1
        if any(not isinstance(f.get(k),(int,float)) or not math.isfinite(f[k]) or f[k]>limit for k,limit in self.rules):
            self.count["filter_reject"]+=1;return
        if s in self.positions:self.count["busy"]+=1;return
        self.positions[s]=Fixed(s,1,t,v["signal_price"],v["risk"],t+2*M)
        self.count["admitted"]+=1
    def report(self):
        rows=sorted(self.closed,key=lambda r:(r["exit_ms"],r["symbol"]))
        return dict(metrics=metrics(rows),first100=metrics(rows[:100]),tp=self.count["TP"],sl=self.count["SL"],time=self.count["TIME_EXIT"],
                    open=sum(p.qty>0 for p in self.positions.values()),pending=sum(p.qty==0 for p in self.positions.values()),
                    ambiguous=len(self.unresolved),funnel=dict(self.count),equal_risk_net_r=sum(r["net_r_before_funding"] for r in rows)/1.5)
def main():
    ap=argparse.ArgumentParser();ap.add_argument("--live",type=Path,required=True);ap.add_argument("--prepared",type=Path,required=True);ap.add_argument("--out",type=Path,required=True);a=ap.parse_args()
    live=a.live.resolve();prep=a.prepared.resolve();out=a.out.resolve()
    if any(out==p or p in out.parents for p in (live,prep)):raise ValueError("separate output required")
    summary=json.loads((live/"summary.json").read_text());session=json.loads((live/"session.json").read_text())
    start,end=summary["start_ms"],summary["end_ms"];symbols=sorted(session["symbols"])
    if summary["status"]!="COMPLETE" or summary["policy"]!=asdict(P) or summary["real_orders"]!=0 or len(symbols)!=516:raise ValueError("source mismatch")
    if any(summary["data"].get(k,0) for k in ("missing_late_conflict","conflicts","processing_late_minutes")):raise ValueError("source quality")
    if (start,end)!=(session["start_ms"],session["end_ms"]):raise ValueError("window mismatch")
    models=[Model(k,v) for k,v in RULES.items()]
    out.mkdir(parents=True,exist_ok=False)
    original={}
    for line in (live/"events.jsonl").open():
        e=json.loads(line)
        if e["kind"]=="SIGNAL" and e["side"]=="LONG":original[(e["symbol"],e["minute_ms"])]=e
    matched=set();mismatch=[];histories={s:History() for s in symbols}
    with sqlite3.connect((live/"live.sqlite").as_uri()+"?mode=ro",uri=True) as db:
        db.execute("BEGIN")
        if db.execute("SELECT count(*) FROM conflicts").fetchone()[0]:raise ValueError("conflicts")
        cut=db.execute("SELECT min(minute) FROM bars").fetchone()[0]
        if cut>=start:raise ValueError("missing initialization buffer")
        for s,h in histories.items():
            record=json.loads((prep/"history"/(s+".json")).read_text())
            if record["symbol"]!=s:raise ValueError("wrong history symbol")
            warm(h,record,cut)
        for t in range(cut,end,M):
            bars={}
            for s,payload,source,receipt in db.execute("SELECT symbol,payload,source,receipt_ms FROM bars WHERE minute=? ORDER BY symbol",(t,)):
                if source!="WS" or not 0<=receipt-t-59999<=P.max_delay_ms:raise ValueError("invalid WS evidence")
                b=Bar.from_row(decode(payload))
                if b.t!=t:raise ValueError("timestamp")
                bars[s]=b
            if set(bars)!=set(symbols):raise ValueError("coverage gap "+str(t))
            if t>=start:
                for model in models:model.process(t,bars)
            for s,b in bars.items():histories[s].add(b)
            if t>=start and (t+M)%(5*M)==0:
                market=market_context(histories)
                for s,h in histories.items():
                    result=decide(h)
                    key=(s,t)
                    if result is None or not result[1]["BASELINE"] or result[-1]["BASELINE"]:
                        if key in original:mismatch.append([s,t,"signal"])
                        continue
                    v=result[1];f=features(h,1,v["risk"],market)
                    if key in original:
                        matched.add(key);e=original[key]
                        for k,x in (("risk",v["risk"]),("signal_price",v["signal_price"])):
                            if not math.isclose(e[k],x,rel_tol=1e-9,abs_tol=1e-12):mismatch.append([s,t,k])
                        for k,x in e["entry_features"].items():
                            y=f.get(k)
                            if isinstance(x,(int,float)) and (not isinstance(y,(int,float)) or not math.isclose(x,y,rel_tol=1e-8,abs_tol=1e-8)):mismatch.append([s,t,k])
                    for model in models:model.admit(s,t,v,f)
            if t>=start and ((t-start)//M%30==0 or t==end-M):
                progress=dict(stage="replay",minutes=(t-start)//M+1,total=(end-start)//M,models={m.name:m.report() for m in models})
                atomic(out/"progress.json",progress);print(json.dumps(progress),flush=True)
    report=dict(status="COMPLETE" if not mismatch and len(matched)==len(original) else "WARMUP_PARITY_FAILED",
                original_long_signals=len(original),matched_original_long_signals=len(matched),mismatch_count=len(mismatch),mismatch_examples=mismatch[:20],
                symbols=len(symbols),start_ms=start,end_ms=end,stop_r=1.5,tp_r=1.75,real_orders=0,models={m.name:m.report() for m in models},
                limitations="Historical aggregate warmup reconstructed, verified against original admitted LONG signal features. LONG-only models; no cross-model capital cap; one position per symbol per model. Original sizing, funding excluded. Same exploratory 24h period; no independent validation.")
    for model in models:
        rows=sorted(model.closed,key=lambda r:(r["exit_ms"],r["symbol"]))
        if rows:
            with (out/(model.name+".csv")).open("w",newline="") as f:
                w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    atomic(out/"summary.json",report);print(json.dumps(report,indent=2),flush=True)
if __name__=="__main__":main()
