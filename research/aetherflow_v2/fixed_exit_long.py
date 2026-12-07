"""Offline paired exit experiment on actual admitted LONG signals. No network or orders."""
import argparse, csv, json, math, sqlite3
from pathlib import Path
from collections import Counter, defaultdict
from dataclasses import asdict
from strategy import P, M, Bar, Position
from live_data_audit import decode
from paper_replay import metrics

class Fixed(Position):
    def fill(self,b,p=P):
        old=self.parts
        super().fill(b,p)
        if self.parts>old:self.stop=self.avg-1.5*self.risk
    def step(self,b,p=P):
        if not self.qty:return None
        if b.o<=self.stop:
            self.sell(self.remaining,b.o,p);return "SL"
        if b.t-self.entered>=p.max_hold_min*M:
            self.sell(self.remaining,b.o,p);return "TIME_EXIT"
        target=self.avg+1.75*self.risk
        hit=b.h>=target
        if b.l<=self.stop and hit:return "AMBIGUOUS"
        if b.l<=self.stop:
            self.sell(self.remaining,self.stop,p);return "SL"
        if hit:
            self.entry_done=True;self.tiers=1
            self.sell(self.remaining,target,p);return "TP"
        return None

def simulate(cls,e,bars,end):
    p=cls(e["symbol"],1,e["minute_ms"],e["signal_price"],e["risk"],e["due_ms"])
    for t in range(p.due,end,M):
        b=bars.get(t)
        if b is None:raise ValueError("Missing candle "+p.symbol+" "+str(t))
        forced=p.qty and (b.o<=p.stop or t-p.entered>=P.max_hold_min*M)
        if not forced:p.fill(b)
        if not p.qty:
            if p.entry_done:return None,"CHASE_REJECT",p
            continue
        reason=p.step(b)
        if reason:return p.result(reason,t),reason,p
    return None,"OPEN" if p.qty else "PENDING",p

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--live",type=Path,required=True);ap.add_argument("--out",type=Path,required=True)
    a=ap.parse_args();live=a.live.resolve();out=a.out.resolve()
    if out==live or live in out.parents:raise ValueError("separate output required")
    s=json.loads((live/"summary.json").read_text());start,end=s["start_ms"],s["end_ms"]
    if s["status"]!="COMPLETE" or s["policy"]!=asdict(P) or s["real_orders"]!=0:raise ValueError("source mismatch")
    if any(s["data"].get(k,0) for k in ("missing_late_conflict","conflicts","processing_late_minutes")):raise ValueError("source data or processing gaps")
    events=defaultdict(list);seen=set()
    for line in (live/"events.jsonl").open():
        e=json.loads(line)
        if e["kind"]!="SIGNAL" or e["side"]!="LONG":continue
        key=(e["symbol"],e["minute_ms"])
        if key in seen:raise ValueError("duplicate signal")
        seen.add(key)
        if not start<=e["minute_ms"]<end or e["due_ms"]!=e["minute_ms"]+2*M:raise ValueError("bad signal timing")
        events[e["symbol"]].append(e)
    original={(r["symbol"],int(r["signal_ms"])):r for r in csv.DictReader((live/"closed.csv").open()) if r["side"]=="LONG"}
    results={k:[] for k in ("baseline","fixed")};statuses={k:Counter() for k in results};mismatch=[];overlap=0
    with sqlite3.connect((live/"live.sqlite").as_uri()+"?mode=ro",uri=True) as db:
        for sym,es in sorted(events.items()):
            bars={}
            for t,payload,source,receipt in db.execute("SELECT minute,payload,source,receipt_ms FROM bars WHERE symbol=? AND minute>=? AND minute<? ORDER BY minute",(sym,start,end)):
                if source!="WS" or not 0<=receipt-t-59999<=P.max_delay_ms:raise ValueError("invalid evidence "+sym)
                b=Bar.from_row(decode(payload))
                if b.t!=t:raise ValueError("timestamp mismatch")
                bars[t]=b
            if len(bars)!=(end-start)//M:raise ValueError("coverage gap "+sym)
            busy=0
            for e in sorted(es,key=lambda x:x["minute_ms"]):
                key=(sym,e["minute_ms"])
                for name,cls in (("baseline",Position),("fixed",Fixed)):
                    row,status,p=simulate(cls,e,bars,end)
                    statuses[name][status]+=1
                    if name=="fixed" and p.qty:
                        if p.entered<=busy:overlap+=1
                        busy=max(busy,row["exit_ms"] if row else end)
                    if row and status!="AMBIGUOUS":results[name].append(row)
                    if name=="baseline":
                        old=original.get(key)
                        closed=row is not None and status!="AMBIGUOUS"
                        if bool(old)!=closed or (old and (old["reason"]!=status or int(old["exit_ms"])!=row["exit_ms"] or not math.isclose(float(old["net_r_before_funding"]),row["net_r_before_funding"],abs_tol=1e-8))):
                            mismatch.append(list(key))
            print(json.dumps({"stage":"symbol","symbol":sym,"baseline_closed":len(results["baseline"]),"fixed_closed":len(results["fixed"])}),flush=True)
    if len(results["baseline"])!=len(original) or mismatch:raise ValueError("Baseline reproduction failed: "+str(mismatch[:10])+" counts "+str((len(results["baseline"]),len(original))))
    out.mkdir(parents=True,exist_ok=False)
    report={"status":"COMPLETE","baseline_verified_closed":len(original),"signals":len(seen),"fixed_overlap_entries":overlap,"stop_r":1.5,"tp_r":1.75,"trail":False,"max_hold_minutes":P.max_hold_min,"limitations":"Original admitted LONG signal cohort held fixed; overlapping hypothetical positions allowed, not full new signal admission replay. Same original position sizing, initial R unchanged; stop distance increases risk to 1.5R. Ambiguous/open excluded, no funding."}
    for name,rows in results.items():
        rows.sort(key=lambda r:(r["exit_ms"],r["symbol"],r["signal_ms"]))
        report[name]={"metrics":metrics(rows),"statuses":dict(statuses[name]),"tp":sum(r["tp_steps"]>=1 for r in rows)}
        if rows:
            with (out/(name+".csv")).open("w",newline="") as f:
                w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    (out/"summary.json").write_text(json.dumps(report,indent=2,allow_nan=False))
    print(json.dumps(report,indent=2))
if __name__=="__main__":main()
