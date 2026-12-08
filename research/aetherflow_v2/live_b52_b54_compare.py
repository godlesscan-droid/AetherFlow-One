"""Read-only counterfactual B52/B53/B54 replay of a committed live checkpoint."""
import argparse,csv,itertools,json,sqlite3
from dataclasses import asdict
from pathlib import Path
from strategy import M,P,Bar,History,decide
from trade_diagnostics import features,market_context
from live_data_audit import decode
from long_full_replay import atomic
from long_hour_quality import QualityModel,init_ha,gates,hourly_refs,compact,same

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source",type=Path,required=True)
    p.add_argument("--log",type=Path,required=True)
    p.add_argument("--minutes",type=int,default=1020)
    p.add_argument("--out",type=Path,required=True)
    a=p.parse_args();src=a.source.resolve();out=a.out.resolve()
    if out==src or src in out.parents:raise ValueError("separate output required")
    session=json.loads((src/"session.json").read_text())
    symbols=session["symbols"];expected=set(symbols)
    cut,start,end=session["cut_ms"],session["start_ms"],session["end_ms"]
    stop=start+a.minutes*M
    if not 0<a.minutes<=1440 or not cut<start<stop<=end or len(expected)!=len(symbols) or "BTCUSDT" not in expected or session["policy"]!=asdict(P) or session["real_orders"]!=0:raise ValueError("session mismatch")
    # Use the historical checkpoint even if the live progress file advances.
    refs=[]
    with a.log.open() as f:
        for line in f:
            try:r=json.loads(line)
            except ValueError:continue
            if r.get("stage")=="live" and r.get("processed_minutes")==a.minutes and r.get("start_ms")==start and r.get("end_ms")==end:refs.append(r)
    if len(refs)!=1:raise ValueError("exact live checkpoint not found uniquely")
    ref=refs[0]
    if ref["error"] or ref["conflicts"] or ref["real_orders"] or ref["processed_trade_bars"]!=a.minutes*len(symbols):raise ValueError("invalid checkpoint")
    warm=json.loads((src/"warmup.json").read_text())
    if set(warm)!=expected:raise ValueError("warmup catalog mismatch")
    hs={}
    for s in symbols:
        h=History()
        for k,n in (("minute",1),("five",5),("fifteen",15),("hour",60)):
            q=getattr(h,k);rows=[Bar(**r) for r in warm[s][k]]
            last=cut//(n*M)*(n*M)
            if [b.t for b in rows]!=list(range(last-q.maxlen*n*M,last,n*M)):raise ValueError("warmup grid "+s+" "+k)
            q.extend(rows)
        h.last=cut-M;hs[s]=h
    models=[QualityModel(b,k) for b in ("V2-A","V2-C") for k in ("B52","B53","B54")]
    states=None;count=0;maxdelay=0
    with sqlite3.connect((src/"live.sqlite").as_uri()+"?mode=ro",uri=True) as db:
        db.execute("PRAGMA query_only=ON");db.execute("BEGIN")
        if db.execute("SELECT COUNT(*) FROM conflicts WHERE minute>=? AND minute<?",(cut,stop)).fetchone()[0]:raise ValueError("conflicts")
        groups=iter(itertools.groupby(db.execute("SELECT minute,symbol,payload,source,receipt_ms FROM bars WHERE minute>=? AND minute<? ORDER BY minute,symbol",(cut,stop)),key=lambda r:r[0]))
        for t in range(cut,stop,M):
            g=next(groups,None)
            if g is None or g[0]!=t:raise ValueError("missing minute "+str(t))
            bars={}
            for _,s,payload,source,receipt in g[1]:
                if s in bars or s not in expected or source!="WS" or receipt is None or not 0<=receipt-t-59999<=P.max_delay_ms:raise ValueError("bad WS evidence "+s)
                b=Bar.from_row(decode(payload))
                if b.t!=t:raise ValueError("timestamp mismatch")
                bars[s]=b
                if t>=start:maxdelay=max(maxdelay,receipt-t-59999)
            if set(bars)!=expected:raise ValueError("incomplete grid "+str(t))
            if t==start:states=init_ha(hs)
            if t>=start:
                for m in models:m.process(t,bars)
            for s,b in bars.items():hs[s].add(b)
            if states is not None and (t+M)%(15*M)==0:
                for s,h in hs.items():states[s].add(h.fifteen[-1])
            if t>=start and (t+M)%(5*M)==0:
                market=market_context(hs)
                for s,h in hs.items():
                    d=decide(h)
                    if d is None or not d[1]["BASELINE"] or d[-1]["BASELINE"]:continue
                    v=d[1];f=features(h,1,v["risk"],market);f["ha_gates"]=gates(states[s],states["BTCUSDT"],market)
                    f["hourly_refs"]=hourly_refs(h) if f["ha_gates"][10] else (None,None,None)
                    for m in models:m.admit(s,t,v,f)
            if t>=start:
                count+=len(bars)
                if (t-start+M)%(60*M)==0:print(json.dumps({"stage":"replay","minutes":(t-start+M)//M,"total":a.minutes}),flush=True)
        if next(groups,None) is not None:raise ValueError("extra rows")
    if count!=a.minutes*len(symbols):raise ValueError("coverage mismatch")
    results={m.name:compact(m.report()) for m in models}
    for name,r in ref["models"].items():
        if not same(results[name],r):raise ValueError("B52 PARITY FAILED "+name+" "+str([k for k in r if not same(results[name].get(k),r[k])]))
    out.mkdir(parents=True,exist_ok=False)
    for m in models:
        control=next(x for x in models if x.name==m.name.rsplit("-",1)[0]+"-B52")
        baseline={(r["symbol"],r["signal_ms"]):r for r in control.closed}
        actual={(r["symbol"],r["signal_ms"]):r for r in m.closed}
        r=results[m.name]
        r["baseline_tp_absent"]=sum(x["reason"]=="TP" for k,x in baseline.items() if k not in actual)
        r["baseline_sl_absent"]=sum(x["reason"]=="SL" for k,x in baseline.items() if k not in actual)
        r["new_closed_vs_b52"]=len(actual.keys()-baseline.keys())
        r["shared_closed"]=len(actual.keys()&baseline.keys())
        for label,rows in (("closed",m.closed),("ambiguous",m.unresolved)):
            if rows:
                with (out/(m.name+"_"+label+".csv")).open("w",newline="") as f:
                    w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(sorted(rows,key=lambda x:(x["exit_ms"],x["symbol"])))
        atomic(out/(m.name+"_open.json"),{s:asdict(p) for s,p in m.positions.items()})
    report={"status":"COMPLETE","b52_parity":True,"start_ms":start,"end_ms":stop,"minutes":a.minutes,"symbols":len(symbols),"bars":count,"coverage_pct":100.0,"max_receipt_delay_ms":maxdelay,"real_orders":0,"models":results,"limitations":"Counterfactual on already observed WS data, not independent live B53/B54 validation. Missing baseline outcomes are signal-key differences, not necessarily direct threshold rejections. Funding excluded; open trades unrealized."}
    atomic(out/"summary.json",report);print(json.dumps(report,indent=2,allow_nan=False),flush=True)

if __name__=="__main__":main()
