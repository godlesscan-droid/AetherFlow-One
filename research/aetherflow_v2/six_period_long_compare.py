"""Compare six cached LONG windows with frozen historical and live checkpoint controls."""
import argparse,csv,hashlib,itertools,json,math,sqlite3,sys
from pathlib import Path
from dataclasses import asdict
from collections import defaultdict
import datetime as dt
from strategy import M,P,History,Bar,decide
from trade_diagnostics import features,market_context
from live_data_audit import decode
from long_full_replay import Model,RULES,warm,atomic
from long_hour_quality import HAModel,QualityModel,init_ha,gates,hourly_refs,compact,same,ro,load,new_models as quality_models
from capacity_replay import check_snapshot
from live_tp_sl_grid import TargetModel
from paper_replay import metrics

TPS=(1.,1.25,1.5,1.6,1.7,1.75,1.8,1.85,1.9,1.95,2.,2.25,2.5,2.75,3.)
GRID_TPS=(1.,1.25,1.5,1.75,1.95)
STOPS=(.75,1.,1.25)
EXTRA_RULES={"FIXED":RULES["FIXED"],"V2-B":RULES["V2-B"],**{"V2-D"+str(i):(("btc_return_1h_pct",1),("risk_pct",v)) for i,v in enumerate((1.1,1.2,1.25,1.5),1)}}
def new_models():
    models=quality_models()
    names={m.name for m in models}
    for b in ("V2-A","V2-C"):
        for i in range(1,13):
            n=b+"-HA"+str(i)
            if n not in names:models.append(HAModel(n,b,i))
        for k in ("B53","B54"):
            for tp in TPS:
                if tp!=1.75:models.append(TargetModel(b,k,tp,1.5))
                if tp in GRID_TPS:
                    for sl in STOPS:models.append(TargetModel(b,k,tp,sl))
    models.extend(Model(n,r) for n,r in EXTRA_RULES.items())
    if len({m.name for m in models})!=194 or len(models)!=194:raise ValueError("model count mismatch")
    return models

def ms(day):return int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
def alias(name):
    if name.endswith("-TP175-SL150"):return name[:-len("-TP175-SL150")]
    if "-TP" in name and "-SL" not in name:
        return name[:-len("-TP175")] if name.endswith("-TP175") else name+"-SL150"
    return name

def verify(models,reference,label):
    current={m.name:m for m in models}
    for n,old in reference.items():
        name=alias(n)
        if name not in current:raise ValueError("missing control "+label+" "+name)
        m=current[name]
        actual=m.report() if "metrics" in old else compact(m.report())
        bad=[k for k,v in actual.items() if k not in old or not same(v,old[k])]
        if bad:raise ValueError("PARITY FAILED "+label+" "+name+" "+str(bad))
    return len(reference)

ALL_ROWS=defaultdict(list)
def finish(out,label,start,end,models,ref):
    verified=0
    for tag,refs in ref:
        verified+=verify(models,refs,label+" "+tag)
    result={"period":label,"start_ms":start,"end_ms":end,"verified_models":verified,"models":{}}
    for m in models:
        r=compact(m.report());r["tp_r"]=getattr(m,"target",1.75);r["stop_r"]=getattr(m,"stop_r",1.5)
        rows=sorted(m.closed,key=lambda x:(x["exit_ms"],x["symbol"]))
        ALL_ROWS[m.name].extend(rows)
        result["models"][m.name]=r
        if rows:
            with (out/(label+"_"+m.name+".csv")).open("w",newline="") as f:
                w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    print(json.dumps({"stage":"period_complete","period":label,"verified_models":verified,"minutes":(end-start)//M}),flush=True)
    return result

def run_grid(db,query,params,cut,end,symbols,windows,out,kind,hs=None,archive_hashes=None,checkpoint=None):
    hs=hs or {s:History() for s in symbols};expected=set(symbols)
    groups=iter(itertools.groupby(db.execute(query,params),key=lambda r:r[0]))
    starts={w[1]:w for w in windows};results=[];models=None;states=None
    hashes={s:hashlib.sha256() for s in symbols} if archive_hashes is not None else None
    for t in range(cut,end,M):
        g=next(groups,None)
        if g is None or g[0]!=t:raise ValueError("missing minute "+str(t))
        if t in starts:
            label,start,stop,ref=starts[t];models=new_models();states=init_ha(hs)
        bars={}
        for _,s,payload,source,receipt in g[1]:
            if s in bars or s not in expected:raise ValueError("duplicate or unexpected symbol")
            if kind=="live" or (kind=="snapshot" and t>=windows[0][1]):
                if source!="WS" or receipt is None or not 0<=receipt-t-59999<=P.max_delay_ms:raise ValueError("invalid live provenance")
            elif kind=="snapshot":
                if source!="REST_WARMUP" or receipt is not None:raise ValueError("invalid warmup provenance")
            elif source!="ARCHIVE":raise ValueError("invalid archive provenance")
            b=Bar.from_row(decode(payload))
            if b.t!=t:raise ValueError("timestamp mismatch")
            bars[s]=b
            if hashes is not None:
                if t%(1440*M):hashes[s].update(b"\n")
                hashes[s].update(payload.encode())
        if set(bars)!=expected:raise ValueError("incomplete minute "+str(t))
        if models:
            for m in models:m.process(t,bars)
        for s,b in bars.items():hs[s].add(b)
        if models and (t+M)%(15*M)==0:
            for s,h in hs.items():states[s].add(h.fifteen[-1])
        if models and (t+M)%(5*M)==0:
            market=market_context(hs)
            for s,h in hs.items():
                d=decide(h)
                if d is None or not d[1]["BASELINE"] or d[-1]["BASELINE"]:continue
                v=d[1];f=features(h,1,v["risk"],market);f["ha_gates"]=gates(states[s],states["BTCUSDT"],market);f["hourly_refs"]=hourly_refs(h) if f["ha_gates"][10] else (None,None,None)
                for m in models:m.admit(s,t,v,f)
        if hashes is not None and (t+M)%(1440*M)==0:
            day=(t//(1440*M))*(1440*M)
            for s in symbols:
                if hashes[s].hexdigest()!=archive_hashes[(day,s)]:raise ValueError("archive payload hash mismatch "+s)
            hashes={s:hashlib.sha256() for s in symbols}
        if models and checkpoint is not None:checkpoint(t+M,models)
        if models and ((t-start+M)%(60*M)==0 or t+M==stop):
            print(json.dumps({"stage":"replay","period":label,"minutes":(t-start)//M+1,"total":(stop-start)//M,"models":len(models)}),flush=True)
        if models and t+M==stop:
            results.append(finish(out,label,start,stop,models,ref));models=None
    if next(groups,None) is not None or len(results)!=len(windows):raise ValueError("grid length mismatch")
    return results


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path.cwd());p.add_argument("--prepared",type=Path,required=True)
    p.add_argument("--grid-reference",type=Path,required=True);p.add_argument("--fine-reference",type=Path,required=True)
    p.add_argument("--out",type=Path,required=True)
    a=p.parse_args();root=a.root.resolve();res=root/"results";out=a.out.resolve()
    live=res/"live-paper-01";snap=res/"preview-01";arc=res/"long-archive-validation-03";fresh=res/"live-long-b52-01"
    if any(out==d.resolve() or d.resolve() in out.parents for d in (live,snap,arc,fresh,a.prepared)):raise ValueError("separate output required")
    if out.exists():raise FileExistsError(str(out))
    ref1=load(res/"long-risk-sweep-01/summary.json");ref2=load(res/"long-validation-02/summary.json");ref3=load(arc/"summary.json")
    oldq=load(res/"long-hour-quality-01/summary.json")
    oldha=load(res/"long-ha-validation-01/summary.json")
    oldha2=load(res/"long-ha-validation-02/summary.json")
    oldrefs=[("quality",oldq),("HA1-7",oldha),("HA8-12",oldha2)]
    by_period={}
    for tag,r in oldrefs:
        if r["periods"]!=5 or r["symbols"]!=516 or r["stop_r"]!=1.5 or r["tp_r"]!=1.75:raise ValueError("old reference mismatch "+tag)
        for w in r["windows"]:by_period.setdefault(w["period"],[]).append((tag,w))
    if set(by_period)!={"D1","D2","D3","D4","D5"} or any(len(v)!=3 for v in by_period.values()):raise ValueError("old reference windows")
    def refs(label,start,end,base):
        r=[("base",{k:v for k,v in base.items() if k in {"V2-A","V2-B","V2-C","FIXED",*EXTRA_RULES}})]
        for tag,w in by_period[label]:
            if (w["start_ms"],w["end_ms"])!=(start,end):raise ValueError("old window mismatch "+label+" "+tag)
            r.append((tag,w["models"]))
        return r
    session=load(live/"summary.json");catalog=json.loads((live/"session.json").read_text());symbols=sorted(catalog["symbols"])
    if len(symbols)!=516 or len(set(symbols))!=516 or "BTCUSDT" not in symbols or ref1["mismatch_count"]:raise ValueError("reference mismatch")
    for r in (ref1,ref2,ref3):
        if r["symbols"]!=516 or r["stop_r"]!=1.5 or r["tp_r"]!=1.75:raise ValueError("reference rules")
    if (session["start_ms"],session["end_ms"])!=(ref1["start_ms"],ref1["end_ms"]):raise ValueError("live window mismatch")
    # Freeze D6 at the latest fully processed checkpoint before any replay.
    new=json.loads((fresh/"session.json").read_text());ns=new["symbols"];cut6,start6,end6=(new[k] for k in ("cut_ms","start_ms","end_ms"))
    if sorted(ns)!=symbols or new["policy"]!=asdict(P) or new["real_orders"]!=0:raise ValueError("D6 session mismatch")
    records={}
    with (root/"live-long-b52-01.log").open() as f:
        for line in f:
            try:r=json.loads(line)
            except ValueError:continue
            if r.get("stage")=="live" and r.get("start_ms")==start6 and r.get("end_ms")==end6 and not r.get("error") and r.get("conflicts")==0 and r.get("real_orders")==0 and r.get("processed_trade_bars")==r.get("processed_minutes",0)*len(ns):
                records[r["processed_minutes"]]=r
    if 1020 not in records:raise ValueError("D6 anchor absent")
    latest=max(records);stop6=start6+latest*M
    if not 1020<=latest<=1440 or stop6>end6:raise ValueError("D6 cutoff")
    anchor=[]
    for path,flag in ((a.grid_reference,"sl150_parity"),(a.fine_reference,"tp175_parity")):
        r=load(path)
        if not r["b52_parity"] or not r[flag] or r["start_ms"]!=start6 or r["end_ms"]!=start6+1020*M or r["symbols"]!=516:raise ValueError("D6 comparison reference mismatch")
        anchor.append((path.name,r["models"]))
    fresh_status="RUNNING_OR_NOT_FINAL"
    if (fresh/"summary.json").exists():
        final=json.loads((fresh/"summary.json").read_text());fresh_status=final["status"]
        if fresh_status=="COMPLETE" and (latest!=1440 or final["error"] or final["conflicts"] or final["real_orders"] or not same(final["models"],records[latest]["models"])):raise ValueError("D6 final mismatch")
    out.mkdir(parents=True,exist_ok=False);results=[]
    atomic(out/"session.json",{"d6_minutes":latest,"d6_start_ms":start6,"d6_end_ms":stop6,"d6_source_status_at_freeze":fresh_status,"models":194})
    print(json.dumps({"stage":"frozen","d6_minutes":latest,"models":194}),flush=True)
    def save():atomic(out/"partial.json",{"status":"IN_PROGRESS","windows":results})
    # D6 first: compare all already reported 1020-minute variants before old windows.
    hs={};warm6=json.loads((fresh/"warmup.json").read_text())
    if set(warm6)!=set(ns):raise ValueError("D6 warmup mismatch")
    for s in ns:
        h=History()
        for k,n in (("minute",1),("five",5),("fifteen",15),("hour",60)):
            q=getattr(h,k);rows=[Bar(**r) for r in warm6[s][k]];last=cut6//(n*M)*(n*M)
            if [b.t for b in rows]!=list(range(last-q.maxlen*n*M,last,n*M)):raise ValueError("D6 warmup grid")
            q.extend(rows)
        h.last=cut6-M;hs[s]=h
    verified_anchor=[]
    def checkpoint(t,models):
        if t==start6+1020*M:
            for label,rr in anchor:verified_anchor.append(verify(models,rr,"D6 1020 "+label))
    with ro(fresh/"live.sqlite") as db:
        db.execute("BEGIN")
        if db.execute("SELECT COUNT(*) FROM conflicts WHERE minute>=? AND minute<?",(cut6,stop6)).fetchone()[0]:raise ValueError("D6 conflicts")
        results+=run_grid(db,"SELECT minute,symbol,payload,source,receipt_ms FROM bars WHERE minute>=? AND minute<? ORDER BY minute,symbol",(cut6,stop6),cut6,stop6,ns,[("D6",start6,stop6,[("live",records[latest]["models"])])],out,"live",hs,checkpoint=checkpoint)
    if len(verified_anchor)!=2:raise ValueError("anchor not verified")
    save()
    start,end=ref1["start_ms"],ref1["end_ms"]
    with ro(live/"live.sqlite") as db:
        db.execute("BEGIN")
        if db.execute("SELECT COUNT(*) FROM conflicts").fetchone()[0]:raise ValueError("live conflicts")
        cut=db.execute("SELECT min(minute) FROM bars").fetchone()[0]
        if cut>=start:raise ValueError("missing warmup buffer")
        hs={s:History() for s in symbols}
        for s,h in hs.items():
            record=json.loads((a.prepared/"history"/(s+".json")).read_text())
            if record["symbol"]!=s:raise ValueError("wrong warmup symbol")
            warm(h,record,cut)
        results+=run_grid(db,"SELECT minute,symbol,payload,source,receipt_ms FROM bars WHERE minute>=? AND minute<? ORDER BY minute,symbol",(cut,end),cut,end,symbols,[("D1",start,end,refs("D1",start,end,ref1["models"]))],out,"live",hs)
    save()
    with ro(snap/"snapshot.sqlite") as db:
        db.execute("BEGIN");_,w,syms=check_snapshot(db,snap)
        cut,start,end=(w[k] for k in ("warmup_start_ms","start_ms","end_ms"))
        if sorted(syms)!=symbols or (start,end)!=(ref2["start_ms"],ref2["end_ms"]):raise ValueError("snapshot mismatch")
        results+=run_grid(db,"SELECT minute,symbol,payload,source,receipt_ms FROM bars ORDER BY minute,symbol",(),cut,end,symbols,[("D2",start,end,refs("D2",start,end,ref2["models"]))],out,"snapshot")
    save()
    windows=[("D"+str(i+3),w["start_ms"],w["end_ms"],refs("D"+str(i+3),w["start_ms"],w["end_ms"],w["models"])) for i,w in enumerate(ref3["windows"])]
    cut=ms(ref3["warmup_day"]);end=windows[-1][2]
    if len(windows)!=3 or windows[0][1]!=cut+1440*M or any(w[2]-w[1]!=1440*M for w in windows):raise ValueError("archive window mismatch")
    with ro(arc/"archive.sqlite") as db:
        db.execute("BEGIN")
        if db.execute("PRAGMA quick_check").fetchone()[0]!="ok":raise ValueError("archive integrity")
        hashes={(ms(day),s):h for day,s,h in db.execute("SELECT day,symbol,payload_sha FROM verified")}
        if set(hashes)!={(t,s) for t in range(cut,end,1440*M) for s in symbols}:raise ValueError("archive manifest mismatch")
        results+=run_grid(db,"SELECT minute,symbol,payload,'ARCHIVE',NULL FROM bars ORDER BY minute,symbol",(),cut,end,symbols,windows,out,"archive",archive_hashes=hashes)
    results.sort(key=lambda w:w["period"]);save()
    chronological=sorted(results,key=lambda w:w["start_ms"])
    if len(results)!=6 or any(x["end_ms"]>y["start_ms"] for x,y in zip(chronological,chronological[1:])):raise ValueError("overlapping or missing periods")
    totals=[]
    for name in results[0]["models"]:
        rs=[w["models"][name] for w in results];sl=rs[0]["stop_r"]
        total=metrics(sorted(ALL_ROWS[name],key=lambda r:(r["exit_ms"],r["symbol"])))
        old_closed=sum(r["closed"] for r in rs[:5]);old_win=sum(r["wins"] for r in rs[:5])
        old_net=sum(r["net_r"] for r in rs[:5]);new_net=rs[5]["net_r"]
        if total["closed"]!=sum(r["closed"] for r in rs) or not same(total["net_r_before_funding"],old_net+new_net):raise ValueError("aggregation mismatch")
        row={"model":name,"tp_r":rs[0]["tp_r"],"sl_r":sl,"closed":total["closed"],"tp":sum(r["tp"] for r in rs),"sl":sum(r["sl"] for r in rs),"time":sum(r["time"] for r in rs),"open":sum(r["open"] for r in rs),"pending":sum(r["pending"] for r in rs),"ambiguous":sum(r["ambiguous"] for r in rs),"win_pct":total["win_pct"],"net_r":total["net_r_before_funding"],"mean_r":total["mean_r"],"dd_r":total["closed_trade_drawdown_r"],"equal_net_r":total["net_r_before_funding"]/sl,"equal_dd_r":total["closed_trade_drawdown_r"]/sl,"worst_period_dd":max(r["drawdown_r"] for r in rs),"positive_periods":sum(r["net_r"]>0 for r in rs),"active_periods":sum(r["closed"]>0 for r in rs),"old_closed":old_closed,"old_win_pct":100*old_win/old_closed if old_closed else None,"old_net_r":old_net,"d6_closed":rs[5]["closed"],"d6_win_pct":rs[5]["win_pct"],"d6_net_r":new_net}
        row.update({"D"+str(i+1):r["net_r"] for i,r in enumerate(rs)})
        row["target_pass"]=total["closed"]>=100 and total["win_pct"]>=65 and row["net_r"]>=60 and row["dd_r"]<=10 and row["ambiguous"]==0
        totals.append(row)
    totals.sort(key=lambda r:(r["equal_net_r"],r["net_r"]),reverse=True)
    candidates=[r for r in totals if r["old_net_r"]>0 or r["d6_net_r"]>0]
    both=[r for r in totals if r["old_net_r"]>0 and r["d6_net_r"]>0 and r["ambiguous"]==0]
    fields=list(totals[0])
    def table(path,rows,cols=fields):
        with path.open("w",newline="") as f:
            w=csv.DictWriter(f,fieldnames=cols,extrasaction="ignore");w.writeheader();w.writerows(rows)
    table(out/"all_models.csv",totals);table(out/"candidates.csv",candidates);table(out/"positive_both.csv",both)
    detail=[]
    for w in results:
        for n,r in w["models"].items():
            detail.append({"period":w["period"],"model":n,**{k:r[k] for k in ("tp_r","stop_r","closed","tp","sl","time","open","pending","ambiguous","wins","losses","win_pct","net_r","mean_r","drawdown_r")}})
    table(out/"period_models.csv",detail,list(detail[0]))
    report={"status":"COMPLETE","periods":6,"models":len(totals),"symbols":516,"d6_minutes":latest,"d6_source_status_at_freeze":fresh_status,"d6_anchor_controls":verified_anchor,"verified_period_controls":{w["period"]:w["verified_models"] for w in results},"candidate_count":len(candidates),"positive_both_count":len(both),"target_pass_count":sum(r["target_pass"] for r in totals),"windows":results,"totals":totals,"limitations":"Retrospective comparison of reused windows; independent period resets, open/pending/ambiguous excluded, funding excluded. D3-D5 archive provenance rather than live WS. Equal nominal risk is net and DD divided by full stop distance. Not independent validation; cumulative closed-trade drawdown only."}
    atomic(out/"summary.json",report)
    print(json.dumps({k:v for k,v in report.items() if k not in ("windows","totals")}),flush=True)
    cols=["model","closed","tp","sl","time","win_pct","net_r","dd_r","equal_net_r","equal_dd_r","positive_periods","old_closed","d6_closed","D1","D2","D3","D4","D5","D6"]
    # Print every model profitable in either historical aggregate or D6; all models are saved.
    w=csv.DictWriter(sys.stdout,fieldnames=cols,extrasaction="ignore",lineterminator="\n")
    w.writeheader()
    for r in candidates:w.writerow({k:round(v,4) if isinstance(v,float) else v for k,v in r.items()})
    print("REPORT="+str(out/"summary.json"),flush=True)

if __name__=="__main__":main()
