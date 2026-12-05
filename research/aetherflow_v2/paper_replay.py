"""Offline audited-data replay. No network, real orders, keys or account access."""
import argparse, collections, csv, hashlib, itertools, json, sqlite3, statistics
from dataclasses import asdict
from pathlib import Path
from live_data_audit import decode
from strategy import Bar, History, Position, decide, P, MODELS, M

def verify(db,report):
    if report.get("durability_24h_passed") is not True or report.get("data_test_passed") is not True or report.get("minutes")!=1440 or report.get("orders")!=0:raise ValueError("24h data gate not passed")
    per=report.get("per_symbol",{})
    if len(per)!=report.get("symbols") or len(per)<1 or report.get("catalog_changed") is not False:raise ValueError("catalog proof absent")
    if db.execute("PRAGMA quick_check").fetchone()[0]!="ok":raise ValueError("database integrity")
    if db.execute("SELECT COUNT(*) FROM conflicts").fetchone()[0] or report.get("conflicts")!=0:raise ValueError("conflicting data")
    start,last,count,ws,rest=db.execute("SELECT MIN(minute), MAX(minute), COUNT(*), SUM(source='WS'), SUM(source='REST') FROM bars").fetchone()
    if last-start!=1439*M or start%M or count!=report.get("received") or ws!=report.get("ws_received") or rest!=report.get("rest_recovered") or ws+rest!=count:raise ValueError("audit window/source counts mismatch")
    expected=len(per)*1440
    if report.get("expected")!=expected or count/expected<.999 or ws/expected<.99 or report.get("rest_ws_sample_matched")!=6:raise ValueError("coverage gate failed")
    actual=dict(db.execute("SELECT symbol,COUNT(*) FROM bars GROUP BY symbol"))
    if set(actual)!=set(per) or any(actual[s]!=v["received"] or 1440-actual[s]!=v["missing"] for s,v in per.items()):raise ValueError("symbol counts mismatch")
    if db.execute("SELECT COUNT(*) FROM bars WHERE minute%60000!=0 OR receipt_ms<minute+59999 OR (source='WS' AND (event_ms IS NULL OR event_ms<minute+59999))").fetchone()[0]:raise ValueError("invalid timestamps")
    if report.get("delay_ms",{}).get("p99",999999)>5000 or report.get("halt"):raise ValueError("latency/halt gate failed")
    return start,last+M,sorted(per)

class Model:
    def __init__(self,name):
        self.name=name;self.positions={};self.closed=[];self.unresolved=[];self.count=collections.Counter()
    def finish(self,s,t,reason):
        p=self.positions.pop(s)
        if p.qty==0:self.count["unfilled"]+=1;return
        row=p.result(reason,t)
        if reason in ("AMBIGUOUS","MISSING_OR_LATE_EXIT_DATA","WINDOW_END"):
            row["net_r_before_funding"]=None;self.unresolved.append(row)
        else:self.closed.append(row)
        self.count[reason]+=1
    def process(self,t,bars):
        for s,p in list(self.positions.items()):
            if t<p.due:continue
            b=bars.get(s)
            if b is None:self.finish(s,t,"MISSING_OR_LATE_EXIT_DATA");continue
            if p.qty and (p.side*(b.o-p.stop)<=0 or t-p.entered>=P.max_hold_min*M):
                self.finish_after_step(s,b);continue
            p.fill(b)
            if not p.qty and p.entry_done:self.finish(s,t,"CHASE_REJECT");continue
            self.finish_after_step(s,b)
    def finish_after_step(self,s,b):
        reason=self.positions[s].step(b)
        if reason:self.finish(s,b.t,reason)
    def admit(self,s,t,result):
        eligible=[side for side,v in result.items() if v[self.name]]
        if len(eligible)>1:self.count["direction_conflict"]+=1;return
        if not eligible:return
        self.count["signals"]+=1
        if s in self.positions:self.count["busy"]+=1;return
        if len(self.positions)>=P.max_positions:self.count["capacity"]+=1;return
        side=eligible[0];v=result[side]
        # Signal closes at t+60s, may be received up to 5s later. Earliest
        # simulated fill is the following full minute open, t+120s.
        self.positions[s]=Position(s,side,t,v["signal_price"],v["risk"],t+2*M)
        self.count["admitted"]+=1
    def close_window(self,t):
        for s in list(self.positions):self.finish(s,t,"WINDOW_END")

def metrics(trades):
    vals=[r["net_r_before_funding"] for r in trades];curve=peak=drawdown=0
    for v in vals:curve+=v;peak=max(peak,curve);drawdown=max(drawdown,peak-curve)
    wins=sum(v>0 for v in vals);losses=sum(v<0 for v in vals)
    return {"closed":len(vals),"wins":wins,"losses":losses,"flat":len(vals)-wins-losses,"win_pct":100*wins/len(vals) if vals else None,"net_r_before_funding":sum(vals),"mean_r":statistics.mean(vals) if vals else None,"closed_trade_drawdown_r":drawdown,"tp_steps":sum(r["tp_steps"] for r in trades),"any_tp_trades":sum(r["tp_steps"]>0 for r in trades),"stop_or_trail":sum(r["reason"]=="STOP_OR_TRAIL" for r in trades),"time_exits":sum(r["reason"]=="TIME_EXIT" for r in trades)}

def replay_minutes(rows,start,end,symbols,models,*,archive_proxy=False,trade_start=None):
    trade_start=start if trade_start is None else trade_start
    histories={s:History() for s in symbols};funnel=collections.Counter();groups=iter(itertools.groupby(rows,key=lambda r:r[0]));group=next(groups,None)
    for t in range(start,end,M):
        bars={}
        if group is not None and group[0]==t:
            for _,s,payload,source,receipt in group[1]:
                if s not in histories:raise ValueError("foreign symbol")
                if not (archive_proxy and source=="ARCHIVE" and receipt is None) and (source!="WS" or receipt is None or not 0<=receipt-t-59999<=P.max_delay_ms):
                    funnel["late_or_recovered_minutes"]+=1;continue
                b=Bar.from_row(decode(payload))
                if b.t!=t:raise ValueError("payload minute mismatch")
                bars[s]=b
            group=next(groups,None)
        if group is not None and group[0]<t:raise ValueError("out of order")
        for model in models:model.process(t,bars)
        for s,b in bars.items():
            histories[s].add(b)
            if t<trade_start or (t+M)%(5*M):continue
            result=decide(histories[s])
            if result is None:funnel["warmup_or_missing"]+=1;continue
            funnel["common_ready"]+=1
            for side,v in result.items():
                label="LONG" if side==1 else "SHORT"
                for k in ("RUG","BUNDLE","WHALES","HEAT","trend","pattern"):
                    if v[k]:funnel[label+"_"+k+"_pass"]+=1
            # Stable chronological tie-break is alphabetical, never choose by future PnL.
            for model in models:model.admit(s,t,result)
    if group is not None:raise ValueError("rows outside audit window")
    for model in models:model.close_window(end)
    return dict(funnel)

def run(pairs,out):
    models=[Model(n) for n in MODELS];windows=[]
    checked=[]
    for report_path,db_path in pairs:
        r=json.loads(Path(report_path).read_text())
        with sqlite3.connect(Path(db_path).resolve().as_uri()+"?mode=ro",uri=True) as db:
            a,b,s=verify(db,r)
        checked.append((a,b,s,report_path,db_path))
    checked.sort()
    if any(a<prev[1] for prev,(a,*_) in zip(checked,checked[1:])):raise ValueError("overlapping audited windows")
    out=Path(out);out.mkdir(parents=True,exist_ok=True)
    for a,b,s,rp,dp in checked:
        with sqlite3.connect(Path(dp).resolve().as_uri()+"?mode=ro",uri=True) as db:
            db.execute("BEGIN")
            verify(db,json.loads(Path(rp).read_text()))
            rows=db.execute("SELECT minute,symbol,payload,source,receipt_ms FROM bars ORDER BY minute,symbol")
            funnel=replay_minutes(rows,a,b,s,models)
        windows.append({"start_ms":a,"end_ms":b,"symbols":len(s),"report_sha256":hashlib.sha256(Path(rp).read_bytes()).hexdigest(),"funnel":funnel})
    return write_report(models,windows,out)

def write_report(models,windows,out,archive_proxy=False,preview=False):
    out=Path(out);out.mkdir(parents=True,exist_ok=True)
    result={"mode":"PRELIMINARY_LIVE_SNAPSHOT_REPLAY" if preview else ("ARCHIVE_PROXY_EXPLORATORY_REPLAY" if archive_proxy else "AUDITED_LIVE_DATA_OFFLINE_PAPER_REPLAY"),"durability_gate_passed":False if preview else True,"historical_listing_verified":False if archive_proxy else None,"live_receipt_latency_modeled":not archive_proxy,"price_only_before_funding":True,"real_orders":0,"target_closed_per_model":100,"windows":windows,"policy":asdict(P),"policy_sha256":hashlib.sha256(json.dumps(asdict(P),sort_keys=True).encode()).hexdigest(),"models":{}}
    for model in models:
        model.closed.sort(key=lambda r:(r["exit_ms"],r["symbol"],r["side"]))
        first=model.closed[:100]
        result["models"][model.name]={"status":("100_PREVIEW_CLOSES" if preview else ("100_PROXY_CLOSES" if archive_proxy else "100_CONFIRMED")) if len(first)==100 else "INCOMPLETE","first100":metrics(first),"by_side":{s:metrics([r for r in first if r["side"]==s]) for s in ("LONG","SHORT")},"all":metrics(model.closed),"unresolved":len(model.unresolved),"unresolved_reasons":dict(collections.Counter(r["reason"] for r in model.unresolved)),"funnel":dict(model.count)}
        for label,rows in (("closed",model.closed),("unresolved",model.unresolved),("first100",first)):
            path=out/(model.name+"_"+label+".csv")
            with path.open("w",newline="") as f:
                cols=["symbol","side","signal_ms","entry_ms","exit_ms","parts","tp_steps","reason","gross_r","fees_r","net_r_before_funding","risk_allocated_r"]
                w=csv.DictWriter(f,fieldnames=cols);w.writeheader();w.writerows(rows)
    (out/"summary.json").write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
    return result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--audit",nargs=2,metavar=("REPORT","SQLITE"),action="append",required=True)
    p.add_argument("--out",required=True);a=p.parse_args();run(a.audit,a.out)
