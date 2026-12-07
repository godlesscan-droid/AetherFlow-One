"""Offline hourly buy pressure and wick quality sweep on five cached windows.
No downloads, no orders, no source mutation. Controls must reproduce previous reports.
HAO=(HA close - HA open)/simple ATR14; EMA3 on valid oscillator values.
"""
import argparse,csv,hashlib,itertools,json,math,sqlite3
from collections import deque
from pathlib import Path
from strategy import M,P,History,Bar,atr,decide
from trade_diagnostics import features,market_context
from live_data_audit import decode
from long_full_replay import Model,RULES,warm,atomic
from capacity_replay import check_snapshot

BASES=("V2-A","V2-C")
INDICES=(0,7,11)
CONTROLS=[b+("-HA"+str(i) if i else "") for b in BASES for i in INDICES]
# Factorial comparisons: each hour-buy threshold alone, with hourly HA,
# with a wick cap, and with both. Additional single-factor controls.
SPECS={"HAP":(None,True,None),"W20":(None,False,.20),"W30":(None,False,.30)}
for pct in range(50,55):
    for suffix,ha,wick in (("",False,None),("-HAP",True,None),("-W20",False,.20),("-HAP-W20",True,.20)):
        SPECS["B"+str(pct)+suffix]=(pct/100,ha,wick)
NAMES=CONTROLS+[b+"-HA11-"+s for b in BASES for s in SPECS]
BTC_FLOOR=-0.5
MARKET_UP_MIN=0.55

class HA:
    def __init__(self):
        self.last=None;self.o=None;self.c=None;self.bars=deque(maxlen=15)
        self.value=None;self.prev=None;self.ema=None
    def add(self,b):
        if self.last is not None and b.t!=self.last+15*M:raise ValueError("HA 15m gap")
        self.last=b.t
        o=(b.o+b.c)/2 if self.o is None else (self.o+self.c)/2
        c=(b.o+b.h+b.l+b.c)/4
        self.o,self.c=o,c;self.bars.append(b)
        self.prev=self.value
        a=atr(list(self.bars)) if len(self.bars)==15 else 0
        self.value=(c-o)/a if a>0 else None
        if self.value is not None:self.ema=self.value if self.ema is None else .5*self.value+.5*self.ema
        else:self.ema=None
    def flags(self):
        v,p,e=self.value,self.prev,self.ema
        pos=v is not None and v>0
        rising=pos and p is not None and v>p
        two=pos and p is not None and p>0
        return pos,rising,two,two and rising,pos and e is not None and v>e

def gates(coin,btc,market):
    a,b=coin.flags(),btc.flags()
    ha7=a[1] and b[1]
    r5=market.get("btc_return_5m_pct")
    r60=market.get("btc_return_1h_pct")
    up=market.get("market_up_fraction")
    valid=lambda v:isinstance(v,(int,float)) and math.isfinite(v)
    return (*a,a[0] and b[0],ha7,
            b[1],
            b[0] and valid(r5) and r5>0,
            b[0] and valid(r60) and r60>0,
            ha7 and valid(r60) and r60>=BTC_FLOOR,
            ha7 and valid(up) and up>=MARKET_UP_MIN)

class HAModel(Model):
    def __init__(self,name,base,idx):
        super().__init__(name,RULES[base]);self.idx=idx;self.ha_reject=set()
    def admit(self,s,t,v,f):
        if any(not isinstance(f.get(k),(int,float)) or not math.isfinite(f[k]) or f[k]>limit for k,limit in self.rules):
            super().admit(s,t,v,f);return
        if self.idx and not f["ha_gates"][self.idx-1]:
            self.count["signals"]+=1;self.count["ha_reject"]+=1;self.ha_reject.add((s,t));return
        super().admit(s,t,v,f)

def hourly_refs(h):
    b=h.hour[-1];f=h.five[-1];span=f.h-f.l
    ha=HA()
    for i,x in enumerate(list(h.hour)[-40:]):
        ha.add(Bar(i*15*M,x.o,x.h,x.l,x.c,x.q,x.n,x.buy))
    return (b.buy/b.q if b.q>0 else None,ha.value,(f.h-max(f.o,f.c))/span if span>0 else None)

class QualityModel(HAModel):
    def __init__(self,base,spec):
        super().__init__(base+"-HA11-"+spec,base,11)
        self.spec=SPECS[spec]
    def admit(self,s,t,v,f):
        # Preserve the inherited base and HA11 admission path exactly.
        if any(not isinstance(f.get(k),(int,float)) or not math.isfinite(f[k]) or f[k]>limit for k,limit in self.rules) or not f["ha_gates"][10]:
            super().admit(s,t,v,f);return
        buy,ha,wick=f["hourly_refs"]
        threshold,positive,cap=self.spec
        valid=lambda x:x is not None and math.isfinite(x)
        if (threshold is not None and (not valid(buy) or buy<threshold)) or (positive and (not valid(ha) or ha<=0)) or (cap is not None and (not valid(wick) or wick>cap)):
            self.count["signals"]+=1;self.count["quality_reject"]+=1;self.ha_reject.add((s,t));return
        super().admit(s,t,v,f)

def new_models():
    return [HAModel(b+("-HA"+str(i) if i else ""),b,i) for b in BASES for i in INDICES]+[QualityModel(b,s) for b in BASES for s in SPECS]
def ro(p):return sqlite3.connect(p.resolve().as_uri()+"?mode=ro",uri=True)
def load(p):
    d=json.loads(p.read_text())
    if d["status"]!="COMPLETE" or d.get("real_orders",0)!=0:raise ValueError("incomplete reference "+str(p))
    return d

def init_ha(hs):
    states={}
    for s,h in hs.items():
        if not h.ready() or len(h.fifteen)<40:raise ValueError("HA warmup insufficient "+s)
        a=HA()
        for b in h.fifteen:a.add(b)
        states[s]=a
    return states

def same(a,b):
    if isinstance(a,dict):return isinstance(b,dict) and a.keys()==b.keys() and all(same(v,b[k]) for k,v in a.items())
    if isinstance(a,(int,float)) and not isinstance(a,bool):return isinstance(b,(int,float)) and math.isclose(a,b,rel_tol=1e-9,abs_tol=1e-8)
    return a==b

def compact(r):
    m=r["metrics"]
    return {"entries":m["closed"]+r["open"]+r["ambiguous"],"closed":m["closed"],"tp":r["tp"],"sl":r["sl"],"time":r["time"],"open":r["open"],"pending":r["pending"],"ambiguous":r["ambiguous"],"wins":m["wins"],"losses":m["losses"],"win_pct":m["win_pct"],"net_r":m["net_r_before_funding"],"mean_r":m["mean_r"],"drawdown_r":m["closed_trade_drawdown_r"],"first100":r["first100"],"funnel":r["funnel"]}

def finish(out,label,start,end,models,ref):
    for b in BASES:
        a=next(m for m in models if m.name==b).report()
        old=ref[b]
        if not all(k in old and same(v,old[k]) for k,v in a.items()):
            diffs=[k for k,v in a.items() if k not in old or not same(v,old[k])]
            raise ValueError("CONTROL PARITY FAILED "+label+" "+b+" "+str(diffs))
    result={"period":label,"start_ms":start,"end_ms":end,"control_parity":True,"models":{}}
    for model in models:
        r=compact(model.report())
        base=model.name.split("-HA")[0]
        control=next(m for m in models if m.name==base)
        rows=sorted(model.closed,key=lambda x:(x["exit_ms"],x["symbol"],x["signal_ms"]))
        baseline={(x["symbol"],x["signal_ms"]):x for x in control.closed}
        keys={(x["symbol"],x["signal_ms"]) for x in rows}
        blocked=[x for k,x in baseline.items() if k in model.ha_reject]
        r["control_tp_signals_rejected_by_ha"]=sum(x["reason"]=="TP" for x in blocked)
        r["control_sl_signals_rejected_by_ha"]=sum(x["reason"]=="SL" for x in blocked)
        r["new_closed_signals_vs_control"]=len(keys-set(baseline))
        r["shared_closed_signals"]=len(keys&set(baseline))
        if isinstance(model,QualityModel):
            parent=next(m for m in models if m.name==base+"-HA11")
            parent_rows={(x["symbol"],x["signal_ms"]):x for x in parent.closed}
            blocked_parent=[x for k,x in parent_rows.items() if k in model.ha_reject]
            r["ha11_tp_rejected"]=sum(x["reason"]=="TP" for x in blocked_parent)
            r["ha11_sl_rejected"]=sum(x["reason"]=="SL" for x in blocked_parent)
            r["new_vs_ha11"]=len(keys-set(parent_rows))
        result["models"][model.name]=r
        if rows:
            with (out/(label+"_"+model.name+".csv")).open("w",newline="") as f:
                w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    print(json.dumps({"stage":"period_complete",**result},allow_nan=False),flush=True)
    return result

def run_grid(db,query,params,cut,end,symbols,windows,out,kind,hs=None,archive_hashes=None):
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
        if models and ((t-start+M)%(60*M)==0 or t+M==stop):
            print(json.dumps({"stage":"replay","period":label,"minutes":(t-start)//M+1,"total":(stop-start)//M,"closed":{m.name:len(m.closed) for m in models}}),flush=True)
        if models and t+M==stop:
            results.append(finish(out,label,start,stop,models,ref));models=None
    if next(groups,None) is not None or len(results)!=len(windows):raise ValueError("grid length mismatch")
    return results

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path.cwd());p.add_argument("--prepared",type=Path,required=True);p.add_argument("--out",type=Path,required=True)
    a=p.parse_args();root=a.root.resolve();out=a.out.resolve();res=root/"results"
    live=res/"live-paper-01";snap=res/"preview-01";arc=res/"long-archive-validation-03"
    if any(out==d.resolve() or d.resolve() in out.parents for d in (live,snap,arc,res/"long-risk-sweep-01",res/"long-validation-02",res/"long-ha-validation-01",res/"long-ha-validation-02",res/"long-tp-sl-deep-01",a.prepared)):raise ValueError("separate output required")
    ref1=load(res/"long-risk-sweep-01/summary.json");ref2=load(res/"long-validation-02/summary.json");ref3=load(arc/"summary.json")
    previous_ha=load(res/"long-tp-sl-deep-01/summary.json")
    if previous_ha["periods"]!=5 or previous_ha["symbols"]!=516 or previous_ha["stop_r"]!=1.5 or previous_ha["tp_r"]!=1.75:raise ValueError("previous HA reference mismatch")
    session=load(live/"summary.json");catalog=json.loads((live/"session.json").read_text());symbols=sorted(catalog["symbols"])
    if len(symbols)!=516 or len(set(symbols))!=516 or "BTCUSDT" not in symbols or ref1["mismatch_count"]:raise ValueError("reference mismatch")
    for r in (ref1,ref2,ref3):
        if r["symbols"]!=516 or r["stop_r"]!=1.5 or r["tp_r"]!=1.75:raise ValueError("reference rules")
    if (session["start_ms"],session["end_ms"])!=(ref1["start_ms"],ref1["end_ms"]):raise ValueError("live window mismatch")
    out.mkdir(parents=True,exist_ok=False);results=[]
    def save():
        atomic(out/"partial.json",{"status":"IN_PROGRESS","windows":results})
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
        results+=run_grid(db,"SELECT minute,symbol,payload,source,receipt_ms FROM bars WHERE minute>=? AND minute<? ORDER BY minute,symbol",(cut,end),cut,end,symbols,[("D1",start,end,ref1["models"])],out,"live",hs)
    save()
    with ro(snap/"snapshot.sqlite") as db:
        db.execute("BEGIN")
        _,w,syms=check_snapshot(db,snap)
        cut,start,end=(w[k] for k in ("warmup_start_ms","start_ms","end_ms"))
        if sorted(syms)!=symbols or (start,end)!=(ref2["start_ms"],ref2["end_ms"]):raise ValueError("snapshot mismatch")
        results+=run_grid(db,"SELECT minute,symbol,payload,source,receipt_ms FROM bars ORDER BY minute,symbol",(),cut,end,symbols,[("D2",start,end,ref2["models"])],out,"snapshot")
    save()
    import datetime as dt
    def ms(day):return int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
    windows=[("D"+str(i+3),w["start_ms"],w["end_ms"],w["models"]) for i,w in enumerate(ref3["windows"])]
    cut=ms(ref3["warmup_day"]);end=windows[-1][2]
    if len(windows)!=3 or windows[0][1]!=cut+1440*M or any(w[2]-w[1]!=1440*M for w in windows):raise ValueError("archive window mismatch")
    with ro(arc/"archive.sqlite") as db:
        db.execute("BEGIN")
        if db.execute("PRAGMA quick_check").fetchone()[0]!="ok":raise ValueError("archive integrity")
        hashes={(ms(day),s):h for day,s,h in db.execute("SELECT day,symbol,payload_sha FROM verified")}
        if set(hashes)!={(t,s) for t in range(cut,end,1440*M) for s in symbols}:raise ValueError("archive manifest mismatch")
        results+=run_grid(db,"SELECT minute,symbol,payload,'ARCHIVE',NULL FROM bars ORDER BY minute,symbol",(),cut,end,symbols,windows,out,"archive",archive_hashes=hashes)
    save()
    old_windows={w["period"]:w for w in previous_ha["windows"]}
    if len(old_windows)!=5 or len(results)!=5:raise ValueError("HA window count mismatch")
    for w in results:
        old=old_windows[w["period"]]
        if (w["start_ms"],w["end_ms"])!=(old["start_ms"],old["end_ms"]):raise ValueError("HA window mismatch")
        for name in CONTROLS:
            if not same(w["models"][name],old["models"][name]):raise ValueError("CONTROL PARITY FAILED "+w["period"]+" "+name)
        w["ha7_parity"]=True
    totals={}
    for n in NAMES:
        rs=[w["models"][n] for w in results]
        d={k:sum(r[k] for r in rs) for k in ("entries","closed","tp","sl","time","open","pending","ambiguous","wins","losses","net_r","control_tp_signals_rejected_by_ha","control_sl_signals_rejected_by_ha","new_closed_signals_vs_control")}
        d.update(win_pct=100*d["wins"]/d["closed"] if d["closed"] else None,mean_r=d["net_r"]/d["closed"] if d["closed"] else None,worst_period_drawdown_r=max(r["drawdown_r"] for r in rs),profitable_periods=sum(r["net_r"]>0 for r in rs))
        if n not in CONTROLS:
            for k in ("ha11_tp_rejected","ha11_sl_rejected","new_vs_ha11"):d[k]=sum(r[k] for r in rs)
        totals[n]=d
    report={"status":"COMPLETE","symbols":516,"models":len(NAMES),"periods":5,"ha7_parity":True,"new_filters":{"HA8":"BTC HA positive and rising; no coin HA requirement","HA9":"BTC HA positive and BTC 5m return > 0","HA10":"BTC HA positive and BTC existing 1h reference return > 0","HA11":"HA7 and BTC existing 1h reference return >= -0.5%","HA12":"HA7 and >=55% of ready symbols have positive last 5m return"},"real_orders":0,"stop_r":1.5,"tp_r":1.75,"oscillator":"HA body / simple ATR14 of real 15m bars; recursive HA seeded from 40 completed 15m candles at each period start, EMA3 alpha 0.5; closed candles only","windows":results,"totals":totals,"limitations":"Exploratory reuse of five known windows. Archive price proxy, no historical catalog guarantee. Open and ambiguous trades excluded from realized PnL. Rejected control TP/SL counts are descriptive signal-key matches, not causal prevented-loss estimates. No funding or aggregate capital cap."}
    report["quality_specs"]={k:{"hour_buy_min":v[0],"hour_ha_positive":v[1],"five_min_upper_wick_max":v[2]} for k,v in SPECS.items()}
    report["control_parity"]=True
    report["limitations"]+=" Thresholds selected after examining these windows; no out-of-sample validation. Rejections vs HA11 are signal-level comparisons, not causal effects."
    atomic(out/"summary.json",report)
    print(json.dumps({"stage":"COMPLETE","totals":totals},indent=2,allow_nan=False),flush=True)
if __name__=="__main__":main()
