"""Forward-only live BASELINE paper test. Public Binance data; no orders.
Signals at closed 5m bars, simulated fills confirmed on closed 1m bars.
REST is exclusively pre-test indicator initialization, never trade evidence.
"""
import argparse, asyncio, collections, csv, hashlib, json, math, os, signal, time
from dataclasses import asdict
from pathlib import Path
from live_data_audit import Api, Halt, Store, catalog, stream, decode
from preview_replay import warmup
from strategy import Bar, History, Position, P, M, decide
from paper_replay import metrics
from capacity_replay import CapacityModel
from trade_diagnostics import features, market_context, diagnose

def atomic(path,data):
    tmp=path.with_suffix(".tmp");tmp.write_text(json.dumps(data,indent=2,allow_nan=False));tmp.replace(path)

class LiveModel(CapacityModel):
    def __init__(self):
        super().__init__("BASELINE",None)
        self.excursions={};self.entered_total=0;self.events=[];self.last_prices={}
    def emit(self,kind,t,p,**extra):
        self.events.append({"kind":kind,"minute_ms":t,"observed_at_ms":int(time.time()*1000),"symbol":p.symbol,"side":"LONG" if p.side==1 else "SHORT","parts":p.parts,"tp_steps":p.tiers,**extra})
    def admit(self,s,t,result,context=None):
        old=self.positions.get(s)
        super().admit(s,t,result)
        p=self.positions.get(s)
        if p is not None and p is not old:
            self.excursions[s]={"mfe_r":0.,"mae_r":0.,"initial_stop":None,**{"entry_"+k:v for k,v in (context or {}).items()}}
            self.emit("SIGNAL",t,p,signal_price=p.signal_price,risk=p.risk,due_ms=p.due,entry_features=context or {})
    def finish(self,s,t,reason):
        p=self.positions[s];e=self.excursions.pop(s)
        self.emit(reason,t,p)
        super().finish(s,t,reason)
        if p.qty:
            row=(self.unresolved if reason in ("AMBIGUOUS","MISSING_OR_LATE_EXIT_DATA","WINDOW_END") else self.closed)[-1]
            row.update(e)
            row["duration_minutes"]=(t-p.entered)//M+1
            row["average_entry_price"]=p.avg
            row["planned_risk_price"]=p.risk
            row["last_active_stop"]=p.stop
            row["tp1_approach_pct"]=min(100.,100*e["mfe_r"])
            row["tp2_approach_pct"]=min(100.,50*e["mfe_r"])
            row["tp3_approach_pct"]=min(100.,100*e["mfe_r"]/3)
            row["initial_stop_approach_pct"]=min(100.,100*e["mae_r"])
    def process(self,t,bars,late=False):
        for s,p in list(self.positions.items()):
            if t<p.due:continue
            b=bars.get(s)
            if late or b is None:
                self.finish(s,t,"MISSING_OR_LATE_EXIT_DATA");continue
            self.last_prices[s]=b.c
            old_parts=p.parts;old_tiers=p.tiers
            forced=p.qty and (p.side*(b.o-p.stop)<=0 or t-p.entered>=P.max_hold_min*M)
            if not forced:p.fill(b)
            if p.parts>old_parts:
                if old_parts==0:self.entered_total+=1
                self.emit("ENTRY_FILL",t,p,average_entry=p.avg)
            if not p.qty:
                if p.entry_done:self.finish(s,t,"CHASE_REJECT")
                continue
            e=self.excursions[s];e["initial_stop"]=p.avg-p.side*p.risk
            active_stop=p.stop
            # Only excursions known before an exit are counted. If stop is hit,
            # the opposite extreme of that minute might have occurred after exit.
            reason=p.step(b)
            favorable=b.h if p.side==1 else b.l;adverse=b.l if p.side==1 else b.h
            if reason is None:
                e["mfe_r"]=max(e["mfe_r"],0.,p.side*(favorable-p.avg)/p.risk)
                e["mae_r"]=max(e["mae_r"],0.,p.side*(p.avg-adverse)/p.risk)
            elif reason=="STOP_OR_TRAIL":
                exit_ref=b.o if p.side*(b.o-active_stop)<=0 else active_stop
                e["mae_r"]=max(e["mae_r"],0.,p.side*(p.avg-exit_ref)/p.risk)
            elif reason=="TIME_EXIT":
                e["mfe_r"]=max(e["mfe_r"],0.,p.side*(b.o-p.avg)/p.risk)
                e["mae_r"]=max(e["mae_r"],0.,p.side*(p.avg-b.o)/p.risk)
            e["mfe_r"]=max(e["mfe_r"],float(p.tiers))
            if p.tiers>old_tiers:self.emit("TP",t,p,new_tp_steps=p.tiers-old_tiers)
            if reason:
                if reason=="STOP_OR_TRAIL":
                    e["stop_type"]="TRAIL" if p.side*(active_stop-e["initial_stop"])>1e-10 else "INITIAL"
                    e["gap_stop"]=p.side*(b.o-active_stop)<=0
                    e["exit_reference_price"]=b.o if e["gap_stop"] else active_stop
                    e["exit_candle_open"]=b.o
                    e["exit_candle_high"]=b.h
                    e["exit_candle_low"]=b.l
                    e["exit_candle_close"]=b.c
                self.finish(s,t,reason)

def report(model,stats,symbols,histories,start,end,t,status):
    closed=sorted(model.closed,key=lambda r:(r["exit_ms"],r["symbol"],r["side"]))
    open_rows=[]
    for s,p in sorted(model.positions.items()):
        e=model.excursions[s]
        last=model.last_prices.get(s)
        open_rows.append({"symbol":s,"side":"LONG" if p.side==1 else "SHORT","entry":p.avg if p.qty else None,"parts":p.parts,"stop":p.stop if p.qty else None,"targets":p.targets() if p.qty else [],"last_closed_price":last if p.qty else None,"tp_steps":p.tiers,"mfe_r":e["mfe_r"],"mae_r":e["mae_r"],"tp1_approach_pct":min(100.,100*e["mfe_r"]),"tp2_approach_pct":min(100.,50*e["mfe_r"]),"tp3_approach_pct":min(100.,100*e["mfe_r"]/3),"initial_stop_approach_pct":min(100.,100*e["mae_r"])})
    # Stops and TPs overlap because of staged exits.
    entered=model.entered_total
    return {"mode":"FORWARD_ONLY_LIVE_PAPER_BASELINE","status":status,"start_ms":start,"end_ms":end,"processed_through_ms":t,"symbols_scanned":len(symbols),"indicator_ready":sum(h.ready() for h in histories.values()),"capacity":"UNLIMITED_ONE_PER_SYMBOL","real_orders":0,"funding_included":False,"policy":asdict(P),"policy_sha256":hashlib.sha256(json.dumps(asdict(P),sort_keys=True).encode()).hexdigest(),"entered":entered,"closed":len(closed),"open":sum(p.qty>0 for p in model.positions.values()),"pending":sum(p.qty==0 for p in model.positions.values()),"unresolved":len(model.unresolved),"metrics":metrics(closed),"first100":metrics(closed[:100]),"by_side":{s:metrics([r for r in closed if r["side"]==s]) for s in ("LONG","SHORT")},"tp1_trades":sum(r["tp_steps"]>=1 for r in closed),"tp2_trades":sum(r["tp_steps"]>=2 for r in closed),"tp3_trades":sum(r["tp_steps"]>=3 for r in closed),"initial_stop_exits":sum(r.get("stop_type")=="INITIAL" for r in closed),"trailing_stop_exits":sum(r.get("stop_type")=="TRAIL" for r in closed),"closed_excursion_means_pct":{k:sum(r[k] for r in closed)/len(closed) if closed else None for k in ("tp1_approach_pct","tp2_approach_pct","tp3_approach_pct","initial_stop_approach_pct")},"data":dict(stats),"funnel":dict(model.count),"positions":open_rows,"limitations":"1m closed candle execution proxy; entry scheduled before open, confirmed after close; no tick ordering or actual fills. Excursions conservative on exit candles; percentages relative to modeled R, not price return. No equal capital-risk constraint."}

def prepare(symbols,cut,warm):
    api=Api();api.clock();histories={s:History() for s in symbols};bad=[]
    for i,s in enumerate(symbols):
        try:
            for row in warmup(api,s,cut,warm):histories[s].add(Bar.from_row(row))
        except Halt:raise
        except Exception as e:
            histories[s].reset();bad.append({"symbol":s,"error":str(e)[:160]})
        if (i+1)%25==0 or i+1==len(symbols):print(json.dumps({"stage":"warmup","checked":i+1,"total":len(symbols),"ready":sum(h.ready() for h in histories.values())}),flush=True)
    return histories,bad

def get_bars(store,t,symbols,stats):
    bad={s for s, in store.db.execute("SELECT symbol FROM conflicts WHERE minute=?",(t,))}
    bars={}
    for s,payload,receipt in store.db.execute("SELECT symbol,payload,receipt_ms FROM bars WHERE minute=? AND source='WS' ORDER BY symbol",(t,)):
        if s in bad or not 0<=receipt-t-59999<=P.max_delay_ms:continue
        bars[s]=Bar.from_row(decode(payload))
    stats["expected"]+=len(symbols);stats["on_time_accepted"]+=len(bars);stats["missing_late_conflict"]+=len(symbols)-len(bars)
    return bars

def save(out,model,r):
    atomic(out/"status.json",r)
    with (out/"events.jsonl").open("a") as f:
        for e in model.events:f.write(json.dumps(e)+"\n")
    model.events.clear()
    print(json.dumps({k:r[k] for k in ("status","processed_through_ms","symbols_scanned","indicator_ready","entered","closed","open","pending","unresolved","tp1_trades","tp2_trades","tp3_trades","initial_stop_exits","trailing_stop_exits","metrics","data")}),flush=True)

async def run(a):
    out=Path(a.out);out.mkdir(parents=True,exist_ok=False)
    api=Api();api.clock();symbols,excluded=catalog(api)
    cut=((api.ms()+15000)//M+1)*M;warm=(cut//(60*M)-22)*60*M
    # Collector starts before warmup; buffered data is initialization only.
    collector_end=cut+(a.minutes+180)*M
    store=Store(str(out/"live.sqlite"));store.db.execute("CREATE INDEX bars_minute ON bars(minute)");store.db.execute("CREATE INDEX conflicts_minute ON conflicts(minute)");store.db.commit()
    ws_stats=collections.Counter();stats=collections.Counter();model=LiveModel()
    tasks=[asyncio.create_task(stream(symbols[i:i+80],api,store,cut,collector_end,ws_stats)) for i in range(0,len(symbols),80)]
    histories={};start=end=None;last=None;status="FAILED"
    try:
        print(json.dumps({"stage":"initializing","symbols":len(symbols),"excluded":excluded,"capture_start_ms":cut}),flush=True)
        while api.ms()<cut+1000:
            await asyncio.sleep(.25)
        histories,bad=await asyncio.to_thread(prepare,symbols,cut,warm)
        atomic(out/"warmup.json",{"failed":bad,"symbols":len(symbols)})
        if not any(h.ready() for h in histories.values()):raise RuntimeError("no complete indicator history")
        if api.ms()>cut+170*M:raise RuntimeError("warmup exceeded preparation budget")
        # Never generate trades for buffered warmup minutes.
        start=((api.ms()+15000)//M+1)*M;end=start+a.minutes*M
        if end>collector_end:raise RuntimeError("capture budget exceeded")
        print(json.dumps({"stage":"live_test_scheduled","start_ms":start,"end_ms":end,"minutes":a.minutes,"symbols":len(symbols),"real_orders":0}),flush=True)
        atomic(out/"session.json",{"start_ms":start,"end_ms":end,"symbols":symbols,"excluded":excluded,"policy":asdict(P),"real_orders":0})
        for t in range(cut,end,M):
            deadline=t+M+P.max_delay_ms+250
            while api.ms()<deadline:
                if any(task.done() for task in tasks):
                    for task in tasks:
                        if task.done():task.result()
                    raise RuntimeError("market stream stopped")
                await asyncio.sleep(min(.25,max(.01,(deadline-api.ms())/1000)))
            bars=get_bars(store,t,symbols,stats if t>=start else collections.Counter())
            if t>=start:
                late=api.ms()>=t+2*M-1000
                if late:stats["processing_late_minutes"]+=1
                model.process(t,bars,late=late)
            for s in symbols:
                h=histories[s];b=bars.get(s)
                if b is None:h.reset();continue
                h.add(b)
            if t>=start and (t+M)%(5*M)==0:
                market=market_context(histories)
                for s in symbols:
                    if api.ms()>=t+2*M-1000:break
                    if s not in bars:continue
                    h=histories[s];result=decide(h)
                    if result is None:continue
                    eligible=[side for side,v in result.items() if v["BASELINE"]]
                    context=features(h,eligible[0],result[eligible[0]]["risk"],market) if len(eligible)==1 else None
                    model.admit(s,t,result,context)
            store.db.commit()
            if t>=start:
                last=t
                stats["conflicts"]=store.conflicts;stats["duplicates"]=store.duplicates
                r=report(model,stats,symbols,histories,start,end,t,"RUNNING");save(out,model,r)
                if (t-start)//M%15==0:atomic(out/"stop_analysis.json",diagnose(model.closed,model.unresolved))
        status="COMPLETE"
    finally:
        for task in tasks:task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        if start is not None:
            # Preserve open positions in final report; do not fabricate a closing trade.
            r=report(model,stats,symbols,histories,start,end,last,status)
            save(out,model,r);atomic(out/"summary.json",r)
            atomic(out/"stop_analysis.json",diagnose(model.closed,model.unresolved))
            for name,rows in (("closed",model.closed),("unresolved",model.unresolved)):
                if rows:
                    fields=sorted({k for row in rows for k in row})
                    with (out/(name+".csv")).open("w",newline="") as f:
                        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
        store.close()

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--out",required=True);p.add_argument("--minutes",type=int,default=1440);a=p.parse_args()
    if not 1<=a.minutes<=1440:p.error("minutes must be 1..1440")
    asyncio.run(run(a))
