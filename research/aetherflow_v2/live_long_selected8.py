"""Independent 24h public WS paper test: eight frozen LONG candidates.
Strict complete on-time minute grid; abort on gap, never REST-fill trading minutes.
REST warmup only; no credentials, no orders.
"""
import argparse,asyncio,csv,json,math,time,signal
from pathlib import Path
from dataclasses import asdict
from collections import Counter
from live_data_audit import Api,Store,catalog,stream,decode,normalize,wire
from strategy import M,P,Bar,History,aggregate,decide
from trade_diagnostics import features,market_context
from long_full_replay import atomic
from long_hour_quality import QualityModel,init_ha,gates,hourly_refs,compact
from live_tp_sl_grid import TargetModel

SPECS=(("V2-C","B53",1.0),("V2-C","B53",1.25),("V2-C","B53",1.95),("V2-C","B53",1.80),("V2-C","B53-HAP-W20",1.75),("V2-C","B50-HAP-W20",1.75),("V2-C","B51-HAP-W20",1.75),("V2-A","B53-HAP-W20",1.75))
def make_models():
    models=[TargetModel(b,k,tp,1.5) if tp!=1.75 else QualityModel(b,k) for b,k,tp in SPECS]
    if len({m.name for m in models})!=8:raise ValueError("model set mismatch")
    return models

def model_specs(models):
    return {m.name:{"base":b,"quality":k,"tp_r":tp,"stop_r":1.5} for m,(b,k,tp) in zip(models,SPECS)}

def fetch_grid(api,s,interval,step,end,n):
    start=end-n*step
    rows=[normalize(r) if interval=="1m" else r for r in api.get("klines",symbol=s,interval=interval,startTime=start,endTime=end-1,limit=n)]
    if [int(r[0]) for r in rows]!=list(range(start,end,step)):
        raise ValueError("warmup gap "+s+" "+interval)
    if any(int(r[6])!=int(r[0])+step-1 for r in rows):
        raise ValueError("warmup close time "+s)
    return [Bar.from_row(r) for r in rows]

def warmup(api,symbols,cut,out):
    hs={};bad=[]
    for i,s in enumerate(symbols,1):
        h=History()
        # Closed native 5m, 15m, 1h bars; minute history bridges aggregation boundaries.
        try:
            for interval,n,q in (("5m",5,h.five),("15m",15,h.fifteen),("1h",60,h.hour),("1m",1,h.minute)):
                end=cut//(n*M)*(n*M)
                q.extend(fetch_grid(api,s,interval,n*M,end,q.maxlen))
            h.last=cut-M
            if not h.ready() or len(h.fifteen)!=40:raise ValueError("warmup insufficient")
            hs[s]=h
        except Exception as e:
            # A missing symbol is a failed full-market test, not a silent exclusion.
            raise RuntimeError("warmup failed "+s+": "+str(e)) from e
        if i%25==0 or i==len(symbols):
            print(json.dumps({"stage":"warmup","checked":i,"total":len(symbols),"max_weight":api.max_weight}),flush=True)
    atomic(out/"warmup.json",{s:{k:[asdict(b) for b in getattr(h,k)] for k in ("minute","five","fifteen","hour")} for s,h in hs.items()})
    return hs

async def run(a):
    out=a.out.resolve();out.mkdir(parents=True,exist_ok=False)
    api=Api();api.clock();symbols,excluded=catalog(api);expected=set(symbols)
    # Freeze cut before warmup and stream continuously while warming.
    cut=((api.ms()+20000)//M+1)*M
    store=Store(out/"live.sqlite");stats=Counter()
    # Allow warmup up to 45 minutes, then choose an aligned start.
    start=cut+45*M;end=start+1440*M
    models=make_models();specs=model_specs(models)
    states=None;done=0;status="FAILED";error=None;tasks=[];events=None;maxdelay=0
    stop_requested=False
    loop=asyncio.get_running_loop();main_task=asyncio.current_task()
    def request_stop():
        nonlocal stop_requested
        if not stop_requested:
            stop_requested=True;main_task.cancel()
    for sig in (signal.SIGTERM,signal.SIGINT):loop.add_signal_handler(sig,request_stop)
    atomic(out/"session.json",{"symbols":symbols,"excluded":excluded,"cut_ms":cut,"start_ms":start,"end_ms":end,"policy":asdict(P),"real_orders":0,"models":[m.name for m in models],"model_specs":specs})
    def report():
        return {"status":status,"start_ms":start,"end_ms":end,"processed_minutes":done,"symbols":len(symbols),"expected_trade_bars":len(symbols)*1440,"processed_trade_bars":len(symbols)*done,"coverage_pct":100.0 if done else None,"max_receipt_delay_ms":maxdelay,"model_specs":specs,"conflicts":store.conflicts,"real_orders":0,"rest_requests":api.requests,"ws_stats":dict(stats),"error":error,"models":{m.name:compact(m.report()) for m in models},"limitations":"Closed-minute paper fills, fees/slippage per frozen rules, funding excluded, no capital cap, no intrabar sequence inference. Open positions not realized."}
    try:
        groups=[symbols[i:i+80] for i in range(0,len(symbols),80)]
        tasks=[asyncio.create_task(stream(g,api,store,cut,end,stats)) for g in groups]
        # Api used by worker for REST only; clock offset stays fixed while WS runs.
        print(json.dumps({"stage":"PREPARING","symbols":len(symbols),"cut_ms":cut,"start_ms":start,"end_ms":end,"model_specs":specs}),flush=True)
        # Fetch only after the cutoff is in the past; the WS stream is already running.
        while api.ms()<cut+2000:
            await asyncio.sleep(.2)
        hs=await asyncio.to_thread(warmup,api,symbols,cut,out)
        if api.ms()>=start:raise ValueError("warmup exceeded reserved buffer")
        events=(out/"signals.jsonl").open("w")
        for t in range(cut,end,M):
            deadline=t+M+P.max_delay_ms
            while api.ms()<deadline:
                if any(task.done() for task in tasks):
                    for task in tasks:
                        if task.done():task.result()
                    raise ValueError("WS ended early")
                await asyncio.sleep(min(.2,max(.01,(deadline-api.ms())/1000)))
            rows=store.db.execute("SELECT symbol,payload,source,receipt_ms FROM bars WHERE minute=?",(t,)).fetchall()
            bars={}
            for s,payload,source,receipt in rows:
                if source!="WS" or not 0<=receipt-t-59999<=P.max_delay_ms:raise ValueError("late or non-WS candle "+s+" "+str(t))
                b=Bar.from_row(decode(payload))
                if b.t!=t or s in bars:raise ValueError("bad minute")
                bars[s]=b
            if set(bars)!=expected or store.conflicts:raise ValueError("incomplete/conflicting grid "+str(t)+" missing="+str(sorted(expected-set(bars))[:20]))
            if t>=start and api.ms()>deadline+2000:raise ValueError("processing late")
            if t==start:states=init_ha(hs)
            if t>=start:
                for model in models:model.process(t,bars)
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
                    admitted=[]
                    for model in models:
                        before=model.count["admitted"];model.admit(s,t,v,f)
                        if model.count["admitted"]>before:admitted.append(model.name)
                    if admitted:events.write(json.dumps({"symbol":s,"signal_ms":t,"models":admitted,"signal_price":v["signal_price"],"risk":v["risk"],"features":f},allow_nan=False)+"\n")
                events.flush()
            store.db.commit()
            if t>=start:
                maxdelay=max(maxdelay,max(receipt-t-59999 for _,_,_,receipt in rows))
                done+=1
                if done==1 or done%15==0:
                    status="RUNNING";atomic(out/"progress.json",report())
                    print(json.dumps({"stage":"live",**report()},allow_nan=False),flush=True)
            if t+M==start:print(json.dumps({"stage":"LIVE_START","symbols":len(symbols),"start_ms":start,"end_ms":end}),flush=True)
        status="COMPLETE"
        # Allow final close stream shutdown; no recovery or retrospective trades.
        await asyncio.gather(*tasks)
        api.clock();final,_=catalog(api)
        if set(final)!=expected:raise ValueError("catalog changed")
        if store.conflicts:raise ValueError("conflicts")
    except BaseException as e:
        status="STOPPED" if stop_requested and isinstance(e,asyncio.CancelledError) else "FAILED"
        error=None if status=="STOPPED" else type(e).__name__+": "+str(e)
        print(json.dumps({"stage":status,"error":error}),flush=True)
    finally:
        for task in tasks:
            if not task.done():task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        if events:events.close()
        for m in models:
            for label,rows in (("closed",m.closed),("ambiguous",m.unresolved)):
                if rows:
                    with (out/(m.name+"_"+label+".csv")).open("w",newline="") as f:
                        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(sorted(rows,key=lambda r:(r["exit_ms"],r["symbol"])))
            atomic(out/(m.name+"_open.json"),{s:asdict(p) for s,p in m.positions.items()})
        atomic(out/"summary.json",report());print(json.dumps(report(),indent=2,allow_nan=False),flush=True)
        store.close()
    if status not in ("COMPLETE","STOPPED"):raise SystemExit(1)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out",type=Path,required=True)
    asyncio.run(run(p.parse_args()))
