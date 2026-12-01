#!/usr/bin/env python3
"""POLARIS: independent research implementation of SFI 25-80 Appendix.
No exchange order endpoints, credentials, production imports, or private data."""
import argparse
import calendar
import csv
import datetime as dt
import hashlib
import io
import json
import math
import random
import statistics as st
import time
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

H=3600000
D=24*H
SYMBOLS=("BTCUSDT","ETHUSDT","BNBUSDT","SOLUSDT","XRPUSDT","DOGEUSDT")
WINDOWS=(5,10,20,30,60,90,150,250,360)
INITIAL=500.
FEE=.0005
SLIP=.0002
BASE="https://data.binance.vision/data/futures/um/monthly"
UTC=dt.timezone.utc
def ts(y,m,d=1):return int(dt.datetime(y,m,d,tzinfo=UTC).timestamp()*1000)
START=ts(2023,1)
END=ts(2026,11)
ACCOUNT_START=ts(2024,1)
MONTHS=tuple((y,m) for y in range(2023,2027) for m in range(1,13) if START<=ts(y,m)<END)
def need(ok,msg):
    if not ok:raise ValueError(msg)
def finite(v):return all(math.isfinite(x) for x in v)
def get(url,limit):
    for n in range(3):
        try:
            req=urllib.request.Request(url,headers={"User-Agent":"Polaris-research/1"})
            with urllib.request.urlopen(req,timeout=25) as f:b=f.read(limit+1)
            need(len(b)<=limit,"oversize")
            return b
        except Exception:
            if n==2:raise
            time.sleep(2**n)
def archive(task):
    s,k,y,m=task
    month=f"{y}-{m:02d}"
    interval="" if k=="fundingRate" else "1h/"
    filename=f"{s}-"+("fundingRate-" if k=="fundingRate" else "1h-")+month+".zip"
    url=f"{BASE}/{k}/{s}/{interval}{filename}"
    checksum=get(url+".CHECKSUM",4096).decode("ascii").split()[0].lower()
    raw=get(url,5_000_000)
    need(hashlib.sha256(raw).hexdigest()==checksum,"checksum "+url)
    begin=ts(y,m);end=begin+calendar.monthrange(y,m)[1]*D
    result={}
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        infos=z.infolist()
        need(len(infos)==1 and infos[0].filename.endswith(".csv") and infos[0].file_size<12_000_000,"bad zip")
        with z.open(infos[0]) as f:
            for r in csv.reader(io.TextIOWrapper(f,encoding="utf-8")):
                if not r:continue
                if r[0] in ("open_time","openTime","calc_time"):continue
                t=int(r[0])
                if k=="fundingRate":
                    need(len(r)==3,"funding schema")
                    interval_hours=float(r[1]);rate=float(r[2])
                    rounded=round(t/H)*H
                    need(abs(t-rounded)<=60000 and begin-H<=rounded<=end+H,"funding timestamp "+str(t))
                    need(finite((interval_hours,rate)) and interval_hours in (1,2,3,4,6,8) and abs(rate)<.1,"funding value")
                    key=rounded;value=(rate,int(interval_hours))
                else:
                    need(len(r)>=7 and begin<=t<end and t%H==0 and int(r[6])==t+H-1,"hour schema")
                    o,h,l,c=map(float,r[1:5])
                    need(finite((o,h,l,c)) and 0<l<=min(o,c)<=max(o,c)<=h,"OHLC")
                    key=t;value=(o,h,l,c)
                need(key not in result,"duplicate "+url);result[key]=value
    need(bool(result),"empty "+url)
    repairs=[]
    if k!="fundingRate" and len(result)!=(end-begin)//H:
        missing=set(range(begin,end,H))-result.keys()
        # Exact OHLC reconstructed from a complete 12 x 5m archive. Never interpolate.
        name5=f"{s}-5m-{month}.zip"
        url5=f"{BASE}/{k}/{s}/5m/{name5}"
        hash5=get(url5+".CHECKSUM",4096).decode("ascii").split()[0].lower()
        raw5=get(url5,12_000_000)
        need(hashlib.sha256(raw5).hexdigest()==hash5,"repair checksum")
        blocks={}
        with zipfile.ZipFile(io.BytesIO(raw5)) as z:
            infos=z.infolist()
            need(len(infos)==1 and infos[0].filename.endswith(".csv") and infos[0].file_size<30_000_000,"repair zip")
            with z.open(infos[0]) as f:
                for r in csv.reader(io.TextIOWrapper(f,encoding="utf-8")):
                    if not r or r[0] in ("open_time","openTime"):continue
                    t=int(r[0]);hour=t//H*H
                    if hour not in missing:continue
                    need(t%300000==0 and int(r[6])==t+299999,"repair timestamps")
                    o,h,l,c=map(float,r[1:5])
                    need(finite((o,h,l,c)) and 0<l<=min(o,c)<=max(o,c)<=h,"repair OHLC")
                    b=blocks.setdefault(hour,{})
                    need(t not in b,"repair duplicate");b[t]=(o,h,l,c)
        for hour in sorted(missing):
            b=blocks.get(hour,{})
            if set(b)!=set(range(hour,hour+H,300000)) and k=="markPriceKlines":
                continue  # recorded separately; actual trade OHLC proxy in research only
            need(set(b)==set(range(hour,hour+H,300000)),f"unrecoverable missing hour {s} {k} {hour}")
            bb=[b[t] for t in sorted(b)]
            result[hour]=(bb[0][0],max(x[1] for x in bb),min(x[2] for x in bb),bb[-1][3])
        repairs.append({"source":"5m archive","sha256":hash5,"hours":sorted(missing & result.keys()),"unrecovered_hours":sorted(missing-result.keys())})
        print("EXACT_5M_REPAIR",s,k,month,len(missing),flush=True)
    return s,k,result,{"symbol":s,"kind":k,"month":month,"rows":len(result),"sha256":checksum,"repairs":repairs}
def download():
    data={s:{k:{} for k in ("klines","markPriceKlines","fundingRate")} for s in SYMBOLS}
    tasks=[(s,k,y,m) for s in SYMBOLS for y,m in MONTHS for k in data[s] if k=="klines" or ts(y,m)>=ACCOUNT_START]
    manifest=[]
    with ThreadPoolExecutor(max_workers=12) as pool:
        for s,k,rows,info in pool.map(archive,tasks):
            dest=data[s][k]
            for t,r in rows.items():
                if t in dest:need(k=="fundingRate" and dest[t]==r,"overlapping inconsistent archive")
                dest[t]=r
            manifest.append(info)
            if len(manifest)%72==0:print("ARCHIVES_VERIFIED",len(manifest),len(tasks),flush=True)
    mark_proxies={}
    for s,v in data.items():
        missing=sorted(set(range(ACCOUNT_START,END,H))-v["markPriceKlines"].keys())
        mark_proxies[s]=missing
        for t in missing:
            need(t in v["klines"],"no actual price available for mark proxy")
            v["markPriceKlines"][t]=v["klines"][t]
        for k in ("klines","markPriceKlines"):
            begin=START if k=="klines" else ACCOUNT_START
            need(len(v[k])==(END-begin)//H and all(t in v[k] for t in range(begin,END,H)),s+" incomplete "+k)
        rates=v["fundingRate"]
        dates=sorted(t for t in rates if ACCOUNT_START<=t<END)
        need(dates and dates[0]-ACCOUNT_START<=8*H and END-dates[-1]<=8*H,s+" funding edge gap")
        for a,b in zip(dates,dates[1:]):
            need(0<b-a<=8*H and (b-a)//H in (rates[a][1],rates[b][1]),s+" funding cadence "+str((a,b)))
        v["fundingRate"]={t:rates[t] for t in dates}
    print("MARK_PROXY_HOURS",json.dumps(mark_proxies),flush=True)
    return data,manifest,mark_proxies

def channel_step(prices,position,trail):
    """Appendix long-short breakout precedence, previous stop for exit.
    Ties in a completely flat channel are explicitly neutral."""
    hi=max(prices);lo=min(prices);p=prices[-1];mid=(hi+lo)/2
    if hi==lo:return 0,None
    if p==hi:new=1
    elif p==lo:new=-1
    elif position==1 and p<=trail:new=0
    elif position==-1 and p>=trail:new=0
    else:new=position
    if new==0:return 0,None
    if new!=position:return new,mid
    return new,max(trail,mid) if new==1 else min(trail,mid)

def signals(closes):
    state=[(0,None)]*len(WINDOWS);out=[]
    for i,p in enumerate(closes):
        for j,n in enumerate(WINDOWS):
            if i+1>=n:state[j]=channel_step(closes[i+1-n:i+1],*state[j])
        if i+1<max(WINDOWS)+1:out.append(0.);continue
        ret=[closes[k]/closes[k-1]-1 for k in range(i-89,i+1)]
        sigma=st.stdev(ret)*math.sqrt(365)
        out.append(min(.25/max(sigma,1e-9),2.)*sum(pos for pos,_ in state)/len(state))
    return out

def build_weights(data,start=START,end=END):
    n=len(data)
    days=list(range(start,end,D))
    per={s:signals([v["klines"][t+D-H][3] for t in days]) for s,v in data.items()}
    weights={}
    for i,t in enumerate(days):
        raw={s:per[s][i]/n for s in data}
        scale=max(1.,sum(abs(x) for x in raw.values())) # conservative 1x gross cap
        # Daily signal closes at t+D; trade at 01:00 UTC next day.
        weights[t+D+H]={s:x/scale for s,x in raw.items()}
    return weights

def simulate(data,weights,begin,end,fee=FEE,slip=SLIP,passive=False):
    syms=tuple(data);q={s:0. for s in syms}
    ep={s:None for s in syms}
    episodes=[]
    equity=peak=INITIAL;worst_dd=0.;stress_dd=0.
    costs=funding=price_pnl=turnover=0.
    equity_daily=[INITIAL];daily=[];last={s:data[s]["markPriceKlines"][begin][0] for s in syms}
    transactions=0;gross_sum=0.;max_gross=0.;open_hours=0;funding_count=0
    def add(s,p):
        nonlocal equity
        equity+=p
        if ep[s] is not None:ep[s]["pnl"]+=p
        else:need(abs(p)<1e-10,"PnL without episode")
    def trade(s,target,raw,mark,t):
        nonlocal costs,turnover,transactions,price_pnl
        old=q[s]
        if abs(target-old)<1e-12:return
        # Split reversals into closing/opening legs for net position episode accounting.
        legs=[-old,target] if old*target<0 else [target-old]
        for delta in legs:
            if abs(delta)<1e-12:continue
            if ep[s] is None:ep[s]={"symbol":s,"side":"LONG" if delta>0 else "SHORT","start":t,"pnl":0.}
            fill=raw*(1+math.copysign(slip,delta))
            fee_cash=abs(delta)*fill*fee
            execution_cost=abs(delta)*raw*slip+fee_cash
            # Mark-to-trade basis is price PnL; fee and slippage separate.
            basis=delta*(mark-raw)
            add(s,basis-execution_cost)
            price_pnl+=basis;costs+=execution_cost;turnover+=abs(delta)*raw
            transactions+=1;q[s]+=delta
            if abs(q[s])<1e-12:
                q[s]=0.
                episodes.append({**ep[s],"end":t});ep[s]=None
    for t in range(begin,end,H):
        marks={s:data[s]["markPriceKlines"][t] for s in syms}
        for s in syms:
            p=q[s]*(marks[s][0]-last[s]);price_pnl+=p;add(s,p)
            if t in data[s]["fundingRate"] and q[s]:
                f=-q[s]*marks[s][0]*data[s]["fundingRate"][t][0]
                funding+=f;funding_count+=1;add(s,f)
        if t in weights:
            ref=equity
            need(ref>0,"nonpositive equity")
            targets={}
            for s in syms:
                w=weights[t][s];w=abs(w) if passive else w
                raw=data[s]["klines"][t][0]
                desired=ref*w/raw
                # Paper's 20% relative weight rebalance tolerance. Close and flip always.
                if q[s]*desired>0 and abs(desired-q[s])<=.2*abs(q[s]):desired=q[s]
                targets[s]=desired
            # Apply cap after deadband so it cannot silently exceed target gross at rebalance.
            gross=sum(abs(targets[s])*data[s]["klines"][t][0] for s in syms)
            if gross>ref:targets={s:v*ref/gross for s,v in targets.items()}
            for s in syms:trade(s,targets[s],data[s]["klines"][t][0],marks[s][0],t)
        need(equity>0,"nonpositive equity at open")
        stress=equity+sum(q[s]*((marks[s][2] if q[s]>0 else marks[s][1])-marks[s][0]) for s in syms)
        stress_dd=max(stress_dd,(peak-stress)/peak)
        for s in syms:
            p=q[s]*(marks[s][3]-marks[s][0]);price_pnl+=p;add(s,p);last[s]=marks[s][3]
        need(equity>0,"nonpositive equity at close")
        peak=max(peak,equity);worst_dd=max(worst_dd,(peak-equity)/peak)
        gross=sum(abs(q[s])*last[s] for s in syms)/equity
        max_gross=max(max_gross,gross);gross_sum+=gross
        open_hours+=int(any(q.values()))
        if (t+H)%D==0:
            equity_daily.append(equity)
            daily.append({"date":dt.datetime.fromtimestamp((t+H)/1000,UTC).date().isoformat(),"equity":equity})
    # Liquidate only at reporting horizon, charge normal costs.
    for s in syms:trade(s,0.,data[s]["klines"][end-H][3],last[s],end)
    peak=max(peak,equity);worst_dd=max(worst_dd,(peak-equity)/peak)
    equity_daily[-1]=equity;daily[-1]["equity"]=equity
    returns=[b/a-1 for a,b in zip(equity_daily,equity_daily[1:])]
    need(math.isclose(equity-INITIAL,price_pnl+funding-costs,abs_tol=1e-7),"cash reconciliation")
    need(math.isclose(equity-INITIAL,sum(x["pnl"] for x in episodes),abs_tol=1e-7),"episode reconciliation")
    gains=sum(max(0,x["pnl"]) for x in episodes);loss=sum(max(0,-x["pnl"]) for x in episodes)
    vol=st.stdev(returns)*math.sqrt(365) if len(returns)>1 else 0.
    sharpe=st.mean(returns)*365/vol if vol else None
    return {"days":len(returns),"balance":equity,"net_usdt":equity-INITIAL,"return_pct":100*(equity/INITIAL-1),
        "annual_vol":vol,"sharpe":sharpe,"hourly_close_drawdown":worst_dd,"conservative_hourly_stress_drawdown":stress_dd,
        "price_pnl":price_pnl,"funding_pnl":funding,"funding_events_charged":funding_count,"fee_and_slippage":costs,
        "turnover_usdt":turnover,"transactions":transactions,"closed_net_position_episodes":len(episodes),
        "winning_episodes":sum(x["pnl"]>0 for x in episodes),"losing_episodes":sum(x["pnl"]<0 for x in episodes),
        "episode_profit_factor":gains/loss if loss else None,"avg_episode_days":st.mean((x["end"]-x["start"])/D for x in episodes) if episodes else None,
        "avg_gross_exposure":gross_sum/((end-begin)//H),"max_gross_exposure":max_gross,"active_hour_fraction":open_hours/((end-begin)//H),
        "daily_equity":daily}

def bootstrap_delta(a,b):
    # Paired 30-day circular blocks, preserving serial dependence within blocks.
    ea=[INITIAL]+[x["equity"] for x in a["daily_equity"]]
    eb=[INITIAL]+[x["equity"] for x in b["daily_equity"]]
    x=[ea[i]/ea[i-1]-eb[i]/eb[i-1] for i in range(1,len(ea))]
    rng=random.Random(20261201);n=len(x);out=[]
    for _ in range(1000):
        s=[]
        while len(s)<n:
            k=rng.randrange(n);s.extend(x[(k+j)%n] for j in range(30))
        out.append(st.mean(s[:n])*365)
    out.sort()
    return {"mean_annualized_daily_return_difference":st.mean(x)*365,"ci95":[out[25],out[974]],"method":"paired 30-day circular block bootstrap, 1000 draws"}

def compact(r):return {k:v for k,v in r.items() if k!="daily_equity"}
def selftest():
    need(channel_step([1,2,3],0,None)==(1,2.),"breakout long")
    need(channel_step([3,2,1],0,None)==(-1,2.),"breakout short")
    need(channel_step([1,3,2.5],1,2.4)==(1,2.4),"long stop never loosens")
    need(channel_step([1,3,1.5],-1,1.6)==(-1,1.6),"short stop never loosens")
    need(channel_step([1,3,2],1,2.1)==(0,None),"close long")
    need(channel_step([1,3,2],-1,1.9)==(0,None),"close short")
    need(channel_step([1,2,3],-1,1.5)==(1,2.),"flip precedence")
    p=[100+math.sin(i/15)+i/100 for i in range(450)]
    need(signals(p)[:400]==signals(p[:400]),"prefix invariance")
    begin=ts(2024,1);end=begin+2*D
    series={t:(100.,100.,100.,100.) for t in range(begin,end,H)}
    data={"TEST":{"klines":series,"markPriceKlines":series,"fundingRate":{begin+8*H:(.001,8)}}}
    r=simulate(data,{begin+H:{"TEST":.5}},begin,end,fee=0,slip=0)
    need(math.isclose(r["net_usdt"],-.25,abs_tol=1e-8) and r["funding_events_charged"]==1,"long funding")
    s=simulate(data,{begin+H:{"TEST":-.5}},begin,end,fee=0,slip=0)
    need(math.isclose(s["net_usdt"],.25,abs_tol=1e-8),"short funding")
    c=simulate(data,{begin+H:{"TEST":.5}},begin,end)
    need(c["net_usdt"]<r["net_usdt"] and c["transactions"]==2,"cost and close")
    flip=simulate(data,{begin+H:{"TEST":.5},begin+D+H:{"TEST":-.5}},begin,end)
    need(flip["closed_net_position_episodes"]==2 and flip["transactions"]==4,"flip and ledger")
    print("POLARIS_SELFTEST_PASS 12 checks",flush=True)

def main():
    p=argparse.ArgumentParser();p.add_argument("--selftest",action="store_true");p.add_argument("--report",type=Path);a=p.parse_args()
    selftest()
    if a.selftest:return
    need(a.report is not None,"report path required")
    data,manifest,mark_proxies=download();weights=build_weights(data)
    results={}
    for name,begin,end in (("replication_2024",ts(2024,1),ts(2025,1)),("post_paper_2025",ts(2025,5),ts(2026,1)),("unseen_2026",ts(2026,1),END)):
        model=simulate(data,weights,begin,end)
        stress=simulate(data,weights,begin,end,fee=FEE*2,slip=SLIP*2)
        control=simulate(data,weights,begin,end,passive=True)
        results[name]={"model":model,"double_cost":stress,"same_target_magnitude_long_control":control,"paired_direction_bootstrap":bootstrap_delta(model,control)}
        print("PERIOD",name,json.dumps({k:compact(v) if "daily_equity" in v else v for k,v in results[name].items()},allow_nan=False),flush=True)
    t=results["unseen_2026"];m=t["model"]
    gates={"complete_original_mark_or_exact_repair":not any(mark_proxies.values()),"positive_2026":m["net_usdt"]>0,"positive_2025":results["post_paper_2025"]["model"]["net_usdt"]>0,
        "positive_double_cost":t["double_cost"]["net_usdt"]>0,"pf_gt_one":(m["episode_profit_factor"] or 0)>1,
        "positive_direction_advantage":m["net_usdt"]>t["same_target_magnitude_long_control"]["net_usdt"],
        "bootstrap_lower_positive":t["paired_direction_bootstrap"]["ci95"][0]>0,
        "drawdown_at_most_10pct":m["conservative_hourly_stress_drawdown"]<=.10}
    report={"version":"polaris-sfi-25-80-adaptation-v1","research_only":True,"real_orders":False,"execution_authorized":False,
        "status":"RESEARCH_GATES_PASS_PROSPECTIVE_PENDING" if all(gates.values()) else "RESEARCH_GATES_NOT_MET",
        "source":"https://www.sfi.ch/en/publications/n-25-80-catching-crypto-trends-a-tactical-approach-for-bitcoin-and-altcoins",
        "parameters":{"windows_days":WINDOWS,"annual_asset_vol_target":.25,"vol_days":90,"per_asset_preallocation_cap":2.,"gross_target_cap":1.,"rebalance_relative_deadband":.20,"execution_delay_hours":1,"initial_usdt":INITIAL,"fee_side":FEE,"slippage_side":SLIP},
        "universe":SYMBOLS,"archives":manifest,"mark_proxy_hours":mark_proxies,"data_counts":{s:{k:len(v) for k,v in d.items()} for s,d in data.items()},
        "results":results,"gates":gates,"limitations":["Adaptation not exact paper replication: fixed six survivors, not monthly top20 survivorship-free universe; perpetual futures rather than aggregated spot; extra hour delay, gross cap1x, marks and costs.","Funding actual historical rates, settlement times rounded within 60 seconds, mark open proxy, pre-trade positions at coincident timestamp. Archive availability not observed original receipts. Unrecoverable mark hours use actual traded OHLC as an explicitly recorded valuation/funding-price proxy, never as verified marks; any such proxy blocks complete-data gate.","Hourly marked portfolio, simultaneous adverse extremes are a conservative stress approximation, not exact drawdown path. Gross cap at rebalance only; exposure drifts; no exchange liquidation, lot size or fill-depth model. No fixed TP or intraday stop; daily close exits. No .5% per-trade stop or 10x leverage; separate portfolio research, original policies unchanged. No real orders or prospective validation.","2026 is held out from implementation tuning, not proven untouched by every external study. Block bootstrap descriptive, not proof of universal edge."] }
    a.report.write_text(json.dumps(report,indent=2,allow_nan=False))
    print("POLARIS_RESULT",json.dumps({"status":report["status"],"gates":gates,"archives":len(manifest),"data_counts":report["data_counts"]},allow_nan=False),flush=True)
if __name__=="__main__":main()
