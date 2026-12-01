#!/usr/bin/env python3
"""External-strategy selection: data infrastructure only; no inherited signal engine."""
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
SYMBOLS=("BTCUSDT","ETHUSDT","BNBUSDT","SOLUSDT","XRPUSDT","DOGEUSDT","ADAUSDT","LINKUSDT","AVAXUSDT","LTCUSDT","TRXUSDT","BCHUSDT")
INITIAL=500.
FEE=.0005
SLIP=.0002
BASE="https://data.binance.vision/data/futures/um/monthly"
UTC=dt.timezone.utc
def ts(y,m,d=1):return int(dt.datetime(y,m,d,tzinfo=UTC).timestamp()*1000)
START=ts(2024,1)
END=ts(2026,11)
ACCOUNT_START=ts(2024,1)
MONTHS=tuple((y,m) for y in range(2024,2027) for m in range(1,13) if START<=ts(y,m)<END)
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
        print("MARK_OR_TRADE_REPAIR",s,k,month,len(missing & result.keys()),"unrecovered",len(missing-result.keys()),flush=True)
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


# Rules fixed before reading any new return report.
# External hypotheses, not claims of literal replication.
RULES={
 "relative_reversal_4h":(4,1),
 "relative_momentum_weekly":(168,336),
 "relative_funding_daily":(24,168),
}
# Prior data only: every feature ends 1 hour BEFORE the decision fill.
# Equal long and short gross budgets. 2 of 12 contracts per side.
TAIL=2
MIN_ANNUAL_RETURN=.20
MAX_DD=.10
MIN_PF=1.5
MIN_CYCLES=100

def signal(data,t,rule):
    step,window=RULES[rule]
    s={}
    for coin,d in data.items():
        if rule=="relative_funding_daily":
            # positive funding: short expensive funding, long low funding
            # completed settlements strictly before t-H, seven-day trailing sum.
            rates=d["fundingRate"]
            vals=[rates[k][0] for k in range(t-H-window*H,t-H,H) if k in rates]
            need(len(vals)>=20,"incomplete trailing funding")
            s[coin]=-sum(vals)
        else:
            a=d["klines"][t-2*H][3]
            b=d["klines"][t-(window+2)*H][3]
            score=math.log(a/b)
            s[coin]=-score if rule=="relative_reversal_4h" else score
    rank=sorted(s,key=lambda c:(s[c],c))
    # Negative best score still represents relative outperformance, not directional forecast.
    return {c:(.5/TAIL if c in rank[-TAIL:] else -.5/TAIL if c in rank[:TAIL] else 0.) for c in s}

def weights(data,rule,begin,end):
    step,_=RULES[rule]
    # Globally fixed UTC rebalance grid; each experiment starts flat.
    return {t:signal(data,t,rule) for t in range(begin,end,H) if (t//H-1)%step==0}

def sim(data,targets,begin,end,fee=FEE,slip=SLIP,reverse=False):
    syms=tuple(data)
    q={s:0. for s in syms}
    prev={s:data[s]["markPriceKlines"][begin][0] for s in syms}
    equity=peak=INITIAL;dd=stressdd=0.;price=carry=costs=0.;turnover=0.;nfill=0
    daily=[];cycles=[];last_cycle=INITIAL;cycle_started=False
    gross_sum=0.;max_gross=0.;net_exposure_max=0.;open_hours=0;halt=False;halt_time=None
    def cashfill(s,new,t,mark,raw):
        nonlocal equity,price,costs,turnover,nfill
        delta=new-q[s]
        if abs(delta)<1e-12:return
        execution=raw*(1+math.copysign(slip,delta))
        fee_cash=abs(delta)*execution*fee
        drag=abs(delta)*raw*slip+fee_cash
        basis=delta*(mark-raw)
        equity+=basis-drag;price+=basis;costs+=drag;turnover+=abs(delta)*raw;nfill+=1;q[s]=new
    for t in range(begin,end,H):
        marks={s:data[s]["markPriceKlines"][t] for s in syms}
        for s in syms:
            m=marks[s][0]
            d=q[s]*(m-prev[s]);equity+=d;price+=d
            f=data[s]["fundingRate"].get(t)
            if f and q[s]:
                v=-q[s]*m*f[0];equity+=v;carry+=v
        # A realized hourly drawdown breach is acted on at the next tradable hour.
        # Gap/intrahour overshoots remain measured; no guarantee of a 10% cap.
        if equity<=0 or (peak-equity)/peak>=MAX_DD:
            halt=True
            if halt_time is None:halt_time=t
        if t in targets or (halt and any(q.values())):
            if cycle_started:cycles.append(equity-last_cycle);cycle_started=False
            w=targets.get(t,{s:0. for s in syms})
            ref=max(equity,0.)
            for s in syms:
                raw=data[s]["klines"][t][0]
                target=0. if halt else ref*w[s]*(-1 if reverse else 1)/raw
                cashfill(s,target,t,marks[s][0],raw)
            if not halt and any(q.values()):
                # Attribute initial rebalance costs to new cycle; last cycle equity before rebalancing.
                # Rebalance costs are included by measuring from pre-trade equity.
                cycle_started=True
                # last_cycle set below by pre/post reconciliation via cumulated costs not double charged.
                # Set from previous marked boundary using cash value before this rebalance.
                last_cycle=INITIAL+sum(cycles)
        need(math.isfinite(equity),"nonfinite")
        stress=equity+sum(q[s]*((marks[s][2] if q[s]>0 else marks[s][1])-marks[s][0]) for s in syms)
        stressdd=max(stressdd,(peak-stress)/peak)
        for s in syms:
            d=q[s]*(marks[s][3]-marks[s][0]);equity+=d;price+=d;prev[s]=marks[s][3]
        peak=max(peak,equity);dd=max(dd,(peak-equity)/peak)
        if equity<=0 or dd>=MAX_DD:
            halt=True
            if halt_time is None:halt_time=t+H
        if equity>0:
            gross=sum(abs(q[s])*prev[s] for s in syms)/equity
            net=abs(sum(q[s]*prev[s] for s in syms))/equity
            gross_sum+=gross;max_gross=max(max_gross,gross);net_exposure_max=max(net_exposure_max,net)
        open_hours+=int(any(q.values()))
        if (t+H)%D==0:daily.append(equity)
    for s in syms:cashfill(s,0.,end,prev[s],data[s]["klines"][end-H][3])
    if cycle_started:cycles.append(equity-last_cycle)
    elif cycles:
        # Last flattening expense or any final cash correction belongs to last completed cycle.
        cycles[-1]+=equity-INITIAL-sum(cycles)
    else:need(abs(equity-INITIAL)<1e-8,"cash without trades")
    daily[-1]=equity
    dd=max(dd,(peak-equity)/peak)
    need(math.isclose(equity-INITIAL,price+carry-costs,abs_tol=1e-6),"cash reconciliation")
    need(math.isclose(equity-INITIAL,sum(cycles),abs_tol=1e-6),"cycle reconciliation")
    ret=[b/a-1 for a,b in zip([INITIAL]+daily[:-1],daily)] if min([INITIAL]+daily)>0 else []
    vol=st.stdev(ret)*math.sqrt(365) if len(ret)>1 else 0.
    days=len(daily)
    gp=sum(max(p,0.) for p in cycles);gl=-sum(min(p,0.) for p in cycles)
    return {"net_usdt":equity-INITIAL,"balance":equity,"days":days,
      "annualized_return":(equity/INITIAL)**(365/days)-1 if equity>0 else -1.,
      "sharpe":st.mean(ret)*365/vol if vol else None,"hourly_close_dd":dd,"stress_dd":stressdd,
      "cycles":len(cycles),"wins":sum(p>0 for p in cycles),"losses":sum(p<0 for p in cycles),"pf":gp/gl if gl else None,
      "price_pnl":price,"funding_pnl":carry,"costs":costs,"fills":nfill,"turnover":turnover,
      "avg_gross":gross_sum/((end-begin)//H),"max_gross":max_gross,"max_net_exposure":net_exposure_max,
      "open_fraction":open_hours/((end-begin)//H),"halted":halt,"halt_time":halt_time,"daily":daily}

def compact(r):return {k:v for k,v in r.items() if k!="daily"}
def bootstrap(r):
    # 14-day circular blocks on daily portfolio returns, including flat days.
    x=[b/a-1 for a,b in zip([INITIAL]+r["daily"][:-1],r["daily"])]
    n=len(x);rng=random.Random(731);res=[]
    for _ in range(1000):
        a=[]
        while len(a)<n:
            k=rng.randrange(n);a.extend(x[(k+j)%n] for j in range(14))
        res.append(st.mean(a[:n])*365)
    res.sort()
    return [res[25],res[974]]

def check(r,stress,ci):
    return {"annual_return_at_least_20pct":r["annualized_return"]>=MIN_ANNUAL_RETURN,
      "annualized_cycle_count_at_least_100":r["cycles"]*365/r["days"]>=MIN_CYCLES,
      "pf_at_least_1_5":(r["pf"] or 0.)>=MIN_PF,"stress_drawdown_at_most_10pct":r["stress_dd"]<=MAX_DD,
      "no_drawdown_halt":not r["halted"],"double_cost_positive":stress["net_usdt"]>0,
      "double_cost_stress_drawdown_at_most_10pct":stress["stress_dd"]<=MAX_DD,
      "bootstrap_lower_positive":ci[0]>0}

def evaluate(data,rule,begin,end):
    w=weights(data,rule,begin,end)
    r=sim(data,w,begin,end);s=sim(data,w,begin,end,FEE*2,SLIP*2)
    ci=bootstrap(r)
    return {"base":compact(r),"double_cost":compact(s),"annualized_mean_daily_return_ci95":ci,"gates":check(r,s,ci)}

def selftest():
    b=ts(2024,1);e=b+2*D
    x={t:(100.,100.,100.,100.) for t in range(b,e,H)}
    z={t:(200.,200.,200.,200.) for t in range(b,e,H)}
    d={"A":{"klines":x,"markPriceKlines":x,"fundingRate":{b+8*H:(.001,8)}},
       "B":{"klines":z,"markPriceKlines":z,"fundingRate":{b+8*H:(.001,8)}}}
    w={b+H:{"A":.5,"B":-.5},b+D+H:{"A":-.5,"B":.5}}
    r=sim(d,w,b,e,0.,0.)
    need(abs(r["net_usdt"])<1e-9 and abs(r["funding_pnl"])<1e-9,"neutral funding")
    need(r["cycles"]==2 and r["fills"]==6,"cycles")
    v=sim(d,w,b,e)
    need(v["net_usdt"]<0 and abs(v["net_usdt"]+v["costs"])<1e-9,"cost accounting")
    w2={b+H:{"A":-.5,"B":.5}}
    d["B"]["fundingRate"]={}
    need(sim(d,w2,b,e,0.,0.)["net_usdt"]>0,"funding sign")
    print("FINAL_SELECTION_SELFTEST_PASS",flush=True)

def main():
    p=argparse.ArgumentParser();p.add_argument("--selftest",action="store_true");p.add_argument("--report",type=Path);a=p.parse_args()
    selftest()
    if a.selftest:return
    need(a.report is not None,"report path required")
    data,manifest,proxies=download()
    # January 2024 warmup, 2024 development, 2025 validation, 2026 reserved.
    periods={"development":(ts(2024,2),ts(2025,1)),"validation":(ts(2025,1),ts(2026,1))}
    scores={}
    for name in RULES:
        scores[name]={key:evaluate(data,name,b,e) for key,(b,e) in periods.items()}
        print("SELECTION_EVIDENCE",name,json.dumps(scores[name],allow_nan=False),flush=True)
    eligible=[k for k,r in scores.items() if all(r["development"]["gates"].values()) and all(r["validation"]["gates"].values())]
    chosen=max(eligible,key=lambda k:(scores[k]["validation"]["base"]["sharpe"],k)) if eligible else None
    test=evaluate(data,chosen,ts(2026,1),END) if chosen else None
    mark_ok=not any(proxies.values())
    status="NO_QUALIFIED_MODEL" if not chosen else ("HISTORICAL_PASS_PROSPECTIVE_PENDING" if all(test["gates"].values()) and mark_ok else "FINAL_HOLDOUT_OR_DATA_FAILED")
    report={"status":status,"research_only":True,"real_orders":False,"execution_authorized":False,"selected":chosen,"rules":RULES,"data_archive_count":len(manifest),
       "mark_proxy_hours":proxies,"archive_manifest":manifest,"development_validation":scores,"heldout_2026":test,
       "thresholds":{"annual_return":MIN_ANNUAL_RETURN,"dd":MAX_DD,"pf":MIN_PF,"annual_cycles":MIN_CYCLES},
       "limitations":["Fixed twelve currently surviving contracts, not historical whole market; no fill-depth/lot-size/actual receipt/liquidation/venue-risk validation. 1x target gross separate research book, not prior 10x/.5% trades. Cycle returns are portfolio rebalance PnL, not TP/SL hit rates. Mark proxies block complete-data acceptance. 2026 reserved for this selection rule only, not unseen by all previous studies. Candidate horizons are adaptations, not exact reproductions. No live service."]}
    a.report.write_text(json.dumps(report,indent=2,allow_nan=False))
    print("FINAL_SELECTION_RESULT",json.dumps({k:v for k,v in report.items() if k!="archive_manifest"},allow_nan=False),flush=True)
if __name__=="__main__":main()
