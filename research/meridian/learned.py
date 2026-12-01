#!/usr/bin/env python3
"""Single nonlinear Meridian research candidate; no live API or private data.
The previously inspected Jan-Apr 2025 data is development only. May is validation,
June-July untouched chronological test. No tuning after reading these results."""
import calendar
import csv
import datetime as dt
import hashlib
import io
import json
import math
import re
import subprocess
import sys
import tempfile
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import sklearn
from sklearn.ensemble import HistGradientBoostingRegressor

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"meridian"))
import archive

SYMBOLS=("BTCUSDT","ETHUSDT","SOLUSDT","XRPUSDT","ADAUSDT","BNBUSDT","DOGEUSDT","LINKUSDT","AVAXUSDT","LTCUSDT","TRXUSDT","BCHUSDT")
MONTHS=tuple(f"2025-{m:02d}" for m in range(1,8))
FEATURES=("ret5","ret15","ret60","ret240","rel15","rel60","acceleration","trend_efficiency","flow15","flow60","price_flow_response","range_position","volatility","volume_ratio","market60","breadth60","flow_x_efficiency","accel_x_flow","spot_flow15","spot_flow60","spot_ret15","basis","basis_change15","futures_spot_flow_diff","flow_acceleration","volatility_jump","volume_exhaustion","chop14","beta_residual60")
PARAMS=dict(loss="squared_error",learning_rate=.05,max_iter=120,max_leaf_nodes=15,min_samples_leaf=200,l2_regularization=20.,early_stopping=False,random_state=4101)

def spot(task):
    symbol,month=task
    name=f"{symbol}-1m-{month}.zip"
    url=f"https://data.binance.vision/data/spot/monthly/klines/{symbol}/1m/{name}"
    chk=archive.read_url(url+".CHECKSUM",2048).decode("ascii").split()
    assert chk and re.fullmatch(r"[0-9a-fA-F]{64}",chk[0])
    raw=archive.read_url(url,archive.MAX_BYTES)
    assert hashlib.sha256(raw).hexdigest()==chk[0].lower()
    y,m=map(int,month.split("-"))
    start=int(dt.datetime(y,m,1,tzinfo=dt.timezone.utc).timestamp()*1000)
    end=start+calendar.monthrange(y,m)[1]*86400000
    rows=[];seen=set()
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        names=z.infolist()
        assert len(names)==1 and names[0].filename==name[:-4]+".csv" and names[0].file_size<100_000_000
        with z.open(names[0]) as f:
            for row in csv.reader(io.TextIOWrapper(f,encoding="utf-8")):
                if row and row[0] in ("open_time","openTime"):continue
                assert len(row)==12
                t,close=int(row[0]),int(row[6])
                if t>=10**15:
                    assert t%1000==0 and close%1000==999
                    t//=1000;close//=1000
                assert start<=t<end and (t-start)%60000==0 and close==t+59999 and t not in seen
                o,h,l,c,v,b=[float(row[j]) for j in (1,2,3,4,7,10)]
                assert all(map(math.isfinite,(o,h,l,c,v,b))) and l>0 and h>=max(o,c) and l<=min(o,c) and v>=0 and 0<=b<=v+1e-7*max(1,v)
                seen.add(t);rows.append([t,o,h,l,c,v,b])
    print(json.dumps(dict(source="spot",symbol=symbol,month=month,rows=len(rows),expected=(end-start)//60000,sha256=chk[0].lower())),flush=True)
    return symbol,rows

def download(d):
    # Process one symbol per group to keep Python memory bounded.
    with ThreadPoolExecutor(max_workers=6) as pool:
        for symbol in SYMBOLS:
            for kind,fn in (("future",archive.load_one),("spot",spot)):
                rows=[]
                for s,rr in pool.map(fn,[(symbol,m) for m in MONTHS]):
                    assert s==symbol;rows.extend(rr)
                (d/f"{kind}-{symbol}.json").write_text(json.dumps(rows,separators=(",",":"),allow_nan=False))

PREP=r"""
const fs=require("node:fs"),path=require("node:path"),m=require(process.argv[2]);
const dir=process.argv[3],symbols=JSON.parse(process.argv[4]),M=60000;
const dates={start:Date.UTC(2025,0,1),trainEnd:Date.UTC(2025,4,1),validationEnd:Date.UTC(2025,5,1),end:Date.UTC(2025,7,1)};
const futures={},spots={};const coverage={};
for(const symbol of symbols)for(const [type,dict] of [["future",futures],["spot",spots]]){
 const rows=JSON.parse(fs.readFileSync(path.join(dir,type+"-"+symbol+".json"),"utf8"));
 const s=m.series(rows,dates.start,dates.end);dict[symbol]=s;coverage[type+"-"+symbol]=s.coverage;
}
const {sets,stats}=m.samples(futures,dates);
if(stats.label_gap!==0)throw Error("Future label gaps; invalid complete cohort");
const sum=(p,i,j)=>p[j]-p[i],ret=(s,i,w)=>Math.log(s.b[i-1][4]/s.b[i-w-1][4]),clamp=(x)=>Math.max(-20,Math.min(20,x));
function extra(s,z,btc,i,side){
 if(sum(z.p,i-241,i)!==241)return null;
 const v15=sum(z.v,i-15,i),v60=sum(z.v,i-60,i);
 const fv15=sum(s.v,i-15,i),fv60=sum(s.v,i-60,i),fvPrev=sum(s.v,i-30,i-15),fv240=sum(s.v,i-240,i);
 if(Math.min(v15,v60,fv15,fv60,fvPrev,fv240)<=0)return null;
 const sf15=sum(z.q,i-15,i)/v15,sf60=sum(z.q,i-60,i)/v60,ff15=sum(s.q,i-15,i)/fv15,prevF=sum(s.q,i-30,i-15)/fvPrev;
 const sigma=Math.max(1e-5,Math.sqrt(sum(s.sq,i-60,i)));
 const basis=Math.log(s.b[i-1][4]/z.b[i-1][4]);
 const basisPrev=Math.log(s.b[i-16][4]/z.b[i-16][4]);
 let tr=0,hi=-Infinity,lo=Infinity;
 for(let j=i-210;j<i;j+=15){
   let h=-Infinity,l=Infinity;
   for(let k=j;k<j+15;k++){h=Math.max(h,s.b[k][2]);l=Math.min(l,s.b[k][3]);}
   tr+=Math.max(h-l,Math.abs(h-s.b[j-1][4]),Math.abs(l-s.b[j-1][4]));
   hi=Math.max(hi,h);lo=Math.min(lo,l);
 }
 const chop=Math.log(Math.max(1,tr/Math.max(hi-lo,1e-12)))/Math.log(14);
 let sx=0,sy=0,sxx=0,sxy=0,n=0;
 for(let j=i-235;j<=i;j+=5){const x=ret(btc,j,5),y=ret(s,j,5);sx+=x;sy+=y;sxx+=x*x;sxy+=x*y;n++;}
 const beta=Math.max(-3,Math.min(5,(sxy-sx*sy/n)/Math.max(1e-10,sxx-sx*sx/n)));
 return [side*sf15,side*sf60,side*ret(z,i,15)/sigma,side*basis*1000,side*(basis-basisPrev)*1000,side*(ff15-sf15),side*(ff15-prevF),Math.log(Math.max(1e-8,sum(s.sq,i-15,i)/15)/Math.max(1e-8,sum(s.sq,i-240,i)/240)),Math.log(fv15/(fv240/16)),chop,side*(ret(s,i,60)-beta*ret(btc,i,60))/sigma].map(clamp);
}
let rejected=0,counts={};
for(const [part,rr] of Object.entries(sets)){
 const fd=fs.openSync(path.join(dir,part+".csv"),"w");let batch=[],n=0;
 for(const r of rr){
   const i=(r.t-dates.start)/M,more=extra(futures[r.symbol],spots[r.symbol],futures.BTCUSDT,i,r.side);
   if(!more){rejected++;continue;}
   const code=r.reason==="TP"?1:r.reason==="SL"?2:3;
   const row=[r.t,symbols.indexOf(r.symbol),r.side,r.dist,r.momentum,r.entry,r.stop,r.exit,code,r.open,r.close,r.mature,r.netR,r.stressR,...r.x,...more];
   if(!row.every(Number.isFinite)||row.length!==43)throw Error("Invalid training row");
   batch.push(row.join(","));n++;
   if(batch.length>=4096){fs.writeSync(fd,batch.join("\n")+"\n");batch=[];}
 }
 if(batch.length)fs.writeSync(fd,batch.join("\n")+"\n");
 fs.closeSync(fd);counts[part]=n;
}
fs.writeFileSync(path.join(dir,"manifest.json"),JSON.stringify({dates,coverage,stats,spot_feature_reject:rejected,counts}));
"""

def prep(d):
    f=d/"prepare.js";f.write_text(PREP)
    subprocess.run(["node","--max-old-space-size=6144",str(f),str(ROOT/"meridian/model.js"),str(d),json.dumps(SYMBOLS)],check=True,timeout=240)
    return json.loads((d/"manifest.json").read_text())

def arrays(d,part):
    x=np.loadtxt(d/f"{part}.csv",delimiter=",",ndmin=2)
    assert x.shape[1]==14+len(FEATURES) and len(x)>=300 and np.isfinite(x).all()
    assert np.all(x[:,0]<x[:,9]) and np.all(x[:,9]<x[:,11]) and np.all(x[:,10]<=x[:,11])
    return x

def choose(data,scores):
    order=np.lexsort((data[:,2],data[:,1],-scores,data[:,0]))
    ordered=data[order,0];keep=np.r_[True,ordered[1:]!=ordered[:-1]]
    return order[keep]

def ledger(data,scores):
    ix=choose(data,scores)
    balance=peak=500.;day=None;day_start=500.;active=None;kill=False
    pnl=[];closed=[];dd=0.;blocked=0;eligible=0
    def settle():
        nonlocal balance,peak,day,day_start,active,kill,dd
        if active is None:return
        row,quantity=active;d=int(row[10]//86400000)
        if day!=d:day=d;day_start=balance
        cash=quantity*row[5]*row[3]*row[13]
        balance+=cash;peak=max(peak,balance);dd=max(dd,(peak-balance)/peak)
        kill=kill or dd>=.10
        pnl.append(cash);closed.append(int(row[8]));active=None
    for i in ix:
        r=data[i];t=r[0]
        if active is not None and active[0][10]<=t:settle()
        d=int(t//86400000)
        if day!=d:day=d;day_start=balance
        if scores[i]<=0:continue
        eligible+=1
        if active is not None or kill or balance<=day_start*.97 or balance<=0:
            blocked+=1;continue
        cost=abs(r[5]-r[6])+.0005*(r[5]+r[6])+.0002*r[6]+.001*r[5]
        quantity=min(min(balance,500)*.005/cost,balance*.5*10/r[5])
        assert quantity>0 and quantity*r[5]/10<=balance*.5+1e-8
        active=(r,quantity)
    settle()
    p=np.array(pnl);gross_profit=float(p[p>0].sum());gross_loss=float(-p[p<0].sum())
    assert math.isclose(balance-500,float(p.sum()),abs_tol=1e-8)
    return dict(opportunity_times=len(ix),eligible=eligible,blocked=blocked,closed=len(p),tp=closed.count(1),sl=closed.count(2),time_exit=closed.count(3),wins=int((p>0).sum()),loss=int((p<0).sum()),net_usdt=balance-500,balance=balance,profit_factor=gross_profit/gross_loss if gross_loss else None,max_drawdown=dd)

def evaluate(data,pred):
    best=choose(data,pred);mom=choose(data,data[:,4])
    assert np.array_equal(data[best,0],data[mom,0])
    selected=pred[best]>0
    deciles=np.array_split(np.argsort(pred),10)
    paired=data[best,13]-data[mom,13]
    return dict(rows=len(data),rmse=float(np.sqrt(np.mean((pred-data[:,13])**2))),actual_mean_R=float(data[:,13].mean()),predicted_mean_R=float(pred.mean()),all_time_top_rank_R=float(data[best,13].mean()),momentum_top_rank_R=float(data[mom,13].mean()),paired_top_rank_delta_R=float(paired.mean()),positive_times=int(selected.sum()),positive_selected_R=float(data[best[selected],13].mean()) if selected.any() else None,matched_time_momentum_R=float(data[mom[selected],13].mean()) if selected.any() else None,deciles=[dict(n=len(i),mean_pred=float(pred[i].mean()),mean_actual=float(data[i,13].mean())) for i in deciles],portfolio=ledger(data,pred),momentum_control=ledger(data,data[:,4]))

def selftest():
    d=np.zeros((4,43))
    d[:,0]=[1,1,2,2];d[:,1]=[0,1,0,1];d[:,2]=[1,-1,1,-1]
    assert choose(d,np.array([1.,2.,5.,3.])).tolist()==[1,2]
    assert choose(d,np.array([2.,2.,3.,3.])).tolist()==[0,2]
    # Ledger uses positive score only, never realized label to choose.
    d[:,3]=.01;d[:,5]=100;d[:,6]=99;d[:,8]=[1,2,1,2];d[:,9]=[3,3,4,4];d[:,10]=[5,5,6,6];d[:,13]=[2,-1,2,-1]
    p=ledger(d,np.array([1.,2.,5.,3.]));assert p["closed"]==1 and p["sl"]==1 and p["net_usdt"]<0 and p["blocked"]==1
    print("NONLINEAR_PIPELINE_SELFTEST_PASS",flush=True)

def main():
    selftest()
    if len(sys.argv)!=2:raise SystemExit("usage: learned.py report.json")
    output=Path(sys.argv[1])
    with tempfile.TemporaryDirectory(prefix="meridian-") as name:
        d=Path(name);download(d);manifest=prep(d);dates=manifest["dates"]
        train=arrays(d,"train");val=arrays(d,"validation");test=arrays(d,"test")
        assert np.all(train[:,11]<dates["trainEnd"]) and np.all(val[:,0]>=dates["trainEnd"]) and np.all(val[:,11]<dates["validationEnd"]) and np.all(test[:,0]>=dates["validationEnd"]) and np.all(test[:,11]<dates["end"])
        model=HistGradientBoostingRegressor(**PARAMS)
        model.fit(train[:,14:],train[:,13])
        vr=evaluate(val,model.predict(val[:,14:]))
        tr=evaluate(test,model.predict(test[:,14:]))
        gates=dict(min_100_closed=tr["portfolio"]["closed"]>=100,positive_net=tr["portfolio"]["net_usdt"]>0,pf_above_one=(tr["portfolio"]["profit_factor"] or 0)>1,positive_top_rank_advantage=tr["paired_top_rank_delta_R"]>0)
        gates={key:bool(value) for key,value in gates.items()}
        report=dict(version="meridian-v1-nonlinear-research",real_orders=False,execution_authorized=False,research_only=True,manifest=manifest,features=FEATURES,parameters=PARAMS,versions=dict(numpy=np.__version__,sklearn=sklearn.__version__),train_rows=len(train),validation=vr,test=tr,minimum_research_gates=gates,status="HISTORICAL_GATES_PASS_PROSPECTIVE_PENDING" if all(gates.values()) else "HISTORICAL_GATES_NOT_MET",limitations=["Archive data modeled with two-minute delay, actual original receipts unavailable. No live or private historical training records. Spot/futures taker imbalance is candle-volume proxy, not verified raw trade CVD or order book imbalance. No OI or actual funding; 0.1% notional funding stress per trade is an assumption. Fixed 12 liquid symbols, not entire market. One concurrent position; fixed 2R and max 4h time exit; no liquidation or full fill liquidity simulation. Unseen by this experiment does not prove universal out-of-sample profitability."])
        output.write_text(json.dumps(report,indent=2,allow_nan=False))
        print(json.dumps(report,allow_nan=False),flush=True)

if __name__=="__main__":main()
