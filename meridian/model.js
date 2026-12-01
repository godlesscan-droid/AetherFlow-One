// Meridian V1: standalone research model; no live order interfaces.
function meridian() {
  "use strict";
  const M=60000, H=240, LAG=2, FEE=.0005, SLIP=.0002, FUNDING_STRESS=.001;
  const FEATURE_NAMES=["ret5","ret15","ret60","ret240","rel15","rel60","acceleration","trend_efficiency","flow15","flow60","price_flow_response","range_position","volatility","volume_ratio","market60","breadth60","flow_x_efficiency","accel_x_flow"];
  const SYMBOLS=["BTCUSDT","ETHUSDT","SOLUSDT","XRPUSDT","ADAUSDT","BNBUSDT","DOGEUSDT"];
  const DATE={start:Date.UTC(2025,0,1),trainEnd:Date.UTC(2025,2,1),validationEnd:Date.UTC(2025,3,1),end:Date.UTC(2025,4,1)};
  function requireThat(b,m){if(!b)throw Error(m);}
  function finite(x){return typeof x==="number"&&Number.isFinite(x);}
  function clamp(x,a,b){return Math.max(a,Math.min(b,x));}
  function prefix(a){let p=new Float64Array(a.length+1);for(let i=0;i<a.length;i++)p[i+1]=p[i]+a[i];return p;}
  function sum(p,i,j){return p[j]-p[i];}
  // Each source bar is [open_ms, open, high, low, close, quote_volume, taker_buy_quote_volume].
  // End-exclusive feature windows; archive availability is modeled, NOT observed receipt.
  function series(rows,start,end){
    requireThat(Number.isInteger((end-start)/M)&&end>start,"bad extent");
    const n=(end-start)/M, b=new Array(n).fill(null);
    for(const r of rows){
      requireThat(Array.isArray(r)&&r.length===7&&r.every(finite),"bad row");
      const [t,o,h,l,c,v,q]=r, i=(t-start)/M;
      requireThat(Number.isInteger(i)&&i>=0&&i<n&&!b[i],"duplicate/unaligned/outside");
      requireThat(l>0&&h>=Math.max(o,c)&&l<=Math.min(o,c)&&v>=0&&q>=0&&q<=v+1e-7*Math.max(1,v),"OHLC/volume integrity");
      b[i]=r;
    }
    const p=prefix(b.map(x=>x?1:0)),v=prefix(b.map(x=>x?x[5]:0)),q=prefix(b.map(x=>x?2*x[6]-x[5]:0));
    const a=b.map((x,i)=>x&&i&&b[i-1]?Math.abs(Math.log(x[4]/b[i-1][4])):0);
    return {b,p,v,q,abs:prefix(a),sq:prefix(a.map(x=>x*x)),start,end,n,coverage:sum(p,0,n)/n};
  }
  function complete(s,a,b){return a>=0&&b<=s.n&&b>=a&&sum(s.p,a,b)===b-a;}
  function ret(s,i,w){return Math.log(s.b[i-1][4]/s.b[i-w-1][4]);}
  function feature(s,btc,peers,i,side){
    if(!complete(s,i-241,i)||!complete(btc,i-241,i))return null;
    const v15=sum(s.v,i-15,i),v60=sum(s.v,i-60,i),v240=sum(s.v,i-240,i);
    if(Math.min(v15,v60,v240)<=0)return null;
    const r5=ret(s,i,5),r15=ret(s,i,15),r60=ret(s,i,60),r240=ret(s,i,240);
    const m15=ret(btc,i,15),m60=ret(btc,i,60);
    const sigma=Math.max(1e-5,Math.sqrt(sum(s.sq,i-60,i)/60)*Math.sqrt(60));
    const flow15=clamp(sum(s.q,i-15,i)/v15,-1,1),flow60=clamp(sum(s.q,i-60,i)/v60,-1,1);
    const efficiency=r60/Math.max(1e-8,sum(s.abs,i-60,i));
    let hi=-Infinity,lo=Infinity,tr=0;
    for(let j=i-60;j<i;j+=15){let h=-Infinity,l=Infinity;for(let k=j;k<j+15;k++){h=Math.max(h,s.b[k][2]);l=Math.min(l,s.b[k][3]);}let prev=s.b[j-1][4];tr+=Math.max(h-l,Math.abs(h-prev),Math.abs(l-prev));hi=Math.max(hi,h);lo=Math.min(lo,l);}
    const price=s.b[i-1][4],dist=Math.max(.01,1.5*(tr/4)/price);
    // Keep the prior 3% stop-distance ceiling; no future entry price used.
    if(dist>.03)return null;
    const acc=r5-r15/3, position=(price-lo)/Math.max(1e-12,hi-lo)-.5;
    const valid=peers.filter(z=>complete(z,i-61,i));
    if(valid.length!==peers.length)return null;
    const breadth=valid.reduce((a,z)=>a+Math.sign(ret(z,i,60)),0)/valid.length;
    const x=[side*r5/sigma,side*r15/sigma,side*r60/sigma,side*r240/sigma,
      side*(r15-m15)/sigma,side*(r60-m60)/sigma,side*acc/sigma,side*efficiency,
      side*flow15,side*flow60,side*(r15/sigma-flow15),side*position,Math.log(sigma),
      Math.log(v15/(v240/16)),side*m60/sigma,side*breadth,
      flow15*efficiency,acc/sigma*flow15];
    requireThat(x.every(finite)&&x.length===FEATURE_NAMES.length,"feature finite");
    return {x:x.map(v=>clamp(v,-20,20)),dist,momentum:side*r60};
  }
  function outcome(s,i,side,dist){
    const j=i+LAG, end=j+H;
    // Do not infer outcomes across gaps. Require entire horizon for comparable cohort.
    if(!complete(s,j,end))return null;
    const entry=s.b[j][1]*(1+side*SLIP),stop=entry*(1-side*dist),tp=entry*(1+side*2*dist);
    let raw=s.b[end-1][4],reason="TIME_EXIT",close=end;
    for(let k=j;k<end;k++){
      const [,o,h,l]=s.b[k];
      const hitStop=side===1?l<=stop:h>=stop, hitTP=side===1?h>=tp:l<=tp;
      if(hitStop){raw=side===1?Math.min(o,stop):Math.max(o,stop);reason="SL";close=k+1;break;}
      if(hitTP){raw=tp;reason="TP";close=k+1;break;}
    }
    const exit=raw*(1-side*SLIP),risk=entry*dist;
    const gross=side*(exit-entry)-FEE*(entry+exit);
    const stress=gross-FUNDING_STRESS*entry;
    return {entry,stop,tp,exit,reason,open:s.start+j*M,close:s.start+close*M,mature:s.start+end*M,netR:gross/risk,stressR:stress/risk};
  }
  function samples(all,dates=DATE){
    const peers=Object.values(all),btc=all.BTCUSDT;
    requireThat(btc&&peers.length>=2,"BTC + peer required");
    requireThat(peers.every(z=>z.start===dates.start&&z.end===dates.end),"calendar alignment");
    const sets={train:[],validation:[],test:[]},stats={eligible_pairs:0,feature_reject:0,label_gap:0,purged:0};
    for(let i=255;i<btc.n;i+=15){
      const t=dates.start+i*M, m=t+(LAG+H)*M;
      const part=t<dates.trainEnd?"train":t<dates.validationEnd?"validation":"test";
      const bound=part==="train"?dates.trainEnd:part==="validation"?dates.validationEnd:dates.end;
      if(m>=bound){stats.purged+=peers.length;continue;}
      for(const [symbol,s] of Object.entries(all)){
        const f=feature(s,btc,peers,i,1);
        if(!f){stats.feature_reject++;continue;}
        const z=outcome(s,i,1,f.dist),w=outcome(s,i,-1,f.dist);
        if(!z||!w){stats.label_gap++;continue;}
        stats.eligible_pairs++;
        for(const [side,y] of [[1,z],[-1,w]]){
          const g=side===1?f:feature(s,btc,peers,i,side);
          sets[part].push({t,symbol,side,...g,...y});
        }
      }
    }
    return {sets,stats};
  }
  function fit(rows,cut){
    const n=rows.length,d=FEATURE_NAMES.length;
    requireThat(n>=300&&rows.every(r=>r.mature<cut&&r.t<r.open&&r.open<r.mature&&r.close<=r.mature),"training boundary or size");
    const mean=Array(d).fill(0),sd=Array(d).fill(0);
    for(const r of rows)for(let j=0;j<d;j++)mean[j]+=r.x[j]/n;
    for(const r of rows)for(let j=0;j<d;j++)sd[j]+=(r.x[j]-mean[j])**2/n;
    for(let j=0;j<d;j++)sd[j]=Math.max(.01,Math.sqrt(sd[j]));
    const a=Array.from({length:d+1},()=>Array(d+2).fill(0));
    for(const r of rows){const x=[1,...r.x.map((v,j)=>clamp((v-mean[j])/sd[j],-6,6))];
      for(let i=0;i<=d;i++){for(let j=0;j<=d;j++)a[i][j]+=x[i]*x[j]/n;a[i][d+1]+=x[i]*r.stressR/n;}
    }
    for(let i=1;i<=d;i++)a[i][i]+=.05; // fixed regularization, not optimized on holdout
    for(let i=0;i<=d;i++){let k=i;for(let j=i+1;j<=d;j++)if(Math.abs(a[j][i])>Math.abs(a[k][i]))k=j;
      [a[i],a[k]]=[a[k],a[i]];const p=a[i][i];requireThat(Math.abs(p)>1e-12,"singular fit");
      for(let j=i;j<=d+1;j++)a[i][j]/=p;
      for(let k=0;k<=d;k++)if(k!==i){const q=a[k][i];for(let j=i;j<=d+1;j++)a[k][j]-=q*a[i][j];}
    }
    return {mean,sd,beta:a.map(r=>r[d+1]),features:FEATURE_NAMES,trainRows:n,cut};
  }
  function predict(model,x){return model.beta[0]+x.reduce((a,v,j)=>a+model.beta[j+1]*clamp((v-model.mean[j])/model.sd[j],-6,6),0);}
  function portfolio(rows,model,mode){
    // One concurrent position, 500 USDT reference, 10x, .5% risk,
    // 50% margin cap, 3% realized UTC day loss, 10% high-water drawdown.
    // Fixed model and all market/time candidates; no outcome-based selection.
    const by=new Map();
    for(const r of rows){if(!by.has(r.t))by.set(r.t,[]);by.get(r.t).push(r);}
    let bal=500,peak=500,dd=0,busyUntil=0,day=-1,dayStart=500,kill=false,active=null;
    let tp=0,sl=0,time=0,wins=0,loss=0,net=0,gp=0,gl=0,blocked=0,eligible=0,closed=0;
    const dayPnl={},bySymbol={};
    function settle(){if(!active)return;const {r,pnl}=active;const d=Math.floor(r.close/86400000);
      if(d!==day){day=d;dayStart=bal;}
      bal+=pnl;net+=pnl;peak=Math.max(peak,bal);dd=Math.max(dd,(peak-bal)/peak);if(dd>=.10)kill=true;
      dayPnl[d]=(dayPnl[d]||0)+pnl;bySymbol[r.symbol]=(bySymbol[r.symbol]||0)+pnl;
      closed++;if(r.reason==="TP")tp++;else if(r.reason==="SL")sl++;else time++;
      if(pnl>0){wins++;gp+=pnl;}else if(pnl<0){loss++;gl-=pnl;}active=null;
    }
    for(const [t,rr] of [...by].sort((a,b)=>a[0]-b[0])){
      if(active&&busyUntil<=t)settle();
      const d=Math.floor(t/86400000);if(d!==day){day=d;dayStart=bal;}
      let best=null,score=-Infinity;
      for(const r of rr){const v=mode==="model"?predict(model,r.x):r.momentum; if(v>score||(v===score&&best&&r.symbol<best.symbol)){score=v;best=r;}}
      if(!best||score<=0)continue;eligible++;
      if(active||kill||bal<=dayStart*.97||bal<=0){blocked++;continue;}
      const riskBudget=Math.min(bal,500)*.005;
      const perUnit=Math.abs(best.entry-best.stop)+FEE*(best.entry+best.stop)+SLIP*best.stop+FUNDING_STRESS*best.entry;
      const qty=Math.min(riskBudget/perUnit,bal*.5*10/best.entry);
      requireThat(qty>0&&qty*best.entry/10<=bal*.5+1e-9,"risk");
      active={r:best,pnl:qty*best.entry*best.dist*best.stressR};busyUntil=best.close;
    }
    settle();
    return {opportunity_times:by.size,eligible,blocked,closed,tp,sl,time_exit:time,wins,loss,net,balance:bal,profit_factor:gl>0?gp/gl:null,max_drawdown:dd,days:Object.keys(dayPnl).length,dayPnl,bySymbol};
  }
  function metrics(rows,model){let s=0,b=0,err=0;for(const r of rows){const p=predict(model,r.x);s+=r.stressR;b+=p;err+=(p-r.stressR)**2;}const n=rows.length;return {rows:n,actual_mean_R:s/n,predicted_mean_R:b/n,rmse_R:Math.sqrt(err/n)};}
  function run(raw,dates=DATE){
    const all=Object.fromEntries(Object.entries(raw).map(([k,v])=>[k,series(v,dates.start,dates.end)]));
    const {sets,stats}=samples(all,dates);
    requireThat(stats.label_gap===0,"future outcome gaps: cannot make an unbiased complete-cohort portfolio comparison");
    requireThat(sets.validation.length>=300&&sets.test.length>=300,"insufficient unseen samples");
    const model=fit(sets.train,dates.trainEnd);
    const validation={prediction:metrics(sets.validation,model),model:portfolio(sets.validation,model,"model"),momentum:portfolio(sets.validation,model,"momentum")};
    const test={prediction:metrics(sets.test,model),model:portfolio(sets.test,model,"model"),momentum:portfolio(sets.test,model,"momentum")};
    return {version:"meridian-v1-research",research_only:true,real_orders:false,execution_authorized:false,dates,coverage:Object.fromEntries(Object.entries(all).map(([k,s])=>[k,s.coverage])),stats,model,validation,test,
      status:"RESEARCH_ONLY_NOT_PROSPECTIVELY_VALIDATED",
      limitations:["Historical exchange archive has no original receipt timestamps. One fixed liquid-symbol cohort, not whole market. Taker quote imbalance is not verified trade CVD or book OFI. No OI/depth/spot evidence. Funding stress is a fixed assumption, not actual funding or worst-case bound. Fixed 4h time exit and 2R hypothesis are new research rules. No portfolio fill liquidity, liquidation or mark-price model. SL gaps can exceed risk budget. No real order path."]};
  }
  function selftest(){
    const assert=requireThat, start=Date.UTC(2024,0,1),n=6000,end=start+n*M;
    const make=(offset)=>Array.from({length:n},(_,i)=>{const p=100+offset+2*Math.sin(i/77)+.4*Math.sin(i/9);return [start+i*M,p,p*1.0005,p*.9995,p,1000+i%77,400+i%211];});
    const raw={BTCUSDT:make(0),ETHUSDT:make(5)};
    const s=series(raw.BTCUSDT,start,end),b=series(raw.ETHUSDT,start,end);
    const f=feature(s,s,[s,b],300,1);assert(f&&f.x.length===18,"feature");
    const changed=raw.BTCUSDT.map((r,i)=>i>=300?[r[0],r[1]*2,r[2]*2,r[3]*2,r[4]*2,r[5],r[6]]:r);
    const c=series(changed,start,end);
    assert(JSON.stringify(f)===JSON.stringify(feature(c,c,[c,b],300,1)),"future leakage");
    let dup=false;try{series([...raw.BTCUSDT,raw.BTCUSDT[0]],start,end);}catch(e){dup=true;}assert(dup,"duplicate");
    const gap=series(raw.BTCUSDT.filter((_,i)=>i!==299),start,end);assert(feature(gap,s,[s,b],300,1)===null,"gap");
    const both=raw.BTCUSDT.map((r,i)=>i===302?[r[0],100,110,90,100,1000,500]:r);
    for(const side of [1,-1])assert(outcome(series(both,start,end),300,side,.01).reason==="SL","same candle stop");
    const y=outcome(s,300,1,.01);assert(y.stressR<y.netR&&y.open===start+302*M,"cost lag");
    const dates={start,trainEnd:start+3000*M,validationEnd:start+4500*M,end};
    const out=run(raw,dates);assert(out.model.trainRows>=300&&Math.abs(out.test.model.balance-500-out.test.model.net)<1e-8,"ledger");
    const rows=samples({BTCUSDT:s,ETHUSDT:b},dates).sets;assert(rows.train.every(r=>r.mature<dates.trainEnd)&&rows.validation.every(r=>r.t>=dates.trainEnd&&r.mature<dates.validationEnd),"purge");
    let rejected=false;try{fit([...rows.train,rows.test[0]],dates.trainEnd);}catch(e){rejected=true;}assert(rejected,"holdout rejection");
    const m1=fit(rows.train,dates.trainEnd);rows.test[0].stressR=1e9;assert(JSON.stringify(m1)===JSON.stringify(fit(rows.train,dates.trainEnd)),"holdout invariance");
    return {status:"PASS",checks:["feature","future leakage","duplicates","missing minute","same candle SL both directions","cost/lag","ledger","purged dates","holdout rejection","holdout invariance"],synthetic_only:true};
  }
  return {SYMBOLS,DATE,series,feature,outcome,samples,fit,predict,portfolio,run,selftest};
}
module.exports=meridian();
if(require.main===module){const fs=require('node:fs');const m=module.exports;console.log(JSON.stringify(m.selftest()));if(process.argv[2]){const raw=JSON.parse(fs.readFileSync(process.argv[2],'utf8'));const report=m.run(raw);fs.writeFileSync(process.argv[3]||'meridian-report.json',JSON.stringify(report,null,2));console.log(JSON.stringify({status:report.status,coverage:report.coverage,stats:report.stats,validation:report.validation,test:report.test}));}}
