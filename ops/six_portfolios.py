import os
import sys
import re
import json
import math
import time
import hashlib
import subprocess
import fcntl
from pathlib import Path
from datetime import datetime, UTC


ROOT=Path("/opt/aetherflow-one")
DATA=ROOT/"data"
STATE=DATA/"six-portfolios.json"

VERSION="six-independent-forward-v1"
MODELS=("S0","S1","S2","S3","S4","S5")

INITIAL=500.0
RISK=0.005
LEVERAGE=10
MARGIN_CAP=0.50
DAILY_LIMIT=0.03
DD_LIMIT=0.10
FEE=0.0005
SLIP=0.0002
RESERVE=0.004
BUFFER=0.001

def ts(x):
    d=datetime.fromisoformat(str(x))
    if d.tzinfo is None:
        d=d.replace(tzinfo=UTC)
    return int(d.timestamp())

def iso(t):
    return datetime.fromtimestamp(t,UTC).isoformat()

def account():
    return {
        "balance":INITIAL,
        "peak":INITIAL,
        "max_dd":0.0,
        "day":"",
        "day_start":INITIAL,
        "day_pnl":0.0,
        "locked":False,
        "frozen":None,
        "position":None,
        "history":[],
        "used":[],
        "blocked":{},
        "cooldowns":{},
        "counts":{}
    }

def count(a,key):
    a["counts"][key]=a["counts"].get(key,0)+1

def day_reset(a,t):
    day=iso(t)[:10]
    if a["day"]!=day:
        a["day"]=day
        a["day_start"]=a["balance"]
        a["day_pnl"]=0.0

def risk_allowed(a,t):
    day_reset(a,t)
    return (
        not a["locked"]
        and not a["frozen"]
        and a["balance"]>0
        and a["day_pnl"]>-DAILY_LIMIT*a["day_start"]
    )

def save(s):
    tmp=STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(
        s,allow_nan=False,separators=(",",":")
    ))
    tmp.replace(STATE)

def load_bars(symbols,start,end):
    symbols=sorted(set(symbols))
    if not symbols:
        return {}

    assert all(re.fullmatch(
        r"[A-Za-z0-9_-]+",x
    ) for x in symbols)

    names=",".join("'"+x+"'" for x in symbols)

    q=f"""
    SELECT coalesce(json_agg(x),'[]'::json)
    FROM (
      SELECT DISTINCT ON (symbol,candle_start)
        symbol,
        extract(epoch FROM candle_start)::bigint AS t,
        open::float8 AS o,
        high::float8 AS h,
        low::float8 AS l,
        close::float8 AS c,
        volume::float8 AS v
      FROM candles
      WHERE exchange='BINANCE_FUTURES'
        AND interval='1m' AND closed=true
        AND symbol IN ({names})
        AND candle_start>=to_timestamp({int(start)})
        AND candle_start<to_timestamp({int(end)})
        AND receipt_timestamp<=
            candle_start+interval '2 minutes'
      ORDER BY symbol,candle_start,receipt_timestamp,id
    ) x
    """

    raw=subprocess.check_output(
        ["psql","-XAt","-v","ON_ERROR_STOP=1","-c",q],
        env=dict(os.environ,
            PGHOST="/var/run/postgresql",
            PGDATABASE="aetherflow_one",
            PGOPTIONS="-c default_transaction_read_only=on"),
        text=True,timeout=30
    )

    out={}
    for b in json.loads(raw):
        vals=[b.get(k) for k in ("o","h","l","c","v")]
        if not all(isinstance(x,(int,float))
                   and math.isfinite(x) for x in vals):
            continue
        if min(vals[:4])<=0 or b["v"]<0:
            continue
        if b["h"]<max(b["o"],b["c"],b["l"]):
            continue
        if b["l"]>min(b["o"],b["c"],b["h"]):
            continue
        out.setdefault(b["symbol"],{})[b["t"]]=b

    return out

def chop14(symbol,cut):
    import polars as pl
    path=DATA/"rinng_history/binance"/symbol/"5m.parquet"
    if not path.exists():
        return None
    try:
        rows=pl.read_parquet(path).select(
            "open_time","high","low","close"
        ).to_dicts()
        points={ts(b["open_time"]):b for b in rows}
        b=[points.get(cut-i*300) for i in range(15,0,-1)]
        if not all(b):
            return None
        tr=sum(max(
            b[i]["high"]-b[i]["low"],
            abs(b[i]["high"]-b[i-1]["close"]),
            abs(b[i]["low"]-b[i-1]["close"])
        ) for i in range(1,15))
        width=max(x["high"] for x in b[1:])-min(
            x["low"] for x in b[1:])
        if tr<=0 or width<=0:
            return None
        value=100*math.log10(tr/width)/math.log10(14)
        return value if math.isfinite(value) else None
    except Exception:
        return None

def scan_candidates(report):
    lanes = report.get("candidates_by_side")
    if lanes is None:
        yield from report.get("direction_agreement", [])
        return
    if not isinstance(lanes, dict):
        return
    for side in ("short", "long"):
        records = lanes.get(side, [])
        if isinstance(records, list):
            yield from (row for row in records
                        if isinstance(row, dict) and row.get("lean") == side)


def ingest(s,now):
    r=json.loads((DATA/"rinng-scan.json").read_text())

    if r.get("catalogs_verified") is not True:
        return

    cut=ts(r["cutoff"])
    published=math.ceil(datetime.fromisoformat(r["completed_at"]).timestamp())

    if not cut<=published<=now:
        return
    if now-published>=1200 or now-cut>1800:
        return
    if s.get("scan")==r["cutoff"]:
        return

    plans={}
    for a in scan_candidates(r):
        symbol=a["symbol"]
        side=a["lean"]

        if side not in ("long","short"):
            continue
        if not re.fullmatch(r"[A-Za-z0-9_-]+",symbol):
            continue

        native=r["venues"]["binance"]["analyzed"].get(symbol,{})
        candidates=[
            p for p in native.get("scenarios",[])
            if p["side"]==side and p.get("aligned")
        ]

        if not candidates:
            continue

        p=candidates[0]
        lo,hi=map(float,p["zone"])
        stop=float(p["stop"])
        target=float(p["target"])

        if not all(math.isfinite(x) and x>0
                   for x in (lo,hi,stop,target)):
            continue
        if lo>hi:
            continue

        sign=1 if side=="long" else -1

        pair=symbol.removesuffix("-USDT-PERP")+"/USDT:USDT"
        tag=hashlib.sha256(
            f'{r["cutoff"]}:{pair}:{side}'.encode()
        ).hexdigest()[:24]

        plans[tag]={
            "tag":tag,
            "symbol":symbol,
            "side":side,
            "sign":sign,
            "lo":lo,
            "hi":hi,
            "stop":stop,
            "target":target,
            "start":((published+299)//300)*300,
            "expires":min(published+1200,cut+1800),
            "confirmation_mode":a.get("confirmation_mode"),
            "confirming_venues":a.get("confirming_venues",[]),
            "seen":now,
            "chop":chop14(symbol,cut)
        }

    observed=math.ceil(time.time())
    for old in s["plans"].values():
        old.setdefault("superseded",observed)
    for old in s["pending"]:
        old.setdefault("superseded",observed)
    for p in plans.values():
        p["seen"]=observed
    s["plans"].update(plans)
    s["scan"]=r["cutoff"]
    s["scan_count"]=s.get("scan_count",0)+1
    print("SCAN_ADMITTED",len(plans),r["cutoff"])

def signal(p,points,end):
    if end<=p["start"]:
        return None

    bars=[points.get(t)
          for t in range(p["start"],end,60)]

    if not bars or not all(bars) or len(bars)%5:
        return None

    last=bars[-5:]
    hi=max(b["h"] for b in last)
    lo=min(b["l"] for b in last)
    close=last[-1]["c"]

    touched=any(
        b["l"]<=p["hi"] and b["h"]>=p["lo"]
        for b in bars
    )

    invalid=any(
        b["l"]<=p["stop"] if p["sign"]>0
        else b["h"]>=p["stop"]
        for b in bars
    )

    confirmed=(
        close>p["hi"] if p["sign"]>0
        else close<p["lo"]
    )

    if not touched or invalid or not confirmed:
        return None
    if sum(b["v"] for b in last)<=0 or hi<=lo:
        return None

    return dict(p,
        ref=close,
        body=abs(close-last[0]["o"])/(hi-lo),
        due=end+60,
        opportunity=f'{p["tag"]}:{end+60}'
    )

def filter_reason(model,p,raw,a,t):
    if model!="S0":
        if p["chop"] is None:
            return "CHOP_DATA_MISSING"
        if p["chop"]>=61.8:
            return "CHOP"
        if p["body"]<0.25:
            return "BODY"

    if model in ("S2","S3","S4","S5"):
        chase=p["sign"]*(raw/p["ref"]-1)*100
        if chase>=0.20:
            return "CHASE"

    if model=="S5":
        key=p["symbol"]+":"+p["side"]
        if t<a["cooldowns"].get(key,0):
            return "COOLDOWN"

    return None

def distance(p,price):
    risk=p["sign"]*(price-p["stop"])
    reward=p["sign"]*(p["target"]-price)

    if risk<=0 or reward<1.2*risk:
        return None
    if risk/price>0.03:
        return None

    return risk+price*RESERVE

def position(p,raw,balance,t):
    sign=p["sign"]
    adverse=raw*(1+sign*BUFFER)
    entry=raw*(1+sign*SLIP)

    d0=distance(p,raw)
    d1=distance(p,adverse)
    d2=distance(p,entry)

    if any(d is None for d in (d0,d1,d2)):
        return None

    budget=balance*RISK
    qty=min(
        budget/max(d0,d1,d2),
        balance*MARGIN_CAP*LEVERAGE/
        (raw*(1+BUFFER))
    )

    if not math.isfinite(qty) or qty<=0:
        return None
    if qty*d2>budget+1e-8:
        return None

    return {
        **p,
        "entry":entry,
        "qty":qty,
        "margin":qty*entry/LEVERAGE,
        "opened":t,
        "risk_budget":budget,
        "risk_distance":sign*(entry-p["stop"]),
        "level":p["stop"],
        "activated":False,
        "atr":None,
        "prev":None,
        "highs":[],
        "lows":[],
        "last_mark":entry
    }

def warm_ce(p,t):
    points=load_bars([p["symbol"]],t-7200,t).get(
        p["symbol"],{}
    )
    bars=[points.get(x) for x in range(t-7200,t,60)]

    if not all(bars):
        return False

    trs=[]
    for prev,b in zip(bars,bars[1:]):
        trs.append(max(
            b["h"]-b["l"],
            abs(b["h"]-prev["c"]),
            abs(b["l"]-prev["c"])
        ))

    atr=sum(trs[:22])/22
    for tr in trs[22:]:
        atr=(atr*21+tr)/22

    if not math.isfinite(atr) or atr<=0:
        return False

    p["atr"]=atr
    p["prev"]=bars[-1]["c"]
    p["highs"]=[b["h"] for b in bars[-22:]]
    p["lows"]=[b["l"] for b in bars[-22:]]
    return True

def exit_bar(p,b,model):
    sign=p["sign"]
    level=p["level"]
    target=p["target"]

    hs=b["l"]<=level if sign>0 else b["h"]>=level
    ht=b["h"]>=target if sign>0 else b["l"]<=target

    # Conservative: STOP first if both levels are hit.
    if hs:
        raw=min(b["o"],level) if sign>0 else max(b["o"],level)
        reason="SL" if level==p["stop"] else "PROTECTED_EXIT"
        return reason,raw*(1-sign*SLIP),bool(ht)

    if ht:
        return "TP",target*(1-sign*SLIP),False

    p["last_mark"]=b["c"]

    if model=="S4":
        tr=max(
            b["h"]-b["l"],
            abs(b["h"]-p["prev"]),
            abs(b["l"]-p["prev"])
        )
        p["atr"]=(21*p["atr"]+tr)/22
        p["prev"]=b["c"]
        p["highs"]=(p["highs"]+[b["h"]])[-22:]
        p["lows"]=(p["lows"]+[b["l"]])[-22:]

    if model not in ("S3","S4"):
        return None

    if sign*(b["c"]-p["entry"])>=1.5*p["risk_distance"]:
        p["activated"]=True

    if p["activated"]:
        if model=="S3":
            candidate=p["entry"]+sign*0.5*p["risk_distance"]
        else:
            candidate=(
                max(p["highs"])-2*p["atr"]
                if sign>0 else
                min(p["lows"])+2*p["atr"]
            )

        if sign*(b["c"]-candidate)<=0:
            # Trigger known at candle close.
            # Exit on next bar open, not retroactively.
            p["exit_next"]=True
        else:
            p["level"]=max(level,candidate) if sign>0 \
                else min(level,candidate)

    return None

def finish(a,p,result,t):
    reason,price,ambiguous=result
    qty=p["qty"]
    pnl=qty*p["sign"]*(price-p["entry"])
    pnl-=qty*(price+p["entry"])*FEE

    day_reset(a,t)
    a["balance"]+=pnl
    a["day_pnl"]+=pnl
    a["peak"]=max(a["peak"],a["balance"])

    dd=(a["peak"]-a["balance"])/a["peak"]
    a["max_dd"]=max(a["max_dd"],dd)

    if dd>=DD_LIMIT:
        a["locked"]=True

    if reason=="SL":
        key=p["symbol"]+":"+p["side"]
        a["cooldowns"][key]=t+60+900

    a["history"].append({
        "opportunity":p["opportunity"],
        "tag":p["tag"],
        "symbol":p["symbol"],
        "side":p["side"],
        "opened":p["opened"],
        "closed":t,
        "entry":p["entry"],
        "exit":price,
        "stop":p["stop"],
        "target":p["target"],
        "pnl":pnl,
        "reason":reason,
        "risk_budget":p["risk_budget"],
        "ambiguous":ambiguous,
        "funding_verified":False
    })

    a["position"]=None

def cycle(s,t):
    end=t+60
    due=[p for p in s['pending'] if p['due']==t
         and t<p['expires'] and t<p.get('superseded',10**20)]
    s['pending']=[p for p in s['pending'] if p['due']>t]
    # Signals must be available before their modeled entry.
    plans=[p for p in s['plans'].values()
           if p['seen']<=end+60 and p['start']<end
           and end+60<p['expires']
           and end+60<p.get('superseded',10**20)] if end%300==0 else []
    symbols={p['symbol'] for p in due+plans}
    for a in s['accounts'].values():
        if a['position'] and not a['frozen']:
            symbols.add(a['position']['symbol'])
    start=min([t]+[p['start'] for p in plans])
    market=load_bars(symbols,start,end)
    for model,a in s['accounts'].items():
        if a['frozen']:
            continue
        p=a['position']
        if p is None and t>=a.get('available_after',0) and risk_allowed(a,t):
            for candidate in sorted(due,key=lambda x:(x['symbol'],x['tag'])):
                if candidate['tag'] in a['used']:
                    continue
                b=market.get(candidate['symbol'],{}).get(t)
                if b is None:
                    count(a,'ENTRY_DATA_GAP'); continue
                reason=filter_reason(model,candidate,b['o'],a,t)
                if reason:
                    count(a,reason); continue
                p=position(candidate,b['o'],a['balance'],t)
                if p is None:
                    count(a,'RISK_REJECT'); continue
                a['position']=p
                a['used'].append(candidate['tag'])
                count(a,'ENTERED')
                if model=='S4' and not warm_ce(p,t):
                    count(a,'ATR_WARMUP_MISSING')
                    a['frozen']={'reason':'ATR_WARMUP_MISSING','at':iso(t),'symbol':p['symbol']}
                break
        elif due:
            count(a,'BUSY_OR_RISK_LOCK')
        p=a['position']
        if p is None or a['frozen']:
            continue
        b=market.get(p['symbol'],{}).get(t)
        if b is None:
            a['frozen']={'reason':'POSITION_CANDLE_GAP','at':iso(t),'symbol':p['symbol']}
            continue
        # A candle is allowed up to 60 seconds after close to arrive.
        # Protection calculated from it takes effect one minute later.
        change=p.pop('scheduled_change',None)
        if change:
            if change['due']==t:
                p['level']=max(p['level'],change['level']) if p['sign']>0 else min(p['level'],change['level'])
                if change['exit']:
                    finish(a,p,('PROTECTED_EXIT',b['o']*(1-p['sign']*SLIP),False),end)
                    a['available_after']=end+60
                    continue
            else:
                p['scheduled_change']=change
        old=p['level']
        result=exit_bar(p,b,model)
        if result is not None:
            finish(a,p,result,end)
            a['available_after']=end+60
            continue
        # Preserve any already scheduled tightening; never loosen.
        nxt=p['level']; force=p.pop('exit_next',False)
        p['level']=old
        if nxt!=old or force:
            # A second pending change may coexist with the earlier one.
            # Store by effective minute to avoid overwriting an earlier update.
            p.setdefault('changes',{})[str(t+120)]={'level':nxt,'exit':force}
        # The next minute's effective change is moved into the slot.
        queued=p.get('changes',{}).pop(str(t+60),None)
        if queued is not None:
            p['scheduled_change']={'due':t+60,**queued}
    for p in plans:
        candidate=signal(p,market.get(p['symbol'],{}),end)
        if candidate:
            s['pending'].append(candidate)
    s['plans']={k:p for k,p in s['plans'].items()
                if min(p['expires'],p.get('superseded',10**20))>end}
    s['cursor']=end


def report(s):
    print('=== SIX INDEPENDENT PORTFOLIOS ===')
    print('VERSION',VERSION,'START',iso(s['started']),'CURSOR',iso(s['cursor']))
    print('SCANS',s.get('scan_count',0),'PLANS',len(s['plans']),'PENDING',len(s['pending']))
    for model,a in s['accounts'].items():
        h=a['history']; vals=[r['pnl'] for r in h]
        gain=sum(v for v in vals if v>0); loss=-sum(v for v in vals if v<0)
        p=a['position']
        print(model,'BALANCE',round(a['balance'],4),'NET_EX_FUNDING',round(sum(vals),4),
              'CLOSED',len(h),'TP',sum(r['reason']=='TP' for r in h),
              'SL',sum(r['reason']=='SL' for r in h),
              'PROTECTED',sum(r['reason']=='PROTECTED_EXIT' for r in h),
              'WIN',sum(v>0 for v in vals),'LOSS',sum(v<0 for v in vals),
              'PF',round(gain/loss,3) if loss else 'N/A',
              'DD_PCT',round(100*a['max_dd'],3),
              'OPEN',p['symbol'] if p else '-',
              'FROZEN',a['frozen'],'LOCKED',a['locked'])
        print('COUNTS',model,a['counts'])
    print('FUNDING_INCLUDED=false REAL_ORDERS=false')
    print('MODEL_FILL=1M_OPEN_PLUS_ASSUMED_SLIPPAGE')


def selftest():
    p={'symbol':'TEST-USDT-PERP','tag':'x','opportunity':'x:1',
       'side':'long','sign':1,'lo':99,'hi':100,'stop':99,'target':103,
       'chop':40,'body':0.5,'ref':100,'start':0,'expires':10000}
    a=account()
    checks=0
    def check(x):
        nonlocal checks
        assert x
        checks+=1
    check(filter_reason('S0',dict(p,chop=70),100,a,0) is None)
    check(filter_reason('S1',dict(p,chop=70),100,a,0)=='CHOP')
    check(filter_reason('S1',dict(p,body=.1),100,a,0)=='BODY')
    check(filter_reason('S2',p,100.3,a,0)=='CHASE')
    a['cooldowns']['TEST-USDT-PERP:long']=900
    check(filter_reason('S5',p,100,a,0)=='COOLDOWN')
    check(filter_reason('S5',p,100,a,900) is None)
    for sign in (1,-1):
        q=dict(p,sign=sign,side='long' if sign==1 else 'short',
               stop=100-sign,target=100+3*sign)
        pos=position(q,100,500,0)
        check(pos is not None and pos['qty']*distance(q,pos['entry'])<=2.5+1e-8)
        check(position(q,100+sign*2,500,0) is None)
        result=exit_bar(pos,{'o':100,'h':104,'l':96,'c':100},'S0')
        check(result[0]=='SL' and result[2])
        aa=account(); finish(aa,pos,result,60)
        check(aa['position'] is None and aa['balance']<500 and len(aa['history'])==1)
        pos=position(q,100,500,0)
        b={'o':100,'h':102 if sign==1 else 100.1,'l':99.9 if sign==1 else 98,'c':100+sign*1.8}
        check(exit_bar(pos,b,'S3') is None and pos['activated'])
        check(sign*(pos['level']-pos['entry'])>0)
    accounts=[account() for _ in MODELS]
    check(len({id(a) for a in accounts})==6)
    # Exercise the full minute cycle with an in-memory candle fixture.
    import unittest.mock as mock
    state={'accounts':{m:account() for m in MODELS},'plans':{},'pending':[],'cursor':600}
    candidate=dict(p,due=600,chop=70,body=.5)
    state['pending']=[candidate]
    bars={p['symbol']:{600:{'o':100,'h':101,'l':99.8,'c':100.5,'v':1}}}
    with mock.patch(__name__+'.load_bars',return_value=bars):
        cycle(state,600)
    check(state['accounts']['S0']['position'] is not None)
    check(all(state['accounts'][m]['position'] is None for m in MODELS[1:]))
    check(state['accounts']['S1']['counts']['CHOP']==1)
    with mock.patch(__name__+'.load_bars',return_value={}):
        cycle(state,660)
    check(state['accounts']['S0']['frozen']['reason']=='POSITION_CANDLE_GAP')
    check(state['accounts']['S0']['balance']==500)
    print('SELFTEST_PASS',checks)


def main():
    if '--self-test' in sys.argv:
        selftest(); return
    with open(DATA/'six-portfolios.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if STATE.exists():
            s=json.loads(STATE.read_text())
            assert s['version']==VERSION
        else:
            if '--report' in sys.argv:
                raise SystemExit('STATE_NOT_INITIALIZED')
            start=((int(time.time())+60)//60)*60
            s={'version':VERSION,'started':start,'cursor':start,'plans':{},
               'pending':[],'accounts':{m:account() for m in MODELS}}
            save(s)
        if '--report' in sys.argv:
            report(s); return
        now=int(time.time())
        ingest(s,now)
        save(s)
        # Only completed minutes with the full receipt allowance.
        n=0
        while s['cursor']+120<=now and n<15:
            cycle(s,s['cursor']); save(s); n+=1
        print('CYCLES',n,'BACKLOG_SECONDS',max(0,now-s['cursor']-120))
        report(s)

if __name__=='__main__':
    main()
