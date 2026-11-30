import sys,json,math,csv,bisect
import numpy as np
from pathlib import Path
from collections import Counter
from functools import lru_cache
from itertools import combinations

sys.path.insert(0,"ops")
import matrix_research as m
core=m.core

D=Path("data")
P=D/"short280-phase1.wtndovb7"
H=D/"first-reference-stop47-dual-refine.z2eqcpbh"

meta=json.load(open(P/"cohort.json"))
keys=meta["keys"]

R=json.load(open(
    P/"short200-phase3-dynamic-results.json"))

F=json.load(open(
    P/"short200-phase15-flow-features.json"))

old=json.load(open(
    P/"short200-phase9-profit-protection.json"))

audit=json.load(open(
    P/"short200-phase7-cache-audit.json"))

policies=json.load(open(P/"policies.json"))
z=np.load(P/"research-matrix.npz",allow_pickle=False)

S=z["status"]
E=z["entry_time"]
C=z["closed"]
PNL=z["pnl"]
END=int(meta["data_end"])

assert len(keys)==328
assert keys==R["keys"]==F["keys"]==z["keys"].tolist()
assert not audit["remaining"]
assert json.load(open("config/paper.json"))["dry_run"] is True
assert core.INITIAL==500
assert core.LEVERAGE==10
assert core.RISK==.005

def read(p):
    with p.open() as f:
        for line in f:
            if line.strip():
                yield json.loads(line)

def num(x):
    return type(x) in (int,float) and math.isfinite(x)

G={r["key"]:r for r in read(
    D/"first-reference-stage4.yw168puz/cohort-features.jsonl")}

N={r["key"]:r["novel"] for r in read(
    D/"first-reference-novel-group3-corrected.paa6pp__/cohort-novel-features.jsonl")}

assert all(G[k]["side"]=="short" for k in keys)

symbols=[G[k]["symbol"] for k in keys]
train=[G[k]["period"]=="ARCHIVE" for k in keys]

split=min(G[k]["opened"] for k in keys
          if G[k]["period"]=="FORWARD")

with (H/"refine-trade-audit.csv").open() as f:
    ledger={
        r["key"]:r for r in csv.DictReader(f)
        if r["objective"]=="CHAMPION_ALL"
    }

V={}
stops={}

for r in read(
    D/"first-reference-stop47-fine-geometry.dwds0y64/fine-trade-outcomes.jsonl"):

    k=r["key"]
    v=tuple(r["variant"])
    o=r["outcome"]
    V[k,v]=o

    if v[0]=="SCALE" and num(o.get("stop")):
        stops.setdefault(k,[]).append(
            (float(v[1]),float(o["stop"]))
        )

@lru_cache(maxsize=24)
def history(symbol):
    x=json.load(open(
        P/"phase6-price-pilot"/(symbol+".json")
    ))

    assert x["exchange"]=="BINANCE_FUTURES"
    assert x["end"]==END
    assert x["start"]==audit["start"]

    return {int(b["t"]):b for b in x["bars"]}

def route(k):
    a=N.get(k,{}).get("Approach Acceleration")
    v=G[k]["f"].get("Volume Exhaustion")

    if not num(a):
        return ["SAVED",1.,1.9]

    high=num(v) and v>=1

    if a<-.2:
        return (
            ["SAVED",1.25,2.3] if high
            else ["SAVED",.8,1.5]
        )

    return (
        ["SAVED",1.2,1.7] if high
        else ["SAVED",1.,1.9]
    )

exact=[
    j for j,p in enumerate(policies)
    if math.isclose(p[2],2.)
]

assert len(exact)==96

ref=[
    policies.index(route(k))
    if k in ledger else -1
    for k in keys
]

assert sum(j>=0 for j in ref)==265

models=[("REFERENCE",ref)]

for mi in (4,14,18):
    models.append((
        "2R_MODEL_"+str(mi),
        [
            exact[j] if j<96 else -1
            for j in R["results"][mi]["POLICY_INDEX"]
        ]
    ))

btc=history("BTC-USDT-PERP")
events={}

for t in range(audit["start"],END,300):
    seq=[btc.get(a)
         for a in range(t-960,t,60)]

    if any(b is None for b in seq):
        continue

    if seq[-1]["c"]/seq[0]["c"]-1<.005:
        continue

    known=max(t,max(b["receipt"] for b in seq))
    fill=(int(known)//60+1)*60

    if fill<END:
        events[fill]=max(known,events.get(fill,0))

assert len(events)==17
event_times=sorted(events)

pairs=sorted({
    (i,j)
    for name,geo in models
    for i,j in enumerate(geo)
    if j>=0 and int(S[i,j]) in (0,1,2,3,4)
},key=lambda x:(symbols[x[0]],x))

assert len(pairs)==1005

print("=== SHORT200 PHASE16 FLOW RESEARCH ===")
print("REPLAY_PAIRS",len(pairs))

rec={}

for count,(i,j) in enumerate(pairs,1):

    k=keys[i]
    method,scale,rr=policies[j]
    et=int(E[i,j])

    h=history(symbols[i])
    raw=h[et]["o"]
    entry=raw*(1-core.SLIP)

    if method=="SAVED":
        o=V[k,("SCALE",scale,rr)]
        stop=float(o["stop"])
        target=float(o["target"])
    else:
        orig=h[int(G[k]["opened"])]["o"]*(1-core.SLIP)

        d=float(np.median([
            (s/orig-1)/a
            for a,s in stops[k]
            if a>0 and s>orig
        ]))

        stop=entry+entry*d*scale
        target=entry-entry*d*scale*rr

    if math.isclose(rr,2.):
        assert math.isclose(
            (entry-target)/(stop-entry),
            2.,rel_tol=1e-8
        )

    p=core.position({
        "sign":-1,
        "stop":stop,
        "target":target
    },raw,500.,et)

    assert p is not None

    def net(price):
        return p["qty"]*(
            entry-price-core.FEE*(entry+price)
        )

    natural=(0,0.,et,END)
    last=et-60

    for t in range(et,END,60):
        b=h.get(t)

        if b is None:
            natural=(4,0.,et,END)
            break

        last=t
        result=core.exit_bar(p,b,"S0")

        if result is not None:
            reason,price,amb=result

            st=3 if amb else (
                1 if reason=="TP" else 2
            )

            natural=(st,net(price),et,t+60)
            break

    assert natural[0]==int(S[i,j])

    if natural[0] in (1,2,3):
        assert natural[3]==int(C[i,j])
        assert math.isclose(
            natural[1],float(PNL[i,j]),
            abs_tol=1e-5
        )

    final=natural

    for t in event_times[
        bisect.bisect_left(event_times,et):
    ]:
        if t>last:
            break

        if events[t]<et:
            continue

        price=h[t]["o"]

        if price>=stop:
            final=(
                2,net(price*(1+core.SLIP)),
                et,t+60
            )

        elif price<=target:
            final=(
                1,net(target*(1+core.SLIP)),
                et,t+60
            )

        else:
            pnl=net(price*(1+core.SLIP))
            st=10 if pnl>1e-9 else (
                11 if pnl<-1e-9 else 12
            )
            final=(st,pnl,et,t)

        break

    rec[i,j]=final

    if count%200==0:
        print("REPLAY_PROGRESS",count,len(pairs))

def execute(geo,rejected,training=False):

    busy={}
    rows={}

    for i in sorted(
        range(len(keys)),
        key=lambda i:(
            E[i,geo[i]] if geo[i]>=0 else 0,
            keys[i]
        )
    ):

        if training and not train[i]:
            continue

        j=geo[i]

        if j<0:
            rows[i]=(9,0.)
            continue

        if i in rejected:
            rows[i]=(13,0.)
            continue

        if (i,j) in rec:
            st,pnl,et,ct=rec[i,j]
        else:
            st=int(S[i,j])
            pnl=0.
            et=int(E[i,j])
            ct=0
            assert st in (5,6,7,8)

        if training:
            if et>=split:
                st,pnl=7,0.
            elif ct>split and st in (
                1,2,3,4,10,11,12
            ):
                st,pnl=0,0.

        if st in (5,6,7,8):
            rows[i]=(st,0.)
            continue

        sym=symbols[i]

        if et<busy.get(sym,0):
            rows[i]=(8,0.)
            continue

        busy[sym]=(
            ct if st in (1,2,3,10,11,12)
            else END
        )

        rows[i]=(st,pnl)

    return rows

def report(rows):

    c=Counter(st for st,p in rows.values())

    pnl=[
        p for st,p in rows.values()
        if st in (1,2,10,11,12)
    ]

    tp,sl=c[1],c[2]
    closed=tp+sl
    total=closed+c[10]+c[11]+c[12]

    gp=sum(max(p,0.) for p in pnl)
    gl=-sum(min(p,0.) for p in pnl)

    return {
        "TP":tp,
        "STOP":sl,
        "EARLY_PROFIT":c[10],
        "EARLY_LOSS":c[11],
        "EARLY_FLAT":c[12],
        "TP_STOP_CLOSED":closed,
        "ALL_CLOSED":total,
        "OTHER":len(rows)-total,
        "FILTER_REJECTED":c[13],
        "NET":round(sum(pnl),8),
        "GROSS_LOSS":round(gl,8),
        "PF":round(gp/gl,6) if gl else None,
        "WIN_RATE":round(100*tp/closed,4)
                   if closed else None,
        "ALL_PROFIT_RATE":round(
            100*sum(p>0 for p in pnl)/total,4
        ) if total else None,
        "LOSING_TRADES":sum(p<0 for p in pnl)
    }

previous={
    r["MODEL"]:r["FULL"]
    for r in old
    if r["BTC_PROTECTION"] is True
    and r["GUARD"] is None
}

print("\n=== BASELINE PARITY ===")

bases={}
orders={}

for name,geo in models:

    rows=execute(geo,set())
    base=report(rows)

    for field in (
        "TP","STOP","EARLY_PROFIT",
        "EARLY_LOSS","ALL_CLOSED"
    ):
        assert base[field]==previous[name][field]

    assert math.isclose(
        base["NET"],previous[name]["NET"],
        abs_tol=1e-5
    )

    bases[name]=rows
    orders[name]=report(
        execute(geo,set(),True)
    )

    print("BASELINE_VERIFIED",name,json.dumps(base))

# Fixed thresholds, missing observations pass.
# A rule defines the condition for rejecting SHORT.

features=F["features"]
rules={}

for name in F["feature_names"]:

    if "_CVD_AGREE_" in name:
        continue

    if "_OI_" in name:
        thresholds=(-.02,-.01,-.005,.005,.01,.02)
        directions=("GT","LT")

    elif "_FUNDING" in name:
        thresholds=(-.0005,-.0001,0.,.0001,.0005)
        directions=("GT","LT")

    elif "_CVD_Z_" in name:
        thresholds=(.5,1.,1.5,2.)
        directions=("GT",)

    elif "_CVD_CHANGE_" in name:
        thresholds=(.1,.2,.3)
        directions=("GT",)

    elif "_REL_BTC_" in name:
        thresholds=(.05,.1,.2)
        directions=("GT",)

    elif "_CVD_" in name:
        thresholds=(0.,.05,.1,.2)
        directions=("GT",)

    else:
        continue

    vals=[features[k].get(name) for k in keys]

    if sum(num(v) and train[i]
           for i,v in enumerate(vals))<30:
        continue

    for q in thresholds:
        for op in directions:

            rejected=frozenset(
                i for i,v in enumerate(vals)
                if num(v) and (
                    v>q if op=="GT" else v<q
                )
            )

            n=sum(train[i] for i in rejected)

            if n<3 or n>80:
                continue

            rules[(name,op,q)]=rejected

print("SINGLE_RULES",len(rules))

def evaluate(name,geo,rule,rejected):

    base_rows=bases[name]
    base=report(base_rows)

    rows=execute(geo,rejected)
    full=report(rows)
    tr=report(execute(geo,rejected,True))

    fw=report({
        i:r for i,r in rows.items()
        if not train[i]
    })

    return {
        "MODEL":name,
        "RULE":rule,
        "FULL":full,
        "TRAIN":tr,
        "FORWARD":fw,
        "BASE_TP_LOST":sum(
            r[0]==1 and rows[i][0]!=1
            for i,r in base_rows.items()
        ),
        "BASE_STOP_FILTERED":sum(
            r[0]==2 and rows[i][0]==13
            for i,r in base_rows.items()
        ),
        "DELTA_TP":full["TP"]-base["TP"],
        "DELTA_STOP":full["STOP"]-base["STOP"],
        "DELTA_LOSING":(
            full["LOSING_TRADES"]-
            base["LOSING_TRADES"]
        ),
        "DELTA_NET":round(
            full["NET"]-base["NET"],8
        ),
        "TRAIN_DELTA_NET":round(
            tr["NET"]-orders[name]["NET"],8
        )
    }

results=[]
single_count=0
pair_count=0

for name,geo in models:

    baseline=evaluate(name,geo,[],set())
    results.append(baseline)

    singles=[]

    for rule,rejected in rules.items():

        r=evaluate(name,geo,[rule],rejected)

        singles.append((rule,r))
        results.append(r)
        single_count+=1

    # Select pair candidates using censored
    # archive outcomes only.

    def rank(item):

        t=item[1]["TRAIN"]
        b=orders[name]

        return (
            t["TP"]>=b["TP"]-2,
            t["NET"]-b["NET"],
            -t["LOSING_TRADES"],
            t["TP"]
        )

    shortlist=[]
    seen=set()

    for rule,r in sorted(
        singles,key=rank,reverse=True
    ):

        mask=frozenset(
            i for i in rules[rule]
            if train[i]
        )

        if mask in seen:
            continue

        seen.add(mask)
        shortlist.append(rule)

        if len(shortlist)>=16:
            break

    pool=[baseline]+[r for _,r in singles]

    for a,b in combinations(shortlist,2):

        for op in ("AND","OR"):

            rejected=(
                rules[a]&rules[b] if op=="AND"
                else rules[a]|rules[b]
            )

            r=evaluate(
                name,geo,[a,op,b],rejected
            )

            results.append(r)
            pool.append(r)
            pair_count+=1

    winner=max(pool,key=lambda r:rank((None,r)))

    print("TRAIN_SELECTED",json.dumps(winner))

    print("MODEL_COMPLETE",name,
          "COMBINATIONS",len(pool))

print("\n=== EXPLORATORY BEST BY MODEL ===")

for name,geo in models:

    pool=[
        r for r in results
        if r["MODEL"]==name
    ]

    for r in sorted(
        pool,key=lambda r:r["FULL"]["NET"],
        reverse=True
    )[:3]:

        print(json.dumps(r))

enough=[
    r for r in results
    if r["MODEL"]!="REFERENCE"
    and r["FULL"]["TP_STOP_CLOSED"]>=200
]

win80=[
    r for r in enough
    if r["FULL"]["WIN_RATE"]>=80
]

win85=[
    r for r in enough
    if r["FULL"]["WIN_RATE"]>=85
]

ref_target=[
    r for r in results
    if r["MODEL"]=="REFERENCE"
    and r["FULL"]["TP"]>=168
    and r["FULL"]["STOP"]<30
    and r["FULL"]["NET"]>=516.97627832
    and r["FULL"]["LOSING_TRADES"]<42
]

economic=[
    r for r in results
    if r["RULE"]
    and r["DELTA_TP"]>=0
    and r["DELTA_STOP"]<0
    and r["DELTA_LOSING"]<0
    and r["DELTA_NET"]>0
]

print("\n=== ECONOMIC IMPROVEMENTS ===")

for r in sorted(
    economic,key=lambda r:r["DELTA_NET"],
    reverse=True
)[:10]:
    print(json.dumps(r))

print("\n=== BEST 2R WIN RATE MIN200 ===")

for r in sorted(
    enough,key=lambda r:r["FULL"]["WIN_RATE"],
    reverse=True
)[:5]:
    print(json.dumps(r))

print("\n=== REFERENCE TARGET MODELS ===")

for r in ref_target[:10]:
    print(json.dumps(r))

target=P/"short200-phase16-flow-results.json"

tmp=target.with_suffix(".tmp")
tmp.write_text(json.dumps(results,indent=2))
tmp.replace(target)

print("\n=== FINAL ===")
print("SINGLE_TESTS",single_count)
print("PAIR_TESTS",pair_count)
print("TOTAL_MODELS",len(results))
print("MIN200",len(enough))
print("MIN200_WIN80",len(win80))
print("MIN200_WIN85",len(win85))
print("ECONOMIC_IMPROVEMENTS",len(economic))
print("REFERENCE_TARGET",len(ref_target))
print("REFERENCE_ABOVE_OLD_523",sum(
    r["FULL"]["NET"]>=523.62042633
    for r in ref_target
))
print("MISSING_FLOW_AS_ZERO",False)
print("EARLY_EXITS_COUNTED_AS_TP",False)
print("GLOBAL_COIN_LOCK",True)
print("TIMEOUT",0)
print("SOURCE_FULLY_VERIFIED",False)
print("FUNDING_COST_INCLUDED",False)
print("PORTFOLIO_CAP_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE16_COMPLETE")
