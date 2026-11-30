import json,math,hashlib
from pathlib import Path
from functools import lru_cache
from itertools import product

P=Path("data/short280-phase1.wtndovb7")
CACHE=P/"phase13-flow-cache"

source=P/"phase16-flow-research.py"
src=source.read_text()

marker="# Fixed thresholds, missing observations pass."
hook="    rec[i,j]=final"

assert src.count(marker)==1
assert src.count(hook)==1

# Reuse the verified Phase16 replay engine.
prefix=src.split(marker)[0]

rules=list(product(
    (.0025,.005),
    (.10,.20),
    ("CHANGE","DUAL","OI_DOWN","OI_UP")
))

records={rule:{} for rule in rules}

def num(v):
    return type(v) in (float,int) and math.isfinite(v)

def flow_delta(rows,t,n):

    seq=[
        rows.get(a)
        for a in range(t-(n-1)*300,t+300,300)
    ]

    if any(r is None for r in seq):
        return None

    buy=sum(r["buy"] for r in seq)
    sell=sum(r["sell"] for r in seq)

    return (
        (buy-sell)/(buy+sell)
        if buy+sell>0 else None
    )

@lru_cache(maxsize=24)
def flow_events(symbol):

    b=json.load(open(
        CACHE/("BINANCE_FUTURES_"+symbol+".json")
    ))

    o=json.load(open(
        CACHE/("OKX_"+symbol+".json")
    ))

    assert b["symbol"]==o["symbol"]==symbol
    assert b["start"]==o["start"]
    assert b["end"]==o["end"]==ns["END"]

    bf={r["t"]:r for r in b["flow"]["10"]}
    of={r["t"]:r for r in o["flow"]["10"]}

    oi={}

    for r in o["rows"]:

        if r["channel"]!="open_interest":
            continue

        if not all(num(r.get(k)) for k in (
            "t","event","received","known","value"
        )):
            continue

        if not (
            r["t"]<=r["event"]<r["t"]+300
            and r["event"]<=r["received"]<=r["known"]
            and r["known"]>=r["t"]+300
            and r["value"]>0
        ):
            continue

        oi.setdefault(r["t"],[]).append(r)

    def snapshot(t,cut):

        rs=[
            r for r in oi.get(t,[])
            if r["known"]<=cut
        ]

        return max(rs,key=lambda r:(
            r["event"],r["received"],r["known"]
        )) if rs else None

    h=ns["history"](symbol)
    out={rule:[] for rule in rules}

    for t in sorted(bf):

        cut=t+600
        decision=cut+120
        fill=(decision//60+1)*60

        if fill>=ns["END"]:
            continue

        d=flow_delta(bf,t,3)
        prev=flow_delta(bf,t-900,3)

        if d is None:
            continue

        a=h.get(t-660)
        z=h.get(t+240)

        if a is None or z is None:
            continue

        if any(
            max(r["t"]+60,r["receipt"])>cut
            for r in (a,z)
        ):
            continue

        price_change=z["c"]/a["c"]-1

        dual=flow_delta(of,t,3)

        current=snapshot(t,cut)
        earlier=snapshot(t-900,cut)

        change=None

        if current and earlier:

            elapsed=current["event"]-earlier["event"]

            if abs(elapsed-900)<=180:
                change=current["value"]/earlier["value"]-1

        for rule in rules:

            price_min,cvd_min,mode=rule

            if price_change<price_min or d<cvd_min:
                continue

            confirmed=(
                (
                    mode=="CHANGE"
                    and prev is not None
                    and d-prev>=.10
                )
                or (
                    mode=="DUAL"
                    and dual is not None
                    and dual>=.10
                )
                or (
                    mode=="OI_DOWN"
                    and change is not None
                    and change<=-.005
                )
                or (
                    mode=="OI_UP"
                    and change is not None
                    and change>=.005
                )
            )

            if confirmed:
                out[rule].append((fill,t+300))

    return out

def collect(i,j,h,et,last,stop,target,
            entry,qty,natural,final):

    core=ns["core"]
    symbol=ns["symbols"][i]

    events=flow_events(symbol)

    market_time=None

    if final is not natural:

        market_time=(
            final[3] if final[0] in (10,11,12)
            else final[3]-60
        )

    def net(price):

        return qty*(
            entry-price
            -core.FEE*(entry+price)
        )

    for rule in rules:

        result=final

        for fill,window_end in events[rule]:

            if window_end<=et or fill<=et:
                continue

            if fill>last:
                break

            if market_time is not None \
               and fill>=market_time:
                break

            if fill not in h:
                break

            raw=h[fill]["o"]

            if raw>=stop:

                result=(
                    2,net(raw*(1+core.SLIP)),
                    et,fill+60
                )

            elif raw<=target:

                result=(
                    1,net(target*(1+core.SLIP)),
                    et,fill+60
                )

            else:

                pnl=net(raw*(1+core.SLIP))

                st=10 if pnl>1e-9 else (
                    11 if pnl<-1e-9 else 12
                )

                result=(st,pnl,et,fill)

            break

        records[rule][i,j]=result

injection=(
    "    collect(i,j,h,et,last,stop,target,"
    "entry,p['qty'],natural,final)\n"
)

prefix=prefix.replace(hook,injection+hook)

ns={
    "__name__":"__main__",
    "collect":collect
}

print("=== SHORT200 PHASE17 DYNAMIC FLOW ===")
print("SOURCE_SHA256",
      hashlib.sha256(src.encode()).hexdigest())
print("FLOW_RULES",len(rules))
print("EXTRA_AVAILABILITY_DELAY_SECONDS",120)

exec(compile(prefix,str(source),"exec"),ns)

base_rec=ns["rec"]
execute=ns["execute"]
report=ns["report"]

assert len(base_rec)==1005

for rule in rules:
    assert set(records[rule])==set(base_rec)

results=[]

for name,geo in ns["models"]:

    ns["rec"]=base_rec

    baseline=execute(geo,set())
    base=report(baseline)
    base_train=report(execute(geo,set(),True))

    base_fw=report({
        i:r for i,r in baseline.items()
        if not ns["train"][i]
    })

    for rule in [None]+rules:

        ns["rec"]=(
            base_rec if rule is None
            else records[rule]
        )

        rows=execute(geo,set())

        full=report(rows)
        tr=report(execute(geo,set(),True))

        fw=report({
            i:r for i,r in rows.items()
            if not ns["train"][i]
        })

        result={
            "MODEL":name,
            "RULE":rule,
            "FULL":full,
            "TRAIN":tr,
            "FORWARD":fw,

            "TP_LOST":sum(
                baseline[i][0]==1
                and rows[i][0]!=1
                for i in rows
            ),

            "STOP_TO_EARLY_LOSS":sum(
                baseline[i][0]==2
                and rows[i][0]==11
                for i in rows
            ),

            "STOP_TO_EARLY_PROFIT":sum(
                baseline[i][0]==2
                and rows[i][0]==10
                for i in rows
            ),

            "DELTA_TP":full["TP"]-base["TP"],
            "DELTA_STOP":full["STOP"]-base["STOP"],

            "DELTA_LOSING":(
                full["LOSING_TRADES"]
                -base["LOSING_TRADES"]
            ),

            "DELTA_GROSS_LOSS":round(
                full["GROSS_LOSS"]
                -base["GROSS_LOSS"],8
            ),

            "DELTA_NET":round(
                full["NET"]-base["NET"],8
            ),

            "TRAIN_DELTA_NET":round(
                tr["NET"]-base_train["NET"],8
            ),

            "FORWARD_DELTA_NET":round(
                fw["NET"]-base_fw["NET"],8
            )
        }

        results.append(result)

    pool=[
        r for r in results
        if r["MODEL"]==name
    ]

    chosen=max(pool,key=lambda r:(
        r["TRAIN"]["TP"]>=base_train["TP"]
        and r["TRAIN"]["LOSING_TRADES"]
            <=base_train["LOSING_TRADES"],
        r["TRAIN"]["NET"]
    ))

    print("TRAIN_SELECTED",json.dumps(chosen))

    for r in sorted(
        pool,
        key=lambda r:r["FULL"]["NET"],
        reverse=True
    )[:3]:

        print("EXPLORATORY_BEST",json.dumps(r))

ns["rec"]=base_rec

economic=[
    r for r in results
    if r["RULE"] is not None
    and r["DELTA_TP"]>=0
    and r["DELTA_STOP"]<0
    and r["DELTA_LOSING"]<0
    and r["DELTA_GROSS_LOSS"]<0
    and r["DELTA_NET"]>0
]

stable=[
    r for r in economic
    if r["TRAIN_DELTA_NET"]>0
    and r["FORWARD_DELTA_NET"]>0
]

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

reference=[
    r for r in economic
    if r["MODEL"]=="REFERENCE"
    and r["FULL"]["TP"]>=168
    and r["FULL"]["STOP"]<30
    and r["FULL"]["NET"]>=516.97627832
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

target=P/"short200-phase17-dynamic-flow.json"
tmp=target.with_suffix(".tmp")
tmp.write_text(json.dumps(results,indent=2))
tmp.replace(target)

print("\n=== FINAL ===")
print("TESTED_COMBINATIONS",len(results))
print("ECONOMIC_IMPROVEMENTS",len(economic))
print("BOTH_PERIODS_IMPROVED",len(stable))
print("REFERENCE_TARGET",len(reference))
print("MIN200",len(enough))
print("MIN200_WIN80",len(win80))
print("MIN200_WIN85",len(win85))
print("EARLY_EXITS_COUNTED_AS_TP",False)
print("GLOBAL_COIN_LOCK",True)
print("TIMEOUT",0)
print("FUNDING_COST_INCLUDED",False)
print("PORTFOLIO_CAP_VERIFIED",False)
print("SOURCE_FULLY_VERIFIED",False)
print("INDEPENDENT_HOLDOUT",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE17_COMPLETE")
