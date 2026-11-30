import math,statistics
from datetime import datetime

def epoch(x):

    if isinstance(x,(int,float)):
        return float(x)/1000 if x>1e12 \
            else float(x)

    try:
        return epoch(float(x))

    except (TypeError,ValueError):

        dt=datetime.fromisoformat(
            x.replace("Z","+00:00")
        )

        assert dt.tzinfo is not None
        return dt.timestamp()

def metrics(bars):

    out={}

    for w in (5,15,30,60):

        if len(bars)<w+1:
            continue

        a=bars[-w:]
        previous=bars[-w-1]

        c=[float(b["c"]) for b in a]
        o=[float(b["o"]) for b in a]
        h=[float(b["h"]) for b in a]
        l=[float(b["l"]) for b in a]
        v=[float(b["v"]) for b in a]

        start=float(previous["c"])

        ret=c[-1]/start-1

        tr=[]

        for i in range(w):

            pc=start if i==0 else c[i-1]

            tr.append(max(
                h[i]-l[i],
                abs(h[i]-pc),
                abs(l[i]-pc)
            ))

        atr=statistics.mean(tr)

        path=sum(
            abs(y-x)
            for x,y in zip(
                [start]+c[:-1],c
            )
        )

        prefix="PRICE_"+str(w)+"_"

        out[prefix+"RETURN"]=ret

        out[prefix+"ATR_PCT"]=atr/c[-1]

        out[prefix+"EFFICIENCY"]=(
            (c[-1]-start)/path
            if path>0 else 0.
        )

        out[prefix+"CLOSE_LOCATION"]=(
            (c[-1]-min(l))/(max(h)-min(l))
            if max(h)>min(l) else .5
        )

        total_range=sum(
            y-x for x,y in zip(l,h)
        )

        if total_range>0:

            out[prefix+"UPPER_WICK"]=sum(
                hi-max(op,cl)
                for hi,op,cl in zip(h,o,c)
            )/total_range

            out[prefix+"LOWER_WICK"]=sum(
                min(op,cl)-lo
                for lo,op,cl in zip(l,o,c)
            )/total_range

            out[prefix+"BODY_PRESSURE"]=sum(
                cl-op for cl,op in zip(c,o)
            )/total_range

        if atr>0:

            out[prefix+"DISTANCE_LOW_ATR"]=(
                c[-1]-min(l)
            )/atr

            out[prefix+"DISTANCE_HIGH_ATR"]=(
                max(h)-c[-1]
            )/atr

        if len(bars)>=2*w:

            old=bars[-2*w:-w]

            old_volume=sum(
                float(b["v"]) for b in old
            )

            if old_volume>0:

                out[prefix+"VOLUME_RATIO"]=(
                    sum(v)/old_volume
                )

            old_range=sum(
                float(b["h"])-float(b["l"])
                for b in old
            )

            if old_range>0:

                out[prefix+"RANGE_EXPANSION"]=(
                    total_range/old_range
                )

            old_return=(
                float(old[-1]["c"])
                /float(old[0]["o"])-1
            )

            out[prefix+"RETURN_CHANGE"]=(
                ret-old_return
            )

    return out


def known_bars(history,cut):

    end=(int(cut)//60-1)*60

    for delay in range(4):

        t=end-delay*60
        b=history.get(t)

        if b is not None and max(
            t+60,epoch(b["receipt"])
        )<=cut:

            end=t
            break

    else:
        return []

    out=[]

    for t in range(end,end-121*60,-60):

        b=history.get(t)

        if b is None:
            break

        if max(
            t+60,epoch(b["receipt"])
        )>cut:
            break

        out.append(b)

    return list(reversed(out))


def price_features(cut,coin,btc):

    x=metrics(known_bars(coin,cut))
    b=metrics(known_bars(btc,cut))

    for w in (5,15,30,60):

        k="PRICE_"+str(w)+"_RETURN"

        if k in x and k in b:

            x["REL_BTC_"+str(w)]=x[k]-b[k]
            x["BTC_RETURN_"+str(w)]=b[k]

    return x


def number(x):

    return type(x) in (int,float) \
        and math.isfinite(x)


def flow_block(source,t,delay,asof):

    deadline=t+delay*60

    if deadline>asof:
        return None

    raw,bars=source
    seq=[]

    for minute in range(t,t+300,60):

        b=bars.get(minute)

        if b is None:
            return None

        if not number(b.get("v")) \
           or b["v"]<0:
            return None

        if not number(b.get("receipt")):
            return None

        if not minute+59<=b["receipt"]<=minute+120:
            return None

        if max(
            minute+60,b["receipt"]
        )>deadline:
            return None

        seq.append(b)

    eligible=[]

    for r in raw.get(t,[]):

        if not all(
            number(r.get(k))
            for k in (
                "t","known","event","received",
                "buy","sell"
            )
        ):
            continue

        if not t<=r["event"]<t+300:
            continue

        if r["received"]>r["known"]:
            continue

        if r["known"]<t+300:
            continue

        if r["known"]>deadline:
            continue

        if r["buy"]<0 or r["sell"]<0:
            continue

        eligible.append(r)

    if not eligible:
        return None

    buckets=[r["rw"] for r in eligible]

    if None in buckets \
       or len(buckets)!=len(set(buckets)):
        return None

    buy=sum(r["buy"] for r in eligible)
    sell=sum(r["sell"] for r in eligible)
    total=buy+sell
    volume=sum(b["v"] for b in seq)
    records=sum(r["records"] or 0 for r in eligible)

    if total<=0 or volume<=0:
        return None

    if records<30:
        return None

    if not .95<=total/volume<=1.05:
        return None

    return buy,sell


def cvd(source,end,minutes,delay,asof):

    blocks=[
        flow_block(source,t,delay,asof)
        for t in range(
            end-minutes*60,end,300
        )
    ]

    if not blocks or any(
        b is None for b in blocks
    ):
        return None

    buy=sum(b[0] for b in blocks)
    sell=sum(b[1] for b in blocks)

    return (buy-sell)/(buy+sell) \
        if buy+sell>0 else None


def flow_features(cut,binance,btc,okx):

    end7=int(cut)//300*300-300
    end10=end7
    end15=int(cut)//300*300-600

    out={}

    for name,source,end,w,d in (
        ("FLOW_BIN_10_CVD_CHANGE_15",
         binance,end10,15,10),

        ("FLOW_BIN_15_CVD_CHANGE_30",
         binance,end15,30,15)
    ):

        current=cvd(source,end,w,d,cut)

        previous=cvd(
            source,end-w*60,w,d,cut
        )

        if current is not None \
           and previous is not None:

            out[name]=current-previous

    value=cvd(binance,end7,60,7,cut)

    if value is not None:
        out["FLOW_BIN_7_CVD_60"]=value

    a=cvd(binance,end7,15,7,cut)
    b=cvd(btc,end7,15,7,cut)

    if a is not None and b is not None:

        out["FLOW_BIN_7_REL_BTC_15"]=a-b

    value=cvd(okx,end7,5,7,cut)

    if value is not None:
        out["FLOW_OKX_7_CVD_5"]=value

    return out
