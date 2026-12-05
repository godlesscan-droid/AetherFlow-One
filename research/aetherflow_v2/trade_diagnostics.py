"""Descriptive, noncausal TP/stop analysis. Features frozen before entry."""
from collections import Counter
from statistics import mean, median
import math
from strategy import P, M, atr

def features(h,side,risk,market):
    f=list(h.five);q=list(h.fifteen);b=f[-1]
    a=atr(f[-15:]);trend=mean(x.c for x in q[-4:]);prior=mean(x.c for x in q[-8:-4])
    volume=mean(x.q for x in f[-13:-1])
    return {"signal_price":b.c,"quote_volume_5m":b.q,"trade_count_5m":b.n,
            "volume_ratio":b.q/volume,"aggressive_direction_share":(b.buy if side==1 else b.q-b.buy)/b.q,
            "body_fraction":abs(b.c-b.o)/(b.h-b.l),"range_atr":(b.h-b.l)/a,
            "atr_pct":100*a/b.c,"risk_pct":100*risk/b.c,
            "directional_trend_pct":100*side*(trend/prior-1),
            "directional_distance_from_trend_pct":100*side*(b.c/trend-1),
            "directional_momentum_5m_pct":100*side*(b.c/f[-2].c-1),
            "directional_return_1h_pct":100*side*(b.c/q[-4].o-1),
            "btc_return_5m_pct":market.get("btc_return_5m_pct"),
            "btc_return_1h_pct":market.get("btc_return_1h_pct"),
            "market_up_fraction":market.get("market_up_fraction"),
            "market_median_return_5m_pct":market.get("market_median_return_5m_pct"),
            "market_symbols_ready":market.get("market_symbols_ready")}

def market_context(histories):
    returns=[];btc={}
    for s,h in histories.items():
        if not h.ready():continue
        f=list(h.five);q=list(h.fifteen);b=f[-1]
        v=100*(b.c/f[-2].c-1);returns.append(v)
        if s=="BTCUSDT":btc={"btc_return_5m_pct":v,"btc_return_1h_pct":100*(b.c/q[-4].o-1)}
    return {**btc,"market_symbols_ready":len(returns),"market_up_fraction":sum(x>0 for x in returns)/len(returns) if returns else None,"market_median_return_5m_pct":median(returns) if returns else None}

def group(row):
    if row["tp_steps"]>0:return "TP_REACHED"
    if row["reason"]=="STOP_OR_TRAIL":return "STOP_WITHOUT_TP"
    return "OTHER_NO_TP"

def numeric(rows,key):
    values=[r[key] for r in rows if isinstance(r.get(key),(float,int)) and math.isfinite(r[key])]
    return {"n":len(values),"mean":mean(values) if values else None,"median":median(values) if values else None,"min":min(values) if values else None,"max":max(values) if values else None}

def comparison(rows):
    tp=[r for r in rows if group(r)=="TP_REACHED"];stop=[r for r in rows if group(r)=="STOP_WITHOUT_TP"]
    keys=sorted({k for r in rows for k in r if k.startswith("entry_") and k!="entry_ms"})
    results={}
    for key in keys:
        a,b=numeric(tp,key),numeric(stop,key)
        item={"tp":a,"stop":b}
        if a["n"] and b["n"]:
            item["median_difference_tp_minus_stop"]=a["median"]-b["median"]
            item["ranges_overlap"]=max(a["min"],b["min"])<=min(a["max"],b["max"])
        results[key]=item
    return {"tp_count":len(tp),"stop_count":len(stop),"other_count":len(rows)-len(tp)-len(stop),"features":results,"small_sample":min(len(tp),len(stop))<20}

def diagnose(rows,unresolved):
    rows=[dict(r) for r in rows]
    stops=[]
    for r in rows:
        if r["reason"]!="STOP_OR_TRAIL":continue
        labels=[]
        if r["tp_steps"]:labels.append("TP_THEN_STOP")
        elif r.get("stop_type")=="INITIAL":labels.append("INITIAL_STOP_NO_TP")
        else:labels.append("TRAIL_NO_TP")
        if r.get("gap_stop"):labels.append("OPEN_BEYOND_ACTIVE_STOP")
        if r.get("mfe_r",0)<.25:labels.append("LITTLE_FAVORABLE_MOVEMENT")
        elif r.get("mfe_r",0)<1:labels.append("FAVORABLE_BUT_BELOW_TP1")
        if r.get("duration_minutes",999)<=5:labels.append("EARLY_EXIT_WITHIN_5M")
        if r.get("parts",3)<3:labels.append("PARTIAL_ENTRY")
        s=1 if r["side"]=="LONG" else -1
        btc=r.get("entry_btc_return_5m_pct")
        if btc is not None and s*btc<0:labels.append("BTC_OPPOSED_AT_SIGNAL")
        r["observed_stop_tags"]=labels;stops.append(r)
    return {"method":"descriptive comparisons only; not causal proof or rule changes",
            "closed":len(rows),"unresolved_excluded":len(unresolved),
            "outcomes":dict(Counter(group(r) for r in rows)),
            "stop_tags_nonexclusive":dict(Counter(tag for r in stops for tag in r["observed_stop_tags"])),
            "tp_vs_stop":comparison(rows),"by_side":{s:comparison([r for r in rows if r["side"]==s]) for s in ("LONG","SHORT")},
            "stop_details":stops}
