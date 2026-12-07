"""Descriptive LONG entry quality analysis, fixed exit cohort, no network.
Only features recorded at signal time; thresholds are exploratory.
"""
import argparse,csv,json,math,itertools
from pathlib import Path
from statistics import median
from collections import Counter

GRID={
"btc_return_1h_pct":("<=",[0,.25,.5,.75,1,1.5]),
"btc_return_5m_pct":(">=",[-.5,-.25,0,.1,.2]),
"directional_return_1h_pct":("<=",[1,1.5,2,3,4]),
"market_up_fraction":("<=",[.5,.6,.7,.8,.9]),
"body_fraction":(">=",[.55,.6,.65,.7,.75,.8]),
"volume_ratio":(">=",[1.75,2,2.5,3,4]),
"aggressive_direction_share":(">=",[.60,.62,.65,.7]),
"directional_momentum_5m_pct":(">=",[.2,.4,.6,.8,1]),
"range_atr":("<=",[1.5,2,2.5]),
"directional_distance_from_trend_pct":("<=",[.5,1,1.5,2,3]),
"risk_pct":("<=",[.75,1,1.5,2,2.5]),
"directional_trend_pct":(">=",[0,.1,.25,.5,1]),
"market_median_return_5m_pct":(">=",[-.25,0,.1,.2]),
}
def score(rows):
    ordered=sorted(rows,key=lambda r:(int(r["exit_ms"]),r["symbol"],int(r["signal_ms"])))
    equity=peak=dd=0.
    for _,g in itertools.groupby(ordered,key=lambda r:int(r["exit_ms"])):
        equity+=sum(r["net"] for r in g);peak=max(peak,equity);dd=max(dd,peak-equity)
    w=sum(r["net"]>0 for r in rows);l=sum(r["net"]<0 for r in rows)
    return dict(closed=len(rows),wins=w,losses=l,flat=len(rows)-w-l,tp=sum(r["reason"]=="TP" for r in rows),sl=sum(r["reason"]=="SL" for r in rows),net_r=equity,mean_r=equity/len(rows) if rows else None,win_pct=100*w/len(rows) if rows else None,drawdown_r=dd)
def main():
    p=argparse.ArgumentParser();p.add_argument("--live",type=Path,required=True);p.add_argument("--fixed",type=Path,required=True);p.add_argument("--out",type=Path,required=True);a=p.parse_args()
    report=json.loads((a.fixed/"summary.json").read_text())
    if report["status"]!="COMPLETE" or report["stop_r"]!=1.5 or report["tp_r"]!=1.75 or report["trail"]:raise ValueError("wrong exit cohort")
    feats={}
    for line in (a.live/"events.jsonl").open():
        e=json.loads(line)
        if e["kind"]=="SIGNAL" and e["side"]=="LONG":
            key=(e["symbol"],int(e["minute_ms"]))
            if key in feats:raise ValueError("duplicate signal")
            feats[key]=e["entry_features"]
    rows=[]
    for r in csv.DictReader((a.fixed/"fixed.csv").open()):
        if r["side"]!="LONG":raise ValueError("unexpected side")
        r["net"]=float(r["net_r_before_funding"]);r["features"]=feats[(r["symbol"],int(r["signal_ms"]))];rows.append(r)
    base=score(rows);m=report["fixed"]["metrics"]
    if base["closed"]!=m["closed"] or abs(base["net_r"]-m["net_r_before_funding"])>1e-7:raise ValueError("baseline mismatch")
    cut=(min(int(r["signal_ms"]) for r in rows)+max(int(r["signal_ms"]) for r in rows))//2
    train=[r for r in rows if int(r["signal_ms"])<cut and int(r["exit_ms"])<cut]
    test=[r for r in rows if int(r["signal_ms"])>=cut]
    def match(r,rule):
        key,op,v=rule;x=r["features"].get(key)
        return isinstance(x,(int,float)) and math.isfinite(x) and (x<=v if op=="<=" else x>=v)
    def apply(rs,rules):return [r for r in rs if all(match(r,q) for q in rules)]
    def describe(rules):
        kept=apply(rows,rules);s=score(kept)
        return dict(rules=rules,**s,removed_wins=base["wins"]-s["wins"],removed_losses=base["losses"]-s["losses"],train=score(apply(train,rules)),test=score(apply(test,rules)))
    rules=[(k,op,v) for k,(op,vs) in GRID.items() for v in vs]
    singles=[describe([r]) for r in rules]
    # Rank on early completed outcomes only; holdout is not used for selection.
    def rank(x):return x["train"]["net_r"]
    shortlist=sorted([x for x in singles if x["train"]["closed"]>=30],key=rank,reverse=True)[:15]
    pairs=[describe(x["rules"]+y["rules"]) for x,y in itertools.combinations(shortlist,2) if x["rules"][0][0]!=y["rules"][0][0]]
    candidates=sorted([x for x in singles+pairs if x["train"]["closed"]>=30],key=rank,reverse=True)
    comparison={}
    for k in GRID:
        d={}
        for label,group in (("wins",[r for r in rows if r["net"]>0]),("losses",[r for r in rows if r["net"]<0])):
            vals=[r["features"].get(k) for r in group];vals=[x for x in vals if isinstance(x,(int,float)) and math.isfinite(x)]
            d[label]={"n":len(vals),"median":median(vals) if vals else None}
        comparison[k]=d
    out={"baseline":base,"train_baseline":score(train),"test_baseline":score(test),"split_ms":cut,"purged_crossing_trades":len(rows)-len(train)-len(test),"comparison":comparison,"top_train_ranked":candidates[:12],"limitations":"Descriptive filtering of admitted original signals; overlap retained; no new admission replay. Single 24h period, internal holdout not independent market validation. Missing feature excludes candidate. Funding excluded."}
    a.out.mkdir(parents=True,exist_ok=False)
    (a.out/"summary.json").write_text(json.dumps(out,indent=2,allow_nan=False))
    (a.out/"all_filters.json").write_text(json.dumps(singles+pairs,indent=2,allow_nan=False))
    print(json.dumps(out,indent=2,allow_nan=False))
if __name__=="__main__":main()
