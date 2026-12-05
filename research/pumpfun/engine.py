"""Seven-role, fail-closed PAPER research. No wallet, signer or transaction sender."""
from __future__ import annotations
import argparse, asyncio, json, math, re, sqlite3
from dataclasses import dataclass, field, asdict
from pathlib import Path

MINT=re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
def number(v):
    return type(v) in (int,float) and math.isfinite(v) and v>=0
def pct(v): return number(v) and v<=100
def gate(ok,reason): return {"status":"GO" if ok else "NO","reason":reason}
def unknown(reason):return {"status":"UNKNOWN","reason":reason}
@dataclass(frozen=True)
class Policy:
    # Research hypotheses, not proven settings or investment recommendations.
    lp_min:float=95
    sniper_max:float=20
    bundle_max:float=20
    smart_min:int=3
    heat_ratio:float=3
    heat_min_usd:float=1000
    top10_max:float=35
    dev_max:float=5
    tax_max:float=2
    lp_drop:float=5
    stop_pct:float=.10
    trail_pct:float=.15
    budget:float=10
    fee:float=.01
    risk_interval:float=2
    evidence_age:float=2
    max_positions:int=3
    entry_parts:int=3
    entry_window:float=10
    tiers:tuple=((.25,.25),(.50,.25),(1.,.25))
    def __post_init__(self):
        if not (0<self.budget and 0<=self.fee<1 and 0<self.stop_pct<1 and 0<self.trail_pct<1 and self.entry_parts>=1 and self.max_positions>=1 and 0<self.evidence_age and 0<self.risk_interval and self.entry_window>0):
            raise ValueError("invalid research policy")
        if sum(f for _,f in self.tiers)>1 or any(t<=0 or f<=0 for t,f in self.tiers):
            raise ValueError("invalid tiers")

def fresh(e,now,p):
    return isinstance(e,dict) and isinstance(e.get("source"),str) and bool(e["source"].strip()) and number(e.get("observed_at")) and 0<=now-e["observed_at"]<=p.evidence_age

def rug(e,now,p):
    if not fresh(e,now,p):return unknown("rug evidence missing/stale")
    for k in ("mint_revoked","freeze_revoked","sell_sim_ok"):
        if type(e.get(k)) is not bool:return unknown("missing "+k)
        if not e[k]:return gate(False,k)
    if not pct(e.get("lp_locked_pct")) or not pct(e.get("sell_tax_pct")):return unknown("LP or tax unknown")
    # Bonding curve is not an LP lock; do not conflate the two.
    if e.get("stage")!="graduated":return unknown("verified graduated pool required")
    if e["lp_locked_pct"]<p.lp_min:return gate(False,"LP lock")
    if e["sell_tax_pct"]>p.tax_max:return gate(False,"sell tax")
    return gate(True,"rug passed")

def bundle(e,now,p):
    if not fresh(e,now,p) or not all(pct(e.get(k)) for k in ("sniper_pct","bundle_pct")):return unknown("bundle attribution missing/stale")
    return gate(e["sniper_pct"]<p.sniper_max and e["bundle_pct"]<p.bundle_max,"sniper/bundle threshold")

def whales(e,now,p):
    if not fresh(e,now,p) or not isinstance(e.get("smart_wallet_ids"),list) or not all(isinstance(x,str) and MINT.fullmatch(x) for x in e["smart_wallet_ids"]) or e.get("point_in_time_scored") is not True:return unknown("point-in-time wallet evidence missing")
    return gate(len(set(e["smart_wallet_ids"]))>=p.smart_min,"unique smart wallets")

def heat(e,now,p):
    if not fresh(e,now,p) or e.get("wash_filtered") is not True or not all(number(e.get(k)) for k in ("volume_5m","prior_volume_5m")):return unknown("wash-filtered volume unavailable")
    if e["prior_volume_5m"]<=0:return unknown("no prior comparable volume")
    return gate(e["volume_5m"]>=p.heat_min_usd and e["volume_5m"]>=p.heat_ratio*e["prior_volume_5m"],"5m volume")

async def chief(row,p):
    now=row["ts"]
    tasks=[("RUG",rug),("BUNDLE",bundle),("WHALES",whales),("HEAT",heat)]
    results=await asyncio.gather(*(asyncio.to_thread(fn,row.get(name.lower()),now,p) for name,fn in tasks))
    return dict(zip([n for n,_ in tasks],results))

@dataclass
class Position:
    mint:str
    started:float
    remaining:float=0
    bought:float=0
    cost:float=0
    proceeds:float=0
    parts:int=0
    high:float=0
    initial_lp:float=0
    tier_done:list=field(default_factory=list)
    pending:str=""
    last_risk:float=0
    last_fill:float=-1
    stopped_entry:bool=False
    @property
    def avg(self):return self.cost/self.bought if self.bought else 0

class Desk:
    def __init__(self,db,p=Policy(),cash=103.):
        if not number(cash) or cash==0:raise ValueError("positive virtual cash required")
        self.db=db;self.p=p;self.cash=cash;self.initial=cash
        self.positions={};self.last_ts=-1;self.closed=[];self.seen=set();self.retired=set()
        db.execute("CREATE TABLE IF NOT EXISTS journal(seq INTEGER PRIMARY KEY,ts REAL,role TEXT,mint TEXT,event TEXT,payload TEXT)")
        if db.execute("SELECT COUNT(*) FROM journal").fetchone()[0]:raise ValueError("use a fresh journal for each replay")
    def log(self,row,role,event,**payload):
        self.db.execute("INSERT INTO journal(ts,role,mint,event,payload) VALUES(?,?,?,?,?)",(row["ts"],role,row["mint"],event,json.dumps(payload,allow_nan=False)));self.db.commit()
    def quote(self,row,key):
        e=row.get("quote")
        # Input prices are assumed to be size-specific executable quotes in USD/unit.
        # Merely a price chart or indicative mid-price is not sufficient.
        if not fresh(e,row["ts"],self.p) or e.get("size_specific") is not True:return None
        x=e.get(key)
        capacity=e.get("buy_capacity_usd" if key=="buy" else "sell_capacity_tokens")
        return x if number(x) and x>0 and number(capacity) and capacity>0 else None
    def risks(self,row,pos):
        e=row.get("risk");p=self.p
        if not fresh(e,row["ts"],p) or not all(pct(e.get(k)) for k in ("lp_locked_pct","top10_pct","dev_pct","sell_tax_pct")):return "RISK_UNKNOWN"
        if e["lp_locked_pct"]<p.lp_min or pos.initial_lp-e["lp_locked_pct"]>=p.lp_drop:return "LP_RISK"
        if e["top10_pct"]>p.top10_max:return "TOP10_RISK"
        if e["dev_pct"]>p.dev_max:return "DEV_RISK"
        if e["sell_tax_pct"]>p.tax_max:return "TAX_RISK"
        if e.get("sell_sim_ok") is not True:return "SELL_SIM_UNKNOWN_OR_FAILED"
        return ""
    def sell(self,row,pos,qty,reason,price):
        qty=min(qty,pos.remaining,row["quote"]["sell_capacity_tokens"])
        if qty<=0:return False
        net=qty*price*(1-self.p.fee);self.cash+=net;pos.proceeds+=net;pos.remaining-=qty
        self.log(row,"EXIT","PAPER_SELL",reason=reason,qty=qty,price=price,net=net)
        row["quote"]["sell_capacity_tokens"]-=qty
        if pos.remaining<=max(1e-12,pos.bought*1e-10):
            pnl=pos.proceeds-pos.cost;self.closed.append({"mint":pos.mint,"pnl":pnl,"cost":pos.cost,"reason":reason})
            self.log(row,"EXIT","CLOSED",pnl=pnl,reason=reason);del self.positions[pos.mint];self.retired.add(pos.mint)
        return True
    async def tick(self,row):
        row=dict(row)
        if isinstance(row.get("quote"),dict):row["quote"]=dict(row["quote"])
        t=row.get("ts");mint=row.get("mint")
        if not number(t) or t<self.last_ts or not isinstance(mint,str) or not MINT.fullmatch(mint):raise ValueError("invalid or out-of-order event")
        self.last_ts=t
        if row.get("event")=="launch":
            if mint not in self.seen:self.log(row,"SCOUT","DISCOVERED");self.seen.add(mint)
            return
        if row.get("event")!="snapshot" or mint not in self.seen:raise ValueError("snapshot without preceding launch")
        p=self.p;pos=self.positions.get(mint);price=self.quote(row,"sell")
        if pos:
            # A missed poll is evidence loss, not a guaranteed successful exit.
            if t-pos.last_risk>p.risk_interval+1e-6:pos.pending=pos.pending or "RISK_POLL_GAP"
            pos.last_risk=t
            pos.pending=pos.pending or self.risks(row,pos)
            self.log(row,"EXIT","RISK_CHECK",reason=pos.pending or "CLEAR")
            if price:
                pos.high=max(pos.high,price)
                if price<=pos.avg*(1-p.stop_pct):pos.pending=pos.pending or "STOP"
                if price<=pos.high*(1-p.trail_pct):pos.pending=pos.pending or "TRAIL"
            if pos.pending:
                pos.stopped_entry=True
                if price and fresh(row.get("risk"),t,p) and row["risk"].get("sell_sim_ok") is True:
                    self.sell(row,pos,pos.remaining,pos.pending,price)
                else:self.log(row,"EXIT","EXIT_PENDING",reason=pos.pending)
                return
            if price and (pos.parts==p.entry_parts or pos.stopped_entry or t-pos.started>p.entry_window):
                for i,(gain,frac) in enumerate(p.tiers):
                    if i not in pos.tier_done and price>=pos.avg*(1+gain):
                        desired=min(pos.remaining,pos.bought*frac)
                        if row["quote"]["sell_capacity_tokens"]<desired:break
                        if self.sell(row,pos,desired,"TP_"+str(i+1),price):pos.tier_done.append(i)
                        if mint not in self.positions:return
        decisions=await chief(row,p)
        for role,decision in decisions.items():self.log(row,role,"GATE",**decision)
        self.log(row,"CHIEF","GATES",**decisions)
        all_go=all(v["status"]=="GO" for v in decisions.values())
        if pos and not all_go:pos.stopped_entry=True
        if not all_go or mint in self.retired:return
        if pos and (pos.stopped_entry or pos.parts>=p.entry_parts or t<=pos.last_fill or t-pos.started>p.entry_window):return
        if not pos and len(self.positions)>=p.max_positions:return
        buy=self.quote(row,"buy")
        # Need current sell-side quote and risk evidence before any paper allocation.
        if not buy or not price:return
        if not pos:
            trial=Position(mint,t,initial_lp=row["rug"]["lp_locked_pct"],last_risk=t)
            if self.risks(row,trial):return
            pos=trial
        spend=p.budget/p.entry_parts
        if self.cash<spend or row["quote"]["buy_capacity_usd"]<spend:return
        qty=spend*(1-p.fee)/buy
        self.cash-=spend;pos.cost+=spend;pos.remaining+=qty;pos.bought+=qty;pos.parts+=1;pos.last_fill=t;pos.high=max(pos.high,price)
        self.positions[mint]=pos
        self.log(row,"CHIEF","PAPER_BUY",qty=qty,price=buy,spend=spend,part=pos.parts)
    def report(self):
        return {"mode":"paper_replay","virtual_initial":self.initial,"virtual_cash":self.cash,"closed":len(self.closed),"wins":sum(x["pnl"]>0 for x in self.closed),"losses":sum(x["pnl"]<0 for x in self.closed),"flat":sum(x["pnl"]==0 for x in self.closed),"realized_pnl":sum(x["pnl"] for x in self.closed),"open_positions":[asdict(x) for x in self.positions.values()],"discovered":len(self.seen),"trades":self.closed,"live_orders":0}

async def replay(source,db_path,cash):
    with sqlite3.connect(db_path) as db:
        desk=Desk(db,cash=cash)
        with open(source,encoding="utf-8") as f:
            for line in f:
                if line.strip():await desk.tick(json.loads(line))
        return desk.report()

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--input",required=True);p.add_argument("--journal",required=True);p.add_argument("--report",required=True);p.add_argument("--cash",type=float,default=103.);a=p.parse_args()
    result=asyncio.run(replay(a.input,a.journal,a.cash));Path(a.report).write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
if __name__=="__main__":main()
