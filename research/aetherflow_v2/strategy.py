"""Frozen V2 paper research rules. No exchange calls or real execution."""
from dataclasses import dataclass, asdict
from collections import deque
from statistics import mean
import math

M=60000
@dataclass(frozen=True)
class Policy:
    quote_5m_min:float=100000
    trades_5m_min:int=100
    volume_ratio:float=1.5
    long_buy_share:float=.58
    short_buy_share:float=.42
    max_range_atr:float=3.0
    body_fraction:float=.5
    stop_atr:float=1.5
    min_stop_pct:float=.005
    max_stop_pct:float=.03
    max_chase_r:float=.25
    fee:float=.0005
    slippage:float=.0003
    parts:int=3
    max_positions:int=5
    trail_r:float=1.5
    max_hold_min:int=360
    max_delay_ms:int=5000
    pattern_hours:int=12
    pattern_sma_hours:int=20
    touches:int=3
    touch_atr:float=.25
    min_retrace_atr:float=.5
    pattern_break_atr:float=.1

P=Policy()
MODELS=("BASELINE","BASELINE_PLUS_BREAKOUT","BREAKOUT")
@dataclass(frozen=True)
class Bar:
    t:int; o:float; h:float; l:float; c:float; q:float; n:int; buy:float
    @classmethod
    def from_row(cls,r):
        b=cls(int(r[0]),float(r[1]),float(r[2]),float(r[3]),float(r[4]),float(r[7]),int(r[8]),float(r[10]))
        if not all(math.isfinite(x) for x in (b.o,b.h,b.l,b.c,b.q,b.buy)) or not (0<b.l<=min(b.o,b.c)<=max(b.o,b.c)<=b.h and 0<=b.buy<=b.q and b.n>=0):raise ValueError("invalid bar")
        return b

def aggregate(rows):
    return Bar(rows[0].t,rows[0].o,max(b.h for b in rows),min(b.l for b in rows),rows[-1].c,sum(b.q for b in rows),sum(b.n for b in rows),sum(b.buy for b in rows))

class History:
    def __init__(self):
        self.last=None;self.minute=deque(maxlen=60);self.five=deque(maxlen=40);self.fifteen=deque(maxlen=40);self.hour=deque(maxlen=201)
    def reset(self):
        self.last=None
        for q in (self.minute,self.five,self.fifteen,self.hour):q.clear()
    def add(self,b):
        if self.last is not None and b.t!=self.last+M:self.reset()
        self.last=b.t;self.minute.append(b)
        for n,q in ((5,self.five),(15,self.fifteen),(60,self.hour)):
            if (b.t+M)%(n*M)==0 and len(self.minute)>=n:
                rows=list(self.minute)[-n:]
                if rows[0].t==b.t-(n-1)*M:q.append(aggregate(rows))
    def ready(self):return len(self.five)>=15 and len(self.fifteen)>=8 and len(self.hour)>=P.pattern_sma_hours+1

def atr(rows):
    return mean(max(b.h-b.l,abs(b.h-a.c),abs(b.l-a.c)) for a,b in zip(rows[:-1],rows[1:]))

def boundary(prior,side,tolerance,retrace):
    """Extrema from prior hours only; require distinct retreated touches."""
    level=(max(b.h for b in prior) if side==1 else min(b.l for b in prior))
    hits=0;armed=True;last=-100
    for i,b in enumerate(prior):
        edge=b.h if side==1 else b.l
        if armed and i-last>=2 and abs(edge-level)<=tolerance:
            hits+=1;armed=False;last=i
        elif not armed and ((level-b.c>=retrace) if side==1 else (b.c-level>=retrace)):
            armed=True
    return level,hits

def pattern(history,side,p=P):
    hours=list(history.hour);fifteen=list(history.fifteen)
    b=fifteen[-1];prev=fifteen[-2]
    # Exclude any hour overlapping the 15m confirmation candle.
    old=[x for x in hours if x.t+60*M<=b.t]
    if len(old)<p.pattern_sma_hours:return False,{"reason":"warmup"}
    a=atr(old[-13:]);prior=old[-p.pattern_hours:]
    if a<=0:return False,{"reason":"zero_range"}
    level,hits=boundary(prior,side,p.touch_atr*a,p.min_retrace_atr*a)
    sma=mean(x.c for x in old[-p.pattern_sma_hours:])
    strength=side*(b.c-b.o)>=.5*a and side*(b.c-level)>=p.pattern_break_atr*a
    crossed=side*(prev.c-level)<=0 and side*(b.c-level)>0
    ok=hits>=p.touches and crossed and strength and side*(b.c-sma)>0 and side*(b.c-level)<=a
    return ok,{"level":level,"touches":hits,"sma20h":sma,"atr1h":a,"crossed":crossed}

def decide(history,p=P):
    """SCOUT supplies verified complete bars; RUG/BUNDLE/WHALES/HEAT are proxies."""
    if not history.ready():return None
    f=list(history.five);q=list(history.fifteen);b=f[-1];a=atr(f[-15:])
    if a<=0:return None
    prior=f[-13:-1];volume=mean(x.q for x in prior)
    if volume<=0 or b.q<=0:return None
    trend=mean(x.c for x in q[-4:]);oldtrend=mean(x.c for x in q[-8:-4])
    risk=max(p.min_stop_pct*b.c,p.stop_atr*a)
    rug=b.q>=p.quote_5m_min and b.n>=p.trades_5m_min and risk<=p.max_stop_pct*b.c
    bundle=b.h>b.l and b.h-b.l<=p.max_range_atr*a and abs(b.c-b.o)/(b.h-b.l)>=p.body_fraction
    out={}
    for side in (1,-1):
        whales=b.buy/b.q>=p.long_buy_share if side==1 else b.buy/b.q<=p.short_buy_share
        heat=b.q>=p.volume_ratio*volume and side*(b.c-b.o)>0 and side*(b.c-f[-2].c)>0
        direction=side*(b.c-trend)>0 and side*(trend-oldtrend)>0
        # Independent direction rules; no inversion of another model's output.
        baseline=rug and bundle and whales and heat and direction
        pat,details=pattern(history,side,p) if (b.t+5*M)%(15*M)==0 else (False,{"reason":"not_15m_close"})
        # Standalone pattern has same executable liquidity / risk and candle integrity gates.
        out[side]={"RUG":rug,"BUNDLE":bundle,"WHALES":whales,"HEAT":heat,"trend":direction,"pattern":pat,"pattern_detail":details,"risk":risk,"signal_price":b.c,
                   "BASELINE":baseline,"BASELINE_PLUS_BREAKOUT":baseline and pat,"BREAKOUT":rug and bundle and pat}
    return out

@dataclass
class Position:
    symbol:str; side:int; signal_t:int; signal_price:float; risk:float; due:int
    qty:float=0.;cost:float=0.;pnl:float=0.;fees:float=0.;parts:int=0;entered:int=0
    remaining:float=0.;stop:float=0.;best:float=0.;tiers:int=0;entry_done:bool=False
    @property
    def avg(self):return self.cost/self.qty if self.qty else 0.
    def fill(self,b,p=P):
        if self.entry_done or self.parts>=p.parts:return
        if abs(b.o-self.signal_price)>p.max_chase_r*self.risk:
            self.entry_done=True;return
        price=b.o*(1+self.side*p.slippage);qty=1/(p.parts*self.risk)
        self.qty+=qty;self.remaining+=qty;self.cost+=qty*price;self.fees+=qty*price*p.fee;self.parts+=1
        if self.parts==1:self.entered=b.t;self.best=price;self.stop=price-self.side*self.risk
        else:self.stop=(max(self.stop,self.avg-self.risk) if self.side==1 else min(self.stop,self.avg+self.risk))
        if self.parts==p.parts:self.entry_done=True
    def sell(self,qty,price,p=P):
        qty=min(qty,self.remaining);price*=1-self.side*p.slippage
        self.pnl+=self.side*qty*(price-self.avg);self.fees+=qty*price*p.fee;self.remaining-=qty
    def targets(self):
        return [self.avg+self.side*self.risk*i for i in (1,2,3)]
    def step(self,b,p=P):
        """Only prior-bar trail is active. Ambiguous stop/target order stays unresolved."""
        if not self.qty:return None
        if self.side*(b.o-self.stop)<=0:
            self.sell(self.remaining,b.o,p);return "STOP_OR_TRAIL"
        if b.t-self.entered>=p.max_hold_min*M:
            self.sell(self.remaining,b.o,p);return "TIME_EXIT"
        # Targets reached during partial entry freeze further additions. No target
        # execution until entry is frozen, so quantities cannot change after a partial sale.
        targets=self.targets()
        favorable=b.h if self.side==1 else b.l;adverse=b.l if self.side==1 else b.h
        hit=any(self.side*(favorable-x)>=0 for x in targets[self.tiers:])
        if hit:self.entry_done=True
        stophit=self.side*(adverse-self.stop)<=0
        if stophit and hit:return "AMBIGUOUS"
        if stophit:
            self.sell(self.remaining,self.stop,p);return "STOP_OR_TRAIL"
        if self.entry_done:
            while self.tiers<3 and self.side*(favorable-targets[self.tiers])>=0:
                self.sell(self.qty*.25,targets[self.tiers],p);self.tiers+=1
        self.best=max(self.best,favorable) if self.side==1 else min(self.best,favorable)
        if self.entry_done:
            trail=self.best-self.side*p.trail_r*self.risk
            self.stop=max(self.stop,trail) if self.side==1 else min(self.stop,trail)
        return None
    def result(self,reason,t):
        return {"symbol":self.symbol,"side":"LONG" if self.side==1 else "SHORT","signal_ms":self.signal_t,"entry_ms":self.entered,"exit_ms":t,"parts":self.parts,"tp_steps":self.tiers,"reason":reason,"gross_r":self.pnl,"fees_r":self.fees,"net_r_before_funding":self.pnl-self.fees,"risk_allocated_r":self.parts/P.parts}
