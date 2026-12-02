import copy, fcntl, json, math, sys, time
from collections import Counter
from statistics import mean
from pathlib import Path
import six_portfolios as core

DATA=core.DATA
STATE=DATA/'matrix-research.json'
VERSION='matrix-opportunity-v1'
METHODS=('RINNG','FIXED','ATR15','HYBRID')
PRIMARY=tuple(f'{m}-{k}' for k in METHODS for m in core.MODELS)
SECONDARY=tuple(f'{m}-{k}-TP2' for k in METHODS[1:] for m in core.MODELS)
MODELS=PRIMARY+SECONDARY
# New cohorts use every subset of the six approved rules. The legacy
# model identifiers and state remain untouched.
RULES=('CHOP','BODY','CHASE','LOCK15','CHANDELIER','COOLDOWN')
BITS={name:1<<i for i,name in enumerate(RULES)}
NAMED={0:'S0',3:'S1',7:'S2',15:'S3',23:'S4',39:'S5'}
MASK_NAME={i:NAMED.get(i,f'F{i:02d}') for i in range(64)}
NAME_MASK={v:k for k,v in MASK_NAME.items()}
VARIANTS=('RINNG','FIXED','FIXED-TP2','ATR15','ATR15-TP2','HYBRID','HYBRID-TP2','FIXED_ORIGTP','ATR15_ORIGTP','HYBRID_ORIGTP')
FULL_KEYS=tuple(f'{MASK_NAME[i]}-{v}' for i in range(64) for v in VARIANTS)
NEW_COHORT='v3-full-no-timeout'
HORIZON=3600
FOLLOW=14400
FILTERS={'CHOP','BODY','CHASE','COOLDOWN'}

def new_state(start):
    return dict(version=VERSION,started=start,cursor=start,plans={},pending=[],groups={},used={},cooldowns={},counts={})

def count(s,k,n=1):
    s['counts'][k]=s['counts'].get(k,0)+n

def group_keys_by_side(groups):
    lanes = {'short': [], 'long': []}
    for key, group in groups.items():
        side = group.get('side')
        if side in lanes:
            lanes[side].append(key)
    return lanes


def save(s):
    s['group_keys_by_side'] = group_keys_by_side(s['groups'])
    tmp=STATE.with_suffix('.tmp')
    tmp.write_text(json.dumps(s,allow_nan=False,separators=(',',':')))
    tmp.replace(STATE)

def context15(symbol,cut):
    import polars as pl
    try:
        end=cut//900*900; start=end-900*100
        rows=pl.read_parquet(DATA/'rinng_history'/'binance'/symbol/'5m.parquet').select('open_time','high','low','close').to_dicts()
        points={core.ts(x['open_time']):x for x in rows if start<=core.ts(x['open_time'])<end}
        bars=[]
        for t in range(start,end,900):
            group=[points.get(t+j*300) for j in range(3)]
            if not all(group): return None
            vals=[float(x[k]) for x in group for k in ('high','low','close')]
            if not all(math.isfinite(x) and x>0 for x in vals): return None
            if any(not float(x['low'])<=float(x['close'])<=float(x['high']) for x in group): return None
            bars.append(dict(h=max(float(x['high']) for x in group),l=min(float(x['low']) for x in group),c=float(group[-1]['close'])))
        tr=[max(b['h']-b['l'],abs(b['h']-a['c']),abs(b['l']-a['c'])) for a,b in zip(bars,bars[1:])]
        atr=sum(tr[:14])/14
        for v in tr[14:]: atr=(atr*13+v)/14
        ref=bars[-1]['c']
        if not math.isfinite(atr) or atr<=0: return None
        return dict(atr_pct=100*atr/ref,ref=ref,low8=min(x['l'] for x in bars[-8:]),high8=max(x['h'] for x in bars[-8:]),cutoff=end)
    except (OSError,ValueError,KeyError,TypeError,ArithmeticError,pl.exceptions.PolarsError): return None

def levels(c,e,method,ctx):
    sign=c['sign']
    if method=='RINNG': return (c['stop'],c['target'],None),None
    if method=='FIXED': pct=1.
    else:
        if ctx is None: return None,'MISSING_ATR'
        atr=ctx['atr_pct']; pct=max(1.,1.5*atr)
        if method=='HYBRID':
            ref=ctx['ref']; struct=100*(ref-ctx['low8'] if sign>0 else ctx['high8']-ref)/ref+.25*atr
            pct=max(pct,struct)
        if pct>3.: return None,'STOP_ABOVE_3PCT'
    d=pct/100
    return (e*(1-sign*d),e*(1+sign*2*d),e*(1+sign*4*d)),None

def warm(p,t,points):
    # At entry, the t-120 candle has exhausted its receipt allowance.
    bars=[points.get(i) for i in range(t-7260,t-60,60)]
    if not all(bars): return False
    trs=[max(b['h']-b['l'],abs(b['h']-a['c']),abs(b['l']-a['c'])) for a,b in zip(bars,bars[1:])]
    atr=sum(trs[:22])/22
    for v in trs[22:]: atr=(21*atr+v)/22
    if not math.isfinite(atr) or atr<=0: return False
    p.update(atr=atr,prev=bars[-1]['c'],highs=[b['h'] for b in bars[-22:]],lows=[b['l'] for b in bars[-22:]])
    return True

def open_group_legacy(s,c,raw,t,warm_points):
    p=core.position(c,raw,500.,t)
    if p is None: count(s,'RINNG_ADMISSION_REJECT'); return None
    e=p['entry']; ctx=c.get('context15')
    g=dict(symbol=c['symbol'],side=c['side'],tag=c['tag'],opened=t,entry=e,chop=c['chop'],body=c['body'],chase_pct=c['sign']*(raw/c['ref']-1)*100,context15=ctx,models={})
    for key in MODELS:
        m,method,*tail=key.split('-')
        lv,err=levels(c,e,method,ctx)
        if err:
            g['models'][key]=dict(status='UNKNOWN' if err=='MISSING_ATR' else 'INELIGIBLE',reason=err); continue
        stop,tp1,tp2=lv; target=tp2 if tail else tp1
        # First-target risk eligibility is common to both target variants.
        pos=core.position(dict(c,stop=stop,target=tp1),raw,500.,t)
        if pos is None:
            g['models'][key]=dict(status='INELIGIBLE',reason='RISK_REJECT'); continue
        pos['target']=target
        r=dict(stop=stop,target=target,qty=pos['qty'],risk_budget=pos['risk_budget'])
        reason=core.filter_reason(m,c,raw,{'cooldowns':s['cooldowns'].setdefault(key,{})},t)
        if reason: r.update(status='BLOCK' if reason in FILTERS else 'UNKNOWN',reason=reason)
        elif m=='S4' and not warm(pos,t,warm_points): r.update(status='UNKNOWN',reason='ATR_WARMUP_MISSING')
        else: r.update(status='OPEN',position=pos,mfe=0.,mae=0.,exit_candle_partial=False)
        g['models'][key]=r
    g['confirmation_mode']=c.get('confirmation_mode')
    g['confirming_venues']=c.get('confirming_venues',[])
    s['groups'][c['opportunity']]=g
    s['used'][c['tag']]=c['expires']
    count(s,'ADMITTED'); return g

def is_new(g): return g.get('cohort')==NEW_COHORT

def mask_for(key): return NAME_MASK[key.split('-',1)[0]]

def cool_key(key): return 'v3:'+key

def rule_reason(mask,c,raw,cooldowns,t):
    if mask&BITS['CHOP']:
        if c['chop'] is None: return 'CHOP_DATA_MISSING'
        if c['chop']>=61.8: return 'CHOP'
    if mask&BITS['BODY'] and c['body']<.25: return 'BODY'
    if mask&BITS['CHASE'] and c['sign']*(raw/c['ref']-1)*100>=.20: return 'CHASE'
    if mask&BITS['COOLDOWN'] and t<cooldowns.get(c['symbol']+':'+c['side'],0): return 'COOLDOWN'
    return None

INDEPENDENT_POLICY='independent-risk-common-opportunity-v1'

def independent(s,t):
    return t>=s.get('independent_from',10**20) and t>=s.get('v3_from',10**20)

def open_group(s,c,raw,t,warm_points):
    if t<s.get('v3_from',10**20): return open_group_legacy(s,c,raw,t,warm_points)
    separate=independent(s,t)
    p=core.position(c,raw,500.,t)
    if not separate and p is None: count(s,'RINNG_ADMISSION_REJECT'); return None
    if separate and p is None: count(s,'NATIVE_RISK_REJECT_INDEPENDENT')
    e=raw*(1+c['sign']*core.SLIP) if separate else p['entry']
    if not math.isfinite(e) or e<=0: count(s,'INVALID_COMMON_ENTRY'); return None
    ctx=c.get('context15')
    g=dict(cohort=NEW_COHORT,symbol=c['symbol'],side=c['side'],tag=c['tag'],opened=t,entry=e,chop=c['chop'],body=c['body'],chase_pct=c['sign']*(raw/c['ref']-1)*100,context15=ctx,models={})
    if separate:
        g['admission_policy']=INDEPENDENT_POLICY
        g['entry_expires_at']=min(c['expires'], c.get('superseded',c['expires']))
    # Reuse position calculations and the warmup from the SAME candle series.
    # No additional exchange fetches per model.
    warm_template={}
    warm_ok=warm(warm_template,t,warm_points)
    for v in VARIANTS:
        method=v.removesuffix('-TP2').removesuffix('_ORIGTP')
        lv,err=levels(c,e,method,ctx)
        if err:
            for i in range(64): g['models'][f'{MASK_NAME[i]}-{v}']=dict(status='UNKNOWN' if err=='MISSING_ATR' else 'INELIGIBLE',reason=err)
            continue
        stop,tp1,tp2=lv
        if v.endswith('_ORIGTP'): tp1=c['target']
        target=tp2 if v.endswith('-TP2') else tp1
        pos=core.position(dict(c,stop=stop,target=tp1),raw,500.,t)
        if pos is None:
            for i in range(64): g['models'][f'{MASK_NAME[i]}-{v}']=dict(status='INELIGIBLE',reason='RISK_REJECT',stop=stop,target=target)
            continue
        pos['target']=target
        # Only runtime fields needed by exit_bar/advance/close are retained.
        pos={k:pos[k] for k in ('sign','entry','qty','risk_budget','risk_distance','stop','target','level','activated','last_mark','atr','prev','highs','lows')}
        for i in range(64):
            key=f'{MASK_NAME[i]}-{v}'
            r=dict(stop=stop,target=target,qty=pos['qty'],risk_budget=pos['risk_budget'])
            reason=rule_reason(i,c,raw,s['cooldowns'].get(cool_key(key),{}),t)
            if reason: r.update(status='BLOCK' if reason in FILTERS else 'UNKNOWN',reason=reason)
            elif i&BITS['CHANDELIER'] and not warm_ok: r.update(status='UNKNOWN',reason='ATR_WARMUP_MISSING')
            else:
                q=copy.deepcopy(pos)
                if i&BITS['CHANDELIER']: q.update(copy.deepcopy(warm_template))
                r.update(status='OPEN',position=q,mfe=0.,mae=0.,exit_candle_partial=False)
            g['models'][key]=r
    g['confirmation_mode']=c.get('confirmation_mode')
    g['confirming_venues']=c.get('confirming_venues',[])
    s['groups'][c['opportunity']]=g
    if separate and not any(r['status']=='OPEN' for r in g['models'].values()):
        count(s,'ALL_MODELS_NO_ENTRY'); return g
    s['used'][c['tag']]=c['expires']
    count(s,'ADMITTED'); return g

def excursions(r,p,prices):
    moves=[p['sign']*(v/p['entry']-1)*100 for v in prices]
    r['mfe']=max(r['mfe'],*moves)
    r['mae']=max(r['mae'],*(-v for v in moves))

def close(s,g,m,r,p,res,t):
    reason,price,ambiguous=res
    pnl=p['qty']*(p['sign']*(price-p['entry'])-core.FEE*(price+p['entry']))
    r.update(status='CLOSED',reason=reason,exit=price,closed=t,pnl=pnl,ambiguous=ambiguous,activated=p['activated'])
    r.pop('position')
    if reason=='SL':
        r['follow']=dict(status='PENDING',end=t+FOLLOW,bars=0,target_reached=False,entry_revisited=False)
        if is_new(g):
            if mask_for(m)&BITS['COOLDOWN']:
                s['cooldowns'].setdefault(cool_key(m),{})[g['symbol']+':'+g['side']]=t+900
        elif m.startswith('S5-'): s['cooldowns'].setdefault(m,{})[g['symbol']+':'+g['side']]=t+900

def advance(s,g,m,r,b,t,prev=None):
    p=r['position']; end=t+60
    if b is None:
        r.update(status='UNKNOWN',reason='POSITION_CANDLE_GAP',at=t)
        r.pop('position'); return
    if not is_new(g) and t>=g['opened']+HORIZON:
        excursions(r,p,[b['o']]); r['exit_candle_partial']=True
        close(s,g,m,r,p,('TIMEOUT',b['o']*(1-p['sign']*core.SLIP),False),t); return
    model=m.split('-')[0]
    mask=mask_for(m) if is_new(g) else 0
    ce=bool(mask&BITS['CHANDELIER']) if is_new(g) else model=='S4'
    lock=bool(mask&BITS['LOCK15']) if is_new(g) else model=='S3'
    if ce and t==g['opened']:
        if prev is None:
            r.update(status='UNKNOWN',reason='ATR_PRE_ENTRY_GAP'); r.pop('position'); return
        tr=max(prev['h']-prev['l'],abs(prev['h']-p['prev']),abs(prev['l']-p['prev']))
        p['atr']=(21*p['atr']+tr)/22; p['prev']=prev['c']; p['highs']=(p['highs']+[prev['h']])[-22:]; p['lows']=(p['lows']+[prev['l']])[-22:]
    change=p.setdefault('changes',{}).pop(str(t),None)
    if change:
        p['level']=max(p['level'],change['level']) if p['sign']>0 else min(p['level'],change['level'])
        if change['exit']:
            excursions(r,p,[b['o']]); r['exit_candle_partial']=True
            close(s,g,m,r,p,('PROTECTED_EXIT',b['o']*(1-p['sign']*core.SLIP),False),end); return
    old=p['level']
    res=core.exit_bar(p,b,'S4' if ce else 'S3' if lock else 'S0')
    if res is None and ce and lock and p['activated']:
        candidate=p['entry']+p['sign']*.5*p['risk_distance']
        if p['sign']*(b['c']-candidate)<=0:
            p['exit_next']=True
        else:
            p['level']=max(p['level'],candidate) if p['sign']>0 else min(p['level'],candidate)
    if res is not None:
        # Opposite extreme on the exit minute could occur after exit. Do not count it.
        raw=res[1]/(1-p['sign']*core.SLIP)
        excursions(r,p,[b['o'],raw]); r['exit_candle_partial']=True
        close(s,g,m,r,p,res,end); return
    excursions(r,p,[b['h'],b['l']])
    nxt=p['level']; force=p.pop('exit_next',False); p['level']=old
    if nxt!=old or force:
        p['changes'][str(t+120)]={'level':nxt,'exit':force}

def follow(g,r,b,t):
    f=r.get('follow')
    if not f or f['status']!='PENDING' or t<r['closed']: return
    if b is None: f['status']='INCOMPLETE'; return
    sign=1 if g['side']=='long' else -1; extreme=b['h'] if sign>0 else b['l']
    f['target_reached']|=sign*(extreme-r['target'])>=0
    f['entry_revisited']|=sign*(extreme-g['entry'])>=0
    f['bars']+=1
    if t+60>=f['end']: f['status']='COMPLETE'

def cycle(s,t):
    end=t+60
    due=[p for p in s['pending'] if p['due']==t and t<p['expires'] and t<p.get('superseded',10**20)]
    s['pending']=[p for p in s['pending'] if p['due']>t]
    plans=[p for p in s['plans'].values() if p['seen']<=end+60 and p['start']<end and end+60<min(p['expires'],p.get('superseded',10**20))] if end%300==0 else []
    active=[g for g in s['groups'].values() if any(r['status']=='OPEN' or r.get('follow',{}).get('status')=='PENDING' for r in g['models'].values())]
    separate = independent(s, t)
    def position_key(candidate):
        return (candidate['symbol'], candidate['side']) if separate else candidate['symbol']
    busy={position_key(g) for g in active if any(r['status']=='OPEN' for r in g['models'].values())}
    symbols={p['symbol'] for p in due+plans}|{g['symbol'] for g in active}
    start=min([t-60]+[p['start'] for p in plans])
    market=core.load_bars(symbols,start,end)
    eligible=[]
    for c in sorted(due,key=lambda p:(p['symbol'],p['tag'])):
        if c['tag'] in s['used']: continue
        if position_key(c) in busy:
            count(s,'DUPLICATE_ACTIVE_SYMBOL'); continue
        b=market.get(c['symbol'],{}).get(t)
        if b is None: count(s,'ENTRY_DATA_GAP'); continue
        if not separate and core.position(c,b['o'],500.,t) is None:
            count(s,'RISK_REJECT'); continue
        eligible.append((c,b['o']))
        if not separate: busy.add(position_key(c))
    warm_symbols={c['symbol'] for c,raw in eligible if t>=s.get('v3_from',10**20) or core.filter_reason('S4',c,raw,{'cooldowns':{}},t) is None}
    warm_data=core.load_bars(warm_symbols,t-7260,t-60) if warm_symbols else {}
    for c,raw in eligible:
        if separate:
            if c['tag'] in s['used'] or c['opportunity'] in s['groups']: continue
            if position_key(c) in busy:
                count(s,'DUPLICATE_ACTIVE_SYMBOL'); continue
        g=open_group(s,c,raw,t,warm_data.get(c['symbol'],{}))
        if g:
            active.append(g)
            if separate and any(r['status']=='OPEN' for r in g['models'].values()): busy.add(position_key(c))
    for g in active:
        b=market.get(g['symbol'],{}).get(t)
        for m,r in g['models'].items():
            if r['status']=='OPEN': advance(s,g,m,r,b,t,market.get(g['symbol'],{}).get(t-60))
            else: follow(g,r,b,t)
    for p in plans:
        if p['tag'] in s['used']: continue
        points=market.get(p['symbol'],{})
        if any(t0 not in points for t0 in range(p['start'],end,60)):
            count(s,'SIGNAL_DATA_GAP'); continue
        c=core.signal(p,points,end)
        if c: s['pending'].append(c); count(s,'SIGNALS')
    s['plans']={k:p for k,p in s['plans'].items() if min(p['expires'],p.get('superseded',10**20))>end}
    s['used']={k:v for k,v in s['used'].items() if v>end}
    for k,v in s['cooldowns'].items(): s['cooldowns'][k]={sym:ts for sym,ts in v.items() if ts>end}
    s['cursor']=end

def valid(r): return r['status']=='CLOSED' and not r['ambiguous']
def ratios(g,r): return r['mfe']/abs(r['target']/g['entry']-1),r['mae']/abs(r['stop']/g['entry']-1)

def report(s,details=False):
    gs=[g for g in s['groups'].values() if not is_new(g)]; print('MATRIX',VERSION,'START',core.iso(s['started']),'CURSOR',core.iso(s['cursor']),'SCANS',s.get('scan_count',0),'UNIQUE',len(gs),'COUNTS',s['counts'])
    print('ACTIVE_COINS',len({g['symbol'] for g in gs if any(r['status']=='OPEN' for r in g['models'].values())}),'PRIMARY_MODELS',len(PRIMARY),'TP2_VARIANTS',len(SECONDARY))
    avg=lambda x:round(mean(x),3) if x else None
    for k in MODELS:
        m,method,*tail=k.split('-'); baseline='S0-'+method+('-TP2' if tail else '')
        rows=[(g,g['models'][k]) for g in gs]; states=Counter(r['status'] for g,r in rows)
        closed=[(g,r) for g,r in rows if r['status']=='CLOSED']; reasons=Counter(r['reason'] for g,r in closed); good=[(g,r) for g,r in closed if valid(r)]
        vals=[r['pnl'] for g,r in good]; loss=-sum(min(v,0) for v in vals); gain=sum(max(v,0) for v in vals)
        blocked=[g['models'][baseline] for g,r in rows if r['status']=='BLOCK' and valid(g['models'][baseline])]
        common=[(g['models'][baseline],r) for g,r in good if valid(g['models'][baseline])]
        comp=[(g['models']['S0-RINNG'],r) for g,r in good if valid(g['models']['S0-RINNG'])]
        a=[ratios(g,r) for g,r in good]; fs=[r['follow'] for g,r in good if r.get('follow',{}).get('status')=='COMPLETE']
        print(k,'STATES',dict(states),'TP',reasons['TP'],'SL',reasons['SL'],'PROTECTED',reasons['PROTECTED_EXIT'],'TIMEOUT',reasons['TIMEOUT'],'CLEAN_N',len(vals),'AMBIGUOUS',len(closed)-len(vals),'WIN',sum(v>0 for v in vals),'LOSS',sum(v<0 for v in vals),'NET_CLEAN',round(sum(vals),4),'NET_STOP_FIRST_ALL',round(sum(r['pnl'] for g,r in closed),4),'PF',round(gain/loss,3) if loss else 'N/A','EXPECTANCY',avg(vals))
        print('DETAIL',k,'MFE',avg([r['mfe'] for g,r in good]),'MAE',avg([r['mae'] for g,r in good]),'TP_APPROACH',avg([x for x,y in a]),'SL_APPROACH',avg([y for x,y in a]),'SL_TP80',sum(r['reason']=='SL' and ratios(g,r)[0]>=80 for g,r in good),'FOLLOW_COMPLETE',len(fs),'POST_SL_TARGET',sum(f['target_reached'] for f in fs),'POST_SL_ENTRY',sum(f['entry_revisited'] for f in fs),'BLOCKED_SL',sum(r['reason']=='SL' for r in blocked),'MISSED_TP',sum(r['reason']=='TP' for r in blocked),'AVOIDED_LOSS',round(-sum(min(0,r['pnl']) for r in blocked),4),'MISSED_GAIN',round(sum(max(0,r['pnl']) for r in blocked),4),'SAME_METHOD_PAIR_N',len(common),'EXIT_DELTA',round(sum(r['pnl']-b['pnl'] for b,r in common),4),'RINNG_PAIR_N',len(comp),'RINNG_DELTA',round(sum(r['pnl']-b['pnl'] for b,r in comp),4))
        if tail:
            first=k.removesuffix('-TP2'); pairs=[(g['models'][first],r) for g,r in good if valid(g['models'][first])]
            print('TP1_VS_TP2',k,'N',len(pairs),'DELTA',round(sum(r['pnl']-b['pnl'] for b,r in pairs),4))
    common_groups=[g for g in gs if all(valid(g['models'][k]) or g['models'][k]['status']=='BLOCK' for k in PRIMARY)]
    print('ALL24_COMMON_RESOLVED_N',len(common_groups))
    for k in PRIMARY:
        v=[g['models'][k].get('pnl',0.) for g in common_groups]
        print('ALL24_COMMON',k,'NET',round(sum(v),4),'EXPECTANCY_PER_OPPORTUNITY',avg(v))
    if details:
        for g in gs:
            print('GROUP',g['symbol'],g['side'],core.iso(g['opened']),'ENTRY',g['entry'])
            for k,r in g['models'].items():
                print(k,r['status'],r.get('reason'),'PNL',r.get('pnl'),'STOP',r.get('stop'),'TARGET',r.get('target'),'MFE',r.get('mfe'),'MAE',r.get('mae'),'APPROACH',ratios(g,r) if 'mfe' in r else None,'AMBIGUOUS',r.get('ambiguous'),'FOLLOW',r.get('follow'))
    print('HORIZON_MIN=60 FOLLOW_MIN=240 FUNDING_INCLUDED=false NO_PORTFOLIO_CAP REAL_ORDERS=false')
    print('CLEAN_EXCLUDES_AMBIGUOUS; MFE_MAE_LOWER_BOUND_ON_EXIT_MINUTE; ATR_CONTEXT_PRE_SCAN_CUTOFF')

def selftest():
    from unittest.mock import patch
    import io,contextlib
    ctx=dict(atr_pct=.8,ref=100,low8=98,high8=102)
    p=dict(symbol='AAA-USDT-PERP',tag='a',opportunity='a:600',side='long',sign=1,lo=99,hi=100,stop=99,target=103,chop=40,body=.5,ref=100,start=0,expires=10000,due=600,context15=ctx)
    q=dict(p,symbol='BBB-USDT-PERP',tag='b',opportunity='b:600',chop=70)
    b=dict(o=100,h=100.5,l=99.8,c=100.2,v=1)
    warmbars={i:b for i in range(600-7260,540,60)}
    s=new_state(600); s['pending']=[p,q]
    def fake(symbols,start,end): return {x:(warmbars if end==540 else {540:b,600:b}) for x in symbols}
    with patch.object(core,'load_bars',side_effect=fake): cycle(s,600)
    assert len(s['groups'])==2 and len(PRIMARY)==24 and len(SECONDARY)==18
    a=s['groups'][p['opportunity']]; c=s['groups'][q['opportunity']]
    assert len(a['models'])==42 and all(r['status']=='OPEN' for r in a['models'].values())
    assert len({r['position']['entry'] for r in a['models'].values()})==1
    assert all(c['models'][k]['reason']=='CHOP' for k in MODELS if not k.startswith('S0-'))
    assert math.isclose(a['models']['S0-FIXED']['stop'],a['entry']*.99)
    assert math.isclose(a['models']['S0-ATR15']['stop'],a['entry']*.988)
    assert math.isclose(a['models']['S0-HYBRID']['stop'],a['entry']*.978)
    assert a['models']['S0-FIXED']['qty']==a['models']['S0-FIXED-TP2']['qty']
    assert levels(p,100,'ATR15',dict(ctx,atr_pct=3))[1]=='STOP_ABOVE_3PCT'
    assert levels(p,100,'ATR15',None)[1]=='MISSING_ATR'
    assert levels(dict(p,sign=-1),100,'FIXED',ctx)[0]==(101.,98.,96.)
    r=a['models']['S0-FIXED']; advance(s,a,'S0-FIXED',r,dict(o=100,h=105,l=98,c=100),660)
    assert r['reason']=='SL' and r['ambiguous'] and r['follow']['status']=='PENDING'
    follow(a,r,dict(h=104,l=99),720); assert r['follow']['target_reached']
    r=a['models']['S0-RINNG']; advance(s,a,'S0-RINNG',r,b,4200); assert r['reason']=='TIMEOUT'
    r=a['models']['S3-RINNG']; pos=r['position']; old=pos['level']
    advance(s,a,'S3-RINNG',r,dict(o=100,h=102,l=99.8,c=101.8),660)
    assert pos['level']==old and '780' in pos['changes']
    advance(s,a,'S3-RINNG',r,dict(o=101.8,h=101.9,l=101.1,c=101.5),720)
    assert pos['level']==old
    advance(s,a,'S3-RINNG',r,dict(o=101.5,h=101.6,l=100.1,c=100.2),780)
    assert r['reason']=='PROTECTED_EXIT'
    r=a['models']['S1-RINNG']; advance(s,a,'S1-RINNG',r,None,660); assert r['status']=='UNKNOWN'
    s['pending']=[dict(p,tag='dup',opportunity='dup:660',due=660)]
    with patch.object(core,'load_bars',return_value={p['symbol']:{660:b},q['symbol']:{660:b}}): cycle(s,660)
    assert len(s['groups'])==2 and s['counts']['DUPLICATE_ACTIVE_SYMBOL']==1
    with contextlib.redirect_stdout(io.StringIO()) as out: report(s,True)
    assert 'ALL24_COMMON_RESOLVED_N' in out.getvalue() and 'TP1_VS_TP2 S0-FIXED-TP2' in out.getvalue()
    print('MATRIX_SELFTEST_PASS')

def resolved(r,separate=False):
    return valid(r) or r['status']=='BLOCK' or (separate and r['status']=='INELIGIBLE')

def outcome_name(r):
    return r['reason'] if valid(r) else r['status']

def pair_stats(gs,base,key):
    stats=Counter(); delta=0.; avoided=0.; missed=0.
    for g in gs:
        a,b=g['models'][base],g['models'][key]
        separate=g.get('admission_policy')==INDEPENDENT_POLICY
        if not resolved(a,separate) or not resolved(b,separate):
            stats['PENDING_OR_EXCLUDED']+=1
            continue
        stats['N']+=1
        ap=a.get('pnl',0.); bp=b.get('pnl',0.)
        delta+=bp-ap
        ar=outcome_name(a)
        br=outcome_name(b)
        stats[ar+'_TO_'+br]+=1
        if br=='BLOCK' and valid(a):
            avoided+=max(0.,-ap); missed+=max(0.,ap)
    return dict(stats),round(delta,4),round(avoided,4),round(missed,4)

def report_full(s,details=False,symbol=None,marginal=False,previous=False):
    separate='independent_from' in s and not previous
    gs=[g for g in s['groups'].values() if is_new(g) and (g.get('admission_policy')==INDEPENDENT_POLICY)==separate and (symbol is None or g['symbol']==symbol or g['symbol'].split('-')[0]==symbol)]
    print('MATRIX',VERSION,'COHORT',NEW_COHORT,'ADMISSION_POLICY',INDEPENDENT_POLICY if separate else 'legacy-native-gate','START',core.iso(s['independent_from'] if separate else s['v3_from']),'CURSOR',core.iso(s['cursor']),'UNIQUE',len(gs),'MODELS',len(FULL_KEYS),'COUNTS_ALL',s['counts'])
    print('COMPARISON_NO_ENTRY_AS_ZERO',separate,'UNKNOWN_AND_AMBIGUOUS_EXCLUDED=true')
    print('ACTIVE_COINS',len({g['symbol'] for g in gs if any(r['status']=='OPEN' for r in g['models'].values())}),'LEGACY_GROUPS',sum(not is_new(g) for g in s['groups'].values()))
    for i,name in MASK_NAME.items(): print('FILTER_MAP',name,'+'.join(r for r in RULES if i&BITS[r]) or 'NONE')
    avg=lambda x:round(mean(x),3) if x else None
    for v in VARIANTS:
        # Common resolved set within each exit method; blocks count as zero.
        keys=[f'{MASK_NAME[i]}-{v}' for i in range(64)]
        common=[g for g in gs if all(resolved(g['models'][k],separate) for k in keys)]
        print('METHOD_COMMON',v,'N',len(common))
        for key in keys:
            rows=[(g,g['models'][key]) for g in gs]; states=Counter(r['status'] for g,r in rows)
            good=[(g,r) for g,r in rows if valid(r)]; reasons=Counter(r['reason'] for g,r in good)
            vals=[r['pnl'] for g,r in good]; loss=-sum(min(0,x) for x in vals); gain=sum(max(0,x) for x in vals)
            a=[ratios(g,r) for g,r in good]; fs=[r['follow'] for g,r in good if r.get('follow',{}).get('status')=='COMPLETE']
            b='S0-'+v
            pair,delta,avoided,missed=pair_stats(gs,b,key)
            native,ndelta,_,_=pair_stats(gs,'S0-RINNG',key)
            print('MODEL',key,'STATES',dict(states),'TP',reasons['TP'],'SL',reasons['SL'],'PROTECTED',reasons['PROTECTED_EXIT'],'CLEAN_N',len(vals),'AMBIGUOUS',states['CLOSED']-len(vals),'WIN',sum(x>0 for x in vals),'LOSS',sum(x<0 for x in vals),'NET',round(sum(vals),4),'PF',round(gain/loss,3) if loss else 'N/A','COMMON_NET',round(sum(g['models'][key].get('pnl',0.) for g in common),4))
            print('DETAIL',key,'MFE',avg([r['mfe'] for g,r in good]),'MAE',avg([r['mae'] for g,r in good]),'TP_APPROACH',avg([x for x,y in a]),'SL_APPROACH',avg([y for x,y in a]),'SL_TP80',sum(r['reason']=='SL' and ratios(g,r)[0]>=80 for g,r in good),'FOLLOW_COMPLETE',len(fs),'POST_SL_TARGET',sum(f['target_reached'] for f in fs),'POST_SL_ENTRY',sum(f['entry_revisited'] for f in fs),'SAME_METHOD',pair,'DELTA',delta,'AVOIDED_LOSS',avoided,'MISSED_GAIN',missed,'VS_ORIGINAL',native,'ORIGINAL_DELTA',ndelta)
            if v.endswith('-TP2') or v.endswith('_ORIGTP'):
                compare=key.removesuffix('-TP2') if v.endswith('-TP2') else key.split('-',1)[0]+'-RINNG'
                a2,d2,_,_=pair_stats(gs,compare,key)
                print('EXIT_PAIR',compare,key,a2,'DELTA',d2)
            if marginal:
                i=mask_for(key)
                for rule in RULES:
                    if i&BITS[rule]:
                        prev=f'{MASK_NAME[i^BITS[rule]]}-{v}'
                        a2,d2,al,mg=pair_stats(gs,prev,key)
                        print('MARGINAL',rule,prev,key,a2,'DELTA',d2,'AVOIDED_LOSS',al,'MISSED_GAIN',mg)
    if details:
        for g in gs:
            print('GROUP',g['symbol'],g['side'],core.iso(g['opened']),'ENTRY',g['entry'],'CHOP',g['chop'],'BODY',g['body'],'CHASE_PCT',g['chase_pct'])
            for key,r in g['models'].items():
                print(key,r['status'],r.get('reason'),'PNL',r.get('pnl'),'STOP',r.get('stop'),'TARGET',r.get('target'),'MFE',r.get('mfe'),'MAE',r.get('mae'),'APPROACH',ratios(g,r) if 'mfe' in r else None,'FOLLOW',r.get('follow'))
    print('HORIZON_MIN=NONE FOLLOW_MIN=240 FUNDING_INCLUDED=false NO_PORTFOLIO_CAP REAL_ORDERS=false RINNG_TP2_UNVERIFIED=true')
    print('CLEAN_EXCLUDES_AMBIGUOUS; MFE_MAE_LOWER_BOUND_ON_EXIT_MINUTE; ATR_CONTEXT_PRE_SCAN_CUTOFF; LEGACY_REPORT=--legacy-report; MARGINAL_REPORT=--marginal; COIN_DETAILS=--details --symbol SYMBOL')

def selftest_full():
    import contextlib,io
    from unittest.mock import patch
    t=600; ctx=dict(atr_pct=.8,ref=100,low8=98,high8=102)
    c=dict(symbol='AAA-USDT-PERP',tag='a',opportunity='a:600',side='long',sign=1,lo=99,hi=100,stop=99,target=104,chop=40,body=.5,ref=100,start=0,expires=10000,due=t,context15=ctx)
    b=dict(o=100,h=100.5,l=99.8,c=100.2,v=1)
    warmbars={i:b for i in range(t-7260,t-60,60)}
    s=new_state(t); s['v3_from']=t
    old=open_group(s,dict(c,tag='old',opportunity='old:540'),100,t-60,warmbars)
    assert not is_new(old) and len(old['models'])==42
    g=open_group(s,c,100,t,warmbars)
    assert is_new(g) and len(g['models'])==len(set(FULL_KEYS))==640
    assert all(r['status']=='OPEN' for r in g['models'].values())
    assert len({r['position']['entry'] for r in g['models'].values()})==1
    for key,r in g['models'].items():
        if key.endswith('_ORIGTP'): assert r['target']==c['target'] and r['stop']==g['models'][key.removesuffix('_ORIGTP')]['stop']
    for sign in (1,-1):
        for observed in range(8):
            q=dict(c,sign=sign,side='long' if sign==1 else 'short',chop=70 if observed&1 else 40,body=.1 if observed&2 else .5)
            raw=100*(1+sign*.003) if observed&4 else 100
            for mask in range(64): assert bool(rule_reason(mask,q,raw,{},t))==bool(observed&mask)
    assert rule_reason(32,c,100,{'AAA-USDT-PERP:long':t+900},t)=='COOLDOWN'
    assert rule_reason(0,c,100,{'AAA-USDT-PERP:long':t+900},t) is None
    r=g['models']['S0-RINNG']; advance(s,g,'S0-RINNG',r,b,t+3600); assert r['status']=='OPEN'
    r=old['models']['S0-RINNG']; advance(s,old,'S0-RINNG',r,b,old['opened']+3600); assert r['reason']=='TIMEOUT'
    for sign in (1,-1):
        z=new_state(t); z['v3_from']=t
        q=dict(c,sign=sign,side='long' if sign==1 else 'short',stop=100-sign*.5,target=100+sign*2.5,context15=dict(ctx,low8=98,high8=102))
        h=open_group(z,q,100,t,warmbars)
        native=h['models']['S0-RINNG']; fixed=h['models']['S0-FIXED_ORIGTP']
        bar=dict(o=100,h=100.2 if sign==1 else 100.7,l=99.3 if sign==1 else 99.8,c=100)
        advance(z,h,'S0-RINNG',native,bar,t); advance(z,h,'S0-FIXED_ORIGTP',fixed,bar,t)
        assert native['reason']=='SL' and fixed['status']=='OPEN'
        bar=dict(o=100,h=102.6 if sign==1 else 100.2,l=99.8 if sign==1 else 97.4,c=100+sign*2.5)
        advance(z,h,'S0-FIXED_ORIGTP',fixed,bar,t+60)
        assert fixed['reason']=='TP' and fixed['target']==native['target']
        ps=pair_stats([h],'S0-RINNG','S0-FIXED_ORIGTP'); assert ps[0]['SL_TO_TP']==1
        # Combined protection must never be less protective than either alone.
        q=dict(c,sign=sign,side='long' if sign==1 else 'short',stop=100-sign,target=100+sign*4)
        h=open_group(z,q,100,t,warmbars)
        pkeys=[MASK_NAME[i]+'-RINNG' for i in (8,16,24)]
        bar=dict(o=100,h=102.1 if sign==1 else 100.2,l=99.8 if sign==1 else 97.9,c=100+sign*1.8)
        for k in pkeys: advance(z,h,k,h['models'][k],bar,t+60)
        changes=[h['models'][k]['position']['changes'][str(t+180)] for k in pkeys]
        assert sign*changes[2]['level']>=max(sign*changes[0]['level'],sign*changes[1]['level'])-1e-10
        assert changes[2]['exit']==(changes[0]['exit'] or changes[1]['exit'])
    # New cycle must warm even when the old S4 entry filter would block.
    z=new_state(t); z['v3_from']=t
    z['pending']=[dict(c,chop=70),dict(c,symbol='BBB-USDT-PERP',tag='b',opportunity='b:600')]
    def fake(symbols,start,end): return {x:(warmbars if end==t-60 else {t-60:b,t:b}) for x in symbols}
    with patch.object(core,'load_bars',side_effect=fake): cycle(z,t)
    assert len(z['groups'])==2 and all(len(x['models'])==640 for x in z['groups'].values())
    assert z['groups']['a:600']['models'][MASK_NAME[16]+'-RINNG']['status']=='OPEN'
    assert z['groups']['a:600']['models'][MASK_NAME[1]+'-RINNG']['status']=='BLOCK'
    s=json.loads(json.dumps(s,allow_nan=False))
    with contextlib.redirect_stdout(io.StringIO()) as out: report(s); report_full(s,True,marginal=True)
    assert 'HORIZON_MIN=NONE' in out.getvalue() and 'HORIZON_MIN=60' in out.getvalue() and 'MARGINAL' in out.getvalue()
    print('MATRIX_FULL_SELFTEST_PASS FILTER_SUBSETS=64 EXIT_VARIANTS=10 NEW_MODELS=640 LEGACY_MODELS=42')

def selftest_independent():
    from unittest.mock import patch
    t=7200
    ctx=dict(atr_pct=.8,ref=100,low8=98,high8=102)
    b=dict(o=100,h=100.2,l=99.8,c=100,v=1)
    warmbars={i:b for i in range(t-7260,t-60,60)}
    def fake(symbols,start,end):
        return {sym:(warmbars if end==t-60 else {t-60:b,t:b,t+60:b}) for sym in symbols}
    for sign in (1,-1):
        c=dict(symbol='AAA-USDT-PERP',tag='a',opportunity='a:7200',side='long' if sign==1 else 'short',sign=sign,lo=99,hi=100,stop=100-sign,target=100+sign*.8,chop=40,body=.5,ref=100,start=t-600,expires=t+1200,due=t,context15=ctx)
        assert core.position(c,100.,500.,t) is None
        z=new_state(t); z.update(v3_from=t,independent_from=t)
        z['pending']=[c,dict(c,tag='b',opportunity='b:7200')]
        with patch.object(core,'load_bars',side_effect=fake): cycle(z,t)
        assert len(z['groups'])==1 and z['counts']['DUPLICATE_ACTIVE_SYMBOL']==1
        g=z['groups'][c['opportunity']]; r=g['models']
        assert g['admission_policy']==INDEPENDENT_POLICY and len(r)==640
        assert r['S0-RINNG']['status']=='INELIGIBLE'
        for v in ('FIXED','FIXED-TP2','ATR15','ATR15-TP2','HYBRID','HYBRID-TP2'):
            assert r['S0-'+v]['status']=='OPEN',v
        assert all(x['position']['entry']==g['entry'] and x['position']['sign']==sign for x in r.values() if x['status']=='OPEN')
        z['pending']=[dict(c,tag='next',opportunity='next:7260',due=t+60)]
        with patch.object(core,'load_bars',side_effect=fake): cycle(z,t+60)
        assert len(z['groups'])==1 and z['counts']['DUPLICATE_ACTIVE_SYMBOL']==2
        targetbar=dict(o=100,h=104 if sign>0 else 100.1,l=99.9 if sign>0 else 96,c=103 if sign>0 else 97)
        advance(z,g,'S0-FIXED',r['S0-FIXED'],targetbar,t+120)
        assert r['S0-FIXED']['reason']=='TP' and r['S0-RINNG']['status']=='INELIGIBLE'
        assert pair_stats([g],'S0-RINNG','S0-FIXED')[0]['INELIGIBLE_TO_TP']==1
        old=new_state(t); old['v3_from']=t
        assert open_group(old,c,100.,t,warmbars) is None
    print('INDEPENDENT_RISK_SELFTEST_PASS LONG_SHORT COMMON_ENTRY COMMON_SYMBOL_LOCK NO_ENTRY_COMPARISON')

def main():
    if '--self-test' in sys.argv: selftest(); selftest_full(); selftest_independent(); return
    with (DATA/'matrix-research.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if STATE.exists(): s=json.loads(STATE.read_text()); assert s['version']==VERSION
        else:
            if '--report' in sys.argv or '--legacy-report' in sys.argv: raise SystemExit('STATE_NOT_INITIALIZED')
            s=new_state((int(time.time())//60+1)*60); save(s)
        if '--report' in sys.argv or '--legacy-report' in sys.argv or '--previous-admission-report' in sys.argv:
            if '--legacy-report' in sys.argv or 'v3_from' not in s: report(s,'--details' in sys.argv)
            else:
                symbol=sys.argv[sys.argv.index('--symbol')+1] if '--symbol' in sys.argv else None
                report_full(s,'--details' in sys.argv,symbol,'--marginal' in sys.argv,previous='--previous-admission-report' in sys.argv)
            return
        now=int(time.time())
        if 'v3_from' not in s:
            s['v3_from']=(now//60+1)*60
            save(s); print('V3_CUTOVER',core.iso(s['v3_from']))
        if 'independent_from' not in s:
            s['independent_from']=max(s['v3_from'],(now//60+1)*60)
            save(s); print('INDEPENDENT_CUTOVER',core.iso(s['independent_from']))
        core.ingest(s,now)
        new=[p for p in s['plans'].values() if 'context15' not in p]
        for p in new: p['context15']=context15(p['symbol'],core.ts(s['scan']))
        observed=math.ceil(time.time())
        for p in new: p['seen']=max(p['seen'],observed)
        save(s)
        n=0
        while s['cursor']+120<=now and n<15:
            cycle(s,s['cursor']); save(s); n+=1
        print('CYCLES',n,'BACKLOG_SECONDS',max(0,now-s['cursor']-120),'GROUPS',len(s['groups']),'COUNTS',s['counts'])

if __name__=='__main__': main()
