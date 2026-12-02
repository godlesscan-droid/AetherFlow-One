import argparse
import os,sys,json,time,math,re,sqlite3,hashlib,fcntl,traceback
from collections import Counter
from functools import lru_cache
from pathlib import Path
from urllib.request import urlopen,Request
from urllib.parse import urlencode
from urllib.error import HTTPError
import numpy as np
import polars as pl
import matrix_research as m
from stop33_long import LONG_SETUP_VERSION, is_stable_symbol, long_setup
core=m.core; D=Path('data')
assert json.load(open('config/paper.json'))['dry_run'] is True
assert hashlib.sha256(Path('ops/six_portfolios.py').read_bytes()).hexdigest()=='ea4229fe2c78d58f2c851bd3955a9ebb092a0b68128de46bd14602f1bbef0dec'
assert hashlib.sha256(Path('ops/matrix_research.py').read_bytes()).hexdigest()=='d52179ecadf7966c57a80db12c67ad3e7fd691ab9c0d9f6e0e81f545a07568cc'
ENTRY_SIGNAL_SECONDS = 15 * 60
LONG_CHASE_PCT = .20

ANCHOR=[('BTC Lead-Lag','<',.5),('Volatility Jump','<',2.5),('Hurst Exponent','>=',.5),('Spot-Futures Basis','<',10.),('OKX Agent Momentum','>=',0.)]
def num(x): return isinstance(x,(int,float)) and math.isfinite(x)
def route(f):
    a=f.get('Approach Acceleration'); v=f.get('Volume Exhaustion'); fail=num(a) and a<-.2; high=num(v) and v>=1
    return ((1.25,2.3) if high else (.8,1.5)) if fail else ((1.2,1.7) if high else (1.,1.9))
assert route({})==(1.,1.9) and route({'Approach Acceleration':-.3,'Volume Exhaustion':1})==(1.25,2.3)
assert route({'Approach Acceleration':-.2,'Volume Exhaustion':1})==(1.2,1.7) and route({'Approach Acceleration':-.3})==(.8,1.5)


def position_exit_bar(position, bar):
    result = core.exit_bar(position, bar, 'S0')
    if result is None or not result[2]:
        return result
    # When both levels are touched, only the opening price establishes order.
    sign = position['sign']
    if sign * (bar['o'] - position['target']) >= 0:
        return 'TP', position['target'] * (1 - sign * core.SLIP), False
    if sign * (bar['o'] - position['stop']) <= 0:
        return 'SL', result[1], False
    return result


def entry_chase_pct(entry, source_entry, sign=-1):
    return 100 * sign * (entry / source_entry - 1)


def hurst_rs(x):
    scales=[]; ratios=[]
    for n in (8,16,32):
        vals=[]
        for a in x[-(len(x)//n)*n:].reshape(-1,n):
            sd=float(np.std(a,ddof=1))
            if sd<=1e-12: continue
            rr=float(np.ptp(np.cumsum(a-a.mean())))/sd
            if rr>0: vals.append(rr)
        if len(vals)<2: return None
        scales.append(n); ratios.append(float(np.mean(vals)))
    h=float(np.polyfit(np.log(scales),np.log(ratios),1)[0]); return h if math.isfinite(h) else None
def hist(sym,cut):
    path=D/'rinng_history/binance'/sym/'5m.parquet'
    schema=pl.read_parquet_schema(path); cols=['open_time','close','volume']+(['is_closed'] if 'is_closed' in schema else [])
    df=pl.read_parquet(path,columns=cols)
    if 'is_closed' in cols: df=df.filter(pl.col('is_closed')==True)
    # Only rows that ended before the original signal cutoff.
    a=sorted((core.ts(t),float(c),float(v)) for t,c,v in zip(df['open_time'],df['close'],df['volume']) if cut-97*300<=core.ts(t)<cut)
    t=np.array([x[0] for x in a]); c=np.array([x[1] for x in a]); v=np.array([x[2] for x in a]); f={}
    def ok(n): return len(t)>=n and np.array_equal(t[-n:],np.arange(cut-n*300,cut,300)) and np.isfinite(c[-n:]).all() and min(c[-n:])>0
    if ok(1): f['close']=float(c[-1])
    if ok(49): f['returns48']=np.diff(np.log(c[-49:]))
    if ok(26):
        rr=np.diff(np.log(c[-26:])); sd=np.std(rr[:-1],ddof=1)
        if sd>1e-12: f['Volatility Jump']=max(0.,float((rr[-1]-rr[:-1].mean())/sd))
        vv=v[-15:]
        if np.isfinite(vv).all() and min(vv)>=0 and vv[:-3].mean()>0: f['Volume Exhaustion']=float(vv[-3:].mean()/vv[:-3].mean())
    if ok(97):
        h=hurst_rs(np.diff(np.log(c[-97:])))
        if h is not None: f['Hurst Exponent']=h
    return f
def acceleration(sym,opened):
    end=(opened-120)//60*60; ts=list(range(end-23*60,end+1,60)); points=core.load_bars([sym],ts[0],end+60).get(sym,{})
    if not all(t in points for t in ts): return None
    hh,ll,cc=[np.array([points[t][k] for t in ts],float) for k in ('h','l','c')]
    tr=np.maximum.reduce([hh[1:]-ll[1:],abs(hh[1:]-cc[:-1]),abs(ll[1:]-cc[:-1])])/cc[:-1]; scale=float(np.mean(tr[:-6])); rr=-np.diff(np.log(cc))
    return float((np.mean(rr[-3:])-np.mean(rr[-12:-3]))/scale) if scale>1e-12 else None
spot_halted=False
# Public market-data only. No authenticated or order endpoint.
def basis(sym,cut,fut):
    global spot_halted
    if spot_halted or not re.fullmatch(r'[A-Z0-9]+-USDT-PERP',sym) or re.match(r'^\d{3,}',sym): return None
    pair=sym.replace('-USDT-PERP','USDT'); t=cut-300
    url='https://data-api.binance.vision/api/v3/klines?'+urlencode(dict(symbol=pair,interval='5m',startTime=t*1000,endTime=cut*1000-1,limit=1))
    try:
        with urlopen(Request(url,headers={'User-Agent':'AetherFlow-paper-research/1.0'}),timeout=5) as res: a=json.loads(res.read(100000))
        if len(a)!=1 or int(a[0][0])!=t*1000 or int(a[0][6])!=cut*1000-1: return None
        p=float(a[0][4]); return 10000*(fut/p-1) if num(p) and p>0 else None
    except HTTPError as e:
        if e.code in (403,418,429,451): spot_halted=True
        return None
    except Exception: return None
def features(g):
    f={}; errors=[]; opened=int(g['opened']); sym=g['symbol']
    with sqlite3.connect((D/'paper-audit.sqlite').resolve().as_uri()+'?mode=ro',uri=True) as db:
        row=db.execute('SELECT cutoff,published,payload FROM snapshots WHERE tag=?',(g['tag'],)).fetchone()
    if not row: raise ValueError('snapshot_missing')
    cut,pub,payload=row; cut=core.ts(cut); pub=core.ts(pub); p=json.loads(payload)
    if not cut<=pub<=opened or p.get('symbol')!=sym or p.get('side')!='short': raise ValueError('snapshot_mismatch')
    for vote in (p.get('okx') or {}).get('agents') or []:
        if vote.get('id')=='momentum' and num(vote.get('score')): f['OKX Agent Momentum']=-vote['score']
    try:
        a=hist(sym,cut); b=hist('BTC-USDT-PERP',cut)
        for k in ('Volatility Jump','Volume Exhaustion','Hurst Exponent'):
            if num(a.get(k)): f[k]=a[k]
        if 'returns48' in a and 'returns48' in b:
            cr=a['returns48']; bt=b['returns48']; pairs=[]
            for lag in (1,2,3):
                x=bt[:45-lag]; y=cr[lag:45]
                if np.std(x)>1e-12 and np.std(y)>1e-12: pairs.append((float(np.corrcoef(x,y)[0,1]),lag))
            if pairs:
                corr,lag=max(pairs); adverse=100*float(np.expm1(bt[-lag:].sum())); own=100*float(np.expm1(cr[-lag:].sum()))
                f['BTC Lead-Lag']=max(0.,adverse-own) if corr>=.30 and adverse>0 else 0.
        if num(a.get('close')):
            z=basis(sym,cut,a['close'])
            if num(z): f['Spot-Futures Basis']=z
    except Exception as e: errors.append('5m:'+type(e).__name__)
    try:
        z=acceleration(sym,opened)
        if num(z): f['Approach Acceleration']=z
    except Exception as e: errors.append('1m:'+type(e).__name__)
    return f,cut,pub,errors

def closed_five_minute_history(symbol, columns):
    path = D / 'rinng_history' / 'binance' / symbol / '5m.parquet'
    has_closed = 'is_closed' in pl.read_parquet_schema(path)
    frame = pl.read_parquet(path, columns=columns + (['is_closed'] if has_closed else []))
    return frame.filter(pl.col('is_closed') == True) if has_closed else frame


@lru_cache(maxsize=4)
def btc_return_24h(cut):
    end = cut - 300
    start = end - 86400
    prices = {}
    frame = closed_five_minute_history('BTC-USDT-PERP', ['open_time', 'close'])
    for item in frame.iter_rows(named=True):
        timestamp = core.ts(item['open_time'])
        if timestamp not in (start, end):
            continue
        price = float(item['close'])
        if timestamp in prices or not math.isfinite(price) or price <= 0:
            raise ValueError('LONG_INVALID_BTC_CANDLE')
        prices[timestamp] = price
    if len(prices) != 2:
        raise ValueError('LONG_MISSING_BTC_CANDLE')
    return prices[end] / prices[start] - 1


def long_market_features(symbol, opened):
    cut = opened // 900 * 900
    start = cut - 100 * 900
    columns = ['open_time', 'open', 'high', 'low', 'close', 'volume']
    frame = closed_five_minute_history(symbol, columns)
    points = {}
    for item in frame.iter_rows(named=True):
        timestamp = core.ts(item['open_time'])
        if start <= timestamp < cut:
            if timestamp in points:
                raise ValueError('LONG_DUPLICATE_CANDLE')
            o, h, l, c, v = (float(item[key]) for key in columns[1:])
            if not all(math.isfinite(x) for x in (o, h, l, c, v)) or not (0 < l <= min(o, c) <= max(o, c) <= h and v >= 0):
                raise ValueError('LONG_INVALID_CANDLE')
            points[timestamp] = dict(o=o, h=h, l=l, c=c, v=v)
    expected = range(start, cut, 300)
    if not all(timestamp in points for timestamp in expected):
        raise ValueError('LONG_MISSING_CANDLE')
    bars = [points[timestamp] for timestamp in expected]
    history = []
    for i in range(0, len(bars), 3):
        first, middle, last = bars[i:i + 3]
        history.append(dict(o=first['o'], h=max(first['h'], middle['h'], last['h']),
                            l=min(first['l'], middle['l'], last['l']), c=last['c'],
                            v=first['v'] + middle['v'] + last['v']))
    values, blocked = long_setup(history, btc_return_24h(cut))
    recent = bars[-15:]
    def tr(previous, current):
        return max(current['h'] - current['l'],
                   abs(current['h'] - previous['c']), abs(current['l'] - previous['c']))
    width = max(bar['h'] for bar in recent[1:]) - min(bar['l'] for bar in recent[1:])
    total_tr = sum(tr(a, b) for a, b in zip(recent, recent[1:]))
    chop = 100 * math.log10(total_tr / width) / math.log10(14) if width > 0 and total_tr > 0 else None
    values['CHOP14'] = chop
    if chop is None or chop >= 61.8:
        blocked.append('LONG_CHOP')
    average_volume = sum(bar['v'] for bar in recent[:-3]) / 12
    if average_volume > 0:
        values['Volume Exhaustion'] = (sum(bar['v'] for bar in recent[-3:]) / 3) / average_volume
    errors = []
    try:
        value = acceleration(symbol, opened)
        if num(value):
            values['Approach Acceleration'] = -value
    except Exception as error:
        errors.append('1m:' + type(error).__name__)
    ranges = [tr(a, b) for a, b in zip(history, history[1:])]
    atr = sum(ranges[:14]) / 14
    for value in ranges[14:]:
        atr = (13 * atr + value) / 14
    if atr <= 0:
        raise ValueError('LONG_INVALID_ATR')
    ref = history[-1]['c']
    context = dict(ref=ref, atr_pct=100 * atr / ref, cutoff=cut,
                   low8=min(bar['l'] for bar in history[-8:]),
                   high8=max(bar['h'] for bar in history[-8:]))
    return values, blocked, cut, errors, context


def save(s,statefile):
    p=statefile.with_suffix('.tmp'); p.write_text(json.dumps(s,allow_nan=False)); p.replace(statefile)
def report(s,out,window=False):
    rows=list(s['trades'].values()); c=Counter(x['status'] for x in rows); closed=[x for x in rows if x['status'] in ('TP','SL')]; p=[x['pnl'] for x in closed]; loss=-sum(min(x,0) for x in p); gain=sum(max(x,0) for x in p)
    strict=[x for x in rows if not x['missing']]; sc=Counter(x['status'] for x in strict)
    side = s['engine_side']
    r=dict(group='STOP33_SHORT_ONLY',window_snapshot=window,side='short',long_entries=0,entered=sum('opened' in x for x in rows),start=core.iso(s['start']),entry_end=core.iso(s['end']),now=core.iso(int(time.time())),counts=s['counts'],tp=c['TP'],stop=c['SL'],open=c['OPEN'],pending=c['PENDING'],ambiguous=c['AMBIGUOUS'],unknown=c['UNKNOWN'],ineligible=c['INELIGIBLE'],max_entry_chase_pct=s.get('max_entry_chase_pct'),net=sum(p),net_stop_first=sum(x.get('pnl',0) for x in rows if x['status'] in ('TP','SL','AMBIGUOUS')),tp_rate=100*c['TP']/len(closed) if closed else None,pf=gain/loss if loss else None,all_feature_values_present_counts=dict(sc),all_feature_values_present_net=sum(x.get('pnl',0) for x in strict if x['status'] in ('TP','SL')),funding_included=False,portfolio_cap=False,real_orders=False,entry_price='NEXT_MINUTE_OPEN_PROXY',source='NEW_MATRIX_COMMON_GROUPS_ONLY',missing_policy='KEEP_BASELINE',basis_identity_verified=False,parquet_receipt_verified=False,release_ready=False)
    r.update(stablecoins_excluded=s['exclude_stablecoins'], short_entries=r['entered'])
    if side == 'long':
        r.update(group='STOP33_LONG_ONLY', side='long', long_setup_version=s['long_setup_version'],
                 long_entries=r['entered'], short_entries=0)
    p=out/'report.tmp'; p.write_text(json.dumps(r,indent=2)); p.replace(out/'report.json'); print('STOP33_PAPER',json.dumps(r),flush=True)
    if window:
        p=out/'four-hour-report.tmp'; p.write_text(json.dumps(r,indent=2)); p.replace(out/'four-hour-report.json'); print('STOP33_4H_WINDOW_COMPLETE',str(out/'four-hour-report.json'),flush=True)
def count(s,k): s['counts'][k]=s['counts'].get(k,0)+1

def validate_trade_direction(trade, side):
    if trade.get('side') != side:
        raise ValueError('Trade side differs from the engine direction')
    position = trade.get('position')
    if position is None and trade.get('status') != 'OPEN':
        return
    sign = 1 if side == 'long' else -1
    if not isinstance(position, dict) or position.get('sign') != sign:
        raise ValueError('Position sign differs from the engine direction')


def direction_groups(source, side):
    groups = source['groups']
    lanes = source.get('group_keys_by_side')
    if lanes is None:
        records = groups.items()
    else:
        keys = lanes.get(side) if isinstance(lanes, dict) else None
        if not isinstance(keys, list):
            return
        records = ((key, groups.get(key)) for key in keys if isinstance(key, str))
    yield from ((key, group) for key, group in records
                if isinstance(group, dict) and group.get('side') == side)


def entry_expiry(opened, plan_expiry):
    expiry = opened + ENTRY_SIGNAL_SECONDS
    return min(expiry, plan_expiry) if num(plan_expiry) else expiry


def candidate_setup(group):
    side = group['side']
    if side == 'long':
        f, blocked, cut, errors, context = long_market_features(group['symbol'], group['opened'])
        published = None
        required = ['Approach Acceleration', 'Volume Exhaustion']
    else:
        model = group['models'].get('F01-HYBRID', {})
        context = group.get('context15')
        if (not num(group.get('chop')) or group['chop'] >= 61.8
                or not num(model.get('qty')) or model['qty'] <= 0
                or not num(model.get('stop')) or not context):
            return None
        f, cut, published, errors = features(group)
        required = [key for key, _, _ in ANCHOR] + ['Approach Acceleration', 'Volume Exhaustion']
        blocked = [key for key, op, limit in ANCHOR
                   if num(f.get(key)) and not (f[key] < limit if op == '<' else f[key] >= limit)]
    return dict(side=side, source_opened=group['opened'], source_entry=group['entry'],
                entry_expires_at=entry_expiry(group['opened'], group.get('entry_expires_at')),
                features=f, missing=[name for name in required if not num(f.get(name))],
                cut=cut, published=published, errors=errors, blocked=blocked, geometry=route(f),
                context15=context)


def entry_position(setup, candle, minute, max_chase):
    sign = 1 if setup['side'] == 'long' else -1
    if sign == 1 and candle.get('v', 0) <= 0:
        return None, None, 'EMPTY_ENTRY_MINUTE'
    raw = candle['o']
    entry = raw * (1 + sign * core.SLIP)
    reference = setup['source_entry']
    chase = entry_chase_pct(entry, reference, sign) if num(reference) and reference > 0 else None
    difference = sign * chase if chase is not None else None
    if max_chase is not None:
        if chase is None:
            return None, None, 'INVALID_SOURCE_ENTRY'
        if chase >= max_chase:
            return None, difference, 'ENTRY_CHASE'
    levels, error = m.levels({'sign': sign}, entry, 'HYBRID', setup['context15'])
    if error:
        return None, difference, error
    multiplier, reward = setup['geometry']
    distance = sign * (entry - levels[0]) * multiplier
    stop, target = entry - sign * distance, entry + sign * reward * distance
    position = core.position(dict(sign=sign, stop=stop, target=target), raw, 500., minute)
    if position is None or target <= 0:
        return None, difference, 'RISK_REJECT'
    return position, difference, None


def entry_policies(side):
    path = D / f'stop33-{side}-entry-policies.json'
    if not path.exists():
        return {}
    return json.loads(path.read_text())


def publish_entry_policy(side, state):
    policies = entry_policies(side)
    policies[str(state['start'])] = {
        'end': state['end'],
        'max_entry_chase_pct': state['max_entry_chase_pct'],
        'exclude_stablecoins': state['exclude_stablecoins'],
    }
    path = D / f'stop33-{side}-entry-policies.json'
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(policies, allow_nan=False))
    temporary.replace(path)


def entry_policy_at(policies, side, minute):
    current = max((int(start) for start, policy in policies.items()
                   if int(start) <= minute < policy['end']), default=None)
    if current is not None:
        return policies[str(current)]
    return dict(max_entry_chase_pct=LONG_CHASE_PCT if side == 'long' else None,
                exclude_stablecoins=side == 'long')


def conflicting_candidate(groups, minute, candle, prepared, policy):
    """Return an eligible opposite signal known at this entry minute."""
    for key, group in groups:
        opened = group.get('opened')
        if not num(opened) or not opened < minute < entry_expiry(opened, group.get('entry_expires_at')):
            continue
        if group.get('admission_policy') != m.INDEPENDENT_POLICY:
            continue
        if policy['exclude_stablecoins'] and is_stable_symbol(group['symbol']):
            continue
        if key not in prepared:
            try:
                prepared[key] = candidate_setup(group)
            except Exception as error:
                print('OPPOSITE_CANDIDATE_ERROR', key, str(error)[:180], flush=True)
                prepared[key] = None
        setup = prepared[key]
        if setup is None or setup['blocked']:
            continue
        position, _, _ = entry_position(setup, candle, minute, policy['max_entry_chase_pct'])
        if position is not None:
            return key
    return None


def main(side='short'):
    if side not in ('short', 'long'):
        raise ValueError('Unknown STOP33 engine direction')
    parser = argparse.ArgumentParser(description=f'Run the STOP33 {side.upper()} paper engine')
    parser.add_argument('out', type=Path)
    parser.add_argument('--max-entry-chase-pct', type=float, default=LONG_CHASE_PCT if side == 'long' else None,
                        help='Skip when price moves this percent in the engine direction from the Matrix entry')
    parser.add_argument('--exclude-stablecoins', action='store_true', default=side == 'long',
                        help='Exclude contracts whose base is on the stablecoin list')
    args = parser.parse_args()
    max_chase = args.max_entry_chase_pct
    if max_chase is not None and (not math.isfinite(max_chase) or max_chase <= 0):
        parser.error('--max-entry-chase-pct must be positive and finite')

    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    lock_name = 'stop33-paper-4h.lock' if side == 'short' else 'stop33-long-paper-4h.lock'
    with (D / lock_name).open('a') as engine_lock, (out / '.stop33.lock').open('a') as output_lock:
        try:
            fcntl.flock(engine_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(output_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error('This engine or output directory is already in use')
        run_engine(side, out, max_chase, args.exclude_stablecoins, parser)


def run_engine(side, out, max_chase, exclude_stablecoins, parser):
    is_long = side == 'long'
    long_version = LONG_SETUP_VERSION if is_long else None
    statefile = out / 'state.json'
    if statefile.exists():
        s = json.loads(statefile.read_text())
        if s.get('enable_long') or s.get('engine_side', 'short') != side:
            parser.error('The state belongs to a different direction or the old combined engine; use a new output directory')
        if (s.get('max_entry_chase_pct') != max_chase
                or s.get('exclude_stablecoins', False) != exclude_stablecoins
                or s.get('long_setup_version') != long_version):
            parser.error('Use the existing engine settings when resuming, or choose a new output directory')
        for trade in s['trades'].values():
            try:
                validate_trade_direction(trade, side)
            except ValueError as error:
                parser.error(str(error))
        s.update(engine_side=side, exclude_stablecoins=exclude_stablecoins)
    else:
        if any((out / name).exists() for name in ('report.json', 'four-hour-report.json', 'candidate-evidence.jsonl')):
            parser.error('The output directory contains previous results without a state file')
        source=json.load(open(D/'matrix-research.json')); now=int(time.time())
        assert source['cursor']>=now-900,('STALE_MATRIX_CURSOR',core.iso(source['cursor']))
        if not isinstance(source.get('groups'), dict):
            parser.error('Invalid Matrix groups snapshot')
        # Probe DB before the clock starts. Existing trades are never imported.
        core.load_bars(['BTC-USDT-PERP'],now//60*60-180,now//60*60-60)
        now=int(time.time()); start=(now//60+1)*60
        s=dict(start=start,end=start+14400,seen=[],used=[],trades={},counts={},
               engine_side=side,max_entry_chase_pct=max_chase,exclude_stablecoins=exclude_stablecoins,
               long_setup_version=long_version)
        save(s,statefile)
    publish_entry_policy(side, s)
    opposite = 'short' if is_long else 'long'
    print(f'STOP33_{side.upper()}_ONLY_NO_REAL_ORDERS',flush=True)
    print('STOP33_PAPER_STARTED',core.iso(s['start']),core.iso(s['end']),str(out),flush=True)
    while True:
        source = None
        opposite_by_symbol = {}
        prepared = {}
        now=int(time.time()); mature=(now-135)//60*60+60
        window_pending=not (out/'four-hour-report.json').exists()
        if window_pending: mature=min(mature,s['end'])
        # Resolve each planned entry and open trade from closed candles only.
        for key,x in s['trades'].items():
            validate_trade_direction(x, side)
            if x['status'] not in ('PENDING','OPEN'): continue
            t=x['next']; sym=x['symbol']; end=min(mature,t+3600)
            if t>=end: continue
            bars=core.load_bars([sym],t,end).get(sym,{})
            for u in range(t,end,60):
                b=bars.get(u)
                if b is None:
                    x['status']='UNKNOWN'; x['reason']='CANDLE_GAP'; count(s,'CANDLE_GAP'); break
                if x['status']=='PENDING':
                    assert s['start']<=u<s['end']
                    expiry = entry_expiry(x['source_opened'], x.get('entry_expires_at'))
                    if u >= expiry:
                        x.update(status='INELIGIBLE', reason='ENTRY_SIGNAL_EXPIRED')
                        count(s,'ENTRY_SIGNAL_EXPIRED')
                        break
                    if source is None:
                        source = json.loads((D / 'matrix-research.json').read_text())
                        opposite_policies = entry_policies(opposite)
                        for other_key, group in direction_groups(source, opposite):
                            symbol = group.get('symbol')
                            if isinstance(symbol, str):
                                opposite_by_symbol.setdefault(symbol, []).append((other_key, group))
                    # Matrix cursor is the end of the last fully processed minute.
                    # Do not treat an unpublished opposite lane as an empty lane.
                    if source['cursor'] < u:
                        if now >= expiry:
                            x.update(status='INELIGIBLE', reason='STALE_MATRIX_AT_ENTRY')
                            count(s,'STALE_MATRIX_AT_ENTRY')
                        break
                    p, difference, reason = entry_position(x, b, u, max_chase)
                    if reason:
                        x.update(status='INELIGIBLE', reason=reason)
                        if reason == 'ENTRY_CHASE':
                            x['entry_difference_pct'] = difference
                        count(s,reason)
                        break
                    policy = entry_policy_at(opposite_policies, opposite, u)
                    conflict = conflicting_candidate(opposite_by_symbol.get(sym, ()), u, b, prepared, policy)
                    if conflict is not None:
                        x.update(status='INELIGIBLE', reason='DIRECTION_CONFLICT',
                                 conflicting_candidate=conflict)
                        count(s,'DIRECTION_CONFLICT')
                        break
                    x.update(status='OPEN', position=p, entry=p['entry'], stop=p['stop'],
                             target=p['target'], qty=p['qty'], opened=u, entry_difference_pct=difference)
                    s['used'].append(x['tag'])
                    count(s,'ENTERED')
                p=x['position']; res=position_exit_bar(p,b); x['next']=u+60
                if res:
                    reason,price,amb=res; pnl=p['qty']*(p['sign']*(price-p['entry'])-core.FEE*(price+p['entry']))
                    x.update(status='AMBIGUOUS' if amb else reason,reason=reason,closed=u+60,exit=price,pnl=pnl); break
            save(s,statefile)
        if s['start']<=now<s['end']:
            if source is None:
                source = json.loads((D / 'matrix-research.json').read_text())
            seen=set(s['seen']); used=set(s['used']); busy={x['symbol'] for x in s['trades'].values() if x['status'] in ('PENDING','OPEN','UNKNOWN')}; pending_tags={x['tag'] for x in s['trades'].values() if x['status'] in ('PENDING','OPEN','UNKNOWN')}
            for key,g in sorted(direction_groups(source, side),key=lambda kv:(kv[1]['opened'],kv[0])):
                if time.time()>=s['end']: break
                if key in seen or g['opened']<s['start'] or g['opened']>=s['end'] or g.get('admission_policy')!=m.INDEPENDENT_POLICY: continue
                s['seen'].append(key); seen.add(key)
                if exclude_stablecoins and is_stable_symbol(g['symbol']):
                    count(s,'STABLE_BASE_BLOCK'); save(s,statefile); continue
                count(s,'NEW_LONG_GROUP' if side=='long' else 'NEW_SHORT_GROUP')
                if g['symbol'] in busy or g['tag'] in used or g['tag'] in pending_tags: count(s,'DUPLICATE_OR_BUSY'); save(s,statefile); continue
                try:
                    setup = candidate_setup(g)
                except Exception as error:
                    count(s,'SNAPSHOT_OR_FEATURE_ERROR'); print('CANDIDATE_ERROR', key, str(error)[:180], flush=True); save(s,statefile); continue
                if setup is None:
                    count(s,'ORIGINAL_A_REJECT'); save(s,statefile); continue
                now2=int(time.time()); due=(now2//60+1)*60
                evidence=dict(setup, key=key, symbol=g['symbol'], tag=g['tag'],
                              observed=now2, scheduled_entry=due)
                evidence['confirmation_mode']=g.get('confirmation_mode')
                evidence['confirming_venues']=g.get('confirming_venues',[])
                with (out/'candidate-evidence.jsonl').open('a') as fp: fp.write(json.dumps(evidence,allow_nan=False)+'\n')
                if setup['blocked']: count(s,'FILTER_BLOCK'); save(s,statefile); continue
                if due>=s['end']: count(s,'ENTRY_WINDOW_ENDED'); save(s,statefile); continue
                s['trades'][key]=dict(evidence,status='PENDING',next=due); busy.add(g['symbol']); pending_tags.add(g['tag']); count(s,'SCHEDULED'); save(s,statefile)
        save(s,statefile)
        if window_pending and mature>=s['end'] and all(x['status'] not in ('PENDING','OPEN') or x['next']>=s['end'] for x in s['trades'].values()):
            report(s,out,window=True)
        else: report(s,out)
        if (out/'four-hour-report.json').exists() and now>=s['end'] and not any(x['status'] in ('PENDING','OPEN') for x in s['trades'].values()): print('STOP33_PAPER_FOLLOW_COMPLETE',str(out),flush=True); break
        time.sleep(30)
if __name__ == '__main__':
    main('short')
