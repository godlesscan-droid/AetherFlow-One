"""Full archive inventory, not a trading simulation. No API keys or orders.
Historical archive presence is evidence of available data, not a complete exchange
listing snapshot. Absence is UNKNOWN, never Binance-only or a negative signal.
"""
import argparse, concurrent.futures, csv, datetime as dt, json, re, sys, time
from pathlib import Path
import xml.etree.ElementTree as ET
import requests
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'ops'))
from stop33_long import is_stable_symbol

BUCKET='https://s3-ap-northeast-1.amazonaws.com/data.binance.vision'
ROOT='https://data.binance.vision/'
PREFIX='data/futures/um/daily/klines/'
NS={'s':'http://s3.amazonaws.com/doc/2006-03-01/'}

def archive_symbols():
    marker=None; found=set()
    while True:
        p={'list-type':'2','prefix':PREFIX,'delimiter':'/'}
        if marker: p['continuation-token']=marker
        r=requests.get(BUCKET,params=p,timeout=30);r.raise_for_status()
        root=ET.fromstring(r.content)
        for el in root.findall('s:CommonPrefixes/s:Prefix',NS):
            found.add(el.text.removeprefix(PREFIX).rstrip('/'))
        if root.findtext('s:IsTruncated',namespaces=NS)!='true':break
        token=root.findtext('s:NextContinuationToken',namespaces=NS)
        if not token or token==marker:raise RuntimeError('S3 pagination failed')
        marker=token
    if not found:raise RuntimeError('Empty archive listing')
    return sorted(found)

def head(path):
    try:
        r=requests.head(ROOT+path,timeout=12,allow_redirects=True)
        return 'AVAILABLE' if r.status_code==200 else ('ABSENT_FILE' if r.status_code==404 else 'HTTP_'+str(r.status_code))
    except requests.RequestException:return 'UNKNOWN_NETWORK'

def probe(symbol,day):
    d=day.isoformat(); month=d[:7]
    prefix=f'{PREFIX}{symbol}/1m/{symbol}-1m-{d}.zip'
    f=head(prefix)
    row=dict(symbol=symbol,day=d,futures_1m=f,futures_checksum='NOT_CHECKED',spot_5m='NOT_CHECKED',funding_month='NOT_CHECKED',okx_listing='UNKNOWN',historical_binance_catalog='UNKNOWN',short_snapshot='MISSING')
    if f=='AVAILABLE':
        row['futures_checksum']=head(prefix+'.CHECKSUM')
        row['spot_5m']=head(f'data/spot/daily/klines/{symbol}/5m/{symbol}-5m-{d}.zip')
        row['funding_month']=head(f'data/futures/um/monthly/fundingRate/{symbol}/{symbol}-fundingRate-{month}.zip')
    return row

def main():
    p=argparse.ArgumentParser();p.add_argument('--day',type=dt.date.fromisoformat,required=True);p.add_argument('--out',type=Path,required=True);a=p.parse_args()
    a.out.mkdir(parents=True,exist_ok=True)
    all_symbols=archive_symbols()
    perpetual_shape=[s for s in all_symbols if re.fullmatch('[A-Z0-9]+USDT',s)]
    eligible=[s for s in perpetual_shape if not is_stable_symbol(s)]
    excluded=sorted(set(perpetual_shape)-set(eligible))
    rows=[]
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        for row in pool.map(lambda s:probe(s,a.day),eligible):
            rows.append(row)
    with (a.out/'archive_inventory.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    from collections import Counter
    report=dict(status='INCOMPLETE',target_closed=100,verified_closed=0,TP=0,SL=0,win_rate=None,day=str(a.day),archive_prefix_count=len(all_symbols),usdt_perpetual_shaped_count=len(perpetual_shape),stablecoin_excluded=excluded,probed_symbols=len(rows),archive_availability={k:dict(Counter(r[k] for r in rows)) for k in ['futures_1m','futures_checksum','spot_5m','funding_month']},historical_catalog_verified=False,okx_historical_catalog_verified=False,original_short_eligibility_verified=False,reason='Archive inventory only: historical catalog and original RINNG/Matrix SHORT eligibility not recovered. No positions admitted or counted as losses.')
    (a.out/'summary.json').write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))
if __name__=='__main__':main()
