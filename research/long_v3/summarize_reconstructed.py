"""Report a deterministic combined first-100 cohort; never invent missing outcomes."""
import argparse, csv, json
from collections import Counter
from pathlib import Path

p=argparse.ArgumentParser();p.add_argument('root',type=Path);p.add_argument('--shards',type=int,default=8);p.add_argument('--out',type=Path,required=True);a=p.parse_args()
a.out.mkdir(parents=True,exist_ok=True)
summaries=[];rows=[];audit=[]
for path in sorted(a.root.rglob('summary.json')):
    s=json.loads(path.read_text());summaries.append(s)
for path in sorted(a.root.rglob('trades.json')):rows.extend(json.loads(path.read_text()))
for path in sorted(a.root.rglob('audit.json')):audit.extend(json.loads(path.read_text()))
keys=[(r['symbol'],r['side'],r['entry_utc']) for r in rows]
unique=len(keys)==len(set(keys))
shards={s['shard'] for s in summaries}
digests={s['universe_digest'] for s in summaries}
counts={s['universe_count'] for s in summaries}
coverage_ok=(len(shards)==a.shards==len(summaries) and len(digests)==1 and len(counts)==1 and len(audit)==next(iter(counts),-1) and len({r['symbol'] for r in audit})==len(audit))
closed=sorted([r for r in rows if r['status'] in ('TP','SL') and r.get('exit_utc') and r.get('exit_price') is not None],key=lambda r:(r['exit_utc'],r['symbol'],r['side'],r['entry_utc']))[:100] if unique else []
by_side={}
for side in ('SHORT','LONG','TOTAL'):
    selected=[r for r in closed if side=='TOTAL' or r['side']==side];n=len(selected);tp=sum(r['status']=='TP' for r in selected)
    by_side[side]=dict(closed=n,TP=tp,SL=n-tp,win_rate_pct=100*tp/n if n else None)
reasons=Counter();errors=Counter()
for s in summaries:
    reasons.update(s['reasons']);errors.update(s.get('errors',{}))
report=dict(strict_status='INCOMPLETE',strict_original_verified=False,strict_verified_closed=0,
    research_status='RECONSTRUCTED_100_CLOSED' if len(closed)==100 and coverage_ok and unique else 'RECONSTRUCTED_INCOMPLETE',
    research_only=True,target_closed=100,shards_completed=len(shards),shards_expected=a.shards,full_archive_inventory_covered=coverage_ok,duplicate_trades=not unique,
    audit_statuses=dict(Counter(r['status'] for r in audit)),closure_statuses=dict(Counter(r['status'] for r in rows)),reasons=dict(reasons),errors=dict(errors.most_common()),by_side=by_side,
    limitations=['Historical third-party coverage metadata, not original exchange snapshots','Unverified OKX absence excluded; not a complete Binance-only cohort','Reconstructed publication/receipt clock','Pinned upstream RINNG, unverified original Oracle local code','Tardis timestamped historical funding and Binance archives are independent sources, not original collector receipts'])
(a.out/'combined_summary.json').write_text(json.dumps(report,indent=2))
(a.out/'candidate_audit.json').write_text(json.dumps(audit,indent=2))
with (a.out/'first100_reconstructed.csv').open('w',newline='') as f:
    keys=['symbol','side','entry_utc','exit_utc','entry','stop','target','exit_price','status','source'];w=csv.DictWriter(f,fieldnames=keys);w.writeheader();w.writerows(closed)
print(json.dumps(report,indent=2))
