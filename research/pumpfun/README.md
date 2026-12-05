# Pump.fun seven-agent paper research

Independent implementation inspired by the user's seven-role X description and the public
[PumpGrok project](https://github.com/swcstudiospace/PumpGrok). No upstream trading code copied.
STOP33/main unchanged. This branch is a separate research scope, not a production deployment.

## Roles
SCOUT discovers mints from the public PumpPortal websocket. RUG checks graduated pool lock,
mint/freeze authority, sell simulation and tax. BUNDLE checks attributed sniper/bundle ownership.
WHALES checks three distinct point-in-time scored wallets. HEAT checks wash-filtered current and
previous five-minute volumes. CHIEF requires four GO decisions and fresh risk/size-specific
buy and sell quotes, then simulates up to three separate fills. EXIT polls risk, performs partial
profit taking, trailing and fixed stops, and records pending exits if no executable sell evidence.
SQLite journals each role's decision. Missing, stale or future evidence fails closed.

## Run locally
Python 3.12. No API key for discovery. All balances and fills are virtual.
```sh
cd research/pumpfun
python -m unittest -v test_engine
python test_engine.py --demo demo
pip install websockets==15.0.1
python scout.py --out launches.jsonl --seconds 60 --limit 10 --enrich
python engine.py --input normalized.jsonl --journal replay.sqlite --report report.json
python live_paper.py --evidence-url http://127.0.0.1:8765/snapshot --journal live.sqlite --report live.json --seconds 300
```
Use new journal paths for each run. The demo uses synthetic prices and is not market performance.
The live runner requires a separately implemented local read-only evidence bridge. It is NOT
a full data provider. It attempts risk polling every two seconds; latency, rate limits and
disconnects may cause missed polls, which are recorded and invalidate entry/trigger pending exit.
It bounds watched mints and logs dropped launches; not a guarantee of complete coverage.
No real trade, signing code, key import, account funding or transaction execution exists.

## Evidence contract
One chronological JSONL launch event per mint: event=launch, mint, ts (Unix UTC seconds).
Then snapshot records: event=snapshot, mint, ts, plus the six nested blocks below. Each block
must contain source (nonempty provenance string) and observed_at (Unix UTC seconds, not later
than receipt or older than two seconds). The bridge GET /snapshot/{mint} returns such a snapshot;
the runner assigns receipt time to ts. The engine validates schema/freshness, not the truth of
provider assertions. Independent provider validation is mandatory before any market-result claim.

- rug: mint_revoked, freeze_revoked, sell_sim_ok (booleans), lp_locked_pct, sell_tax_pct,
  stage="graduated" (verified pool; bonding curve is not LP lock).
- bundle: sniper_pct, bundle_pct (attributed shares, 0..100).
- whales: smart_wallet_ids (distinct base58 addresses), point_in_time_scored=true
  (scoring based only on closed history before signal).
- heat: wash_filtered=true, volume_5m, prior_volume_5m (USD, non-overlapping windows).
- risk: lp_locked_pct, top10_pct, dev_pct, sell_tax_pct, sell_sim_ok.
- quote: size_specific=true, buy/sell USD per token, buy_capacity_usd, sell_capacity_tokens.
  Quotes are not fills; the simulator assumes available quoted capacity and deducts modeled costs.

## Research defaults, not inferred from the X result
95% LP lock, each sniper/bundle share <20%, >=3 smart wallets, >=3x preceding 5m volume
and $1000 minimum. Initial/repeated risk: top10 <=35%, dev <=5%, tax <=2%,
LP drop >=5 percentage points triggers exit. $103 virtual cash, $10 cap per position,
three installments on distinct observations, <=3 concurrent positions. Modeled 1% fee per side,
10% fixed stop, 15% trailing, 25% of initial units at +25%, +50%, +100%, then trailing remainder.
All hypotheses are intentionally versioned in Policy. Not validated/calibrated; do not use as
live trading settings. No assumption of 0.35-second fill or guaranteed loss cap.

## Data limitations and next milestone
Discovery and optional mint-account/DexScreener observations are implemented. They do not
establish true LP ownership/lock, wallet attribution, wash-trade filtering, sell simulation,
or size-specific execution price. Without independently verified complete evidence the engine
must reject/mark unknown. PumpPortal trade streams require a paid data subscription under
current documentation; no paid service is connected. Need an archive/indexer of transaction
and wallet history, program-specific lock verification, quote adapter and testable
sell simulation; then record live evidence, run an out-of-sample paper test and audit costs.
A reported volume or large token-account balance cannot stand in for verified smart-wallet
activity or lock. Historic 125x performance from X is unverified.

References:
- https://pumpportal.fun/data-api/real-time/
- https://pumpportal.fun/fees/
- https://github.com/pump-fun/pump-public-docs
- https://solana.com/developers/docs/rpc/http/gettokenlargestaccounts
- https://docs.dexscreener.com/api/reference
- https://developers.jup.ag/docs/swap/index
