# STOP33

Source-only retention. The STOP33 runner and its required candidate, price-collection, snapshot, entry and TP/STOP modules are retained. No historical results, paper accounts, candle archives, databases or runtime credentials are stored in this tree.

Runtime root previously /opt/aetherflow-one. External RINNG, Cryptofeed/Cryptostore, NumPy, Polars, PostgreSQL and Python environments required; exact installed versions and locally modified package code have not yet been recovered from Oracle. This is not a verified standalone deployment package. The original runner requires config/paper.json with dry_run=true and a fresh independent Matrix candidate stream plus snapshots and candle history. Do not run live orders. Do not reuse old state or reports.

## Upstream source pins from original installation

- RINNG: https://github.com/RinNguyens/rinng.git @ 8bc61086531a224a5e08a1c61783fdfa2d2161b6 (Python 3.12.16)
- Cryptofeed: https://github.com/bmoscon/cryptofeed.git @ 773fc37894706d9bb7c708c4f46a30f83aba3ad5
- Cryptostore: https://github.com/bmoscon/cryptostore.git @ f018d50687d9813c021e651dae60e5f90b9bdb28 (collector Python 3.15.2)
- Original installation NumPy 2.5.5, Polars 2.2.0. Current Oracle revisions and local source changes remain to be verified; do not treat these initial pins as proof of exact runtime parity.

## Shared market data and directional candidates

Use one Cryptostore collector and the shared PostgreSQL candle store. The scanner uses the Binance catalogue as its primary universe and considers every USDT perpetual in that catalogue. OKX is scanned for matching Binance contracts. A contract also listed on OKX requires the same direction there. Missing or conflicting OKX analysis blocks that candidate. Binance-only contracts may qualify from Binance data when both listings are verified.

The scan snapshot publishes separate SHORT and LONG candidate lists with confirmation metadata. Matrix reads the common candle store and publishes separate direction indexes in one atomic state file. In the independent admission cohort the same contract can have a candidate in each direction while duplicate positions in the same direction remain blocked. The engines verify the candidate direction against the indexed lane.

The current scanner and collector use USDT perpetual contract identifiers. USDC-margined and COIN-M contracts require additional catalogue mapping and collection support.

## Conflicting directions

Before a paper entry, each engine checks both direction lanes from the same Matrix snapshot. If the same contract has an eligible LONG and SHORT at that entry minute, each engine records its proposed position as `INELIGIBLE` with reason `DIRECTION_CONFLICT`. The opposite candidate must pass its direction's setup, entry-price, and risk checks. An opposite candidate expires at the earlier of its Matrix expiry and 15 minutes after creation. The engines wait for the Matrix cursor to reach the proposed entry minute before applying this check.

The shared runtime data directory retains entry settings by side and run window so the conflict check can use the opposite engine's active price-drift and stablecoin settings. A direction without a recorded policy for that minute uses its documented defaults.

## Direction-specific paper engines

Run the engines from the runtime root with a separate output directory for each.

```sh
PYTHONPATH=ops python data/stop33-paper-4h.1xwU2lKH/run.py data/stop33-short
PYTHONPATH=ops python data/stop33-paper-4h.1xwU2lKH/run_long.py data/stop33-long
```

The SHORT launcher reads only SHORT candidates from Matrix. The LONG launcher reads only LONG candidates. Each writes its own state, candidate evidence, and reports. A direction-specific lock prevents duplicate instances of that engine, and an output lock prevents the engines from sharing a directory. Start fresh directories when moving from the old combined mode. A legacy SHORT-only state can resume with its existing settings.

LONG defaults to stablecoin exclusion and a 0.20% directional entry-drift limit. SHORT retains its original defaults and accepts `--exclude-stablecoins` and `--max-entry-chase-pct 0.20` when those filters are needed. Filtered entries are reported as `ENTRY_CHASE`.

The LONG setup requires positive trailing 24-hour BTC return on closed Binance futures candles. The previous 15-minute RSI(14) must be below 40 and the current RSI must be between 40 and 58. The current candle must close above its open and the previous candle's high, at or above 65% of its own range. Relative volume must be at least 0.85 times the previous 12 candles' average, and 5-minute CHOP(14) must be below 61.8. Supply closed BTC history for this filter.

Both engines use the existing HYBRID stop and target scheme. Each applies its per-symbol position limit to its own state.
