# STOP33

Source-only retention. The STOP33 runner and its required candidate, price-collection, snapshot, entry and TP/STOP modules are retained. No historical results, paper accounts, candle archives, databases or runtime credentials are stored in this tree.

Runtime root previously /opt/aetherflow-one. External RINNG, Cryptofeed/Cryptostore, NumPy, Polars, PostgreSQL and Python environments required; exact installed versions and locally modified package code have not yet been recovered from Oracle. This is not a verified standalone deployment package. The original runner requires config/paper.json with dry_run=true and a fresh independent Matrix candidate stream plus snapshots and candle history. Do not run live orders. Do not reuse old state or reports.

## Upstream source pins from original installation

- RINNG: https://github.com/RinNguyens/rinng.git @ 8bc61086531a224a5e08a1c61783fdfa2d2161b6 (Python 3.12.16)
- Cryptofeed: https://github.com/bmoscon/cryptofeed.git @ 773fc37894706d9bb7c708c4f46a30f83aba3ad5
- Cryptostore: https://github.com/bmoscon/cryptostore.git @ f018d50687d9813c021e651dae60e5f90b9bdb28 (collector Python 3.15.2)
- Original installation NumPy 2.5.5, Polars 2.2.0. Current Oracle revisions and local source changes remain to be verified; do not treat these initial pins as proof of exact runtime parity.

## Paper-test entry guard

With the runtime inputs available, append `--max-entry-chase-pct 0.20` after the runner's output-directory argument to screen SHORT entries that have already fallen at least 0.20% from the Matrix entry. Omit the option for the baseline admission rule. Use a separate output directory for a different threshold. Filtered entries are reported as `ENTRY_CHASE`.

## Bidirectional paper mode

Run the existing runner with `--enable-long` and a separate output directory to evaluate both SHORT and LONG Matrix candidates. This mode defaults to a 0.20% directional entry-drift limit and excludes contracts whose base is in the stablecoin list. Reports include outcomes by side.

The LONG setup requires EMA20 above EMA50 on completed 15-minute candles, a previous-candle low at or below its EMA20, and a bullish candle closing above both the current EMA20 and the previous high. RSI(14) must be between 52 and 68, relative volume must be at least 1.15 times the average of the preceding 12 candles, and 5-minute CHOP(14) must be below 61.8. The existing SHORT candidate logic applies to SHORTs.

The LONG gate uses 100 complete 15-minute candles aggregated from the Binance history. The runner also uses the original per-symbol exposure limit and HYBRID stop and target scheme, with levels placed for the selected side. Supply fresh long and short Matrix groups and the existing candle inputs when running the paper mode.
