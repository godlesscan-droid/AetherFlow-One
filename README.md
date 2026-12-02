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

The LONG setup requires a positive trailing 24-hour BTC return on closed Binance futures candles. On the traded contract, the previous 15-minute RSI(14) must be below 40 and the current RSI must be between 40 and 58. The current candle must close above its open and the previous candle's high, at or above 65% of its own low-to-high range. Relative volume must be at least 0.85 times the preceding 12-candle average and 5-minute CHOP(14) must be below 61.8. The existing SHORT candidate logic applies to SHORTs.

The LONG gate uses 100 complete 15-minute candles aggregated from the Binance history. The runner also uses the original per-symbol exposure limit and HYBRID stop and target scheme, with levels placed for the selected side. Supply fresh LONG and SHORT Matrix groups, including closed BTC history for the market filter. Start a new output directory when upgrading an existing bidirectional state to this LONG rule version.
