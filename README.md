# STOP33_SHORT_ONLY

Source-only retention. The STOP33 runner and its required candidate, price-collection, snapshot, entry and TP/STOP modules are retained. No historical results, paper accounts, candle archives, databases or runtime credentials are stored in this tree.

Runtime root previously /opt/aetherflow-one. External RINNG, Cryptofeed/Cryptostore, NumPy, Polars, PostgreSQL and Python environments required; exact installed versions and locally modified package code have not yet been recovered from Oracle. This is not a verified standalone deployment package. The original runner requires config/paper.json with dry_run=true and a fresh independent Matrix candidate stream plus snapshots and candle history. Do not run live orders. Do not reuse old state or reports.

## Upstream source pins from original installation

- RINNG: https://github.com/RinNguyens/rinng.git @ 8bc61086531a224a5e08a1c61783fdfa2d2161b6 (Python 3.12.16)
- Cryptofeed: https://github.com/bmoscon/cryptofeed.git @ 773fc37894706d9bb7c708c4f46a30f83aba3ad5
- Cryptostore: https://github.com/bmoscon/cryptostore.git @ f018d50687d9813c021e651dae60e5f90b9bdb28 (collector Python 3.15.2)
- Original installation NumPy 2.5.5, Polars 2.2.0. Current Oracle revisions and local source changes remain to be verified; do not treat these initial pins as proof of exact runtime parity.

## Paper-test entry guard

With the runtime inputs available, append `--max-entry-chase-pct 0.20` after the runner's output-directory argument to screen SHORT entries that have already fallen at least 0.20% from the Matrix entry. Omit the option for the baseline admission rule. Use a separate output directory for a different threshold. Filtered entries are reported as `ENTRY_CHASE`.
