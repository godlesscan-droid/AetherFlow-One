# LONG V3 isolated research

Base STOP33 commit: d1193d26f54ebc5b78cffbe449f418c10830ea1c. Existing production/paper sources are not modified. No order endpoints, account access, capital, leverage, or deployment.

The first CI run is a bounded data-access and strict-replay pilot. Fixed, illustrative liquid-contract universe: BTCUSDT ETHUSDT SOLUSDT XRPUSDT ADAUSDT BNBUSDT. UTC archive window 2026-10-07 through 2026-10-16 exclusive; entry window 2026-10-12 through 2026-10-13 exclusive; earlier bars warm up the indicators and later bars resolve exits. This is not a representative all-contract or independent holdout study.

The strict engine requires point-in-time verified catalog records and complete opposite SHORT eligibility at each prospective entry. Historical candles or absent closed SHORT trades do not establish either input. Empty evidence tables deliberately block admission; never set unknown values to false or infer listing status from missing data. The OKX trend/breakout confirmation in V3 is an experimental replacement, not native RINNG parity. Candidate and closure counts, missing-data statuses and the data manifest must be reported separately. CI success does not imply that the 100-trade target was reached.

Raw candle data remains on the ephemeral runner. Only manifest and replay evidence are uploaded as short-retention Actions artifacts. No automatic deployment or merges.
