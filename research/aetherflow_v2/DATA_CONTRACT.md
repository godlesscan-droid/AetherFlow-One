# AetherFlow V2 — data-first, Binance only

Separate research branch; STOP33 and Pump.fun untouched. No orders, accounts, leverage or deployment.
Primary universe: active Binance USD-M USDT perpetuals excluding stablecoin bases. Archive universe
must be reconstructed point-in-time, never substitute today's listings for historical ones.
Binance is the sole mandatory venue. No OKX/Bybit dependency or substitution of their prices.

## Shared research data
One-minute closed trade-price candles, UTC open milliseconds. OHLC, base and quote volume, trade
count, taker-buy base/quote volume. Aggregate 5m/15m/1h locally from complete constituent minutes.
Liquidity proxy = traded quote volume; flow proxy = taker-buy/sell imbalance. These do not establish
depth, wallet identity or manipulation. Actual order book/spread, funding quotes, OI and external
confirmation are NOT entry prerequisites unless historical/live equivalence is separately validated.
Funding settlement and fees must be accounted for or clearly separated from price-only returns.

Live: Binance market WebSocket closed klines. REST bounded gap recovery, no synthetic bars,
deduplicate by symbol/open time and reject conflicting values. Historical: Data Vision daily/monthly
ZIP verified against official SHA256. REST recovery only when actually supported. Archive arrival
is not original live receipt time. Record source, event/receipt time, gaps, schema and conflicts.
On missing/stale/inconsistent required evidence: no new entries. Existing paper position with
missing exit evidence stays unresolved; no invented TP/SL. Same-minute ambiguous TP/SL needs
verified finer trade data or remains ambiguous.

## Gates before strategy
1. Verify archive sample and exact schema; prove REST/WS access on intended host.
2. Expand to full eligible catalog with independent inventory reconciliation and explicit exclusions.
3. 24h collector run: per-symbol expected/received minutes, gap recovery, p50/p95/p99 delay,
   conflicts, throttles, reconnects, and source availability. Target >=99.9% closed-minute coverage
   after recovery, zero duplicate/conflicting accepted records, 100% required input completeness
   for admitted decisions. No guaranteed uptime; 429 backoff, 418 halt; do not bypass restrictions.
4. Only after data gates: independent LONG/SHORT hypotheses, reject simultaneous candidates,
   paper-only chronological replay of 100 total confirmed closes with complete input and exit evidence.
5. Test performance on multiple predeclared market periods, no threshold tuning on holdout.

Initial pilot verifies archive and REST access only, not full-market collection or performance.
No paid data services. Hosting cost separate. Optional second venue is a future independent
quality check only, not a required feature. No 0.35s execution or 2s risk guarantee.
