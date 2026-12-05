# Optional research hypothesis: horizontal-boundary breakout confirmation

Status: SPECIFICATION ONLY; inactive. Not integrated into admission, no orders.
The user provided https://x.com/techcharts/status/2128403558135414885 .
The specific post was inaccessible; this is not a transcription or verified reproduction
of that post. The following principles are supported by separate public educational sources:

- https://blog.techcharts.net/2022/09/26/triangles/
  Prefer well-defined horizontal boundaries, at least three touches, ascending/descending triangles.
- https://blog.techcharts.net/2022/08/08/head-shoulder-continuation/
  Well-defined neckline, daily close with a strong candle in trend, partial profit on strong trends.
- https://threadreaderapp.com/thread/1352984879768756228.html
  Upside break above 200-day MA; downside break below it.
- https://threadreaderapp.com/thread/1226603817736835078.html
  Breakouts with no retest, normal/deep retest, failed breakout.

## Fit with V2 data contract
Use exclusively Binance verified closed OHLC candles, derived from complete constituent minutes,
or official higher-timeframe archives reconciled against them. No external venue, wallet, order-book,
funding-quote or subscription requirement. Current spot/futures spread is not implied by price data.
Do not enable trading or strategy replay until DATA_CONTRACT.md data gates pass.

## Two separate experiments (not the author's calibrated rules)
A. Daily-scale classical variant: 200 closed daily candles minimum for SMA200, with explicitly
   verified warm-up and point-in-time listing history. Newer symbols without sufficient history
   are UNKNOWN for this variant, not a failed trade. Require a known horizontal boundary tested
   at least three distinct times before signal; consider rectangle and directional triangle
   patterns separately. Breakout must close above resistance for LONG, breakdown below support
   for SHORT, with the direction on the correct side of SMA200.
B. Intraday adaptation: use completed 1h candles for boundary/trend and 15m confirmation,
   same three distinct prior touches; a 200-hour average is an independent hypothesis, NOT
   a substitute claimed to be equivalent to the author's 200-day average. Do not require
   both variants simultaneously. Choose and freeze all lookbacks, tolerance, touch separation,
   body/range and ATR thresholds before testing. Start with horizontal breakouts rather than
   claiming an automated detector already recognizes all classical patterns.

## Entry, exit and evidence
For each direction separately, calculate levels solely from candles closed before the confirming
candle. Distinct tests require a separation/retracement rule; consecutive near-boundary candles
must not count as independent touches. Require a close beyond the level, not merely a wick.
Record candle body and close location, distance beyond boundary, pattern height, trend and
retest status. Strong candle versus ATR and allowable price chase are proposed research
features, not exact source thresholds. No assumption that all valid breakouts retest.
If retest is a separate admission variant, wait for it to occur; never use subsequent bars
to approve a past entry. Model entries no earlier than next executable observation.
Evaluate failure/invalidation relative to the pattern; compare with V2 existing exit policy
without changing entry and exit together. If both directions are eligible at the same time,
reject both. Missing data blocks admission. No synthetic bars or forced direction counts.

## Evaluation
Pre-register chronological periods covering rising, falling, ranging markets and freeze thresholds.
Compare the same eligible universe, dates and costs: V2 baseline, baseline plus breakout filter,
and standalone breakout hypothesis. Use equal exit rules for entry-filter comparison. Report
candidate funnel, availability, counts per side, TP/SL, net expectancy in R after modeled fees,
slippage and applicable funding (or explicitly price-only), drawdown and trade frequency.
100 total confirmed closed paper trades is a target, not proof; report actual counts, including
zero, and out-of-sample results. Never optimize using holdout results or force trades.
Only activate a filter if out-of-sample evidence supports added value without unacceptable
loss of opportunities. Exact supplied post still needs inspection before claiming fidelity.
