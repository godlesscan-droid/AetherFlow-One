# AetherFlow V2 integrated research package 1.0

Binance only; STOP33 retired. No wallet, API credentials, paid API, orders, capital or leverage.
Do not interrupt the already-running Oracle 24h audit. Updating source does not restart it.
This release is an offline paper-research package, NOT a deployed 24/7 trading engine.

## Three models and seven roles
SCOUT = verified active catalog (live) / archive-shaped proxy (historical), closed minute grid.
RUG = 5m quote turnover >=100,000 USDT, >=100 trades and feasible stop distance.
BUNDLE = candle body >=50% of range, range <=3 ATR; abnormal-candle proxy, not manipulation detection.
WHALES = aggressive taker-buy quote share >=58% long / <=42% short; not wallet identity.
HEAT = >=1.5x prior 12 five-minute average volume, matching candle and close direction.
CHIEF = 15m trend (last 4 versus preceding 4 closes), independent long/short decisions,
reject simultaneous directions per model. Baseline uses all four proxies and trend.
BASELINE_PLUS_BREAKOUT additionally requires a 15m close-confirmed horizontal boundary
breakout. BREAKOUT standalone requires liquidity/risk, candle integrity and pattern.
EXIT = three equal risk-weight installments at consecutive eligible minute opens,
max five positions/model, no chasing beyond .25R, fixed stop max(.5% price,1.5 ATR5m)
with max 3% risk distance. Close 25% at each 1R/2R/3R; trail remainder by 1.5R.
Trail from prior closed bars only; time exit at six hours. Gap stops modeled at adverse open.
Ambiguous same-minute stop/target and missing/late exit evidence remain unresolved, not losses
or fabricated closes. Partial fills use modeled prices, not guaranteed executable fills.
Model fee .05% and slip .03% per side; results normalized to planned 1R, no funding included.
No real investment or capital. These are frozen, uncalibrated research hypotheses.

## Formations
Intraday adaptation of publicly documented horizontal breakout principles: 12 completed
prior hours, >=3 distinct touches separated by retracement; close beyond level on 15m
and strong candle; trend filter SMA20 hours. This is a deliberately shorter independent
hypothesis than the earlier proposed SMA200 hours/days, not Aksel Kibar's verified exact
rules. The specific X post remains inaccessible. Daily/200-hour variant and automated
triangle identification NOT implemented in this release. All models share >=21h contiguous
warmup for comparable opportunity sets. For first 24h Oracle replay only the last ~3h are
eligible; late/recovered inputs reset warmup. Historical evaluation uses a separate warmup day.

## Single package
```sh
cd ~/AetherFlow-V2
git pull --ff-only
bash research/aetherflow_v2/run_package.sh --check-only
# After the 24h audit has finished and passed:
bash research/aetherflow_v2/run_package.sh --historical
```
Without --historical the script only replays the audited Oracle database. With --historical
it also downloads the three predetermined archive evaluation days and each prior warmup
day. It uses no second exchange. Date choices 2026-10-12, 2026-11-01, 2026-12-01 fixed before
strategy results. Prior-day warmup is not traded. Archive presence / positive activity is
NOT official historical exchange-listing status; archive shape also cannot prove underlying
asset classification. Known non-coin symbols excluded, remaining uncertain historical
eligibility explicitly labeled proxy. All archive outputs are exploratory, never strict
100-closed validation. No future data used in indicators; selecting only full archive days
creates retrospective data-availability selection bias, disclosed in reports.

## Output and acceptance
Each model: actual counts, first 100 chronological confirmed closes if available, separate
LONG/SHORT statistics, net R before funding, wins/losses, TP steps, stop/trail/time exits,
closed-trade drawdown, unresolved and rejected counts, CSVs and JSON. First-100 tie break
by symbol on same-minute closes; no forced trades or forced direction balance. Additional
verified nonoverlapping audit windows can be supplied via repeated --audit flags.
24h gate validates report, database integrity and actual row/source/symbol counts; no
replay if gate fails. Actual paper returns not established by unit tests.
Live real-time gap repair, continuous production service, fully verified historical instrument
catalog, applicable funding settlements, order-book fill modeling and 200-day variant remain
outside this release. No paid services or additional venue needed for the implemented models.
