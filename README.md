# AetherFlow One

Clean integration project; no legacy AetherFlow or Crypto Early Flow code is imported.

## Upstream sources

| Component | Repository | Pinned commit |
|---|---|---|
| Feed | https://github.com/bmoscon/cryptofeed | `773fc37894706d9bb7c708c4f46a30f83aba3ad5` |
| Storage | https://github.com/bmoscon/cryptostore | `f018d50687d9813c021e651dae60e5f90b9bdb28` |
| Analysis | https://github.com/RinNguyens/rinng | `8bc61086531a224a5e08a1c61783fdfa2d2161b6` |
| Research methodology | https://github.com/pavel-shkliar/Trading-research | `ce40c1e5f682e3528d8a9d52f9e291183f13aa8b` |
| Execution / FreqAI | https://github.com/freqtrade/freqtrade | `4cf0351e08d26e96a6429ef48103b726bb230cf8` |

## Architecture

Continuous normalized market data -> persistent storage -> closed-window analysis -> research validation -> Freqtrade dry-run. Use upstream interfaces rather than rebuilding them. Additional analysis must remain compatible with source architecture. Preserve source attribution and licensing; Trading-research is a methodological reference, not a licensed trading strategy to copy.

Target: scan all eligible futures markets every 15 minutes with at least two reliable independent exchange sources. No invented data, no silent missing-data substitutions. Full coverage is not yet verified. Ensemble and LightGBM integration require real causal data and out-of-sample evaluation; no fabricated model confidence.

## Paper configuration

Starting wallet 500 USDT; requested leverage 10x subject to exchange and risk constraints; risk budget 0.5% per trade, not a guaranteed loss cap. Only qualified LONG/SHORT signals. Dry-run only, no authenticated orders. Live activation requires separate explicit approval and successful evaluation.

## Deployment

Oracle root: `/opt/aetherflow-one`. Source repositories reside under `upstream/`; isolated environments under `environments/`. This GitHub repository contains new integration code only, never raw market data, secrets, databases, environments or old packages.

Status: original source checkout confirmed on Oracle; dependency installation, integrated runtime, full-market coverage, and paper fills not yet verified.
