import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
from rinng.analysis import forecast

ROOT=Path("/opt/aetherflow-one")
HORIZON=48

r=json.loads((ROOT/"data/rinng-scan.json").read_text())
cut=datetime.fromisoformat(r["cutoff"])
dest=ROOT/"data/rinng-projection.json"

results={}

for ex in r["venues"]:
    valid={}
    errors={}

    for i,(symbol,row) in enumerate(
        r["venues"][ex]["analyzed"].items(),1
    ):
        try:
            path=ROOT/"data/rinng_history"/ex/symbol/"5m.parquet"

            o=pl.read_parquet(path).filter(
                pl.col("open_time")<cut
            ).sort("open_time")

            if o.height<600:
                raise ValueError("insufficient_history")

            if o["open_time"][-1]+timedelta(minutes=5)!=cut:
                raise ValueError("stale_history")

            if not (
                o["open_time"].diff().drop_nulls()
                ==timedelta(minutes=5)
            ).all():
                raise ValueError("history_gap")

            prepared=forecast.prepare(o)

            fc=forecast.forecast_at(
                prepared,o.height-1,HORIZON
            )

            if fc is None:
                raise ValueError("projection_unavailable")

            stats=forecast.walk_forward(
                o,HORIZON,
                prepared=prepared,
                max_origins=24
            )

            scenarios=[]

            for p in row["scenarios"]:
                scenarios.append({
                    "side":p["side"],
                    "entry_touch":fc.touch_probability(
                        float(p["entry"])
                    ),
                    "target_touch":fc.touch_probability(
                        float(p["target"])
                    ),
                    "stop_touch":fc.touch_probability(
                        float(p["stop"])
                    )
                })

            valid[symbol]={
                "history_bars":o.height,
                "pool":fc.pool,
                "analogs":fc.analogs,
                "close":fc.close,
                "quantiles_4h":{
                    str(q):float(fc.quantiles[j,-1])
                    for j,q in enumerate(forecast.QUANTILES)
                },
                "validation":stats,
                "scenarios":scenarios,
                "known_at":datetime.now(UTC).isoformat()
            }

        except Exception as e:
            errors[symbol]=str(e)[:200]

        if i%25==0:
            print(ex,i,"valid",len(valid),
                  "errors",len(errors),flush=True)

    results[ex]={"valid":valid,"errors":errors}

shared=set(results["binance"]["valid"]) & \
       set(results["okx"]["valid"])

out={
    "cutoff":cut.isoformat(),
    "completed_at":datetime.now(UTC).isoformat(),
    "horizon_minutes":240,
    "dual_projection":len(shared),
    "venues":results,
    "research_only":True,
    "paper_signal_enabled":False
}

tmp=dest.with_suffix(".tmp")
tmp.write_text(json.dumps(out,allow_nan=False))
tmp.replace(dest)

print("PROJECTION_COMPLETE",
      "binance",len(results["binance"]["valid"]),
      "okx",len(results["okx"]["valid"]),
      "dual",len(shared),flush=True)
