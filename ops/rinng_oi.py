import json
import math
from pathlib import Path
from datetime import UTC, datetime, timedelta
from concurrent.futures import ThreadPoolExecutor

from rinng.exchanges.binance import Binance
from rinng.exchanges.okx import Okx
from rinng.exchanges.ratelimit import IpBanned, RateLimited

root = Path("/opt/aetherflow-one")
r = json.loads((root/"data/rinng-scan.json").read_text())

cut = datetime.now(UTC).replace(minute=0,second=0,microsecond=0)
end = cut.replace(minute=0, second=0, microsecond=0)
start = end-timedelta(hours=24)

symbols=sorted(
    r["venues"]["binance"]["analyzed"]
)

def collect(ex):
    api=Binance() if ex=="binance" else Okx()
    selected=sorted(
        set(symbols)&set(
            r["venues"][ex]["analyzed"]
        )
    )

    out, errors = {}, {}

    for i,symbol in enumerate(selected,1):
        base = symbol.removesuffix("-USDT-PERP")
        venue = base+"USDT" if ex=="binance" \
            else base+"-USDT-SWAP"

        try:

            rows = [
                row
                for page in api.open_interest(
                    venue,"1h",
                    start-timedelta(hours=1) if ex=="okx" else start,
                    min(datetime.now(UTC),end+timedelta(hours=1))
                    if ex=="okx" else end+timedelta(milliseconds=1)
                )
                for row in page
            ]

            points = {
                int(row["time"]):float(row["oi_base"])
                for row in rows
                if row.get("oi_base") is not None
            }

            first = points.get(int(start.timestamp()*1000))
            last = points.get(int(end.timestamp()*1000))

            if first is None or last is None:
                raise ValueError("missing_aligned_oi")

            if not math.isfinite(first) or not math.isfinite(last):
                raise ValueError("invalid_oi")

            if first<=0 or last<=0:
                raise ValueError("nonpositive_oi")

            out[symbol] = {
                "chg_24h":(last/first-1)*100,
                "start":start.isoformat(),
                "end":end.isoformat(),
                "known_at":datetime.now(UTC).isoformat(),
                "points":len(points),
                "source":"rinng_native_api"
            }

        except (IpBanned,RateLimited) as e:
            errors[symbol]=str(e)[:200]
            break

        except Exception as e:
            errors[symbol]=str(e)[:200]

        if i%25==0:
            print(ex,i,len(selected),
                  "valid",len(out),
                  "errors",len(errors),flush=True)

    return {"valid":out,"errors":errors}

def safe_collect(ex):
    try:
        return collect(ex)
    except Exception as e:
        return {
            "valid":{},
            "errors":{"__venue__":str(e)[:250]}
        }

with ThreadPoolExecutor(max_workers=2) as pool:
    fs={
        ex:pool.submit(safe_collect,ex)
        for ex in ("binance","okx")
    }
    results={ex:f.result() for ex,f in fs.items()}

shared=set(results["binance"]["valid"]) & \
       set(results["okx"]["valid"])

report={
    "cutoff":cut.isoformat(),
    "completed_at":datetime.now(UTC).isoformat(),
    "candidates":len(symbols),
    "dual_oi":len(shared),
    "venues":results,
    "research_only":True
}

p=root/"data/rinng-oi.json"
tmp=p.with_suffix(".tmp")
tmp.write_text(json.dumps(report,allow_nan=False))
tmp.replace(p)

print("OI_COMPLETE",
      "candidates",len(symbols),
      "binance",len(results["binance"]["valid"]),
      "okx",len(results["okx"]["valid"]),
      "dual_oi",len(shared),flush=True)
