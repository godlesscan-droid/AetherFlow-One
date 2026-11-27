"""Native Rinng research scan; never submits orders."""
import json
import math
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
from rinng.analysis import agents
from rinng.exchanges.binance import Binance
from rinng.exchanges.okx import Okx
from rinng.exchanges.listing import fetch_binance, fetch_okx
from rinng.exchanges.ratelimit import IpBanned, RateLimited
from rinng.store.schemas import OHLCV, rows_to_frame

ROOT = Path("/opt/aetherflow-one")
CACHE = ROOT / "data" / "rinng_history"
CACHE.mkdir(parents=True, exist_ok=True)
CUTOFF = datetime.fromtimestamp(int(time.time()) // 900 * 900, UTC)
ASOF = datetime.now(UTC)
MIN_TURNOVER = 2_000_000

def sql(q):
    env = dict(os.environ, PGHOST="/var/run/postgresql", PGDATABASE="aetherflow_one")
    return json.loads(subprocess.check_output(["psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-c", q], env=env, text=True))

def save_json(path, value):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, allow_nan=False, default=str))
    tmp.replace(path)

def bars(api, ex, symbol, venue, tf, days):
    path = CACHE / ex / symbol / (tf + ".parquet")
    path.parent.mkdir(parents=True, exist_ok=True)
    step = timedelta(minutes=5 if tf == "5m" else 60)
    end = datetime.fromtimestamp(int(CUTOFF.timestamp()) // int(step.total_seconds()) * int(step.total_seconds()), UTC)
    start = end - timedelta(days=days)
    old = pl.read_parquet(path) if path.exists() else None
    since = start
    if old is not None and old.height:
        since = max(start, old["open_time"].max() - step)
    rows = [r for page in api.klines(venue, tf, since, end) for r in page] if since < end else []
    frames = ([old] if old is not None else []) + ([rows_to_frame(OHLCV, rows, exchange=ex, symbol=symbol, timeframe=tf)] if rows else [])
    if not frames:
        raise ValueError("no candles")
    f = pl.concat(frames).filter(pl.col("is_closed") & (pl.col("open_time") >= start) & (pl.col("open_time") < end)).unique(subset=["open_time"], keep="last").sort("open_time")
    tmp = path.with_suffix(".tmp")
    f.write_parquet(tmp)
    tmp.replace(path)
    return f, end, step

def complete(f, end, step, n):
    tail = f.tail(n)
    return tail.height == n and tail["open_time"][-1] == end-step and all(b-a == step for a,b in zip(tail["open_time"][:-1],tail["open_time"][1:]))

def run_venue(ex, mapping, bases, funding):
    api = Binance() if ex == "binance" else Okx()
    out = {}
    rejected = {}
    errors = []
    for i, base in enumerate(bases):
        symbol = base + "-USDT-PERP"
        try:
            o,end,step = bars(api,ex,symbol,mapping[base],"5m",3)
            if not complete(o,end,step,288):
                rejected[symbol] = "incomplete_24h"
                continue
            if o.height < 250 or not complete(o,end,step,o.height):
                rejected[symbol] = "history_gap"
                continue
            turnover = o.tail(288)["quote_volume"].sum()
            if turnover is None or turnover < MIN_TURNOVER:
                rejected[symbol] = "low_turnover"
                continue
            h,hend,hstep = bars(api,ex,symbol,mapping[base],"1h",30)
            if not complete(h,hend,hstep,30):
                rejected[symbol] = "incomplete_1h"
                continue
            h = h.tail(720)
            key = ("BINANCE_FUTURES" if ex=="binance" else "OKX",symbol)
            rate = funding.get(key)
            derivs = {"funding":{"rate_pct":100*rate}} if rate is not None else {}
            chg = (float(o["close"][-1])/float(o["close"][-289])-1)*100 if o.height>=289 else None
            s = agents.snapshot(o,h,derivs=derivs,price_chg_24h=chg)
            vs = agents.votes(s)
            v = agents.verdict(vs)
            out[symbol] = {"verdict":v,"agents":[x.to_json() for x in vs],"scenarios":agents.scenarios(s,vs,v["lean"]),"last_close":end.isoformat(),"quote_turnover_24h":turnover}
        except (IpBanned,RateLimited) as e:
            errors.append({"symbol":symbol,"error":str(e)[:250]})
            break
        except Exception as e:
            errors.append({"symbol":symbol,"error":f"{type(e).__name__}: {e}"[:250]})
        finally:
            if (i+1)%50==0:
                print(ex,i+1,"of",len(bases),"analyzed",len(out),"errors",len(errors),flush=True)
    return {"analyzed":out,"rejected":rejected,"errors":errors}

def main():
    started=time.monotonic()
    b,k=fetch_binance(),fetch_okx()
    common=sorted(set(b)&set(k))
    if not common:
        raise RuntimeError("no common active instruments")
    print("COMMON_ACTIVE",len(common), "CUTOFF",CUTOFF,flush=True)
    rows=sql("SELECT coalesce(json_agg(t),'[]'::json) FROM (SELECT DISTINCT ON(exchange,symbol) exchange,symbol,last_value::float8 AS rate FROM market_5m WHERE channel='funding' AND known_at <= now() AND last_event <= '"+CUTOFF.isoformat()+"' AND last_event > '"+(CUTOFF-timedelta(minutes=30)).isoformat()+"' ORDER BY exchange,symbol,last_event DESC,last_received DESC) t")
    funding={(r["exchange"],r["symbol"]):r["rate"] for r in rows if r["rate"] is not None}
    with ThreadPoolExecutor(max_workers=2) as pool:
        f=pool.submit(run_venue,"binance",b,common,funding)
        g=pool.submit(run_venue,"okx",k,common,funding)
        x,y=f.result(),g.result()
    shared=sorted(set(x["analyzed"])&set(y["analyzed"]))
    agree=[{"symbol":s,"lean":x["analyzed"][s]["verdict"]["lean"]} for s in shared if x["analyzed"][s]["verdict"]["lean"] in ("long","short") and x["analyzed"][s]["verdict"]["lean"]==y["analyzed"][s]["verdict"]["lean"]]
    report={"cutoff":CUTOFF.isoformat(),"completed_at":datetime.now(UTC).isoformat(),"duration_s":round(time.monotonic()-started,1),"common_active":len(common),"dual_analyzed":len(shared),"direction_agreement":agree,"venues":{"binance":x,"okx":y},"research_only":True,"paper_orders":False,"projection_enabled":False,"oi_enabled":False}
    save_json(ROOT/"data"/"rinng-scan.json",report)
    print("SCAN_COMPLETE",json.dumps({k:report[k] for k in ("common_active","dual_analyzed","duration_s","paper_orders")}),"direction_agreement",len(agree),flush=True)

if __name__=="__main__":
    main()
