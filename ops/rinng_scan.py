import json
from dataclasses import replace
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
CACHE = ROOT / "data/rinng_history"
CUT = datetime.fromtimestamp(int(time.time())//900*900, UTC)


ASOF = datetime.now(UTC)

try:
    OI = json.loads((ROOT/"data/rinng-oi.json").read_text())
except Exception:
    OI = {}



def _okx_json_blocks(raw):

    import json

    decoder=json.JSONDecoder()

    pos=0
    result=[]

    while pos<len(raw):

        while pos<len(raw) and raw[pos].isspace():
            pos+=1

        if pos>=len(raw):
            break

        try:

            value,end=decoder.raw_decode(raw,pos)

        except json.JSONDecodeError as exc:

            raise ValueError(
                "INVALID_JSON_STREAM_AT_"
                +str(exc.pos)
            ) from exc

        result.append(value)
        pos=end

    return result


def _okx_split_flow(cut,asof,verify=False):

    import json,os,subprocess

    from datetime import datetime,timedelta

    params={
        "start":"'"+(
            cut-timedelta(hours=3)
        ).isoformat()+"'",
        "end":"'"+cut.isoformat()+"'",
        "asof":"'"+asof.isoformat()+"'"
    }

    t="\n        SELECT symbol,event_window AS bucket,\n            sum(buy_qty) AS buys,\n            sum(sell_qty) AS sells\n        FROM market_5m\n        WHERE exchange='OKX'\n          AND channel='trades'\n          AND event_window >= %(start)s\n          AND event_window < %(end)s\n          AND known_at <= %(asof)s\n        GROUP BY 1,2\n    " % params
    flow="SELECT coalesce(json_agg(x),'[]'::json) FROM ( SELECT symbol,bucket, buys::float8 AS buys, sells::float8 AS sells FROM (\n        SELECT symbol,event_window AS bucket,\n            sum(buy_qty) AS buys,\n            sum(sell_qty) AS sells\n        FROM market_5m\n        WHERE exchange='OKX'\n          AND channel='trades'\n          AND event_window >= %(start)s\n          AND event_window < %(end)s\n          AND known_at <= %(asof)s\n        GROUP BY 1,2\n    ) f ) x" % params
    volume="WITH c AS (\n        SELECT DISTINCT ON (symbol,candle_start)\n            symbol,candle_start,volume\n        FROM candles\n        WHERE exchange='OKX' AND symbol IN (__OKX_BATCH_SYMBOLS__)\n          AND interval='1m'\n          AND closed=true\n          AND candle_start >= %(start)s\n          AND candle_start < %(end)s\n          AND receipt_timestamp <= %(asof)s\n        ORDER BY symbol,candle_start,receipt_timestamp DESC\n    ),v AS (\n        SELECT symbol,\n            date_bin(\n                interval '5 minutes',candle_start,\n                timestamptz '2000-01-01'\n            ) AS bucket,\n            sum(volume) AS volume,\n            count(*) AS minutes\n        FROM c GROUP BY 1,2\n    ) SELECT coalesce(json_agg(x),'[]'::json) FROM ( SELECT symbol,bucket, volume::float8 AS volume,minutes FROM v ) x" % params
    reference="\n    WITH c AS (\n        SELECT DISTINCT ON (symbol,candle_start)\n            symbol,candle_start,volume\n        FROM candles\n        WHERE exchange='OKX' AND symbol IN (__OKX_BATCH_SYMBOLS__)\n          AND interval='1m'\n          AND closed=true\n          AND candle_start >= %(start)s\n          AND candle_start < %(end)s\n          AND receipt_timestamp <= %(asof)s\n        ORDER BY symbol,candle_start,receipt_timestamp DESC\n    ),\n    v AS (\n        SELECT symbol,\n            date_bin(\n                interval '5 minutes',candle_start,\n                timestamptz '2000-01-01'\n            ) AS bucket,\n            sum(volume) AS volume,\n            count(*) AS minutes\n        FROM c GROUP BY 1,2\n    ),\n    t AS (\n        SELECT symbol,event_window AS bucket,\n            sum(buy_qty) AS buys,\n            sum(sell_qty) AS sells\n        FROM market_5m\n        WHERE exchange='OKX' AND symbol IN (__OKX_BATCH_SYMBOLS__)\n          AND channel='trades'\n          AND event_window >= %(start)s\n          AND event_window < %(end)s\n          AND known_at <= %(asof)s\n        GROUP BY 1,2\n    )\n    SELECT coalesce(json_agg(x),'[]'::json)\n    FROM (\n        SELECT v.symbol,v.bucket,\n            v.volume::float8 AS volume,\n            v.minutes,\n            t.buys::float8 AS buys,\n            t.sells::float8 AS sells\n        FROM v JOIN t USING(symbol,bucket)\n    ) x\n    " % params

    marker="__OKX_BATCH_SYMBOLS__"

    def batches(sql):

        assert "$afbatch$" not in sql

        return (
            "SELECT replace("
            "$afbatch$"+sql+"$afbatch$,"
            "'"+marker+"',"
            "string_agg(quote_literal(symbol),"
            "',' ORDER BY symbol)) "
            "FROM ("
            " SELECT symbol,"
            " (row_number() OVER "
            "(ORDER BY symbol)-1)/32 AS batch"
            " FROM (SELECT DISTINCT symbol"
            " FROM ("+t+") f) s"
            ") b GROUP BY batch ORDER BY batch"
            "\n\\gexec\n"
        )

    script=(
        "BEGIN ISOLATION LEVEL "
        "REPEATABLE READ READ ONLY;\n"
        +flow+";\n"
        +batches(volume)
    )

    if verify:

        script+=(
            "SELECT '\"REFERENCE_START\"';\n"
            +batches(reference)
        )

    script+="COMMIT;\n"

    env=dict(
        os.environ,
        PGHOST="/var/run/postgresql",
        PGDATABASE="aetherflow_one",
        PGAPPNAME="aetherflow-rinng-okx-split",
        PGCONNECT_TIMEOUT="3",
        PGOPTIONS=(
            "-c statement_timeout=8000 "
            "-c lock_timeout=1000 "
            "-c default_transaction_read_only=on "
            "-c max_parallel_workers_per_gather=0"
        )
    )

    raw=subprocess.check_output(
        ["psql","-XAtq",
         "-P","pager=off",
         "-v","ON_ERROR_STOP=1",
         "-f","-"],
        input=script,
        env=env,
        text=True,
        timeout=45 if verify else 25
    )

    blocks=_okx_json_blocks(raw)

    assert blocks
    assert isinstance(blocks[0],list)

    flows=blocks[0]
    volumes=[]
    originals=[]
    ref_mode=False

    for block in blocks[1:]:

        if block=="REFERENCE_START":

            assert not ref_mode
            ref_mode=True
            continue

        assert isinstance(block,list)

        if ref_mode:
            originals.extend(block)
        else:
            volumes.extend(block)

    assert ref_mode==verify

    def indexed(rows):

        result={}

        for r in rows:

            key=(
                r["symbol"],
                datetime.fromisoformat(
                    r["bucket"]
                )
            )

            assert key not in result

            result[key]=r

        return result

    a=indexed(volumes)
    b=indexed(flows)

    merged={
        key:{**a[key],**b[key]}
        for key in a.keys()&b.keys()
    }

    if verify:

        return merged,indexed(originals),{
            "flow_rows":len(flows),
            "volume_rows":len(volumes),
            "symbols":len({
                r["symbol"] for r in flows
            }),
            "json_blocks":len(blocks),
            "same_database_snapshot":True
        }

    return merged


def load_okx_flow(asof):

    return _okx_split_flow(CUT,asof)


# OKX_CVD_READY_GATE
OKX_FLOW={}

def prepare_okx_flow():
    global OKX_FLOW

    ready=CUT+timedelta(minutes=7)

    delay=max(
        0,(ready-datetime.now(UTC)).total_seconds()
    )

    print(
        "OKX_CVD_READY_WAIT",
        round(delay,1),flush=True
    )

    if delay:
        time.sleep(delay)

    asof=datetime.now(UTC)

    try:
        OKX_FLOW=load_okx_flow(asof)

        print(
            "OKX_FLOW_WINDOWS",len(OKX_FLOW),
            "KNOWN_AT",asof.isoformat(),
            flush=True
        )

    except Exception as e:
        OKX_FLOW={}

        print(
            "OKX_FLOW_LOAD_ERROR",
            str(e)[:250],flush=True
        )


def cvd_research(symbol,s,o,ex="okx"):
    if o.height<37:
        return {"status":"insufficient_history"}

    bars=o.tail(36).to_dicts()
    deltas=[]
    volumes=[]
    coverage=[]

    for bar in bars:
        r=OKX_FLOW.get((symbol,bar["open_time"]))
        if not r or r["minutes"]!=5:
            return {"status":"incomplete_windows"}

        if any(r[k] is None for k in ("buys","sells","volume")):
            return {"status":"missing_volume"}

        buy=r["buys"]
        sell=r["sells"]
        total=buy+sell

        if total<=0 or r["volume"]<=0:
            return {"status":"invalid_volume"}

        cov=total/r["volume"]

        if not 0.95<=cov<=1.05:
            return {
                "status":"coverage_rejected",
                "coverage":cov
            }

        volume=float(bar["volume"])
        deltas.append(volume*(buy-sell)/total)
        volumes.append(volume)
        coverage.append(cov)

    if sum(volumes[-12:])<=0:
        return {"status":"invalid_base_volume"}

    flow={
        "delta_pct_1h":sum(deltas[-12:])/sum(volumes[-12:]),
        "price_chg":s.close/float(o["close"][-37])-1,
        "cvd_chg":sum(deltas),
        "volume":sum(volumes)
    }

    enriched=replace(s,flow=flow)
    votes=agents.votes(enriched)

    return {
        "status":"valid",
        "flow":flow,
        "coverage_min":min(coverage),
        "coverage_max":max(coverage),
        "windows":36,
        "verdict":agents.verdict(votes),
        "agents":[v.to_json() for v in votes],
        "research_only":True
    }

def oi_research(ex,symbol,s,h,hend):
    row = OI.get("venues",{}).get(ex,{}).get("valid",{}).get(symbol)
    if not row:
        return None

    end = datetime.fromisoformat(row["end"])
    known = datetime.fromisoformat(row["known_at"])

    if known > ASOF or end > hend:
        return None

    if hend-end > timedelta(hours=1):
        return None

    a = h.filter(
        pl.col("open_time")==end-timedelta(hours=25)
    )
    b = h.filter(
        pl.col("open_time")==end-timedelta(hours=1)
    )

    if a.height!=1 or b.height!=1:
        return None

    chg = (float(b["close"][0])/float(a["close"][0])-1)*100

    enriched = replace(
        s,
        oi_chg_24h=float(row["chg_24h"]),
        price_chg_24h=chg
    )

    votes = agents.votes(enriched)

    return {
        "oi_chg_24h":row["chg_24h"],
        "price_chg_24h":chg,
        "oi_end":row["end"],
        "known_at":row["known_at"],
        "verdict":agents.verdict(votes),
        "agents":[v.to_json() for v in votes],
        "research_only":True
    }

def bars(api, ex, symbol, venue, tf, days):
    path = CACHE / ex / symbol / (tf+".parquet")
    path.parent.mkdir(parents=True, exist_ok=True)
    step = timedelta(minutes=5 if tf=="5m" else 60)
    sec = int(step.total_seconds())
    end = datetime.fromtimestamp(int(CUT.timestamp())//sec*sec, UTC)
    start = end-timedelta(days=days)
    old = pl.read_parquet(path) if path.exists() else None
    since = start
    if old is not None and old.height:
        since = max(start,old["open_time"].max()-step)

    rows = [r for page in api.klines(venue,tf,since,end)
            for r in page]

    frames = [old] if old is not None else []
    if rows:
        frames.append(rows_to_frame(
            OHLCV,rows,exchange=ex,symbol=symbol,timeframe=tf))

    if not frames:
        raise ValueError("no candles")

    f = pl.concat(frames).filter(
        pl.col("is_closed") &
        (pl.col("open_time") >= start) &
        (end > pl.col("open_time"))
    ).unique(
        subset=["open_time"],keep="last"
    ).sort("open_time")

    tmp = path.with_suffix(".tmp")
    f.write_parquet(tmp)
    tmp.replace(path)
    return f,end,step

def complete(f,end,step,n):
    t = f.tail(n)
    return (
        t.height==n and n>0 and
        t["open_time"][-1]==end-step and
        all(b-a==step for a,b in
            zip(t["open_time"][:-1],t["open_time"][1:]))
    )

def confirmed_candidates(binance, okx, okx_bases, catalogs_verified):
    """Select only Binance candidates, with OKX confirmation where listed."""
    by_side = {'short': [], 'long': []}
    excluded = {}
    if not catalogs_verified:
        return [], by_side, excluded

    candidates = []
    suffix = '-USDT-PERP'
    for symbol, snapshot in binance.items():
        if not symbol.endswith(suffix):
            continue
        side = snapshot['verdict']['lean']
        if side not in by_side:
            continue
        base = symbol.removesuffix(suffix)
        venues = ['binance']
        if base in okx_bases:
            confirmation = okx.get(symbol)
            if confirmation is None:
                excluded[symbol] = 'okx_data_missing'
                continue
            if confirmation['verdict']['lean'] != side:
                excluded[symbol] = 'okx_direction_mismatch'
                continue
            venues.append('okx')

        candidate = {
            'symbol': symbol,
            'lean': side,
            'confirming_venues': venues,
            'confirmation_count': len(venues),
            'primary_venue': 'binance',
            'confirmation_mode': 'dual' if len(venues) == 2 else 'binance_only',
        }
        candidates.append(candidate)
        by_side[side].append(candidate)
    return candidates, by_side, excluded


def scan(ex,mapping,bases,funding):
    api = Binance() if ex=="binance" else Okx()
    out,rejected,errors = {},{},[]

    for i,base in enumerate(bases):
        symbol = base+"-USDT-PERP"
        try:
            o,end,step = bars(
                api,ex,symbol,mapping[base],"5m",3)

            if not complete(o,end,step,288):
                rejected[symbol]="incomplete_24h"
                continue

            if not complete(o,end,step,o.height):
                rejected[symbol]="history_gap"
                continue

            turnover = o.tail(288)["quote_volume"].sum()

            if turnover is None or 2000000 > turnover:
                rejected[symbol]="low_turnover"
                continue

            h,hend,hstep = bars(
                api,ex,symbol,mapping[base],"1h",30)

            if not complete(h,hend,hstep,30):
                rejected[symbol]="incomplete_1h"
                continue

            key=(
                "BINANCE_FUTURES"
                if ex=="binance" else "OKX",
                symbol
            )
            rate=funding.get(key)
            d={"funding":{"rate_pct":100*rate}} \
                if rate is not None else {}

            chg=(float(o["close"][-1])/
                 float(o["close"][-289])-1)*100 \
                if o.height>=289 else None

            s=agents.snapshot(
                o,h,derivs=d,price_chg_24h=chg)
            vs=agents.votes(s)
            v=agents.verdict(vs)

            out[symbol]={
                "verdict":v,
                "agents":[x.to_json() for x in vs],
                "scenarios":agents.scenarios(s,vs,v["lean"]),
                "last_close":end.isoformat(),
                "quote_turnover_24h":turnover
            }

            # PAPER_ANALYSIS_CONTEXT
            try:
                import math as context_math

                def finite_value(v):
                    if v is None:
                        return None
                    try:
                        n=float(v)
                        return n if context_math.isfinite(n) else None
                    except (ValueError,TypeError,OverflowError):
                        return None

                def finite_values(values):
                    return {
                        k:finite_value(v)
                        for k,v in values.items()
                        if v is None or isinstance(v,(int,float))
                    }

                out[symbol]["entry_context"]={
                    "close":finite_value(s.close),
                    "atr":finite_value(s.atr),
                    "htf_trend":s.htf_trend,
                    "indicators":finite_values(s.feats),
                    "flow":finite_values(s.flow),
                    "funding_pct":finite_value(s.funding_pct),
                    "oi_chg_24h":finite_value(s.oi_chg_24h),
                    "price_chg_24h":finite_value(s.price_chg_24h)
                }

            except Exception as exc:
                out[symbol]["entry_context_error"] = (
                    f"{type(exc).__name__}: {exc}"[:250]
                )
                print(
                    "CONTEXT_ERROR",ex,symbol,
                    str(exc)[:200],flush=True
                )

            if ex=="okx":
                try:
                    out[symbol]["research_cvd"]=cvd_research(
                        symbol,s,o,ex
                    )
                except Exception as e:
                    out[symbol]["research_cvd"]={
                        "status":"error",
                        "error":str(e)[:200]
                    }

            try:
                out[symbol]["research_oi"] = oi_research(
                    ex,symbol,s,h,hend
                )
            except Exception as e:
                out[symbol]["research_oi_error"] = str(e)[:200]

        except (IpBanned,RateLimited) as e:
            errors.append({"symbol":symbol,"error":str(e)})
            break
        except Exception as e:
            errors.append({
                "symbol":symbol,
                "error":f"{type(e).__name__}: {e}"[:250]
            })
        finally:
            if (i+1)%50==0:
                print(ex,i+1,"/",len(bases),
                      "analyzed",len(out),
                      "errors",len(errors),flush=True)

    return {
        "analyzed":out,
        "rejected":rejected,
        "errors":errors
    }

started=time.monotonic()
# BINANCE_PRIMARY_UNIVERSE
FETCHERS={
    "binance":fetch_binance,
    "okx":fetch_okx
}

catalog_path=ROOT/"data/venue-catalogs.json"

try:
    catalog_cache=json.loads(catalog_path.read_text())
except Exception:
    catalog_cache={}

def safe_catalog(ex,fn):
    try:
        m=fn()

        if not m:
            raise ValueError("EMPTY_CATALOG")

        return m,None

    except Exception as e:
        return {},str(e)[:250]

with ThreadPoolExecutor(max_workers=len(FETCHERS)) as pool:
    fs={
        ex:pool.submit(safe_catalog,ex,fn)
        for ex,fn in FETCHERS.items()
    }
    fresh={
        ex:f.result() for ex,f in fs.items()
    }

mappings={}
catalog_errors={}

for ex,(m,error) in fresh.items():
    if error is None:
        catalog_cache[ex]={
            "mapping":m,
            "verified_at":datetime.now(UTC).isoformat()
        }
    else:
        catalog_errors[ex]=error

        print(
            "CATALOG_ERROR",ex,error,
            "LAST_VERIFIED",
            catalog_cache.get(ex,{}).get("verified_at"),
            flush=True
        )

    mappings[ex]=catalog_cache.get(ex,{}).get(
        "mapping",{}
    )

tmp=catalog_path.with_suffix(".tmp")
tmp.write_text(json.dumps(catalog_cache))
tmp.replace(catalog_path)

catalogs_known=(
    all(bool(m) for m in mappings.values())
    and not catalog_errors
)

common=sorted(mappings["binance"])
okx_common=set(common)&set(mappings["okx"])

print("BINANCE_UNIVERSE",len(common),flush=True)
print("OKX_CONFIRMATION_POOL",len(okx_common),flush=True)
print("BINANCE_ONLY_POOL",len(common)-len(okx_common),flush=True)

for ex,m in mappings.items():
    print("VENUE_LISTED",ex,len(m),flush=True)

q="""
SELECT coalesce(json_agg(t),'[]'::json)
FROM (
    SELECT DISTINCT ON(exchange,symbol)
        exchange,symbol,last_value::float8 AS rate
    FROM market_5m
    WHERE channel='funding'
    AND last_event <= %s
    AND last_event > %s
    ORDER BY exchange,symbol,last_event DESC,last_received DESC
) t
""" % (
    "'"+CUT.isoformat()+"'",
    "'"+(CUT-timedelta(minutes=30)).isoformat()+"'"
)

env=dict(os.environ,
         PGHOST="/var/run/postgresql",
         PGDATABASE="aetherflow_one", PGAPPNAME="aetherflow-rinng-funding", PGCONNECT_TIMEOUT="3", PGOPTIONS="-c statement_timeout=20000 -c lock_timeout=2000 -c default_transaction_read_only=on")

try:
    rows=json.loads(subprocess.check_output(
        ["psql","-XAt","-v","ON_ERROR_STOP=1","-c",q],
        env=env,text=True,timeout=30))
except Exception as exc:
    print("FUNDING_LOAD_ERROR",str(exc)[:200],flush=True)
    rows=[]

funding={
    (r["exchange"],r["symbol"]):r["rate"]
    for r in rows if r["rate"] is not None
}

def safe_scan(ex):
    if ex in catalog_errors:
        return {
            "analyzed":{},
            "rejected":{},
            "errors":[{"error":catalog_errors[ex]}]
        }

    try:
        if ex=="okx":
            prepare_okx_flow()

        result=scan(
            ex,mappings[ex],
            [b for b in common if b in mappings[ex]],
            funding
        )

        for error in result["errors"]:
            result["analyzed"].pop(
                error.get("symbol"),None
            )

        return result

    except Exception as e:
        return {
            "analyzed":{},
            "rejected":{},
            "errors":[{"error":str(e)[:250]}]
        }

with ThreadPoolExecutor(max_workers=len(FETCHERS)) as pool:
    fs={
        ex:pool.submit(safe_scan,ex)
        for ex in FETCHERS
    }
    venues={
        ex:f.result() for ex,f in fs.items()
    }

available={}

for ex,v in venues.items():
    for symbol,a in v["analyzed"].items():
        available.setdefault(symbol,{})[ex]=a

shared=sorted(
    symbol for symbol,a in available.items()
    if len(a)>=2
)

agree, candidates_by_side, confirmation_exclusions = confirmed_candidates(
    venues['binance']['analyzed'], venues['okx']['analyzed'], okx_common, catalogs_known,
)
market_agree = agree

print("BINANCE_ONLY_SIGNALS",sum(
    x["confirmation_count"]==1 for x in agree
),flush=True)

print("DUAL_CONFIRMED_SIGNALS",sum(
    x["confirmation_count"]==2 for x in agree
),flush=True)

report={
    "universe_policy":"binance_primary",
    "instrument_scope":"USDT_PERPETUAL",
    "binance_universe":len(common),
    "okx_confirmation_pool":len(okx_common),

    "cutoff":CUT.isoformat(),
    "completed_at":datetime.now(UTC).isoformat(),
    "duration_s":round(time.monotonic()-started,1),
    "common_active":len(common),
    "dual_analyzed":len(shared),
    "direction_agreement":agree,
    "candidates_by_side":candidates_by_side,
    "candidate_counts_by_side":{side:len(rows) for side,rows in candidates_by_side.items()},
    "confirmation_exclusions":confirmation_exclusions,
    "venues":venues,
    "common_symbols":common,
    "catalogs_verified":catalogs_known,
    "catalog_errors":catalog_errors,
    "market_direction_agreement":market_agree,
    "research_only":True,
    "paper_orders":False,
    "projection_enabled":False,
    "oi_enabled":False
}

# CONTINUOUS_SCAN_GUARD
for ex,v in venues.items():
    print(
        "VENUE_RESULT",ex,
        "analyzed",len(v["analyzed"]),
        "errors",len(v["errors"]),
        flush=True
    )

    for error in v["errors"][:5]:
        print("VENUE_ERROR",ex,error,flush=True)

print(
    "ALL_VENUE_AGREEMENT",len(market_agree),
    "BINANCE_EXECUTABLE",len(agree),
    flush=True
)

if not available:
    print("NO_USABLE_DATA_RETRY",flush=True)
    time.sleep(30)

try:
    previous=json.loads(
        (ROOT/"data/rinng-scan.json").read_text()
    )
except Exception:
    previous={}

if (
    previous.get("cutoff")==report["cutoff"]
    and previous.get("universe_policy")=="binance_primary"
    and previous.get("direction_agreement")==report["direction_agreement"]
    and previous.get("instrument_scope")==report["instrument_scope"]
    and previous.get("candidates_by_side")==report["candidates_by_side"]
    and previous.get("confirmation_exclusions")==report["confirmation_exclusions"]
    and not any(v.get("errors") for v in venues.values())
    and previous.get("catalogs_verified")==catalogs_known
    and previous.get("common_symbols")==common
    and set(previous.get("venues",{}))==set(venues)
    and not any(
        v.get("errors")
        for v in previous.get("venues",{}).values()
    )
):
    print("SAME_CUTOFF_KEEP_EXISTING_PLAN",flush=True)
    raise SystemExit(0)

path=ROOT/"data/rinng-scan.json"
tmp=path.with_suffix(".tmp")
tmp.write_text(json.dumps(report,default=str,allow_nan=False))
tmp.replace(path)

print("SCAN_COMPLETE",
      "common",len(common),
      "dual_analyzed",len(shared),
      "direction_agreement",len(agree),
      "candidates_by_side",report["candidate_counts_by_side"],
      "duration",report["duration_s"],flush=True)
