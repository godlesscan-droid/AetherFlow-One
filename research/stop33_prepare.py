"""Read-only Binance historical input preparation for STOP33 short replay."""
import argparse
import json
import sqlite3
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

M = 60_000
F = "https://fapi.binance.com"
S = "https://data-api.binance.vision"

class Unavailable(Exception):
    pass

class Halt(Exception):
    pass

def request(base, path, params):
    url = base + path + "?" + urlencode(params)
    for attempt in range(5):
        time.sleep(0.65)
        try:
            with urlopen(Request(url, headers={"User-Agent": "STOP33-paper-replay/1.0"}), timeout=40) as resp:
                data = json.load(resp)
                weight = int(resp.headers.get("X-MBX-USED-WEIGHT-1M", "0"))
            if weight >= 1000:
                time.sleep(65)
            return data
        except HTTPError as exc:
            try:
                error = json.loads(exc.read())
            except Exception:
                error = {}
            if exc.code == 418:
                raise Halt("Binance IP ban; stop and respect Retry-After") from exc
            if exc.code == 429:
                time.sleep(max(65, int(exc.headers.get("Retry-After", "65"))))
                continue
            if exc.code in (403, 451):
                raise Halt(f"Access denied: {base} HTTP {exc.code}") from exc
            if error.get("code") == -1121:
                raise Unavailable("Symbol unavailable on endpoint") from exc
            if exc.code < 500:
                raise RuntimeError(f"HTTP {exc.code}: {error}") from exc
        except (URLError, TimeoutError):
            pass
        time.sleep(2 ** attempt)
    raise RuntimeError(f"Retries exhausted: {path} {params}")

def klines(base, path, symbol, interval, step, start, end):
    rows = []
    cursor = start
    while cursor < end:
        batch = request(base, path, dict(symbol=symbol, interval=interval,
                        startTime=cursor, endTime=end-1, limit=1000))
        if not isinstance(batch, list):
            raise RuntimeError(f"Unexpected response: {batch}")
        if not batch:
            break
        for row in batch:
            t = int(row[0])
            if not cursor <= t < end or t % step or int(row[6]) != t+step-1:
                raise ValueError(f"Malformed candle {symbol} {interval} {t}")
            if rows and t <= int(rows[-1][0]):
                raise ValueError("Duplicate or unordered candles")
            rows.append(row)
        cursor = int(batch[-1][0])+step
        if len(batch) < 1000:
            break
    return rows

def coverage(rows, step, start, end):
    times = [int(r[0]) for r in rows]
    return dict(expected=(end-start)//step, received=len(times),
                missing=(end-start)//step-len(times),
                first=times[0] if times else None, last=times[-1] if times else None,
                internal_gaps=sum((b-a)//step-1 for a,b in zip(times,times[1:])))

def atomic(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, separators=(",", ":"), allow_nan=False))
    tmp.replace(path)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    live, out = args.live.resolve(), args.out.resolve()
    if out == live or live in out.parents:
        raise SystemExit("Output must be separate from live capture.")
    out.mkdir(parents=True, exist_ok=True)
    hist = out/"history"
    hist.mkdir(exist_ok=True)
    summary = json.loads((live/"summary.json").read_text())
    start, end = summary["start_ms"], summary["end_ms"]
    if summary["status"] != "COMPLETE" or end-start != 1440*M:
        raise SystemExit("Expected completed 24h baseline.")
    with sqlite3.connect((live/"live.sqlite").as_uri()+"?mode=ro", uri=True) as db:
        symbols = [r[0] for r in db.execute("SELECT DISTINCT symbol FROM bars ORDER BY symbol")]
        first, last, n = db.execute("SELECT min(minute),max(minute),count(*) FROM bars").fetchone()
        if len(symbols) != summary["symbols_scanned"] or last != end-M:
            raise SystemExit("Capture universe or end mismatch.")
        for sym,count,lo,hi in db.execute("SELECT symbol,count(*),min(minute),max(minute) FROM bars GROUP BY symbol"):
            if count != (last-first)//M+1 or lo != first or hi != last:
                raise SystemExit("Capture gap: "+sym)
        if db.execute("SELECT count(*) FROM conflicts").fetchone()[0]:
            raise SystemExit("Capture contains conflicts.")
    cut = start//(15*M)*(15*M)
    ranges = {
        "futures_1m": (F,"/fapi/v1/klines","1m",M,first-60*M,first),
        "futures_5m": (F,"/fapi/v1/klines","5m",5*M,cut-3*1440*M,(first+5*M-1)//(5*M)*(5*M)),
        "futures_1h": (F,"/fapi/v1/klines","1h",60*M,cut//(60*M)*(60*M)-30*1440*M,(first+60*M-1)//(60*M)*(60*M)),
        "spot_5m": (S,"/api/v3/klines","5m",5*M,cut-5*M,end//(5*M)*(5*M))
    }
    manifest = dict(start_ms=start,end_ms=end,capture_first_ms=first,capture_last_ms=last,
                    capture_rows=n,symbols=symbols,ranges=ranges,okx=False,side="SHORT",
                    funding_note="Historical settled funding proxy, not historical indicative quote")
    mp = out/"manifest.json"
    if mp.exists() and json.loads(mp.read_text()) != json.loads(json.dumps(manifest)):
        raise SystemExit("Existing output belongs to a different input; choose new directory.")
    atomic(mp,manifest)
    failures = {}
    for i,symbol in enumerate(symbols,1):
        dest = hist/(symbol+".json")
        record = json.loads(dest.read_text()) if dest.exists() else {"symbol":symbol,"data":{},"coverage":{},"errors":{}}
        for key,(base,path,interval,step,lo,hi) in ranges.items():
            if key in record["data"]:
                continue
            try:
                rows = klines(base,path,symbol,interval,step,lo,hi)
                record["data"][key] = rows
                record["coverage"][key] = coverage(rows,step,lo,hi)
                record["errors"].pop(key,None)
            except Unavailable as exc:
                record["errors"][key] = str(exc)
                if key == "spot_5m":
                    record["data"][key] = []
                    record["coverage"][key] = coverage([],step,lo,hi)
            except Halt:
                atomic(dest,record)
                raise
            except Exception as exc:
                record["errors"][key] = str(exc)
            atomic(dest,record)
        if "funding" not in record["data"]:
            try:
                rows = request(F,"/fapi/v1/fundingRate",dict(symbol=symbol,startTime=cut-3*1440*M,endTime=end-1,limit=1000))
                if not isinstance(rows,list):
                    raise ValueError("Unexpected funding response")
                record["data"]["funding"] = [r for r in rows if cut-3*1440*M<=int(r["fundingTime"])<end]
                record["errors"].pop("funding",None)
            except Halt:
                atomic(dest,record)
                raise
            except Exception as exc:
                record["errors"]["funding"] = str(exc)
            atomic(dest,record)
        if record["errors"]:
            failures[symbol] = record["errors"]
        if i%10==0 or i==len(symbols):
            print(json.dumps(dict(stage="prepare",done=i,total=len(symbols),symbols_with_errors=len(failures))),flush=True)
    report = {"symbols":len(symbols),"symbols_with_errors":len(failures),"errors":failures,
              "status":"PREPARATION_COMPLETE","coverage_per_symbol":"history/*.json",
              "note":"Check per-series coverage before signal admission; no silent gap filling."}
    atomic(out/"prepare_report.json",report)
    print(json.dumps({k:v for k,v in report.items() if k!="errors"}),flush=True)

if __name__ == "__main__":
    main()
