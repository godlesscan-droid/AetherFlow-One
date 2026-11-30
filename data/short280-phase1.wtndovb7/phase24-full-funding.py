import json,math,time
from pathlib import Path
from urllib.request import urlopen
from urllib.parse import urlencode
from collections import Counter

P=Path("data/short280-phase1.wtndovb7")
OLD=P/"phase22-funding-history"
CACHE=P/"phase24-full-funding-history"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

audit=json.load(open(
    P/"short200-phase7-cache-audit.json"
))

symbols=sorted(set(audit["symbols"]))

assert len(symbols)==196
assert not audit["remaining"]

START=(int(audit["start"])-86400)*1000
END=(int(audit["end"])+14400)*1000

assert END<time.time()*1000

CACHE.mkdir(exist_ok=True)

URL="https://fapi.binance.com/fapi/v1/fundingRate"
MAX_NEW=50

def record(r,market):

    assert r["symbol"]==market
    assert r.get("rateType","Regular")=="Regular"

    t=int(r["fundingTime"])
    rate=float(r["fundingRate"])
    mark=float(r["markPrice"])

    assert math.isfinite(rate)
    assert math.isfinite(mark) and mark>0

    return {
        "funding_time_ms":t,
        "rate":rate,
        "mark_price":mark
    }

def cached(symbol):

    path=CACHE/(symbol+".json")

    if not path.exists():
        return None

    x=json.load(open(path))

    assert x["symbol"]==symbol
    assert x["start_ms"]==START
    assert x["end_ms"]==END
    assert x["exchange"]=="BINANCE_FUTURES"
    assert x["source"]==URL

    return x

def fetch(symbol):

    market=symbol.removesuffix(
        "-PERP"
    ).replace("-","")

    params=urlencode({
        "symbol":market,
        "startTime":START,
        "endTime":END,
        "limit":200
    })

    with urlopen(
        URL+"?"+params,timeout=15
    ) as response:

        raw=json.load(response)

    assert isinstance(raw,list)
    assert len(raw)<200,"PAGINATION_REQUIRED"

    rows=sorted(
        [record(r,market) for r in raw],
        key=lambda r:r["funding_time_ms"]
    )

    times=[r["funding_time_ms"] for r in rows]

    assert len(times)==len(set(times))
    assert all(START<=t<=END for t in times)

    issues=[]
    gaps=set()

    for a,b in zip(times,times[1:]):

        gap=round((b-a)/3600000)
        error=abs(b-a-gap*3600000)

        gaps.add(gap)

        if gap not in (1,2,4,8) or error>5000:
            issues.append([a,b,gap,error])

    overlap=None
    old_path=OLD/(symbol+".json")

    if old_path.exists():

        old=json.load(open(old_path))

        expected={
            r["funding_time_ms"]:
            (r["rate"],r["mark_price"])
            for r in old["records"]
        }

        actual={
            r["funding_time_ms"]:
            (r["rate"],r["mark_price"])
            for r in rows
            if old["start_ms"]
            <=r["funding_time_ms"]
            <=old["end_ms"]
        }

        overlap=expected==actual

    start_ok=bool(
        times and times[0]
        <int(audit["start"])*1000
    )

    end_ok=bool(
        times and times[-1]
        >=int(audit["end"])*1000-28805000
    )

    result={
        "symbol":symbol,
        "exchange":"BINANCE_FUTURES",
        "source":URL,
        "start_ms":START,
        "end_ms":END,
        "fetched_at":time.time(),
        "records":rows,
        "raw_response":raw,
        "intervals_h":sorted(gaps),
        "interval_issues":issues,
        "old_overlap_equal":overlap,
        "start_covered":start_ok,
        "end_recent":end_ok,
        "research_only":True
    }

    path=CACHE/(symbol+".json")
    tmp=path.with_suffix(".tmp")

    tmp.write_text(json.dumps(
        result,allow_nan=False
    ))

    tmp.replace(path)

    return result

print("=== SHORT200 PHASE24 FULL FUNDING ===")

existing=sum(
    cached(s) is not None for s in symbols
)

print("TARGET_SYMBOLS",len(symbols))
print("EXISTING_CACHE",existing)

new=0

for symbol in symbols:

    if cached(symbol) is not None:
        continue

    if new>=MAX_NEW:
        print("SAFE_BATCH_LIMIT_REACHED")
        break

    try:

        x=fetch(symbol)

    except Exception as exc:

        print("FETCH_STOP",symbol,
              type(exc).__name__,str(exc))
        break

    new+=1

    print("CACHE_PROGRESS",
          existing+new,"/",len(symbols),
          symbol,
          "RECORDS",len(x["records"]),
          "INTERVALS",x["intervals_h"],
          "OVERLAP",x["old_overlap_equal"],
          "ISSUES",len(x["interval_issues"]))

    time.sleep(.75)

summary=Counter()
remaining=[]
empty=[]
issues=[]
mismatch=[]
coverage=[]

for symbol in symbols:

    x=cached(symbol)

    if x is None:
        remaining.append(symbol)
        continue

    summary["CACHED"]+=1
    summary["RECORDS"]+=len(x["records"])

    if not x["records"]:
        empty.append(symbol)

    if x["old_overlap_equal"] is True:
        summary["OLD_OVERLAP_EQUAL"]+=1

    elif x["old_overlap_equal"] is False:
        mismatch.append(symbol)

    else:
        summary["NEW_HISTORY_SYMBOLS"]+=1

    if x["interval_issues"]:
        issues.append(symbol)

    if not (
        x["start_covered"] and x["end_recent"]
    ):
        coverage.append(symbol)

ready=(
    not remaining
    and not empty
    and not issues
    and not mismatch
    and not coverage
    and summary["OLD_OVERLAP_EQUAL"]==170
)

result={
    "summary":dict(summary),
    "start_ms":START,
    "end_ms":END,
    "remaining":remaining,
    "empty":empty,
    "interval_issues":issues,
    "overlap_mismatch":mismatch,
    "coverage_review":coverage,
    "candidate_replay_ready":ready,
    "research_only":True
}

target=P/"short200-phase24-full-funding-audit.json"
tmp=target.with_suffix(".tmp")
tmp.write_text(json.dumps(result,indent=2))
tmp.replace(target)

print("\n=== FINAL ===")
print("SUMMARY",json.dumps(dict(summary)))
print("EMPTY_SYMBOLS",empty)
print("INTERVAL_ISSUES",issues)
print("OLD_HISTORY_MISMATCH",mismatch)
print("COVERAGE_REVIEW",coverage)
print("NEW_SYMBOLS",new)
print("REMAINING_SYMBOLS",len(remaining))
print("CACHE_COMPLETE",not remaining)
print("CANDIDATE_REPLAY_READY",ready)
print("FULL_HISTORY_PROVEN",False)
print("FUNDING_APPLIED_TO_EQUITY",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE24_BATCH_COMPLETE")
