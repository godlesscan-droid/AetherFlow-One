import json,math,time
from pathlib import Path
from urllib.request import urlopen
from urllib.parse import urlencode
from urllib.error import HTTPError,URLError
from collections import Counter,defaultdict

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

paths=sorted(P.glob("phase19-ledger-*.json"))
assert len(paths)==16

ledger=[
    x for p in paths
    for x in json.load(open(p))
]

groups=defaultdict(list)

for x in ledger:
    groups[x["symbol"]].append(x)

symbols=sorted(groups)
assert len(symbols)==170

start=min(int(x["et"]) for x in ledger)
end=max(int(x["ct"]) for x in ledger)

START=(start-86400)*1000
END=(end+43200)*1000

assert END<time.time()*1000

CACHE=P/"phase22-funding-history"
CACHE.mkdir(exist_ok=True)

URL="https://fapi.binance.com/fapi/v1/fundingRate"

MAX_NEW=50

def cached(symbol):

    path=CACHE/(symbol+".json")

    if not path.exists():
        return None

    x=json.load(open(path))

    assert x["symbol"]==symbol
    assert x["exchange"]=="BINANCE_FUTURES"
    assert x["start_ms"]==START
    assert x["end_ms"]==END
    assert x["source"]==URL

    return x

def fetch(symbol):

    market=symbol.removesuffix(
        "-PERP"
    ).replace("-","")

    cursor=START
    raw=[]

    for page in range(5):

        params=urlencode({
            "symbol":market,
            "startTime":cursor,
            "endTime":END,
            "limit":200
        })

        with urlopen(
            URL+"?"+params,timeout=15
        ) as response:
            rows=json.load(response)

        assert isinstance(rows,list)

        raw.extend(rows)

        time.sleep(.75)

        if len(rows)<200:
            break

        cursor=max(
            int(r["fundingTime"])
            for r in rows
        )+1

        if cursor>END:
            break

    else:
        raise RuntimeError("PAGE_LIMIT")

    records=[]
    seen=set()

    for r in raw:

        assert r["symbol"]==market

        t=int(r["fundingTime"])
        rate=float(r["fundingRate"])
        mark=float(r["markPrice"])

        assert START<=t<=END
        assert math.isfinite(rate)
        assert math.isfinite(mark) and mark>0
        assert r.get("rateType","Regular")=="Regular"
        assert t not in seen

        seen.add(t)

        records.append({
            "funding_time_ms":t,
            "rate":rate,
            "mark_price":mark
        })

    records.sort(key=lambda r:r["funding_time_ms"])

    gaps=[
        round(
            (b["funding_time_ms"]
             -a["funding_time_ms"])/3600000,
            3
        )
        for a,b in zip(records,records[1:])
    ]

    first_entry=min(
        int(x["et"])*1000
        for x in groups[symbol]
    )

    last_exit=max(
        int(x["ct"])*1000
        for x in groups[symbol]
    )

    bracketed=bool(
        records
        and records[0]["funding_time_ms"]<first_entry
        and records[-1]["funding_time_ms"]>last_exit
    )

    result={
        "symbol":symbol,
        "exchange":"BINANCE_FUTURES",
        "source":URL,
        "start_ms":START,
        "end_ms":END,
        "fetched_at":time.time(),
        "records":records,
        "raw_response":raw,
        "observed_intervals_h":sorted(set(gaps)),
        "bracketed":bracketed,
        "research_only":True
    }

    path=CACHE/(symbol+".json")
    tmp=path.with_suffix(".tmp")

    tmp.write_text(json.dumps(
        result,allow_nan=False
    ))

    tmp.replace(path)

    return result

print("=== SHORT200 PHASE22 FUNDING CACHE ===")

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

    except HTTPError as exc:

        print("HTTP_ERROR",symbol,exc.code)
        print("API_BATCH_STOP")
        break

    except (URLError,TimeoutError) as exc:

        print("NETWORK_ERROR",symbol,str(exc))
        print("API_BATCH_STOP")
        break

    except Exception as exc:

        print("VALIDATION_ERROR",
              symbol,type(exc).__name__,str(exc))

        print("API_BATCH_STOP")
        break

    new+=1

    print("CACHE_PROGRESS",
          existing+new,"/",len(symbols),
          symbol,
          "RECORDS",len(x["records"]),
          "INTERVALS",x["observed_intervals_h"],
          "BRACKETED",x["bracketed"])

summary=Counter()
intervals=Counter()
empty=[]
unbracketed=[]
variable=[]
remaining=[]

for symbol in symbols:

    x=cached(symbol)

    if x is None:
        remaining.append(symbol)
        continue

    summary["CACHED_SYMBOLS"]+=1
    summary["RECORDS"]+=len(x["records"])

    if not x["records"]:
        empty.append(symbol)

    if not x["bracketed"]:
        unbracketed.append(symbol)

    gaps=x["observed_intervals_h"]

    if len(gaps)>1:
        variable.append(symbol)

    for gap in gaps:
        intervals[str(gap)]+=1

    for r in x["records"]:

        if r["rate"]>0:
            summary["POSITIVE_RATES"]+=1

        elif r["rate"]<0:
            summary["NEGATIVE_RATES"]+=1

        else:
            summary["ZERO_RATES"]+=1

report={
    "summary":dict(summary),
    "interval_symbols":dict(intervals),
    "empty":empty,
    "unbracketed":unbracketed,
    "variable_intervals":variable,
    "remaining":remaining,
    "start_ms":START,
    "end_ms":END,
    "research_only":True,
    "funding_applied":False,
    "full_history_verified":False
}

target=P/"short200-phase22-funding-audit.json"
tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps(report,indent=2))
tmp.replace(target)

print("\n=== FINAL ===")
print("SUMMARY",json.dumps(dict(summary)))
print("INTERVAL_SYMBOLS",json.dumps(dict(intervals)))
print("VARIABLE_INTERVAL_SYMBOLS",len(variable))
print("EMPTY_SYMBOLS",json.dumps(empty))
print("UNBRACKETED_SYMBOLS",json.dumps(unbracketed))
print("NEW_SYMBOLS",new)
print("CACHED_SYMBOLS",summary["CACHED_SYMBOLS"])
print("REMAINING_SYMBOLS",len(remaining))
print("FUNDING_CACHE_COMPLETE",not remaining)
print("FULL_HISTORY_VERIFIED",False)
print("FUNDING_APPLIED_TO_EQUITY",False)
print("DATABASE_CONNECTIONS_USED",0)
print("API_KEY_USED",False)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE22_BATCH_COMPLETE")
