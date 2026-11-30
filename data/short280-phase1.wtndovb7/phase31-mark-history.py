import json,math,time,sys
from pathlib import Path
from urllib.request import urlopen
from urllib.parse import urlencode
from datetime import datetime,timezone

P=Path("data/short280-phase1.wtndovb7")
CACHE=P/"phase31-mark-history"

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

audit=json.load(open(
    P/"short200-phase7-cache-audit.json"
))

symbols=sorted(set(audit["symbols"]))

assert len(symbols)==196
assert not audit["remaining"]

START=int(audit["start"])
END=int(audit["end"])

assert START%60==END%60==0
assert END>START
assert END<=time.time()

EXPECTED=(END-START)//60

CACHE.mkdir(exist_ok=True)

URL=(
    "https://fapi.binance.com"
    "/fapi/v1/markPriceKlines"
)

pilot=[
    "BTC-USDT-PERP",
    "ENA-USDT-PERP",
    "ME-USDT-PERP"
]

assert all(s in symbols for s in pilot)

full="--full" in sys.argv

selected=symbols if full else pilot

MAX_NEW=15 if full else 3
PAGE=499

def cached(symbol):

    path=CACHE/(symbol+".json")

    if not path.exists():
        return None

    x=json.load(open(path))

    assert x["symbol"]==symbol
    assert x["exchange"]=="BINANCE_FUTURES"
    assert x["source"]==URL
    assert x["start"]==START
    assert x["end"]==END
    assert x["interval"]=="1m"

    bars=x["bars"]

    assert len(bars)==EXPECTED
    assert [b["t"] for b in bars]==list(
        range(START,END,60)
    )

    return x

def fetch(symbol):

    market=symbol.removesuffix(
        "-PERP"
    ).replace("-","")

    bars=[]
    cursor=START

    while cursor<END:

        stop=min(
            END,cursor+PAGE*60
        )

        params=urlencode({
            "symbol":market,
            "interval":"1m",
            "startTime":cursor*1000,
            "endTime":stop*1000-1,
            "limit":PAGE
        })

        with urlopen(
            URL+"?"+params,
            timeout=15
        ) as response:

            raw=json.load(response)

        assert isinstance(raw,list)

        expected=list(range(
            cursor,stop,60
        ))

        actual=[]

        for b in raw:

            assert len(b)==12

            ms=int(b[0])

            assert ms%60000==0
            assert int(b[6])==ms+59999

            t=ms//1000

            o,h,l,c=map(float,b[1:5])

            assert all(
                math.isfinite(v) and v>0
                for v in (o,h,l,c)
            )

            assert l<=min(o,c)
            assert h>=max(o,c)

            actual.append(t)

            bars.append({
                "t":t,
                "o":o,
                "h":h,
                "l":l,
                "c":c
            })

        assert actual==expected,(
            symbol,
            "MARK_COVERAGE_ERROR",
            cursor,
            stop,
            len(actual),
            len(expected)
        )

        cursor=stop

        time.sleep(.75)

    assert len(bars)==EXPECTED

    result={
        "symbol":symbol,
        "exchange":"BINANCE_FUTURES",
        "source":URL,
        "interval":"1m",
        "start":START,
        "end":END,
        "fetched_at":time.time(),
        "bars":bars,
        "research_only":True,
        "historical_receipt_verified":False
    }

    path=CACHE/(symbol+".json")
    tmp=path.with_suffix(".tmp")

    tmp.write_text(json.dumps(
        result,allow_nan=False
    ))

    tmp.replace(path)

    return result

def compare(symbol,x):

    trade=json.load(open(
        P/"phase6-price-pilot"
        /(symbol+".json")
    ))

    assert trade["exchange"]=="BINANCE_FUTURES"

    actual={
        int(b["t"]):b
        for b in trade["bars"]
    }

    mark={
        b["t"]:b
        for b in x["bars"]
    }

    overlap=sorted(
        set(actual)&set(mark)
    )

    close_diff=[]
    high_diff=[]

    for t in overlap:

        a=actual[t]
        b=mark[t]

        assert float(a["c"])>0
        assert float(a["h"])>0

        close_diff.append(
            abs(
                b["c"]/float(a["c"])-1
            )*100
        )

        high_diff.append(
            (
                b["h"]/float(a["h"])-1
            )*100
        )

    funding=json.load(open(
        P/"phase24-full-funding-history"
        /(symbol+".json")
    ))

    compared=0
    outside=0

    for f in funding["records"]:

        t=(
            f["funding_time_ms"]//60000
        )*60

        if not START<=t<END:
            continue

        # Adjacent minute tolerance for
        # settlement timestamp uncertainty.
        nearby=[
            mark[k]
            for k in (t-60,t,t+60)
            if k in mark
        ]

        low=min(b["l"] for b in nearby)
        high=max(b["h"] for b in nearby)

        price=f["mark_price"]

        compared+=1

        if not low<=price<=high:
            outside+=1

    return {
        "SYMBOL":symbol,
        "MARK_BARS":len(mark),
        "EXPECTED_BARS":EXPECTED,
        "MATCHED_TRADE_BARS":len(overlap),
        "MISSING_MARK_BARS":
            EXPECTED-len(mark),
        "MEAN_ABS_CLOSE_DIFF_PCT":
            round(
                sum(close_diff)/len(close_diff),8
            ) if close_diff else None,
        "MAX_ABS_CLOSE_DIFF_PCT":
            round(max(close_diff),8)
            if close_diff else None,
        "MAX_MARK_HIGH_ABOVE_TRADE_HIGH_PCT":
            round(max(high_diff),8)
            if high_diff else None,
        "FUNDING_MARK_COMPARED":compared,
        "FUNDING_MARK_OUTSIDE_ENVELOPE":
            outside
    }

print("=== SHORT200 PHASE31 MARK HISTORY ===")
print("MODE","FULL" if full else "PILOT")
print("TARGET_SYMBOLS",len(symbols))
print("EXPECTED_BARS_PER_SYMBOL",EXPECTED)

print("START_UTC",datetime.fromtimestamp(
    START,timezone.utc
).isoformat())

print("END_UTC",datetime.fromtimestamp(
    END,timezone.utc
).isoformat())

new=0
error=None

for symbol in selected:

    x=cached(symbol)

    if x is not None:
        continue

    if new>=MAX_NEW:
        print("SAFE_BATCH_LIMIT_REACHED")
        break

    try:

        x=fetch(symbol)

        new+=1

        print("MARK_HISTORY",
              json.dumps(compare(symbol,x)))

    except Exception as exc:

        error={
            "symbol":symbol,
            "type":type(exc).__name__,
            "message":str(exc)
        }

        print("FETCH_STOP",json.dumps(error))
        break

reports=[]
remaining=[]

for symbol in symbols:

    x=cached(symbol)

    if x is None:
        remaining.append(symbol)
        continue

    reports.append(compare(symbol,x))

target=P/"short200-phase31-mark-audit.json"
tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "results":reports,
    "remaining":remaining,
    "error":error,
    "start":START,
    "end":END,
    "research_only":True,
    "historical_receipt_verified":False,
    "liquidation_verified":False
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")

for symbol in pilot:

    for r in reports:

        if r["SYMBOL"]==symbol:
            print("PILOT_RESULT",
                  json.dumps(r))

print("NEW_SYMBOLS",new)
print("CACHED_SYMBOLS",len(reports))
print("REMAINING_SYMBOLS",len(remaining))

print("MARK_BARS",sum(
    r["MARK_BARS"] for r in reports
))

print("FUNDING_MARK_OUTSIDE_ENVELOPE",sum(
    r["FUNDING_MARK_OUTSIDE_ENVELOPE"]
    for r in reports
))

print("PILOT_COMPLETE",all(
    s not in remaining for s in pilot
))

print("FULL_CACHE_COMPLETE",not remaining)
print("LIQUIDATION_VERIFIED",False)
print("API_KEY_USED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE31_BATCH_COMPLETE")
