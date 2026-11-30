import os,json,math,time,subprocess
from pathlib import Path
from collections import Counter,defaultdict

P=Path("data/short280-phase1.wtndovb7")
CACHE=P/"phase13-flow-cache"
CACHE.mkdir(exist_ok=True)

audit=json.load(open(
    P/"short200-phase7-cache-audit.json"))

START=int(audit["start"])
END=int(audit["end"])

symbols=audit["symbols"]

assert len(symbols)==196
assert audit["cached_symbols"]==196
assert not audit["remaining"]
assert json.load(open(
    "config/paper.json"))["dry_run"] is True

env=dict(
    os.environ,
    PGHOST="/var/run/postgresql",
    PGDATABASE="aetherflow_one",
    PGCONNECT_TIMEOUT="3",
    PGAPPNAME="aetherflow-flow-cache",
    PGOPTIONS=(
        "-c statement_timeout=8000 "
        "-c lock_timeout=1000 "
        "-c default_transaction_read_only=on "
        "-c max_parallel_workers_per_gather=0"
    )
)

def query(q):

    return json.loads(subprocess.check_output(
        ["psql","-XAt","-v","ON_ERROR_STOP=1","-c",q],
        env=env,text=True,timeout=15
    ))

def health():

    return query("""
    SELECT json_build_object(
        'max_connections',
        current_setting('max_connections')::int,
        'clients',count(*) FILTER (
            WHERE backend_type='client backend'
        ),
        'active',count(*) FILTER (
            WHERE backend_type='client backend'
              AND state='active'
              AND pid<>pg_backend_pid()
        )
    )
    FROM pg_stat_activity
    """)

def safe():

    h=health()

    if h["clients"]>h["max_connections"]*.70 \
       or h["active"]>8:

        print("DATABASE_BUSY_STOP",json.dumps(h))
        return False

    return True

def num(x):

    return type(x) in (int,float) and math.isfinite(x)

def save(path,x):

    tmp=path.with_suffix(".tmp")
    tmp.write_text(json.dumps(x))
    tmp.replace(path)

pairs=[
    (venue,symbol)
    for venue in ("BINANCE_FUTURES","OKX")
    for symbol in symbols
]

def filename(venue,symbol):

    return CACHE/(venue+"_"+symbol+".json")

def cached(venue,symbol):

    path=filename(venue,symbol)

    if not path.exists():
        return False

    x=json.load(open(path))

    assert x["exchange"]==venue
    assert x["symbol"]==symbol
    assert x["start"]==START
    assert x["end"]==END

    return True

print("=== SHORT200 PHASE13 FLOW CACHE ===")
print("DATABASE_HEALTH",json.dumps(health()))
print("TARGET_PAIRS",len(pairs))

existing=sum(cached(v,s) for v,s in pairs)
print("EXISTING_CACHE",existing)

MAX_NEW=60
MAX_SECONDS=120

started=time.monotonic()
completed=0

for venue,symbol in pairs:

    if cached(venue,symbol):
        continue

    if completed>=MAX_NEW or \
       time.monotonic()-started>=MAX_SECONDS:

        print("SAFE_BATCH_LIMIT_REACHED")
        break

    assert all(
        c.isascii() and (
            c.isalnum() or c in "_-"
        ) for c in symbol
    )

    try:

        if not safe():
            break

        rows=query(f"""
        SELECT coalesce(json_agg(x),'[]'::json)
        FROM (
            SELECT channel,status,
                extract(epoch FROM event_window)::bigint AS t,
                extract(epoch FROM receipt_window)::bigint AS rw,
                extract(epoch FROM known_at)::float8 AS known,
                extract(epoch FROM last_event)::float8 AS event,
                extract(epoch FROM last_received)::float8 AS received,
                records,
                buy_qty::float8 AS buy,
                sell_qty::float8 AS sell,
                last_value::float8 AS value
            FROM market_5m
            WHERE exchange='{venue}'
              AND symbol='{symbol}'
              AND channel IN (
                  'trades','open_interest',
                  'funding','liquidations'
              )
              AND event_window>=to_timestamp({START})
              AND event_window<to_timestamp({END})
              AND known_at<=to_timestamp({END})
            ORDER BY channel,event_window,
                     receipt_window,known_at
        ) x
        """)

        if venue=="BINANCE_FUTURES":

            x=json.load(open(
                P/"phase6-price-pilot"/(symbol+".json")
            ))

            assert x["exchange"]==venue
            assert x["start"]==START
            assert x["end"]==END

            bars=x["bars"]

        else:

            if not safe():
                break

            bars=query(f"""
            SELECT coalesce(json_agg(x),'[]'::json)
            FROM (
                SELECT DISTINCT ON (symbol,candle_start)
                    extract(epoch FROM candle_start)::bigint AS t,
                    volume::float8 AS v,
                    extract(epoch FROM receipt_timestamp)::float8
                        AS receipt
                FROM candles
                WHERE exchange='OKX'
                  AND interval='1m'
                  AND closed=true
                  AND symbol='{symbol}'
                  AND candle_start>=to_timestamp({START})
                  AND candle_start<to_timestamp({END})
                  AND receipt_timestamp<=
                      candle_start+interval '2 minutes'
                ORDER BY symbol,candle_start,
                         receipt_timestamp,id
            ) x
            """)

    except Exception as exc:

        print("QUERY_STOP",venue,symbol,
              type(exc).__name__)
        break

    h={
        int(b["t"]):b
        for b in bars
        if num(b.get("v"))
        and b["v"]>=0
        and num(b.get("receipt"))
        and b["t"]+59<=b["receipt"]<=b["t"]+120
    }

    grouped=defaultdict(list)
    issues=Counter()

    for r in rows:

        if not all(num(r.get(k)) for k in (
            "t","known","event","received"
        )):

            issues["INVALID_TIME"]+=1
            continue

        t=int(r["t"])

        if t%300 or not START<=t<END:
            issues["INVALID_WINDOW"]+=1
            continue

        if not t<=r["event"]<t+300:
            issues["EVENT_WINDOW_MISMATCH"]+=1
            continue

        if r["received"]>r["known"] or \
           r["known"]<t+300:

            issues["INVALID_KNOWN_TIME"]+=1
            continue

        if r["channel"]=="trades":

            if not all(
                num(r.get(k)) and r[k]>=0
                for k in ("buy","sell")
            ):

                issues["INVALID_QUANTITY"]+=1
                continue

        grouped[r["channel"],t].append(r)

    flows={
        t:rs for (ch,t),rs in grouped.items()
        if ch=="trades"
    }

    features={}
    stats={}

    for delay in (7,10,15):

        c=Counter()
        valid=[]

        for t,rs in sorted(flows.items()):

            decision=t+delay*60

            if decision>END:
                continue

            c["ELIGIBLE"]+=1

            seq=[
                h.get(a)
                for a in range(t,t+300,60)
            ]

            if any(b is None for b in seq):

                c["MISSING_CANDLES"]+=1
                continue

            if any(
                max(b["t"]+60,b["receipt"])>decision
                for b in seq
            ):

                c["CANDLE_NOT_KNOWN"]+=1
                continue

            known=[
                r for r in rs
                if r["known"]<=decision
            ]

            if not known:

                c["FLOW_NOT_KNOWN"]+=1
                continue

            buckets=[r["rw"] for r in known]

            if None in buckets or \
               len(set(buckets))!=len(buckets):

                c["AMBIGUOUS_BUCKET"]+=1
                continue

            buy=sum(r["buy"] for r in known)
            sell=sum(r["sell"] for r in known)
            total=buy+sell

            volume=sum(b["v"] for b in seq)
            n=sum(r["records"] or 0 for r in known)

            if volume<=0 or total<=0:

                c["INVALID_VOLUME"]+=1
                continue

            coverage=total/volume

            if not .95<=coverage<=1.05:

                c["VOLUME_MISMATCH"]+=1
                continue

            if n<30:

                c["INSUFFICIENT_RECORDS"]+=1
                continue

            c["VALID"]+=1

            valid.append({
                "t":t,
                "decision":decision,
                "buy":buy,
                "sell":sell,
                "volume":volume,
                "records":n,
                "coverage":coverage,
                "normalized_delta":(buy-sell)/total
            })

        features[str(delay)]=valid
        stats[str(delay)]=dict(c)

    derivatives={}

    for channel in (
        "open_interest","funding","liquidations"
    ):

        windows={
            t:rs for (ch,t),rs in grouped.items()
            if ch==channel
        }

        derivatives[channel]={
            "WINDOWS":len(windows),
            "AVAILABLE_10M":sum(
                any(r["known"]<=t+600
                    for r in rs)
                for t,rs in windows.items()
            )
        }

    result={
        "exchange":venue,
        "symbol":symbol,
        "start":START,
        "end":END,
        "rows":rows,
        "volume_bars":list(h.values()),
        "flow":features,
        "stats":stats,
        "derivatives":derivatives,
        "issues":dict(issues),
        "aggregation_verified":False,
        "research_only":True
    }

    save(filename(venue,symbol),result)

    completed+=1

    if completed%10==0 or issues:

        print("CACHE_PROGRESS",
              existing+completed,"/",len(pairs),
              venue,symbol,
              "FLOW10",stats["10"].get("VALID",0),
              "OI",derivatives["open_interest"]["WINDOWS"],
              flush=True)

print("\n=== CACHE SUMMARY ===")

summary=defaultdict(Counter)
remaining=[]

for venue,symbol in pairs:

    path=filename(venue,symbol)

    if not cached(venue,symbol):

        remaining.append([venue,symbol])
        continue

    x=json.load(open(path))

    a=summary[venue]

    a["CACHED_SYMBOLS"]+=1
    a["RAW_ROWS"]+=len(x["rows"])

    if not x["rows"]:
        a["EMPTY_SYMBOLS"]+=1

    for delay in ("7","10","15"):

        a["FLOW"+delay+"_VALID"]+=len(
            x["flow"][delay]
        )

    if x["flow"]["10"]:
        a["FLOW10_SYMBOLS"]+=1

    for channel,info in x["derivatives"].items():

        a[channel.upper()+"_WINDOWS"]+=info["WINDOWS"]

        if info["WINDOWS"]:
            a[channel.upper()+"_SYMBOLS"]+=1

for venue,stats in summary.items():

    print("VENUE_SUMMARY",venue,
          json.dumps(dict(stats)))

print("NEW_PAIRS",completed)
print("CACHED_PAIRS",len(pairs)-len(remaining))
print("REMAINING_PAIRS",len(remaining))

save(P/"short200-phase13-flow-cache-audit.json",{
    "start":START,
    "end":END,
    "summary":summary,
    "remaining":remaining,
    "aggregation_verified":False,
    "research_only":True
})

print("DATABASE_HEALTH",json.dumps(health()))
print("FLOW_CACHE_COMPLETE",not remaining)
print("TRUE_CVD_VERIFIED",False)
print("DATABASE_READ_ONLY",True)
print("REFERENCE_MODIFIED",False)
print("REAL_ORDERS",False)
print("SHORT200_PHASE13_BATCH_COMPLETE")
