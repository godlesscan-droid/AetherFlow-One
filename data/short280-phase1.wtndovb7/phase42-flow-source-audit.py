import json,math
from pathlib import Path
from functools import lru_cache
from collections import Counter,defaultdict

P=Path("data/short280-phase1.wtndovb7")

assert json.load(open(
    "config/paper.json"
))["dry_run"] is True

a=json.load(open(
    P/"short200-phase41-flow-parity.json"
))

assert len(a["results"])==5
assert all(
    x["exact_formulas"]
    for x in a["results"]
)

specs={
    "BIN_10_CVD_CHANGE_15":
        ("BINANCE_FUTURES","10",15,"CHANGE"),
    "BIN_15_CVD_CHANGE_30":
        ("BINANCE_FUTURES","15",30,"CHANGE"),
    "BIN_7_CVD_60":
        ("BINANCE_FUTURES","7",60,"CVD"),
    "BIN_7_REL_BTC_15":
        ("BINANCE_FUTURES","7",15,"REL"),
    "OKX_7_CVD_5":
        ("OKX","7",5,"CVD")
}

@lru_cache(maxsize=16)
def load(venue,symbol):

    x=json.load(open(
        P/"phase13-flow-cache"
        /(venue+"_"+symbol+".json")
    ))

    assert x["exchange"]==venue
    assert x["symbol"]==symbol

    raw=defaultdict(list)

    for r in x["rows"]:
        if r["channel"]=="trades":
            raw[int(r["t"])].append(r)

    flows={
        d:{int(r["t"]):r for r in rows}
        for d,rows in x["flow"].items()
    }

    bars={
        int(b["t"]):b
        for b in x["volume_bars"]
    }

    return raw,flows,bars

def num(x):
    return type(x) in (int,float) \
        and math.isfinite(x)

def same(x,y):
    return math.isclose(
        float(x),float(y),
        rel_tol=1e-9,abs_tol=1e-8
    )

requests={}
counts=Counter()

print("=== PHASE42 FLOW SOURCE AUDIT ===")

for item in a["results"]:

    name=item["feature"]
    venue,delay,w,kind=specs[name]

    for r in item["matching_records"]:

        end=int(r["window_end"])
        opened=float(r["opened"])

        windows=[
            (r["symbol"],end)
        ]

        if kind=="CHANGE":
            windows.append(
                (r["symbol"],end-w*60)
            )

        if kind=="REL":
            windows.append(
                ("BTC-USDT-PERP",end)
            )

        for symbol,finish in windows:

            for t in range(
                finish-w*60,finish,300
            ):

                key=(venue,symbol,delay,t)

                requests[key]=min(
                    opened,
                    requests.get(key,opened)
                )

        counts["FEATURE_VALUES"]+=1

assert counts["FEATURE_VALUES"]==1136

print("FEATURE_VALUES",
      counts["FEATURE_VALUES"])

print("UNIQUE_FLOW_BLOCKS",len(requests))

issues=[]
details=[]

for (venue,symbol,delay,t),opened \
    in sorted(requests.items()):

    raw,flows,bars=load(venue,symbol)

    b=flows[delay][t]
    deadline=float(b["decision"])

    flags=[]

    if deadline>=opened:
        flags.append("NOT_BEFORE_ENTRY")

    if deadline<t+300:
        flags.append("BEFORE_WINDOW_CLOSE")

    eligible=[]
    late=0

    for r in raw[t]:

        if not all(
            num(r.get(k))
            for k in (
                "known","event","received",
                "buy","sell","records"
            )
        ):
            continue

        if not t<=r["event"]<t+300:
            continue

        if r["received"]>r["known"] \
           or r["known"]<t+300:
            continue

        if r["buy"]<0 or r["sell"]<0:
            continue

        if r["known"]>deadline:
            late+=1
            continue

        eligible.append(r)

    counts["LATE_ROWS_EXCLUDED"]+=late

    if not eligible:
        flags.append("NO_ELIGIBLE_RAW_ROWS")

    buy=sum(r["buy"] for r in eligible)
    sell=sum(r["sell"] for r in eligible)
    records=sum(r["records"] for r in eligible)

    if not same(buy,b["buy"]):
        flags.append("BUY_MISMATCH")

    if not same(sell,b["sell"]):
        flags.append("SELL_MISMATCH")

    if not same(records,b["records"]):
        flags.append("RECORD_COUNT_MISMATCH")

    if buy+sell>0:

        cvd=(buy-sell)/(buy+sell)

        if not same(
            cvd,b["normalized_delta"]
        ):
            flags.append("CVD_MISMATCH")

    else:
        flags.append("ZERO_FLOW")

    # Check archived one-minute candle volume.
    volume=[]

    for k in range(t,t+300,60):

        c=bars.get(k)

        if c is None:

            flags.append("MISSING_VOLUME_BAR")
            continue

        if not num(c.get("v")) \
           or not num(c.get("receipt")):

            flags.append("INVALID_VOLUME_BAR")
            continue

        if max(
            k+60,c["receipt"]
        )>deadline:

            flags.append("LATE_VOLUME_BAR")

        volume.append(c["v"])

    if len(volume)==5:

        if not same(sum(volume),b["volume"]):

            flags.append("VOLUME_MISMATCH")

    # Detect duplicate rollup bucket identities.
    # This cannot detect duplicate individual trades.

    bucket_ids=[
        (r.get("rw"),r.get("status"))
        for r in eligible
    ]

    if len(bucket_ids)!=len(set(bucket_ids)):

        flags.append("DUPLICATE_ROLLUP_BUCKET")

    item={
        "exchange":venue,
        "symbol":symbol,
        "delay":delay,
        "window":t,
        "decision":deadline,
        "earliest_entry":opened,
        "lead_seconds":opened-deadline,
        "eligible_rows":len(eligible),
        "excluded_late_rows":late,
        "flags":sorted(set(flags))
    }

    details.append(item)

    if flags:

        issues.append(item)

        for flag in set(flags):
            counts[flag]+=1

    else:

        counts["BLOCK_MATCH"]+=1

    counts["BLOCK_CHECKED"]+=1

print("\n=== SOURCE ISSUES ===")

for x in issues[:20]:

    print("ISSUE",json.dumps(x))

target=P/"short200-phase42-flow-source-audit.json"

tmp=target.with_suffix(".tmp")

tmp.write_text(json.dumps({
    "counts":dict(counts),
    "details":details,
    "issues":issues,
    "rollup_reconstruction_match":
        not issues,
    "raw_trade_dedup_verified":False,
    "database_commit_time_verified":False,
    "feature_time_integrity_verified":False,
    "research_only":True
},indent=2))

tmp.replace(target)

print("\n=== FINAL ===")

for k,v in sorted(counts.items()):
    print(k,v)

print("ISSUE_BLOCKS",len(issues))

print("MINIMUM_ENTRY_LEAD_SECONDS",
      min(x["lead_seconds"] for x in details))

print("ROLLUP_RECONSTRUCTION_MATCH",
      not issues)

print("RAW_TRADE_DEDUP_VERIFIED",False)
print("COMMIT_TIME_VERIFIED",False)
print("REFERENCE_MODIFIED",False)
print("DATABASE_CONNECTIONS_USED",0)
print("REAL_ORDERS",False)
print("SHORT200_PHASE42_COMPLETE")
