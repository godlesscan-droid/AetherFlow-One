import ast,json,gzip,hashlib
import os,time,math,re,subprocess
from pathlib import Path
from collections import defaultdict,Counter
from datetime import datetime,timezone

from frozen_feature_engine import (
    price_features,flow_features
)


import importlib.util
import sys

sys.path.insert(0,str(Path("ops").resolve()))

_spec71=importlib.util.spec_from_file_location(
    "phase71_admission",
    Path(__file__).with_name("phase71-admission.py")
)
_admission71=importlib.util.module_from_spec(_spec71)
_spec71.loader.exec_module(_admission71)

from_admission71=True

D=Path("data")
P=D/"short280-phase1.wtndovb7"
Q=P/"prospective-evidence"

def read(p):
    return json.loads(p.read_text())

def finite(x):
    return type(x) in (int,float) and math.isfinite(x)

def atomic(p,obj):
    tmp=p.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj,allow_nan=False))
    tmp.replace(p)

def archive(p,obj):
    tmp=p.with_suffix(".tmp")
    with gzip.open(tmp,"wt",compresslevel=4) as f:
        json.dump(obj,f,allow_nan=False)
    tmp.replace(p)

def load_archive(p):
    with gzip.open(p,"rt") as f:
        return json.load(f)

def extract(path,name,scope):
    tree=ast.parse(path.read_text())
    node=next(
        n for n in tree.body
        if isinstance(n,ast.FunctionDef)
        and n.name==name
    )
    module=ast.Module(
        body=[node],type_ignores=[]
    )
    exec(compile(
        module,str(path),"exec"
    ),scope)
    return scope[name]

signal=extract(
    Path("ops/six_portfolios.py"),
    "signal",{}
)

evaluate=extract(
    P/"phase45-frozen-evaluator.py",
    "evaluate",{"math":math}
)

env=dict(
    os.environ,
    PGHOST="/var/run/postgresql",
    PGDATABASE="aetherflow_one",
    PGCONNECT_TIMEOUT="3",
    PGAPPNAME="aetherflow-four-model-preentry",
    PGOPTIONS=(
        "-c statement_timeout=8000 "
        "-c lock_timeout=1000 "
        "-c default_transaction_read_only=on "
        "-c max_parallel_workers_per_gather=0"
    )
)

def query(sql):

    return json.loads(
        subprocess.check_output(
            ["psql","-XAt",
             "-P","pager=off",
             "-v","ON_ERROR_STOP=1",
             "-c",sql],
            env=env,text=True,timeout=12
        )
    )

def health():

    h=query("""
    SELECT json_build_object(
        'clients',count(*) FILTER (
            WHERE backend_type='client backend'
        ),
        'active',count(*) FILTER (
            WHERE backend_type='client backend'
            AND state='active'
            AND pid<>pg_backend_pid()
        ),
        'max_connections',
        current_setting('max_connections')::int
    )
    FROM pg_stat_activity
    """)

    if h["clients"]>h["max_connections"]*.7 \
       or h["active"]>8:

        raise RuntimeError("DATABASE_BUSY")

def names(symbols):

    assert symbols

    assert all(
        re.fullmatch(
            r"[A-Za-z0-9_-]+",s
        ) for s in symbols
    )

    return ",".join(
        "'"+s+"'" for s in symbols
    )

def candles(symbols,start,end,asof):

    nn=names(symbols)

    rows=query(f"""
    SELECT coalesce(json_agg(x),'[]'::json)
    FROM (
        SELECT DISTINCT ON (
            exchange,symbol,candle_start
        )
            exchange,symbol,
            extract(epoch FROM candle_start)
                ::bigint AS t,
            open::float8 AS o,
            high::float8 AS h,
            low::float8 AS l,
            close::float8 AS c,
            volume::float8 AS v,
            extract(epoch FROM receipt_timestamp)
                ::float8 AS receipt
        FROM candles
        WHERE exchange IN ('BINANCE_FUTURES','OKX')
          AND symbol IN ({nn})
          AND interval='1m'
          AND closed=true
          AND candle_start>=to_timestamp({int(start)})
          AND candle_start<to_timestamp({int(end)})
          AND receipt_timestamp<=to_timestamp({float(asof)})
          AND receipt_timestamp>=
              candle_start+interval '59 seconds'
          AND receipt_timestamp<=
              candle_start+interval '120 seconds'
        ORDER BY exchange,symbol,candle_start,
                 receipt_timestamp,id
    ) x
    """)

    hist=defaultdict(dict)

    for b in rows:

        if not all(
            finite(b.get(k))
            for k in ("o","h","l","c","v","receipt")
        ):
            continue

        if min(b["o"],b["h"],b["l"],b["c"])<=0:
            continue

        if b["v"]<0:
            continue

        if b["h"]<max(b["o"],b["l"],b["c"]) \
           or b["l"]>min(b["o"],b["h"],b["c"]):
            continue

        if max(b["t"]+60,b["receipt"])>asof:
            continue

        hist[
            b["exchange"],b["symbol"]
        ][b["t"]]=b

    return hist

def rollups(symbols,start,cut):

    nn=names(symbols)

    rows=query(f"""
    SELECT coalesce(json_agg(x),'[]'::json)
    FROM (
        SELECT exchange,symbol,channel,status,
            extract(epoch FROM event_window)
                ::bigint AS t,
            extract(epoch FROM receipt_window)
                ::bigint AS rw,
            extract(epoch FROM known_at)
                ::float8 AS known,
            extract(epoch FROM last_event)
                ::float8 AS event,
            extract(epoch FROM last_received)
                ::float8 AS received,
            records,
            buy_qty::float8 AS buy,
            sell_qty::float8 AS sell
        FROM market_5m
        WHERE exchange IN ('BINANCE_FUTURES','OKX')
          AND symbol IN ({nn})
          AND channel='trades'
          AND event_window>=to_timestamp({int(start)})
          AND event_window<to_timestamp({int(cut)})
          AND known_at<=to_timestamp({int(cut)})
        ORDER BY exchange,symbol,event_window,
                 receipt_window,known_at
    ) x
    """)

    raw=defaultdict(lambda:defaultdict(list))

    for r in rows:
        raw[
            r["exchange"],r["symbol"]
        ][r["t"]].append(r)

    return raw

def models():

    a=read(
        P/"short200-phase45-frozen-evaluator.json"
    )

    assert len(a["models"])==4

    for m in a["models"]:

        h=hashlib.sha256(
            json.dumps(
                m["rule"],
                sort_keys=True,
                separators=(",",":")
            ).encode()
        ).hexdigest()

        assert h==m["rule_sha256"]

    v=read(
        P/"short200-phase47-feature-parity.json"
    )

    assert hashlib.sha256(
        (P/"frozen_feature_engine.py").read_bytes()
    ).hexdigest()==v["engine_sha256"]

    return a["models"]

def prepare(scan,mm):

    cut=int(scan["cut"])

    published=math.ceil(scan["published"])

    start=((published+299)//300)*300

    expires=min(
        published+1200,cut+1800
    )

    assert hashlib.sha256(
        scan["scan_source"].encode()
    ).hexdigest()==scan["scan_sha256"]

    assert cut<=scan["published"] \
        <=scan["capture_completed"]

    original=json.loads(scan["scan_source"])

    assert original["catalogs_verified"] is True

    candidates={}
    symbols=sorted(scan["plans"])

    for i in range(0,len(symbols),16):

        if time.time()>=expires:
            raise RuntimeError("SCAN_EXPIRED")

        batch=symbols[i:i+16]

        ss=sorted(
            set(batch)|{"BTC-USDT-PERP"}
        )

        health()

        hist=candles(
            ss,cut-125*60,cut,cut
        )

        raw=rollups(
            ss,cut-125*60,cut
        )

        def source(venue,symbol):
            return (
                raw[venue,symbol],
                hist[venue,symbol]
            )

        for sym in batch:

            plan=scan["plans"][sym]

            if plan["side"]!="short" \
               or not plan.get("aligned"):
                continue

            lo,hi=map(float,plan["zone"])

            stop=float(plan["stop"])
            target=float(plan["target"])

            if not all(
                finite(x) and x>0
                for x in (lo,hi,stop,target)
            ) or lo>hi:
                continue

            f=price_features(
                cut,
                hist["BINANCE_FUTURES",sym],
                hist[
                    "BINANCE_FUTURES",
                    "BTC-USDT-PERP"
                ]
            )

            f.update(flow_features(
                cut,
                source("BINANCE_FUTURES",sym),
                source(
                    "BINANCE_FUTURES",
                    "BTC-USDT-PERP"
                ),
                source("OKX",sym)
            ))

            f.update({
                "TECH_"+k:v
                for k,v in scan[
                    "technical_features"
                ].get(sym,{}).items()
                if finite(v)
            })

            f={
                k:v for k,v in f.items()
                if finite(v)
            }

            pair=sym.removesuffix(
                "-USDT-PERP"
            )+"/USDT:USDT"

            tag=hashlib.sha256(
                (
                    original["cutoff"]
                    +":"+pair+":short"
                ).encode()
            ).hexdigest()[:24]

            decisions={}

            for m in mm:

                r=evaluate(m["rule"],f)

                decisions[m["name"]]={
                    "decision":
                        "REJECT" if r["matched"]
                        else "PASS_FILTER",
                    "missing":r["missing"]
                }

            candidates[sym]={
                "plan":{
                    "tag":tag,
                    "symbol":sym,
                    "side":"short",
                    "sign":-1,
                    "lo":lo,"hi":hi,
                    "stop":stop,"target":target,
                    "start":start,
                    "expires":expires
                },
                "features":f,
                "model_decisions":decisions,
                "observed":time.time()
            }

    return {
        "cut":cut,
        "published":published,
        "scan_sha256":scan["scan_sha256"],
        "prepared":time.time(),
        "expires":expires,
        "candidates":candidates,
        "model_hashes":{
            m["name"]:m["rule_sha256"]
            for m in mm
        },
        "parent_admission_verified":False,
        "research_only":True,
        "real_orders":False
    }

def main():

    assert read(
        Path("config/paper.json")
    )["dry_run"] is True

    mm=models()

    files=sorted(Q.glob("scan-*.json.gz"))

    if not files:
        print("WAIT_NEW_SCAN")
        return

    scan=load_archive(files[-1])

    now=time.time()

    cut=int(scan["cut"])

    if now>=min(
        math.ceil(scan["published"])+1200,
        cut+1800
    ):
        print("WAIT_FRESH_SCAN")
        return

    target=Q/f"preentry-{cut}.json.gz"

    if not target.exists():

        if sum(
            p.stat().st_size
            for p in Q.glob("preentry-*.json.gz")
        )>=128*1024**2:

            print("PREENTRY_STORAGE_LIMIT")
            return

        data=_admission71.enrich(prepare(scan,mm),scan)

        if time.time()>=data["expires"]:
            print("SCAN_EXPIRED_DURING_PREPARATION")
            return

        archive(target,data)

        counts=defaultdict(Counter)

        for c in data["candidates"].values():

            for name,r in c[
                "model_decisions"
            ].items():

                counts[name][r["decision"]]+=1

        print("FILTER_SNAPSHOT_SAVED",
              len(data["candidates"]),
              json.dumps(counts))

    else:
        data=load_archive(target)

        if data.get("admission_version")!="parent-v2":
            print("WAIT_NEXT_SCAN_PARENT_VERSION")
            return

    # Check for an already superseding scan.

    current=read(D/"rinng-scan.json")

    original=json.loads(scan["scan_source"])

    if current["cutoff"]!=original["cutoff"]:
        print("SUPERSEDED_WAIT_NEW_CAPTURE")
        return

    now=time.time()

    end=int(now)//300*300
    due=end+60

    if now>=due or due>=data["expires"]:
        return

    if data["prepared"]>=due:
        return

    statefile=Q/"preentry-signals.json"

    state=(
        read(statefile)
        if statefile.exists()
        else {"cut":cut,"signals":{}}
    )

    if state["cut"]!=cut:
        state={"cut":cut,"signals":{}}

    candidates=data["candidates"]

    eligible=[
        sym for sym,c in candidates.items()
        if c["plan"]["start"]<end
    ]

    created=0

    for i in range(0,len(eligible),16):

        if time.time()>=due:
            break

        ss=eligible[i:i+16]

        start=min(
            candidates[s]["plan"]["start"]
            for s in ss
        )

        health()

        h=candles(
            ss,min(start,due-25*60),end,time.time()
        )

        for sym in ss:

            c=candidates[sym]

            p=c["plan"]

            r=signal(
                p,h["BINANCE_FUTURES",sym],end
            )

            if r is None:
                continue

            observed=time.time()

            if observed>=due:
                continue

            key=r["opportunity"]

            if key in state["signals"]:
                continue

            geometry=_admission71.entry_geometry(
                c,h["BINANCE_FUTURES",sym],due
            )

            if time.time()>=due:
                continue

            state["signals"][key]={
                "parent":c["parent"],
                "geometry":geometry,
                "signal":r,
                "observed":observed,
                "filter_decisions":
                    c["model_decisions"],
                "features":c["features"],
                "status":"PRE_ENTRY_SIGNAL",
                "order_authorized":False,
                "actual_fill":False
            }

            created+=1

    atomic(statefile,state)

    _admission71.ledger72.record(
        state["signals"]
    )

    atomic(Q/"preentry-status.json",{
        "cut":cut,
        "observed":time.time(),
        "candidates":len(candidates),
        "new_signals":created,
        "signals_this_scan":
            len(state["signals"]),
        "parent_admission_verified":False,
        "paper_orders_enabled":False,
        "actual_fill":False,
        "real_orders":False
    })

    print("PREENTRY_CYCLE",
          len(candidates),
          "NEW_SIGNALS",created,
          "REAL_ORDERS",False)


_spec73=importlib.util.spec_from_file_location(
    "phase73_execution",
    Path(__file__).with_name(
        "phase73-execution.py"
    )
)
_execution73=importlib.util.module_from_spec(
    _spec73
)
_spec73.loader.exec_module(_execution73)

if __name__=="__main__":

    try:

        _execution73.tick(candles,health)

    except (
        RuntimeError,
        subprocess.SubprocessError
    ) as e:

        print("EXECUTION_DEFERRED",str(e)[:180])

    try:
        main()

    except (
        RuntimeError,
        subprocess.SubprocessError
    ) as e:

        print("DEFERRED",str(e)[:180])

    finally:

        _execution73.reserve()

