import json,math,time,sqlite3
import importlib.util
from pathlib import Path
from collections import defaultdict
from datetime import datetime,timezone

import matrix_research as matrix

core=matrix.core

P=Path(__file__).resolve().parent
Q=P/"prospective-evidence"
DB=Q/"paper-forward.sqlite"

spec=importlib.util.spec_from_file_location(
    "ledger72",
    P/"phase72-paper-ledger.py"
)

ledger=importlib.util.module_from_spec(spec)
spec.loader.exec_module(ledger)

MODELS=ledger.MODELS

def safe():
    ledger.safe()

def encode(x):
    return json.dumps(
        x,allow_nan=False,
        separators=(",",":")
    )

def connect():

    safe()

    db=ledger.connect()

    db.executescript("""
    CREATE TABLE IF NOT EXISTS reservations (
        model TEXT NOT NULL,
        opportunity TEXT NOT NULL,
        symbol TEXT NOT NULL,
        due INTEGER NOT NULL,
        reserved REAL NOT NULL,
        confirmed REAL,
        status TEXT NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY(model,opportunity)
    );

    CREATE TABLE IF NOT EXISTS trades (
        model TEXT NOT NULL,
        opportunity TEXT NOT NULL,
        symbol TEXT NOT NULL,
        opened INTEGER NOT NULL,
        cursor INTEGER NOT NULL,
        status TEXT NOT NULL,
        closed INTEGER,
        reason TEXT,
        pnl REAL,
        payload TEXT NOT NULL,
        PRIMARY KEY(model,opportunity)
    );

    CREATE INDEX IF NOT EXISTS
        paper_trade_status_idx
        ON trades(model,status,symbol);

    CREATE INDEX IF NOT EXISTS
        paper_reservation_due_idx
        ON reservations(status,due);
    """)

    db.execute("""
        INSERT OR IGNORE INTO metadata
        VALUES ('execution_start',?)
    """,(str(time.time()),))

    db.commit()

    return db

def reserve():

    db=connect()

    try:

        start=float(db.execute("""
        SELECT value FROM metadata
        WHERE key='execution_start'
        """).fetchone()[0])

        rows=db.execute("""
        SELECT model,opportunity,symbol,
               due,payload,observed
        FROM decisions
        WHERE status='ENTRY_CANDIDATE'
          AND observed>=?
          AND due>?
        ORDER BY due,symbol,model
        """,(start,time.time()+5)).fetchall()

        saved=[]

        for model,key,symbol,due,raw,obs in rows:

            item=json.loads(raw)

            now=time.time()

            if now+5>=due:
                continue

            if item["observed"]<start:
                continue

            if item["parent"].get("version") \
               !="parent-v2":
                continue

            if item["parent"]["decision"] \
               !="PASS_PARENT":
                continue

            if item["filter_decisions"][model][
                "decision"
            ]!="PASS_FILTER":
                continue

            sig=item["signal"]

            if sig["side"]!="short":
                continue

            if not item["geometry"].get(
                "context15"
            ):
                continue

            cur=db.execute("""
            INSERT OR IGNORE INTO reservations
            VALUES (?,?,?,?,?,NULL,
                    'PENDING_CONFIRMATION',?)
            """,(
                model,key,symbol,due,
                now,raw
            ))

            if cur.rowcount:
                saved.append((model,key,due))

        db.commit()

        # First commit is now complete.
        confirmed=time.time()

        for model,key,due in saved:

            if confirmed<due:

                db.execute("""
                UPDATE reservations
                SET confirmed=?,
                    status='RESERVED'
                WHERE model=?
                  AND opportunity=?
                """,(confirmed,model,key))

            else:

                db.execute("""
                UPDATE reservations
                SET status='MISSED_COMMIT'
                WHERE model=?
                  AND opportunity=?
                """,(model,key))

        db.commit()

        if saved:
            print("PAPER_RESERVATIONS",
                  len(saved))

    finally:

        db.close()

def risk_gate(db,model,symbol,t):

    balance=db.execute("""
    SELECT balance FROM accounts
    WHERE model=?
    """,(model,)).fetchone()[0]

    active=db.execute("""
    SELECT symbol,payload
    FROM trades
    WHERE model=? AND status='OPEN'
    """,(model,)).fetchall()

    positions=[
        json.loads(r[1]) for r in active
    ]

    if any(r[0]==symbol for r in active):
        return None,"SYMBOL_LOCKED"

    if any(p.get("data_gap") for p in positions):
        return None,"OPEN_POSITION_DATA_GAP"

    day=t//86400*86400

    day_pnl=db.execute("""
    SELECT coalesce(sum(pnl),0)
    FROM trades
    WHERE model=? AND status='CLOSED'
      AND closed>=? AND closed<=?
    """,(model,day,t)).fetchone()[0]

    day_start=balance-day_pnl

    if balance<=0:
        return None,"BALANCE_EXHAUSTED"

    if day_pnl<=-core.DAILY_LIMIT*day_start:
        return None,"DAILY_LOSS_LIMIT"

    peak=500.
    running=500.

    for (pnl,) in db.execute("""
    SELECT pnl FROM trades
    WHERE model=? AND status='CLOSED'
    ORDER BY closed,opportunity
    """,(model,)):

        running+=pnl
        peak=max(peak,running)

    if balance<=peak*(1-core.DD_LIMIT):
        return None,"DRAWDOWN_LIMIT"

    margin=sum(
        p["margin"] for p in positions
    )

    available=balance-margin

    if available<=0:
        return None,"NO_AVAILABLE_MARGIN"

    return {
        "balance":balance,
        "available":available,
        "risk_balance":min(balance,500.)
    },None

def reservation_status(db,model,key,status):

    db.execute("""
    UPDATE reservations
    SET status=?
    WHERE model=? AND opportunity=?
    """,(status,model,key))

def enter(db,row,b):

    model,key,symbol,due,confirmed,raw=row

    item=json.loads(raw)

    def reject(reason):

        reservation_status(
            db,model,key,reason
        )

        print("ENTRY_NOT_FILLED",
              model,symbol,reason)

    if confirmed is None or confirmed>=due:
        return reject("LATE_RESERVATION")

    if b is None:
        return reject("ENTRY_CANDLE_MISSING")

    if b["t"]!=due:
        return reject("ENTRY_TIME_MISMATCH")

    if item["observed"]>=due:
        return reject("LATE_SIGNAL")

    # Do not enter a plan replaced
    # before its reserved entry time.

    current=json.loads(
        Path("data/rinng-scan.json").read_text()
    )

    published=datetime.fromisoformat(
        current["completed_at"]
    ).timestamp()

    current_cut=datetime.fromisoformat(
        current["cutoff"]
    ).timestamp()

    if published<=due \
       and current_cut>item["signal"]["start"]:

        return reject("SCAN_SUPERSEDED")

    sig=item["signal"]

    tag=sig["tag"]

    for (payload,) in db.execute("""
    SELECT payload FROM trades
    WHERE model=? AND symbol=?
    """,(model,symbol)):

        if json.loads(payload).get("tag")==tag:
            return reject("PLAN_ALREADY_USED")

    risk,err=risk_gate(
        db,model,symbol,due
    )

    if err:
        return reject(err)

    pos,err=ledger.geometry(
        core,matrix,sig,
        item["geometry"],
        b["o"],
        risk["risk_balance"]
    )

    if err:
        return reject(err)

    if pos["margin"]>risk["available"]:
        return reject("PORTFOLIO_MARGIN_CAP")

    pos.update({
        "symbol":symbol,
        "opportunity":key,
        "model":model,
        "reserved_before_entry":True,
        "reservation_confirmed":confirmed,
        "entry_observed":time.time(),
        "entry_candle_receipt":b["receipt"],
        "simulated_fill":True,
        "actual_exchange_fill":False,
        "geometry":item["geometry"],
        "parent_missing":
            item["parent"]["missing"],
        "filter_missing":
            item["filter_decisions"][model][
                "missing"
            ],
        "real_orders":False
    })

    db.execute("""
    INSERT INTO trades
    VALUES (?,?,?,?,?,'OPEN',
            NULL,NULL,NULL,?)
    """,(
        model,key,symbol,due,due,
        encode(pos)
    ))

    reservation_status(
        db,model,key,"SIMULATED_FILLED"
    )

    print("PAPER_OPEN",encode({
        "model":model,
        "symbol":symbol,
        "entry":pos["entry"],
        "stop":pos["stop"],
        "target":pos["target"],
        "qty":pos["qty"],
        "margin":pos["margin"],
        "risk_budget":pos["risk_budget"],
        "opened":due
    }))

def finish(db,model,key,p,result,t,expected_cursor=None,events=None):
    reason,price,ambiguous=result

    pnl=p["qty"]*(
        p["entry"]-price
        -core.FEE*(p["entry"]+price)
    )

    if reason=="BTC_EARLY":
        reason=(
            "BTC_EARLY_PROFIT" if pnl>0
            else "BTC_EARLY_LOSS" if pnl<0
            else "BTC_EARLY_FLAT"
        )

    closed_payload=dict(p)

    closed_payload.update({
        "exit":price,
        "ambiguous":bool(ambiguous),
        "pnl":pnl,
        "closed":t,
        "close_observed":time.time(),
        "reason":reason
    })

    if not db.in_transaction:
        db.execute("BEGIN")

    db.execute("SAVEPOINT paper_close_atomic")

    try:
        changed=db.execute("""
        UPDATE trades
        SET status='CLOSED',closed=?,
            reason=?,pnl=?,payload=?
        WHERE model=? AND opportunity=?
          AND status='OPEN'
          AND (? IS NULL OR cursor=?)
        """,(
            t,reason,pnl,encode(closed_payload),
            model,key,expected_cursor,expected_cursor
        )).rowcount

        if changed==0:
            db.execute(
                "RELEASE SAVEPOINT paper_close_atomic"
            )
            return False

        if changed!=1:
            raise RuntimeError(
                "CLOSE_TRADE_ROWCOUNT_INVALID"
            )

        credited=db.execute("""
        UPDATE accounts
        SET balance=balance+?
        WHERE model=?
        """,(pnl,model)).rowcount

        if credited!=1:
            raise RuntimeError(
                "CLOSE_ACCOUNT_ROWCOUNT_INVALID"
            )

        db.execute(
            "RELEASE SAVEPOINT paper_close_atomic"
        )

    except BaseException:
        db.execute(
            "ROLLBACK TO SAVEPOINT paper_close_atomic"
        )
        db.execute(
            "RELEASE SAVEPOINT paper_close_atomic"
        )
        raise

    event=encode({
        "model":model,
        "symbol":p["symbol"],
        "reason":reason,
        "pnl":pnl,
        "ambiguous":bool(ambiguous),
    })
    if events is not None:
        events.append(event)

    return True

def advance(db,row,b,t,events=None):

    model,key,symbol,cursor,payload=row

    if cursor!=t:
        return
    p=json.loads(payload)

    if b is None:

        if not p.get("data_gap"):

            p["data_gap"]=t

            changed=db.execute("""
            UPDATE trades SET payload=?
            WHERE model=? AND opportunity=?
              AND status='OPEN' AND cursor=?
            """,(encode(p),model,key,cursor)).rowcount

            if changed==1:
                print("POSITION_DATA_GAP",
                      model,symbol,t)

        return

    p.pop("data_gap",None)

    early=p.get("btc_exit_due")

    confirmed=p.get("btc_exit_confirmed")

    if early==t \
       and confirmed is not None \
       and confirmed<t:

        raw=b["o"]

        if raw>=p["stop"]:

            result=(
                "SL",
                raw*(1+core.SLIP),
                False
            )

        elif raw<=p["target"]:

            result=(
                "TP",
                p["target"]*(1+core.SLIP),
                False
            )

        else:

            result=(
                "BTC_EARLY",
                raw*(1+core.SLIP),
                False
            )

    else:

        result=core.exit_bar(p,b,"S0")

    if result is not None:

        finish(
            db,model,key,p,result,t+60,
            expected_cursor=cursor,events=events
        )

    else:

        db.execute("""
        UPDATE trades
        SET cursor=?,payload=?
        WHERE model=? AND opportunity=?
              AND status='OPEN' AND cursor=?
        """,(
            t+60,encode(p),model,key,cursor
        ))

def btc_protection(db,candles,health):

    rows=db.execute("""
    SELECT model,opportunity,payload
    FROM trades WHERE status='OPEN'
    """).fetchall()

    if not rows:
        return

    now=time.time()

    t=int(now)//300*300

    health()

    history=candles(
        ["BTC-USDT-PERP"],
        t-960,t,now
    ).get(
        ("BINANCE_FUTURES",
         "BTC-USDT-PERP"),{}
    )

    bars=[
        history.get(x)
        for x in range(t-960,t,60)
    ]

    if not all(bars):
        return

    move=bars[-1]["c"]/bars[0]["c"]-1

    if move<.005:
        return

    known=max(
        t,max(b["receipt"] for b in bars)
    )

    reserved=[]

    for model,key,payload in rows:

        p=json.loads(payload)

        if p.get("btc_exit_due"):
            continue

        if known<p["opened"]:
            continue

        observed=time.time()

        # Actual observation determines the
        # next available simulated exit minute.

        due=math.ceil(
            (observed+5)/60
        )*60

        p.update({
            "btc_event":t,
            "btc_move":move,
            "btc_known":known,
            "btc_observed":observed,
            "btc_exit_due":due,
            "btc_exit_confirmed":None
        })

        db.execute("""
        UPDATE trades SET payload=?
        WHERE model=? AND opportunity=?
        """,(encode(p),model,key))

        reserved.append(
            (model,key,p,due)
        )

    db.commit()

    confirmed=time.time()

    for model,key,p,due in reserved:

        if confirmed<due:

            p["btc_exit_confirmed"]=confirmed

        else:

            p.pop("btc_exit_due",None)

        db.execute("""
        UPDATE trades SET payload=?
        WHERE model=? AND opportunity=?
        """,(encode(p),model,key))

    db.commit()

    if reserved:

        print("BTC_EARLY_EXIT_RESERVED",
              len(reserved),
              "BTC_MOVE_PCT",round(move*100,4))

def tick(candles,health):

    safe()

    reserve()

    db=connect()

    try:

        mature=int(
            time.time()-120
        )//60*60

        db.execute("""
        UPDATE reservations
        SET status='MISSED_CONFIRMATION'
        WHERE status='PENDING_CONFIRMATION'
          AND due<=?
        """,(mature,))

        reservations=db.execute("""
        SELECT model,opportunity,symbol,
               due,confirmed,payload
        FROM reservations
        WHERE status='RESERVED' AND due<=?
        ORDER BY due,symbol,model
        """,(mature,)).fetchall()

        active=db.execute("""
        SELECT model,opportunity,symbol,
               cursor,payload
        FROM trades
        WHERE status='OPEN' AND cursor<=?
        """,(mature,)).fetchall()

        windows=defaultdict(set)

        for r in reservations:

            windows[
                r[3]//3600*3600
            ].add(r[2])

        for r in active:

            windows[
                r[3]//3600*3600
            ].add(r[2])

        for hour,symbols in sorted(
            windows.items()
        ):

            hist={}
            ss=sorted(symbols)

            end=min(
                hour+3600,mature+60
            )

            for i in range(0,len(ss),16):

                health()

                h=candles(
                    ss[i:i+16],
                    hour,end,time.time()
                )

                hist.update(h)

            for t in range(hour,end,60):

                # Entries use only prior
                # realized account results.

                for row in reservations:

                    if row[3]!=t:
                        continue

                    bar=hist.get(
                        ("BINANCE_FUTURES",row[2]),
                        {}
                    ).get(t)

                    enter(db,row,bar)

                current=db.execute("""
                SELECT model,opportunity,symbol,
                       cursor,payload
                FROM trades
                WHERE status='OPEN'
                  AND cursor=?
                ORDER BY model,symbol
                """,(t,)).fetchall()

                close_events=[]
                for row in current:

                    bar=hist.get(
                        ("BINANCE_FUTURES",row[2]),
                        {}
                    ).get(t)

                    advance(db,row,bar,t,close_events)

                db.commit()
                for event in close_events:
                    print("PAPER_CLOSE",event)

        btc_protection(db,candles,health)

        report(db)

    finally:

        db.close()

def report(db=None):

    own=db is None

    if own:
        db=connect()

    try:

        output={}

        for model,balance in db.execute("""
        SELECT model,balance
        FROM accounts ORDER BY model
        """):

            counts=dict(db.execute("""
            SELECT coalesce(reason,status),
                   count(*)
            FROM trades WHERE model=?
            GROUP BY coalesce(reason,status)
            """,(model,)))

            margin=sum(
                json.loads(x[0])["margin"]
                for x in db.execute("""
                SELECT payload FROM trades
                WHERE model=? AND status='OPEN'
                """,(model,))
            )

            waiting=db.execute("""
            SELECT count(*) FROM reservations
            WHERE model=? AND status='RESERVED'
            """,(model,)).fetchone()[0]

            output[model]={
                "balance":round(balance,8),
                "net":round(balance-500,8),
                "open":counts.get("OPEN",0),
                "TP":counts.get("TP",0),
                "STOP":counts.get("SL",0),
                "early_profit":counts.get(
                    "BTC_EARLY_PROFIT",0
                ),
                "early_loss":counts.get(
                    "BTC_EARLY_LOSS",0
                ),
                "margin_used":round(margin,8),
                "reserved":waiting
            }

        result={
            "observed":time.time(),
            "accounts":output,
            "simulated_execution":True,
            "actual_exchange_fill":False,
            "research_only":True,
            "real_orders":False
        }

        target=Q/"paper-forward-status.json"
        tmp=target.with_suffix(".tmp")

        tmp.write_text(
            json.dumps(result,indent=2)
        )

        tmp.replace(target)

        print("PAPER_FORWARD_STATUS",
              encode(result))

    finally:

        if own:
            db.close()

if __name__=="__main__":

    safe()

    db=connect()

    try:

        assert core.INITIAL==500.
        assert core.RISK==.005
        assert core.LEVERAGE==10
        assert core.DAILY_LIMIT==.03
        assert core.DD_LIMIT==.10

        assert db.execute("""
        PRAGMA integrity_check
        """).fetchone()[0]=="ok"

        assert db.execute("""
        SELECT count(*) FROM accounts
        """).fetchone()[0]==4

        print("EXECUTION_DATABASE_READY",True)

        report(db)

    finally:

        db.close()
