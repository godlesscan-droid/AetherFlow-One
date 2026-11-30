import json,math,time,sqlite3,re
from pathlib import Path
from urllib.request import Request,urlopen
from urllib.error import HTTPError
from collections import Counter

P=Path("data/short280-phase1.wtndovb7")
Q=P/"prospective-evidence"
DB=Q/"paper-forward.sqlite"

MODELS=(
    "ORIGINAL_STOP38",
    "PRICE_ONLY",
    "WITHOUT_UNVERIFIED_TECH",
    "STOP7_FULL"
)

def finite(x):
    return type(x) in (int,float) and math.isfinite(x)

def safe():

    assert json.load(open(
        "config/paper.json"
    ))["dry_run"] is True

def connect():

    safe()

    db=sqlite3.connect(DB,timeout=3)

    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA busy_timeout=3000")

    db.executescript("""
    CREATE TABLE IF NOT EXISTS metadata (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS accounts (
        model TEXT PRIMARY KEY,
        initial REAL NOT NULL,
        balance REAL NOT NULL,
        leverage INTEGER NOT NULL,
        risk REAL NOT NULL
    );

    CREATE TABLE IF NOT EXISTS decisions (
        opportunity TEXT NOT NULL,
        model TEXT NOT NULL,
        symbol TEXT NOT NULL,
        due INTEGER NOT NULL,
        observed REAL NOT NULL,
        status TEXT NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY(opportunity,model)
    );
    """)

    db.execute(
        "INSERT OR IGNORE INTO metadata VALUES (?,?)",
        ("activated",str(time.time()))
    )

    for model in MODELS:

        db.execute("""
        INSERT OR IGNORE INTO accounts
        VALUES (?,500,500,10,0.005)
        """,(model,))

    db.commit()

    return db

def get_json(url):

    with urlopen(
        Request(url,headers={
            "User-Agent":"AetherFlow-paper-research"
        }),timeout=8
    ) as r:

        limit=24*1024*1024

        raw=r.read(limit+1)

        if len(raw)>limit:
            raise ValueError("CATALOG_SIZE_LIMIT")

        length=r.headers.get("Content-Length")

        if length is not None:
            if len(raw)!=int(length):
                raise ValueError("INCOMPLETE_CATALOG")

        return json.loads(raw)

def catalogs():

    result={
        "spot":{},
        "futures":{},
        "status":"UNAVAILABLE"
    }

    try:

        s=get_json(
            "https://data-api.binance.vision"
            "/api/v3/exchangeInfo"
        )

        f=get_json(
            "https://fapi.binance.com"
            "/fapi/v1/exchangeInfo"
        )

        result["spot"]={
            x["symbol"]:x
            for x in s["symbols"]
        }

        result["futures"]={
            x["symbol"]:x
            for x in f["symbols"]
        }

        result["status"]="AVAILABLE"

    except HTTPError as e:

        result["status"]="HTTP_"+str(e.code)

    except (OSError,ValueError,KeyError,TypeError):

        result["status"]="REQUEST_FAILED"

    result["observed"]=time.time()

    print("BASIS_CATALOG",json.dumps({
        "status":result["status"],
        "spot":len(result["spot"]),
        "futures":len(result["futures"])
    }))

    return result

def identity(symbol,catalog):

    if not re.fullmatch(
        r"[A-Z0-9]+-USDT-PERP",symbol
    ) or re.match(r"^\d{3,}",symbol):

        return False

    base=symbol.removesuffix("-USDT-PERP")
    pair=base+"USDT"

    s=catalog["spot"].get(pair,{})
    f=catalog["futures"].get(pair,{})

    return (
        s.get("baseAsset")==base
        and f.get("baseAsset")==base
        and s.get("quoteAsset")=="USDT"
        and f.get("quoteAsset")=="USDT"
        and f.get("marginAsset")=="USDT"
        and f.get("contractType")=="PERPETUAL"
        and s.get("status")=="TRADING"
        and f.get("status")=="TRADING"
        and s.get("isSpotTradingAllowed") is True
    )

def geometry(core,matrix,signal,g,raw,balance):

    if not finite(raw) or raw<=0:
        return None,"INVALID_ENTRY"

    if signal["sign"]!=-1:
        return None,"NOT_SHORT"

    ctx=g["context15"]

    entry=raw*(1-core.SLIP)

    lv,err=matrix.levels(
        signal,entry,"HYBRID",ctx
    )

    if err:
        return None,err

    base_stop,base_tp,_=lv

    base=core.position(
        dict(signal,
            stop=base_stop,
            target=base_tp),
        raw,500.,signal["due"]
    )

    if base is None:
        return None,"BASE_RISK_REJECT"

    distance=(
        base_stop-entry
    )*g["stop_scale"]

    stop=entry+distance

    target=entry-distance*g["reward_risk"]

    if target<=0:
        return None,"INVALID_TARGET"

    pos=core.position(
        dict(signal,
            stop=stop,
            target=target),
        raw,balance,signal["due"]
    )

    if pos is None:
        return None,"SCALED_RISK_REJECT"

    return pos,None

def record(signals):

    db=connect()

    try:

        start=float(db.execute("""
        SELECT value FROM metadata
        WHERE key='activated'
        """).fetchone()[0])

        counts=Counter()

        for key,item in sorted(
            signals.items()
        ):

            now=time.time()

            sig=item["signal"]
            due=int(sig["due"])

            parent=item.get("parent",{})
            g=item.get("geometry",{})

            if item["observed"]<start:
                continue

            if parent.get("version")!="parent-v2":
                continue

            if now+3>=due:
                continue

            if sig["side"]!="short":
                continue

            for model in MODELS:

                filt=item[
                    "filter_decisions"
                ][model]

                if parent["decision"]!="PASS_PARENT":

                    status="PARENT_REJECT"

                elif filt["decision"]!="PASS_FILTER":

                    status="FILTER_REJECT"

                elif not g.get("context15"):

                    status="MISSING_CONTEXT"

                else:

                    status="ENTRY_CANDIDATE"

                payload={
                    **item,
                    "model":model,
                    "recorded":time.time(),
                    "eligible_for_fill":False,
                    "diagnostic_only":True,
                    "actual_fill":False,
                    "real_orders":False
                }

                cur=db.execute("""
                INSERT OR IGNORE INTO decisions
                VALUES (?,?,?,?,?,?,?)
                """,(
                    key,model,sig["symbol"],
                    due,time.time(),status,
                    json.dumps(
                        payload,allow_nan=False
                    )
                ))

                if cur.rowcount:

                    counts[
                        model+":"+status
                    ]+=1

            db.commit()

        if counts:

            print("PAPER_DECISIONS_SAVED",
                  json.dumps(counts))

    finally:

        db.close()

def report():

    db=connect()

    try:

        print("=== FOUR PAPER ACCOUNTS ===")

        for row in db.execute("""
        SELECT model,initial,balance,
               leverage,risk
        FROM accounts ORDER BY model
        """):

            model,initial,balance,lev,risk=row

            print("ACCOUNT",json.dumps({
                "model":model,
                "initial":initial,
                "balance":balance,
                "leverage":lev,
                "risk_pct":risk*100,
                "open":0,
                "TP":0,
                "STOP":0,
                "execution_enabled":False
            }))

        for row in db.execute("""
        SELECT model,status,count(*)
        FROM decisions
        GROUP BY model,status
        ORDER BY model,status
        """):

            print("DECISION_COUNT",*row)

    finally:

        db.close()

if __name__=="__main__":
    report()
