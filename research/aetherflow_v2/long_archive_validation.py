"""Three fixed UTC-day historical LONG replays; Binance public archive only.
Separate fresh positions each day; continuous causal indicator history.
No API keys, real orders, or fabricated WS receipt timestamps.
"""
import argparse,csv,datetime as dt,hashlib,itertools,json,sqlite3,time,urllib.error
from pathlib import Path
from data_probe import archive
from live_data_audit import wire,decode
from strategy import M,History,Bar,decide
from long_full_replay import RULES,Model,atomic
from trade_diagnostics import features,market_context
from paper_replay import metrics

DAYS=("2026-12-01","2026-12-02","2026-12-03","2026-12-04")
def start_ms(day):
    return int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
def ruleset():
    r=dict(RULES)
    r.update({name:(("btc_return_1h_pct",1),("risk_pct",v)) for name,v in (("V2-D1",1.1),("V2-D2",1.2),("V2-D3",1.25),("V2-D4",1.5))})
    return r
def models_new():return [Model(k,v) for k,v in ruleset().items()]
def collect(db,symbols):
    db.execute("CREATE TABLE IF NOT EXISTS bars(minute INTEGER,symbol TEXT,payload TEXT,PRIMARY KEY(minute,symbol)) WITHOUT ROWID")
    db.execute("CREATE TABLE IF NOT EXISTS verified(day TEXT,symbol TEXT,archive_sha TEXT,payload_sha TEXT,PRIMARY KEY(day,symbol))")
    total=len(DAYS)*len(symbols);done=0
    for day in DAYS:
        start=start_ms(day);end=start+1440*M
        for s in symbols:
            existing=db.execute("SELECT archive_sha,payload_sha FROM verified WHERE day=? AND symbol=?",(day,s)).fetchone()
            if existing:
                rows=db.execute("SELECT minute,payload FROM bars WHERE symbol=? AND minute>=? AND minute<? ORDER BY minute",(s,start,end)).fetchall()
                if [r[0] for r in rows]!=list(range(start,end,M)) or hashlib.sha256("\n".join(r[1] for r in rows).encode()).hexdigest()!=existing[1]:
                    raise ValueError("cached archive evidence mismatch "+s+" "+day)
            else:
                for attempt in range(3):
                    try:
                        time.sleep(.15)
                        rows,sha=archive(s,day);break
                    except urllib.error.HTTPError as e:
                        if e.code in (403,404,418,429,451) or attempt==2:raise
                        time.sleep(2**attempt)
                    except (TimeoutError,urllib.error.URLError):
                        if attempt==2:raise
                        time.sleep(2**attempt)
                payloads=[wire(r) for r in rows]
                with db:
                    db.executemany("INSERT INTO bars VALUES(?,?,?)",((r[0],s,p) for r,p in zip(rows,payloads)))
                    db.execute("INSERT INTO verified VALUES(?,?,?,?)",(day,s,sha,hashlib.sha256("\n".join(payloads).encode()).hexdigest()))
            done+=1
            if done%25==0 or done==total:print(json.dumps({"stage":"archive","verified_symbol_days":done,"total":total,"day":day}),flush=True)
    if db.execute("SELECT COUNT(*) FROM bars").fetchone()[0]!=total*1440 or db.execute("SELECT COUNT(*) FROM verified").fetchone()[0]!=total:raise ValueError("archive count mismatch")
def replay(db,symbols,reference,out):
    warm=start_ms(DAYS[0]);end=start_ms(DAYS[-1])+1440*M
    if end>reference["start_ms"]:raise ValueError("reference overlap")
    histories={s:History() for s in symbols};expected=set(symbols)
    groups=iter(itertools.groupby(db.execute("SELECT minute,symbol,payload FROM bars ORDER BY minute,symbol"),key=lambda r:r[0]))
    windows=[];models=None
    for t in range(warm,end,M):
        g=next(groups,None)
        if g is None or g[0]!=t:raise ValueError("missing archive minute")
        bars={}
        for _,s,payload in g[1]:
            b=Bar.from_row(decode(payload))
            if s in bars or b.t!=t:raise ValueError("duplicate or timestamp mismatch")
            bars[s]=b
        if set(bars)!=expected:raise ValueError("symbol grid mismatch")
        if t>=warm+1440*M and (t-warm)%(1440*M)==0:
            if not all(h.ready() for h in histories.values()):raise ValueError("warmup incomplete")
            models=models_new();day_start=t
            btc_open=bars["BTCUSDT"].o
        if models:
            for m in models:m.process(t,bars)
        for s,b in bars.items():histories[s].add(b)
        if models and (t+M)%(5*M)==0:
            market=market_context(histories)
            for s,h in histories.items():
                d=decide(h)
                if d is None or not d[1]["BASELINE"] or d[-1]["BASELINE"]:continue
                v=d[1];f=features(h,1,v["risk"],market)
                for m in models:m.admit(s,t,v,f)
        if models and (t+M-day_start)%(60*M)==0:
            print(json.dumps({"stage":"replay","day":dt.datetime.fromtimestamp(day_start/1000,dt.timezone.utc).date().isoformat(),"minutes":(t+M-day_start)//M,"total":1440,"closed":{m.name:len(m.closed) for m in models}}),flush=True)
        if models and t+M==day_start+1440*M:
            day=dt.datetime.fromtimestamp(day_start/1000,dt.timezone.utc).date().isoformat()
            w={"day_utc":day,"start_ms":day_start,"end_ms":t+M,"btc_return_pct":100*(bars["BTCUSDT"].c/btc_open-1),"models":{}}
            for m in models:
                w["models"][m.name]=m.report()
                rows=sorted(m.closed,key=lambda x:(x["exit_ms"],x["symbol"]))
                if rows:
                    with (out/(day+"_"+m.name+".csv")).open("w",newline="") as f:
                        writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
            windows.append(w);atomic(out/"partial.json",{"status":"IN_PROGRESS","windows":windows});models=None
    if next(groups,None) is not None or len(windows)!=3:raise ValueError("unexpected window count")
    totals={}
    for name in ruleset():
        rs=[w["models"][name] for w in windows]
        n=sum(r["metrics"]["closed"] for r in rs);wins=sum(r["metrics"]["wins"] for r in rs)
        net=sum(r["metrics"]["net_r_before_funding"] for r in rs)
        totals[name]={"entries":n+sum(r["open"]+r["ambiguous"] for r in rs),"closed":n,"wins":wins,"losses":sum(r["metrics"]["losses"] for r in rs),"tp":sum(r["tp"] for r in rs),"sl":sum(r["sl"] for r in rs),"time_exits":sum(r["time"] for r in rs),"open_at_daily_boundary":sum(r["open"] for r in rs),"ambiguous":sum(r["ambiguous"] for r in rs),"win_pct":100*wins/n if n else None,"net_r":net,"mean_r":net/n if n else None,"all_days_100_closed":all(r["metrics"]["closed"]>=100 for r in rs)}
    result={"status":"COMPLETE","mode":"CHECKSUM_VERIFIED_ARCHIVE_PRICE_PROXY","symbols":len(symbols),"days":DAYS[1:],"warmup_day":DAYS[0],"rules":ruleset(),"stop_r":1.5,"tp_r":1.75,"real_orders":0,"windows":windows,"totals":totals,"limitations":"Fixed later catalog of 516 symbols; not verified historical full listing universe. Archive has no live arrival times. Daily reset; open and ambiguous excluded from PnL. Original sizing, no funding or aggregate portfolio cap. Three chronological dates chosen before observing replay outcomes; market regimes not prespecified."}
    atomic(out/"summary.json",result);print(json.dumps(result,indent=2),flush=True)
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--live",type=Path,required=True);p.add_argument("--reference",type=Path,required=True);p.add_argument("--out",type=Path,required=True);a=p.parse_args()
    live=a.live.resolve();out=a.out.resolve()
    if out==live or live in out.parents:raise ValueError("separate output required")
    session=json.loads((live/"session.json").read_text());ref=json.loads(a.reference.read_text())
    symbols=sorted(session["symbols"])
    if len(symbols)!=516 or len(set(symbols))!=516 or ref["status"]!="COMPLETE" or ref["mismatch_count"] or set(ref["models"])!=set(ruleset()):raise ValueError("reference mismatch")
    out.mkdir(parents=True,exist_ok=True)
    if (out/"summary.json").exists():raise ValueError("already complete")
    try:
        with sqlite3.connect(out/"archive.sqlite") as db:
            db.execute("CREATE INDEX IF NOT EXISTS by_symbol ON bars(symbol,minute)") if db.execute("SELECT 1 FROM sqlite_master WHERE name='bars'").fetchone() else None
            db.execute("CREATE TABLE IF NOT EXISTS bars(minute INTEGER,symbol TEXT,payload TEXT,PRIMARY KEY(minute,symbol)) WITHOUT ROWID")
            db.execute("CREATE INDEX IF NOT EXISTS by_symbol ON bars(symbol,minute)")
            collect(db,symbols)
            if db.execute("PRAGMA quick_check").fetchone()[0]!="ok":raise ValueError("database integrity")
            replay(db,symbols,ref,out)
        if (out/"incomplete.json").exists():(out/"incomplete.json").unlink()
    except Exception as e:
        atomic(out/"incomplete.json",{"status":"INCOMPLETE","error":str(e),"real_orders":0});raise
if __name__=="__main__":main()
