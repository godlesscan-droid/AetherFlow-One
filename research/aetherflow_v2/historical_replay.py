"""Explicit ARCHIVE PROXY research, never an official historical listing proof.
Requires the separately completed 24h Oracle data gate. Same strategy and exits as
live-data replay. Each fixed evaluation day has a preceding verified warmup day.
"""
import argparse, csv, datetime as dt, hashlib, io, json, sqlite3, time, urllib.error, zipfile
from pathlib import Path
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from archive_audit import inventory, bounded_fetch, AccessStop, DAYS
from data_probe import normalize, require_grid, ARCHIVE, MINUTE
from live_data_audit import wire
from paper_replay import verify, Model, replay_minutes, write_report
from strategy import MODELS

NON_COIN={"BTCDOMUSDT","ALLUSDT","PREDICTUSDT"}
def day_ms(day):return int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
def load_day(symbol,day):
    url=f"{ARCHIVE}/{symbol}/1m/{symbol}-1m-{day}.zip"
    try:blob=bounded_fetch(url)
    except urllib.error.HTTPError as e:
        if e.code==404:return None,"ABSENT_ARCHIVE"
        raise
    sha=bounded_fetch(url+".CHECKSUM").decode().split()[0].lower()
    if hashlib.sha256(blob).hexdigest()!=sha:raise ValueError("checksum mismatch")
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        names=z.namelist()
        if len(names)!=1 or not names[0].endswith(".csv"):raise ValueError("archive layout")
        with z.open(names[0]) as f:raw=list(csv.reader(io.TextIOWrapper(f,encoding="utf-8-sig")))
    if raw and raw[0][0].lower() in ("open_time","open time","opentime"):raw=raw[1:]
    rows=[normalize(x) for x in raw]
    if not rows or not any(x[8]>0 for x in rows):return None,"NO_POSITIVE_TRADES"
    try:require_grid(rows,day_ms(day),1440)
    except ValueError:return None,"PARTIAL_OR_INVALID_GRID"
    return rows,sha

def load_pair(symbol,day,warm):
    try:
        target,tstatus=load_day(symbol,day)
        if target is None:return symbol,None,"TARGET_"+tstatus,None
        prior,pstatus=load_day(symbol,warm)
        if prior is None:return symbol,None,"WARMUP_"+pstatus,None
        return symbol,prior+target,"VERIFIED_PAIR",{"warmup_sha256":pstatus,"target_sha256":tstatus}
    except AccessStop:raise
    except Exception as e:return symbol,None,"UNKNOWN_OR_INVALID",{"error":f"{type(e).__name__}: {e}"[:240]}

def run(a):
    report=json.loads(Path(a.audit_report).read_text())
    with sqlite3.connect(Path(a.audit_db).resolve().as_uri()+"?mode=ro",uri=True) as db:verify(db,report)
    out=Path(a.out);out.mkdir(parents=True,exist_ok=False)
    inventory(out/"inventory.json")
    inv=json.loads((out/"inventory.json").read_text())
    symbols=[s for s in inv["symbols"] if s not in NON_COIN]
    models=[Model(n) for n in MODELS];windows=[];manifest=[]
    try:
        for day in DAYS:
            warm=(dt.date.fromisoformat(day)-dt.timedelta(days=1)).isoformat()
            start=day_ms(warm);trade_start=day_ms(day);end=trade_start+1440*MINUTE
            db_path=out/(day+".sqlite")
            valid=[];statuses=Counter()
            with sqlite3.connect(db_path) as db:
                db.execute("CREATE TABLE bars(minute INTEGER,symbol TEXT,payload TEXT,source TEXT,receipt_ms INTEGER,PRIMARY KEY(minute,symbol)) WITHOUT ROWID")
                # Bounded batches; stop globally at next batch boundary on provider restriction.
                with ThreadPoolExecutor(max_workers=4) as pool:
                    for i in range(0,len(symbols),4):
                        batch=symbols[i:i+4]
                        for symbol,rows,status,detail in pool.map(lambda s:load_pair(s,day,warm),batch):
                            statuses[status]+=1;manifest.append({"symbol":symbol,"day":day,"warmup_day":warm,"status":status,**(detail or {})})
                            if rows is not None:
                                db.executemany("INSERT INTO bars VALUES(?,?,?,'ARCHIVE',NULL)",((r[0],symbol,wire(r)) for r in rows))
                                valid.append(symbol)
                        if i%40==0:print(json.dumps({"day":day,"checked":min(i+4,len(symbols)),"total":len(symbols),"verified_pairs":len(valid)}),flush=True)
                        db.commit();time.sleep(.15)
                before={m.name:len(m.closed) for m in models}
                funnel=replay_minutes(db.execute("SELECT minute,symbol,payload,source,receipt_ms FROM bars ORDER BY minute,symbol"),start,end,sorted(valid),models,archive_proxy=True,trade_start=trade_start)
                windows.append({"day":day,"warmup":warm,"start_ms":trade_start,"end_ms":end,"archive_shaped_symbols":len(symbols),"known_noncoin_excluded":sorted(NON_COIN),"verified_pairs":len(valid),"statuses":dict(statuses),"funnel":funnel,"closed_by_model":{m.name:len(m.closed)-before[m.name] for m in models}})
            # Raw files are reproducible from the checksums; retain normalized database only if requested.
            if not a.keep_db:db_path.unlink()
            (out/"manifest.json").write_text(json.dumps(manifest,indent=2))
        write_report(models,windows,out,archive_proxy=True)
    except Exception as e:
        (out/"manifest.json").write_text(json.dumps(manifest,indent=2))
        (out/"incomplete.json").write_text(json.dumps({"status":"INCOMPLETE","error":f"{type(e).__name__}: {e}","windows_completed":windows,"orders":0},indent=2))
        raise

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--audit-report",required=True);p.add_argument("--audit-db",required=True);p.add_argument("--out",required=True);p.add_argument("--keep-db",action="store_true");run(p.parse_args())
