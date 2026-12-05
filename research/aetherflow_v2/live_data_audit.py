"""Bounded public Binance USD-M closed-kline data audit. No trading or credentials."""
import argparse, asyncio, collections, json, math, sqlite3, time, urllib.error, urllib.parse, urllib.request
from pathlib import Path
from decimal import Decimal
from data_probe import normalize, MINUTE, REST, SAMPLE
from archive_audit import STABLE

WS="wss://fstream.binance.com/market/stream?streams="
def now_ms():return int(time.time()*1000)
class Halt(Exception):pass
class Api:
    def __init__(self):self.requests=0;self.errors=0;self.max_weight=0;self.weight=0;self.last=0;self.offset=0;self.rtt=0
    def get(self,method,**params):
        # Sequential public requests, conservative shared-IP weight ceiling.
        if self.weight>=1200:
            time.sleep(61);self.weight=0
        time.sleep(max(0,.15-(time.monotonic()-self.last)))
        self.last=time.monotonic();self.requests+=1
        url=REST+"/"+method+"?"+urllib.parse.urlencode(params)
        try:
            with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"AetherFlow-V2-live-audit/1"}),timeout=15) as r:
                raw=r.read();self.weight=int(r.headers.get("X-MBX-USED-WEIGHT-1M","0"));self.max_weight=max(self.max_weight,self.weight)
                return json.loads(raw)
        except urllib.error.HTTPError as e:
            self.errors+=1
            if e.code in (403,418,429,451):raise Halt(f"REST HTTP {e.code}: stopped") from e
            raise
        except Exception:self.errors+=1;raise
    def clock(self):
        a=now_ms();t=int(self.get("time")["serverTime"]);b=now_ms()
        self.offset=t-(a+b)//2;self.rtt=b-a
        return self.offset
    def ms(self):return now_ms()+self.offset

def catalog(api):
    data=api.get("exchangeInfo");active=[];excluded=[]
    for s in data["symbols"]:
        if s.get("status")!="TRADING" or s.get("contractType")!="PERPETUAL" or s.get("quoteAsset")!="USDT":continue
        base=s.get("baseAsset");name=s["symbol"]
        if not isinstance(base,str) or not base:excluded.append({"symbol":name,"reason":"UNKNOWN_BASE"});continue
        if base.upper() in STABLE:excluded.append({"symbol":name,"reason":"STABLECOIN"});continue
        if s.get("underlyingType") not in ("COIN",None):excluded.append({"symbol":name,"reason":"NON_COIN_UNDERLYING","type":s.get("underlyingType")});continue
        active.append(name)
    if len(active)!=len(set(active)) or "BTCUSDT" not in active:raise ValueError("invalid catalog")
    return sorted(active),excluded

def wire(row):
    return json.dumps([str(x) if isinstance(x,Decimal) else x for x in row],separators=(",",":"))
def decode(payload):return tuple(Decimal(x) if i in (1,2,3,4,5,7,9,10) else x for i,x in enumerate(json.loads(payload)))
def parse_ws(message,allowed):
    d=message.get("data",message);k=d.get("k")
    if not isinstance(k,dict) or k.get("x") is not True:return None
    symbol=d.get("s")
    if symbol not in allowed or k.get("s")!=symbol or k.get("i")!="1m":raise ValueError("unexpected symbol or interval")
    if "stream" in message and message["stream"]!=symbol.lower()+"@kline_1m":raise ValueError("stream mismatch")
    row=normalize([k["t"],k["o"],k["h"],k["l"],k["c"],k["v"],k["T"],k["q"],k["n"],k["V"],k["Q"]])
    event=int(d["E"])
    if event<row[6]:raise ValueError("close event precedes close")
    return symbol,row,event

class Store:
    def __init__(self,path):
        self.db=sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS bars(symbol TEXT,minute INTEGER,payload TEXT,source TEXT,event_ms INTEGER,receipt_ms INTEGER,PRIMARY KEY(symbol,minute))")
        self.db.execute("CREATE TABLE IF NOT EXISTS conflicts(symbol TEXT,minute INTEGER,previous TEXT,observed TEXT,source TEXT)")
        if self.db.execute("SELECT COUNT(*) FROM bars").fetchone()[0]:raise ValueError("use a fresh audit database")
        self.duplicates=0;self.conflicts=0
    def add(self,symbol,row,source,event,receipt):
        if receipt<row[6]:raise ValueError("unclosed candle")
        previous=self.db.execute("SELECT payload FROM bars WHERE symbol=? AND minute=?",(symbol,row[0])).fetchone()
        if previous:
            if decode(previous[0])==row:self.duplicates+=1;return
            self.conflicts+=1
            self.db.execute("INSERT INTO conflicts VALUES(?,?,?,?,?)",(symbol,row[0],previous[0],wire(row),source));return
        self.db.execute("INSERT INTO bars VALUES(?,?,?,?,?,?)",(symbol,row[0],wire(row),source,event,receipt))
    def minutes(self,symbol):
        return {r[0] for r in self.db.execute("SELECT minute FROM bars WHERE symbol=?",(symbol,))}
    def close(self):self.db.commit();self.db.close()

async def stream(group,api,store,start,end,stats):
    from websockets.asyncio.client import connect
    from websockets.exceptions import InvalidStatus
    url=WS+"/".join(s.lower()+"@kline_1m" for s in group)
    allowed=set(group);delay=1
    while api.ms()<end+15000:
        try:
            async with connect(url,open_timeout=10,close_timeout=2,ping_interval=20,max_queue=128) as ws:
                stats["connections"]+=1;delay=1
                while api.ms()<end+15000:
                    raw=await asyncio.wait_for(ws.recv(),timeout=max(.1,min(25,(end+15000-api.ms())/1000)))
                    receipt=api.ms()
                    try:result=parse_ws(json.loads(raw),allowed)
                    except (ValueError,KeyError,TypeError,ArithmeticError):stats["invalid_events"]+=1;continue
                    if result:
                        symbol,row,event=result
                        if start<=row[0]<end:
                            if event>receipt+max(1000,api.rtt):stats["clock_anomalies"]+=1;continue
                            try:store.add(symbol,row,"WS",event,receipt)
                            except ValueError:stats["invalid_events"]+=1;continue
                            stats["closed_events"]+=1
                            if stats["closed_events"]%1000==0:store.db.commit()
        except asyncio.CancelledError:raise
        except InvalidStatus as e:
            code=e.response.status_code
            if code in (403,418,429,451):raise Halt(f"WS HTTP {code}: stopped") from e
            stats["connection_errors"]+=1
        except Exception:stats["connection_errors"]+=1
        if api.ms()<end+15000:
            await asyncio.sleep(delay);delay=min(30,delay*2)
    store.db.commit()

def ranges(missing):
    missing=sorted(missing);i=0
    while i<len(missing):
        a=missing[i];j=i+1
        while j<len(missing) and missing[j]==missing[j-1]+MINUTE and j-i<99:j+=1
        yield a,missing[j-1],j-i;i=j

def recover(api,store,symbols,expected,stats,max_requests):
    for s in symbols:
        for a,b,n in ranges(expected-store.minutes(s)):
            if stats["recovery_requests"]>=max_requests:stats["recovery_budget_exhausted"]=True;return
            stats["recovery_requests"]+=1
            try:
                rows=api.get("klines",symbol=s,interval="1m",startTime=a,endTime=b+MINUTE-1,limit=n)
                normalized=[normalize(r) for r in rows]
                if [r[0] for r in normalized]!=list(range(a,b+MINUTE,MINUTE)):raise ValueError("incomplete REST response")
                for r in normalized:store.add(s,r,"REST",None,api.ms())
            except Halt:raise
            except Exception:stats["recovery_errors"]+=1
        store.db.commit()

def percentile(values,p):return sorted(values)[max(0,math.ceil(len(values)*p)-1)] if values else None
async def run(a):
    api=Api();store=Store(a.db);stats=collections.Counter();halt=None
    symbols=[];excluded=[];expected=set();start=end=0;pre_recovery=0;matched=0;catalog_changed=None
    try:
        api.clock();symbols,excluded=catalog(api)
        if not 1<=a.minutes<=1440:raise ValueError("minutes must be 1..1440")
        start=((api.ms()+15000)//MINUTE+1)*MINUTE;end=start+a.minutes*MINUTE
        expected=set(range(start,end,MINUTE))
        print(json.dumps({"eligible_symbols":len(symbols),"excluded":excluded,"start_utc_ms":start,"end_utc_ms":end,"clock_rtt_ms":api.rtt}),flush=True)
        groups=[symbols[i:i+80] for i in range(0,len(symbols),80)]
        tasks=[asyncio.create_task(stream(g,api,store,start,end,stats)) for g in groups]
        try:await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                if not task.done():task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
        store.db.commit()
        pre_recovery=store.db.execute("SELECT COUNT(*) FROM bars WHERE source='WS'").fetchone()[0]
        # Current clock checked again before recovery; original WS receive times are preserved.
        api.clock()
        recover(api,store,symbols,expected,stats,a.max_recovery_requests)
        # Independent REST equality check for the first observed WS minute of sample symbols.
        for s in SAMPLE:
            if s not in symbols:continue
            first=store.db.execute("SELECT minute,payload FROM bars WHERE symbol=? AND source='WS' ORDER BY minute LIMIT 1",(s,)).fetchone()
            if not first:continue
            try:
                rr=api.get("klines",symbol=s,interval="1m",startTime=first[0],endTime=first[0]+MINUTE-1,limit=1)
                if len(rr)!=1 or normalize(rr[0])!=decode(first[1]):stats["rest_ws_mismatch"]+=1
                else:matched+=1
            except Halt:raise
            except Exception:stats["rest_compare_errors"]+=1
        final_symbols,_=catalog(api);catalog_changed=set(final_symbols)!=set(symbols)
        store.db.commit()
    except Halt as e:halt=str(e)
    except Exception as e:halt=f"{type(e).__name__}: {e}"
    finally:
        store.db.commit()
        per_symbol={s:{"received":len(store.minutes(s)&expected),"missing":len(expected-store.minutes(s))} for s in symbols}
        total=len(symbols)*len(expected);received=sum(v["received"] for v in per_symbol.values())
        delays=[max(0,r[0]) for r in store.db.execute("SELECT receipt_ms-minute-59999 FROM bars WHERE source='WS'")]
        rest_rows=store.db.execute("SELECT COUNT(*) FROM bars WHERE source='REST'").fetchone()[0]
        ws_rows=len(delays)
        report={"mode":"public_data_only","minutes":a.minutes,"symbols":len(symbols),"excluded":excluded,"expected":total,"received":received,"missing":total-received,"ws_received":ws_rows,"ws_before_recovery":pre_recovery,"rest_recovered":rest_rows,"coverage_pct":100*received/total if total else None,"ws_coverage_pct":100*ws_rows/total if total else None,"delay_ms":{"p50":percentile(delays,.5),"p95":percentile(delays,.95),"p99":percentile(delays,.99),"max":max(delays) if delays else None},"duplicates_observed_not_inserted":store.duplicates,"conflicts":store.conflicts,"rest_ws_sample_matched":matched,"catalog_changed":catalog_changed,"rest_requests":api.requests,"rest_errors":api.errors,"max_reported_ip_weight":api.max_weight,"stats":dict(stats),"halt":halt,"per_symbol":per_symbol,"orders":0}
        report["data_test_passed"]=bool(total and received/total>=.999 and ws_rows/total>=.99 and not halt and not store.conflicts and not stats["invalid_events"] and not stats["clock_anomalies"] and not stats["rest_ws_mismatch"] and not stats["rest_compare_errors"] and matched==len(SAMPLE) and catalog_changed is False and report["delay_ms"]["p99"] is not None and report["delay_ms"]["p99"]<=5000)
        report["durability_24h_passed"]=report["data_test_passed"] and a.minutes==1440
        Path(a.report).write_text(json.dumps(report,indent=2))
        print(json.dumps({k:v for k,v in report.items() if k not in ("per_symbol","excluded")},indent=2),flush=True)
        store.close()
    if not report["data_test_passed"]:raise SystemExit(1)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--minutes",type=int,default=5);p.add_argument("--db",required=True);p.add_argument("--report",required=True);p.add_argument("--max-recovery-requests",type=int,default=1000);a=p.parse_args();asyncio.run(run(a))
if __name__=="__main__":main()
