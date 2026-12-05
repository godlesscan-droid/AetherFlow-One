"""Bounded LIVE-DATA PAPER runner. External evidence provider required, no real orders."""
import argparse, asyncio, json, sqlite3, time, urllib.parse, urllib.request
from pathlib import Path
from engine import Desk, MINT

def fetch_snapshot(endpoint,mint):
    url=endpoint.rstrip("/")+"/"+urllib.parse.quote(mint,safe="")
    with urllib.request.urlopen(urllib.request.Request(url,headers={"Accept":"application/json"}),timeout=1.5) as response:
        row=json.load(response)
    if not isinstance(row,dict) or row.get("mint")!=mint or row.get("event")!="snapshot":
        raise ValueError("evidence provider identity mismatch")
    return row

async def run(a):
    from websockets.asyncio.client import connect
    endpoint=urllib.parse.urlparse(a.evidence_url)
    # Private local read-only evidence bridge; never send wallet credentials.
    if endpoint.scheme!="http" or endpoint.hostname not in ("127.0.0.1","localhost","::1") or endpoint.username or endpoint.password:
        raise ValueError("evidence URL must be a local HTTP bridge")
    if a.seconds<=0 or a.max_watch<1:raise ValueError("invalid limits")
    queue=asyncio.Queue(maxsize=200);stats={"dropped_launches":0,"feed_errors":0,"provider_errors":0,"poll_overruns":0}
    start=time.monotonic()
    async def scout():
        while time.monotonic()-start<a.seconds:
            try:
                async with connect("wss://pumpportal.fun/api/data",open_timeout=8,close_timeout=1) as ws:
                    await ws.send(json.dumps({"method":"subscribeNewToken"}))
                    async for raw in ws:
                        if time.monotonic()-start>=a.seconds:return
                        row=json.loads(raw);mint=row.get("mint")
                        if not isinstance(mint,str) or not MINT.fullmatch(mint):continue
                        try:queue.put_nowait(mint)
                        except asyncio.QueueFull:stats["dropped_launches"]+=1
            except asyncio.CancelledError:raise
            except Exception:stats["feed_errors"]+=1;await asyncio.sleep(1)
    async def evidence(mint):
        try:return await asyncio.to_thread(fetch_snapshot,a.evidence_url,mint)
        except Exception:
            stats["provider_errors"]+=1
            return {"mint":mint,"event":"snapshot"}
    with sqlite3.connect(a.journal) as db:
        desk=Desk(db,cash=a.cash);watched={}
        task=asyncio.create_task(scout())
        try:
            while time.monotonic()-start<a.seconds:
                cycle=time.monotonic()
                while not queue.empty():
                    mint=queue.get_nowait()
                    if mint not in desk.seen:await desk.tick({"mint":mint,"event":"launch","ts":time.time()})
                    if mint not in watched and mint not in desk.retired:
                        if len(watched)<a.max_watch:watched[mint]=time.monotonic()
                        else:stats["dropped_launches"]+=1
                # Keep open positions first. New unqualified leads expire after 10 minutes.
                for mint in list(watched):
                    if mint in desk.retired or (mint not in desk.positions and time.monotonic()-watched[mint]>600):del watched[mint]
                order=list(desk.positions)+[m for m in watched if m not in desk.positions]
                rows=await asyncio.gather(*(evidence(m) for m in order))
                for row in rows:
                    # Provider evidence timestamps are NOT rewritten. Receipt time governs admission.
                    row["ts"]=time.time()
                    await desk.tick(row)
                duration=time.monotonic()-cycle
                if duration>2:stats["poll_overruns"]+=1
                await asyncio.sleep(max(0,2-duration))
        finally:
            task.cancel()
            try:await task
            except asyncio.CancelledError:pass
            result=desk.report();result["mode"]="live_data_paper";result["feed_stats"]=stats
            Path(a.report).write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--evidence-url",required=True);p.add_argument("--journal",required=True);p.add_argument("--report",required=True);p.add_argument("--seconds",type=int,default=300);p.add_argument("--max-watch",type=int,default=12);p.add_argument("--cash",type=float,default=103.);asyncio.run(run(p.parse_args()))
if __name__=="__main__":main()
