"""Read-only PumpPortal launch feed; partial RPC/DEX observations, never fabricated gates."""
import argparse, asyncio, json, os, time, urllib.request
from pathlib import Path
from engine import MINT

def request(url,payload=None):
    data=None if payload is None else json.dumps(payload).encode()
    req=urllib.request.Request(url,data=data,headers={"Content-Type":"application/json","User-Agent":"AetherFlow-paper-research/1"})
    with urllib.request.urlopen(req,timeout=8) as r:return json.load(r)
def observe(mint,rpc):
    result={"mint":mint,"event":"partial_observation","ts":time.time(),"source":"solana_rpc+dexscreener","gate_status":"UNKNOWN"}
    try:
        r=request(rpc,{"jsonrpc":"2.0","id":1,"method":"getAccountInfo","params":[mint,{"encoding":"jsonParsed","commitment":"confirmed"}]})
        info=r["result"]["value"]["data"]["parsed"]["info"]
        result["mint_info"]={"mint_authority":info.get("mintAuthority"),"freeze_authority":info.get("freezeAuthority"),"extensions":info.get("extensions"),"supply":info.get("supply")}
    except Exception as e:result["rpc_error"]=type(e).__name__
    try:
        pairs=request("https://api.dexscreener.com/token-pairs/v1/solana/"+mint)
        result["pairs"]=[{"pair":x.get("pairAddress"),"dex":x.get("dexId"),"reported_volume":x.get("volume"),"liquidity":x.get("liquidity"),"price_usd":x.get("priceUsd")} for x in pairs if x.get("chainId")=="solana" and x.get("baseToken",{}).get("address")==mint]
    except Exception as e:result["dex_error"]=type(e).__name__
    result["observed_at"]=time.time()
    # Reported volume is NOT proven wash-filtered, and liquidity USD is NOT a lock.
    return result

async def run(out,seconds,limit,enrich):
    from websockets.asyncio.client import connect
    end=time.monotonic()+seconds;seen=set();count=0;errors=0
    rpc=os.environ.get("SOLANA_RPC_URL","https://api.mainnet-beta.solana.com")
    # Free discovery subscription only. No paid trade subscription, wallet or key.
    with Path(out).open("w",encoding="utf-8") as f:
        while time.monotonic()<end and count<limit:
            try:
                async with connect("wss://pumpportal.fun/api/data",open_timeout=10,close_timeout=2,max_size=2**20) as ws:
                    await ws.send(json.dumps({"method":"subscribeNewToken"}))
                    while time.monotonic()<end and count<limit:
                        try:raw=await asyncio.wait_for(ws.recv(),timeout=max(.1,min(10,end-time.monotonic())))
                        except asyncio.TimeoutError:continue
                        row=json.loads(raw);mint=row.get("mint")
                        if not isinstance(mint,str) or not MINT.fullmatch(mint) or mint in seen:continue
                        seen.add(mint);count+=1
                        f.write(json.dumps({"event":"launch","mint":mint,"ts":time.time(),"source":"pumpportal","signature":row.get("signature")})+"\n");f.flush()
                        if enrich:
                            obs=await asyncio.to_thread(observe,mint,rpc)
                            f.write(json.dumps(obs)+"\n");f.flush()
            except Exception as e:
                errors+=1;print("feed error:",type(e).__name__,flush=True)
                await asyncio.sleep(min(2,max(0,end-time.monotonic())))
    summary={"mode":"read_only_discovery","launches":count,"connection_errors":errors,"orders":0,"fully_verified_candidates":0}
    print(json.dumps(summary),flush=True)
    return summary
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--out",required=True);p.add_argument("--seconds",type=int,default=60);p.add_argument("--limit",type=int,default=10);p.add_argument("--enrich",action="store_true");p.add_argument("--require-launch",action="store_true");a=p.parse_args()
    r=asyncio.run(run(a.out,a.seconds,a.limit,a.enrich))
    if a.require_launch and r["launches"]==0:raise SystemExit("No launch verified")
if __name__=="__main__":main()
