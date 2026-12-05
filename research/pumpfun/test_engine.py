import asyncio, copy, json, sqlite3, tempfile, unittest
from pathlib import Path
from engine import Desk, Policy, chief, replay
M="A"*32
W=["B"*32,"C"*32,"D"*32]
def snap(t,price=1.,mint=M):
    def evidence(**kw):return dict(source="synthetic_test_only",observed_at=t,**kw)
    return dict(event="snapshot",ts=t,mint=mint,
        rug=evidence(mint_revoked=True,freeze_revoked=True,sell_sim_ok=True,lp_locked_pct=100,sell_tax_pct=0,stage="graduated"),
        bundle=evidence(sniper_pct=5,bundle_pct=5),
        whales=evidence(smart_wallet_ids=W,point_in_time_scored=True),
        heat=evidence(wash_filtered=True,volume_5m=4500,prior_volume_5m=1000),
        risk=evidence(lp_locked_pct=100,top10_pct=25,dev_pct=1,sell_tax_pct=0,sell_sim_ok=True),
        quote=evidence(size_specific=True,buy=price,sell=price,buy_capacity_usd=100,sell_capacity_tokens=1000))
class Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db=sqlite3.connect(":memory:");self.d=Desk(self.db)
        await self.d.tick(dict(event="launch",ts=100,mint=M))
    async def asyncTearDown(self):self.db.close()
    async def enter(self):
        for t in (101,102,103):await self.d.tick(snap(t))
    async def test_four_gates(self):
        decisions=await chief(snap(101),Policy())
        self.assertEqual(set(decisions),{"RUG","BUNDLE","WHALES","HEAT"})
        self.assertTrue(all(d["status"]=="GO" for d in decisions.values()))
    async def test_missing_gate_never_buys(self):
        for i,k in enumerate(("rug","bundle","whales","heat")):
            row=snap(101+i);del row[k];await self.d.tick(row)
        self.assertFalse(self.d.positions)
        self.assertEqual(self.d.cash,103.)
    async def test_sniper_limit(self):
        row=snap(101);row["bundle"]["sniper_pct"]=20
        await self.d.tick(row);self.assertFalse(self.d.positions)
    async def test_curve_not_lock(self):
        row=snap(101);row["rug"]["stage"]="bonding_curve"
        await self.d.tick(row);self.assertFalse(self.d.positions)
    async def test_stale_and_future(self):
        for t,x in ((101,97),(102,103)):
            row=snap(t);row["heat"]["observed_at"]=x;await self.d.tick(row)
        self.assertFalse(self.d.positions)
    async def test_duplicate_wallets(self):
        row=snap(101);row["whales"]["smart_wallet_ids"]=[W[0]]*3
        await self.d.tick(row);self.assertFalse(self.d.positions)
    async def test_unfiltered_volume(self):
        row=snap(101);row["heat"]["wash_filtered"]=False
        await self.d.tick(row);self.assertFalse(self.d.positions)
    async def test_staged_entry_and_cash(self):
        await self.enter();p=self.d.positions[M]
        self.assertEqual(p.parts,3);self.assertAlmostEqual(p.cost,10)
        self.assertAlmostEqual(self.d.cash,93)
        await self.d.tick(snap(104));self.assertEqual(p.parts,3)
    async def test_tp_and_trailing_stop(self):
        await self.enter();p=self.d.positions[M];initial=p.bought
        await self.d.tick(snap(104,1.3));self.assertAlmostEqual(p.remaining,.75*initial)
        await self.d.tick(snap(105,1.6));self.assertAlmostEqual(p.remaining,.5*initial)
        await self.d.tick(snap(106,2.1));self.assertAlmostEqual(p.remaining,.25*initial)
        await self.d.tick(snap(107,1.7));self.assertFalse(self.d.positions)
        self.assertEqual(self.d.closed[0]["reason"],"TRAIL")
        self.assertGreater(self.d.closed[0]["pnl"],0)
    async def test_rug_emergency(self):
        await self.enter();row=snap(104,.97);row["risk"]["lp_locked_pct"]=70
        await self.d.tick(row);self.assertFalse(self.d.positions)
        self.assertEqual(self.d.closed[0]["reason"],"LP_RISK")
    async def test_missing_sell_quote_does_not_fake_exit(self):
        await self.enter();row=snap(104,.97);row["risk"]["dev_pct"]=50;del row["quote"]
        await self.d.tick(row)
        self.assertEqual(self.d.positions[M].pending,"DEV_RISK");self.assertEqual(len(self.d.closed),0)
        row=snap(105,.2);await self.d.tick(row)
        self.assertEqual(self.d.closed[0]["reason"],"DEV_RISK")
    async def test_gap_requires_exit(self):
        await self.enter();await self.d.tick(snap(108))
        self.assertEqual(self.d.closed[0]["reason"],"RISK_POLL_GAP")
    async def test_quote_capacity_blocks_entry(self):
        row=snap(101);row["quote"]["buy_capacity_usd"]=.01
        await self.d.tick(row);self.assertFalse(self.d.positions)
    async def test_chronology(self):
        with self.assertRaises(ValueError):await self.d.tick(snap(99))
    async def test_no_signer(self):
        self.assertEqual(self.d.report()["live_orders"],0)
    async def test_failed_sell_sim_keeps_pending(self):
        await self.enter();row=snap(104);row["risk"]["sell_sim_ok"]=False
        await self.d.tick(row);self.assertIn(M,self.d.positions)
        self.assertEqual(self.d.positions[M].pending,"SELL_SIM_UNKNOWN_OR_FAILED")
    async def test_initial_risk_blocks(self):
        row=snap(101);row["risk"]["top10_pct"]=99
        await self.d.tick(row);self.assertFalse(self.d.positions)
    async def test_capacity_partial_exit(self):
        await self.enter();row=snap(104);row["risk"]["sell_tax_pct"]=99;row["quote"]["sell_capacity_tokens"]=1
        before=self.d.positions[M].remaining
        await self.d.tick(row);self.assertAlmostEqual(self.d.positions[M].remaining,before-1)
        self.assertEqual(len(self.d.closed),0)
        await self.d.tick(snap(105));self.assertEqual(len(self.d.closed),1)

async def demo(path):
    rows=[dict(event="launch",ts=100,mint=M),*(snap(t) for t in (101,102,103)),snap(104,1.3),snap(105,1.6),snap(106,2.1),snap(107,1.7)]
    with open(path/"synthetic.jsonl","w") as f:
        for r in rows:f.write(json.dumps(r)+"\n")
    report=await replay(path/"synthetic.jsonl",path/"journal.sqlite",103.)
    report["dataset"]="SYNTHETIC_FIXTURE_NOT_MARKET_RESULTS"
    (path/"report.json").write_text(json.dumps(report,indent=2));print(json.dumps(report))

if __name__=="__main__":
    import sys
    if len(sys.argv)==3 and sys.argv[1]=="--demo":
        p=Path(sys.argv[2]);p.mkdir(parents=True,exist_ok=True);asyncio.run(demo(p))
    else:unittest.main()
