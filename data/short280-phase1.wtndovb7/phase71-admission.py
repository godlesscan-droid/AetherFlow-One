import ast,json,math,time,re
from pathlib import Path
from collections import Counter
from urllib.request import Request,urlopen
from urllib.parse import urlencode
from urllib.error import HTTPError

import numpy as np
import matrix_research as matrix


import importlib.util

_spec72=importlib.util.spec_from_file_location(
    "phase72_paper_ledger",
    Path(__file__).with_name(
        "phase72-paper-ledger.py"
    )
)

ledger72=importlib.util.module_from_spec(_spec72)

_spec72.loader.exec_module(ledger72)


core=matrix.core

P=Path("data/short280-phase1.wtndovb7")

def finite(x):
    return type(x) in (int,float) and math.isfinite(x)

def extract(path,names,scope):

    tree=ast.parse(path.read_text())

    nodes=[
        n for n in tree.body
        if isinstance(n,ast.FunctionDef)
        and n.name in names
    ]

    assert {n.name for n in nodes}==set(names)

    exec(compile(
        ast.Module(body=nodes,type_ignores=[]),
        str(path),"exec"
    ),scope)

    return scope

functions=extract(
    P/"phase54-entry-feature-audit.py",
    {"num","known","acceleration","route"},
    {"math":math,"np":np}
)

acceleration=functions["acceleration"]
route=functions["route"]

ANCHOR=(
    ("BTC Lead-Lag","LT",.5),
    ("Volatility Jump","LT",2.5),
    ("Hurst Exponent","GE",.5),
    ("Spot-Futures Basis","LT",10.),
    ("OKX Agent Momentum","GE",0.)
)

def admission(chop,features):

    reasons=[]
    missing=[]

    if not finite(chop):
        reasons.append("CHOP_MISSING")

    elif chop>=61.8:
        reasons.append("CHOP_REJECT")

    for name,op,threshold in ANCHOR:

        v=features.get(name)

        if not finite(v):
            missing.append(name)
            continue

        ok=(
            v<threshold if op=="LT"
            else v>=threshold
        )

        if not ok:
            reasons.append(name)

    return {
        "decision":
            "REJECT" if reasons else "PASS_PARENT",
        "reasons":reasons,
        "missing":missing
    }

def spot_basis(symbol,cut,futures):

    # Original SHORT basis formula.
    # Multiplier symbols require separate identity proof.

    result={
        "value":None,
        "identity_verified":False,
        "observed":time.time()
    }

    if not re.fullmatch(
        r"[A-Z0-9]+-USDT-PERP",symbol
    ) or re.match(r"^\d{3,}",symbol):

        result["status"]="IDENTITY_REVIEW"
        return result

    if not finite(futures) or futures<=0:

        result["status"]="FUTURES_MISSING"
        return result

    pair=symbol.replace("-USDT-PERP","USDT")

    url=(
        "https://data-api.binance.vision"
        "/api/v3/klines?"
        +urlencode({
            "symbol":pair,
            "interval":"5m",
            "startTime":(cut-300)*1000,
            "endTime":cut*1000-1,
            "limit":1
        })
    )

    try:

        with urlopen(
            Request(url,headers={
                "User-Agent":"AetherFlow-research"
            }),timeout=4
        ) as r:

            a=json.loads(r.read(100000))

        if len(a)!=1 \
           or int(a[0][0])!=(cut-300)*1000 \
           or int(a[0][6])!=cut*1000-1:

            result["status"]="TIME_MISMATCH"
            return result

        spot=float(a[0][4])

        if not finite(spot) or spot<=0:

            result["status"]="INVALID_PRICE"
            return result

        result.update({
            "value":10000*(futures/spot-1),
            "spot":spot,
            "futures":futures,
            "spot_pair":pair,
            "status":"OBSERVED_TICKER_MATCH",
            "observed":time.time()
        })

    except HTTPError as e:

        result["status"]="HTTP_"+str(e.code)

        result["halt"]=e.code in (
            403,418,429,451
        )

    except (OSError,ValueError,TypeError):

        result["status"]="REQUEST_FAILED"

    return result

def enrich(data,scan):

    cut=int(scan["cut"])

    counts=Counter()

    halted=False
    catalog=ledger72.catalogs()

    # Prevent long spot requests from
    # blocking the primary scan.

    deadline=min(
        time.time()+35,
        data["expires"]-5
    )

    for sym,c in data["candidates"].items():

        features=dict(
            scan["technical_features"].get(sym,{})
        )

        chop=core.chop14(sym,cut)

        context=matrix.context15(sym,cut)

        preliminary=admission(chop,features)

        evidence={
            "value":None,
            "status":"NOT_REQUESTED",
            "identity_verified":False
        }

        if preliminary["decision"]=="PASS_PARENT":

            if halted or time.time()>=deadline:

                evidence["status"]="PROBE_DEFERRED"

            else:

                bars=scan["bars5m"].get(
                    sym,{}
                ).get("rows",[])

                fut=next((
                    b["close"] for b in bars
                    if b["t"]==cut-300
                ),None)

                if ledger72.identity(sym,catalog):

                    evidence=spot_basis(sym,cut,fut)

                    evidence["identity_verified"]=True
                    evidence["identity_method"]="EXCHANGE_INSTRUMENT_METADATA"

                else:

                    evidence["status"]="IDENTITY_UNVERIFIED"
                    evidence["catalog_status"]=catalog["status"]

                halted=bool(
                    evidence.get("halt",False)
                )

        # Record basis as a diagnostic value.
        # A ticker match is not asset identity proof.

        candidate_features=dict(features)

        if finite(evidence.get("value")):

            candidate_features[
                "Spot-Futures Basis"
            ]=evidence["value"]

        diagnostic=admission(
            chop,candidate_features
        )

        if evidence.get("identity_verified") is True \
           and finite(evidence.get("value")):

            features["Spot-Futures Basis"]=evidence["value"]

        official=admission(chop,features)

        c["parent"]={
            **official,
            "version":"parent-v2",
            "chop":chop,
            "context15":context,
            "basis_evidence":evidence,
            "diagnostic_with_basis":diagnostic,
            "features":features,
            "observed":time.time(),
            "fully_verified":False
        }

        counts[official["decision"]]+=1

        counts[
            "BASIS_"+evidence["status"]
        ]+=1

        if context is None:

            counts["CONTEXT15_MISSING"]+=1

    data["admission_version"]="parent-v2"

    data["parent_counts"]=dict(counts)

    data["parent_admission_verified"]=False

    data["prepared"]=time.time()

    print("PARENT_PREPARED",
          json.dumps(counts))

    return data

def entry_geometry(candidate,history,due):

    a=acceleration(history,due)

    volume=candidate["features"].get(
        "TECH_Volume Exhaustion"
    )

    scale,rr=route(a,volume)

    return {
        "approach_acceleration":a,
        "volume_exhaustion":volume,
        "stop_scale":scale,
        "reward_risk":rr,
        "base_method":"HYBRID",
        "context15":
            candidate["parent"]["context15"],
        "entry_price_required":True
    }

def selftest():

    good={
        "BTC Lead-Lag":.49,
        "Volatility Jump":2.49,
        "Hurst Exponent":.5,
        "Spot-Futures Basis":9.99,
        "OKX Agent Momentum":0.
    }

    assert admission(
        61.79,good
    )["decision"]=="PASS_PARENT"

    assert admission(
        61.8,good
    )["decision"]=="REJECT"

    assert admission(
        None,good
    )["decision"]=="REJECT"

    assert admission(
        50,{}
    )["decision"]=="PASS_PARENT"

    for name,op,z in ANCHOR:

        f=dict(good)

        f[name]=z if op=="LT" else z-.001

        assert admission(
            50,f
        )["decision"]=="REJECT"

    assert route(None,2.)==(1.,1.9)
    assert route(-.3,2.)==(1.25,2.3)
    assert route(-.3,.9)==(.8,1.5)
    assert route(0.,2.)==(1.2,1.7)
    assert route(0.,.9)==(1.,1.9)

    print("PARENT_SELFTEST_PASS",True)
    print("DYNAMIC_ROUTE_SELFTEST_PASS",True)

if __name__=="__main__":
    selftest()
