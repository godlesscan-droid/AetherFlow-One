import json,math,hashlib,io
from pathlib import Path
from contextlib import redirect_stdout
from collections import Counter
from datetime import datetime,timezone

P=Path("data/short280-phase1.wtndovb7")

def digest(rule):

    return hashlib.sha256(
        json.dumps(
            rule,sort_keys=True,
            separators=(",",":")
        ).encode()
    ).hexdigest()

def evaluate(rule,features):

    kind=rule[0]

    if kind in ("AND","OR"):

        children=[
            evaluate(r,features)
            for r in rule[1:]
        ]

        checks=[
            x["matched"] for x in children
        ]

        matched=(
            all(checks)
            if kind=="AND"
            else any(checks)
        )

        return {
            "matched":matched,
            "children":children,
            "missing":sorted({
                n for x in children
                for n in x["missing"]
            })
        }

    name,op,threshold=rule

    assert op in ("LE","GE")

    value=features.get(name)

    valid=(
        type(value) in (int,float)
        and math.isfinite(value)
    )

    if not valid:

        return {
            "feature":name,
            "matched":False,
            "missing":[name]
        }

    matched=(
        value<=threshold
        if op=="LE"
        else value>=threshold
    )

    return {
        "feature":name,
        "value":value,
        "operator":op,
        "threshold":threshold,
        "matched":matched,
        "missing":[]
    }

def main():

    assert json.load(open(
        "config/paper.json"
    ))["dry_run"] is True

    source=P/"phase38-stop13-optimize.py"

    src=source.read_text()

    marker='print("=== SHORT168/13 RESEARCH ===")'

    assert src.count(marker)==1

    e={"__name__":"__main__"}

    with redirect_stdout(io.StringIO()):

        exec(compile(
            src.split(marker)[0],
            str(source),"exec"
        ),e)

    models=json.load(open(
        P/"short200-phase44-final-feature-audit.json"
    ))["models"]

    F=e["F"]
    keys=e["keys"]
    geo=e["geo"]
    execute=e["execute"]
    report=e["report"]
    members=e["members"]
    ns=e["ns"]

    reference=execute(geo,set())

    tp=members(reference,1)
    sl=members(reference,2)
    ep=members(reference,10)

    assert len(tp)==168
    assert len(sl)==38
    assert len(ep)==35
    assert len(F)==328

    results=[]

    print("=== PHASE45 FROZEN EVALUATOR ===")

    for model in models:

        name=model["name"]
        rule=model["rule"]

        assert digest(rule)==model["rule_sha256"]

        rejected=set()
        missing=Counter()
        decisions=[]

        for i,row in enumerate(F):

            decision=evaluate(rule,row)

            if decision["matched"]:
                rejected.add(i)

            missing.update(decision["missing"])

            decisions.append({
                "key":str(keys[i]),
                "symbol":ns["symbols"][i],
                "decision":(
                    "REJECT"
                    if decision["matched"]
                    else "PASS_FILTER"
                ),
                "missing_features":
                    decision["missing"]
            })

        old_mask=e["indices"](
            e["rule_mask"](rule)
        )

        assert rejected==old_mask

        rows=execute(geo,rejected)
        actual=report(rows)

        for k,v in actual.items():

            assert model["full"][k]==v,(
                name,k,model["full"][k],v
            )

        item={
            "model":name,
            "rule_sha256":digest(rule),
            "full":actual,
            "original_tp_lost":
                len(tp-members(rows,1)),
            "original_stop_filtered":
                len(sl&rejected),
            "original_early_profit_lost":
                len(ep-members(rows,10)),
            "missing_feature_counts":
                dict(missing),
            "archive_parity":True,
            "decisions":decisions
        }

        results.append(item)

        print("VERIFIED_MODEL",json.dumps({
            k:v for k,v in item.items()
            if k!="decisions"
        }))

    assert len(results)==4

    target=P/"short200-phase45-frozen-evaluator.json"

    tmp=target.with_suffix(".tmp")

    tmp.write_text(json.dumps({
        "created_utc":datetime.now(
            timezone.utc
        ).isoformat(),
        "models":models,
        "results":results,
        "missing_feature_policy":
            "MISSING_CONDITION_FALSE",
        "prospective_test_started":False,
        "research_only":True,
        "independent_holdout":False,
        "live_release_approved":False
    },indent=2))

    tmp.replace(target)

    print("\n=== FINAL ===")
    print("MODELS_VERIFIED",len(results))
    print("CANDIDATES_PER_MODEL",len(keys))
    print("DECISION_PARITY",True)
    print("ARCHIVE_RESULT_PARITY",True)
    print("PROSPECTIVE_TEST_STARTED",False)
    print("REFERENCE_MODIFIED",False)
    print("DATABASE_CONNECTIONS_USED",0)
    print("REAL_ORDERS",False)
    print("SHORT200_PHASE45_COMPLETE")

if __name__=="__main__":
    main()
