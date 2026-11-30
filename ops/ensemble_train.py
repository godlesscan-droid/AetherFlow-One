import json
import sqlite3
from pathlib import Path
from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd
from lightgbm import LGBMClassifier
from sklearn.metrics import brier_score_loss, roc_auc_score

DATA=Path("/opt/aetherflow-one/data")
dbpath=DATA/"ensemble.sqlite"

def train():
    if not dbpath.exists():
        print("WAITING_FOR_FIRST_DATASET")
        return

    with sqlite3.connect(
        f"file:{dbpath}?mode=ro",uri=True
    ) as db:
        rows=pd.read_sql_query("""
            SELECT symbol,known_at,outcome_known_at,
                   features,outcome
            FROM samples
            WHERE outcome IN ('target','stop')
            ORDER BY known_at,symbol
        """,db)

    print("RESOLVED_TP_SL_SAMPLES",len(rows))

    if rows.empty:
        return

    rows["known_at"]=pd.to_datetime(
        rows["known_at"],utc=True,format="mixed"
    )
    rows["outcome_known_at"]=pd.to_datetime(
        rows["outcome_known_at"],utc=True,format="mixed"
    )

    # Avoid overlapping episodes for each symbol.
    keep=[]
    last={}

    for i,row in rows.iterrows():
        previous=last.get(row.symbol)

        if previous is not None and (
            row.known_at-previous
        )<timedelta(hours=4,minutes=30):
            continue

        keep.append(i)
        last[row.symbol]=row.known_at

    rows=rows.loc[keep].reset_index(drop=True)

    print("NONOVERLAPPING_SAMPLES",len(rows))

    if len(rows)<300:
        print("WAITING_FOR_MORE_SAMPLES")
        return

    if rows.known_at.max()-rows.known_at.min()<timedelta(days=7):
        print("WAITING_FOR_WIDER_MARKET_HISTORY")
        return

    X=pd.DataFrame(
        [json.loads(x) for x in rows.features]
    ).apply(pd.to_numeric,errors="coerce")

    X=X.replace([np.inf,-np.inf],np.nan)
    y=(rows.outcome=="target").astype(int)

    boundary=rows.known_at.iloc[int(len(rows)*0.8)]

    train_mask=(
        (rows.known_at<boundary)
        & (rows.outcome_known_at<boundary)
    )
    test_mask=rows.known_at>=boundary

    columns=X.loc[train_mask].columns[
        X.loc[train_mask].notna().any()
    ].tolist()

    xt=X.loc[train_mask,columns]
    yt=y.loc[train_mask]
    xv=X.loc[test_mask,columns]
    yv=y.loc[test_mask]

    print("TRAIN_SAMPLES",len(xt))
    print("TEST_SAMPLES",len(xv))

    if (
        len(xt)<200 or len(xv)<100
        or len(columns)==0
        or yt.value_counts().reindex([0,1],fill_value=0).min()<20
        or yv.value_counts().reindex([0,1],fill_value=0).min()<20
    ):
        print("WAITING_FOR_BALANCED_VALIDATION")
        return

    model=LGBMClassifier(
        n_estimators=100,
        learning_rate=0.03,
        num_leaves=15,
        max_depth=4,
        min_child_samples=30,
        reg_lambda=1.0,
        random_state=42,
        n_jobs=1,
        verbosity=-1
    )

    model.fit(xt,yt)

    prob=model.predict_proba(xv)[:,1]
    baseline=np.full(len(yv),float(yt.mean()))

    brier=float(brier_score_loss(yv,prob))
    base=float(brier_score_loss(yv,baseline))
    auc=float(roc_auc_score(yv,prob))

    result={
        "trained_at":datetime.now(UTC).isoformat(),
        "test_start":boundary.isoformat(),
        "train_samples":len(xt),
        "test_samples":len(xv),
        "features":columns,
        "brier":brier,
        "baseline_brier":base,
        "auc":auc,
        "baseline_improved":brier<base,
        "target":"TP_before_SL_conditional_on_resolved_TP_SL",
        "research_only":True,
        "paper_signal_enabled":False,
        "real_orders_enabled":False,
        "model":model.booster_.model_to_string()
    }

    dest=DATA/"ensemble-model.json"
    tmp=dest.with_suffix(".tmp")
    tmp.write_text(json.dumps(result,allow_nan=False))
    tmp.replace(dest)

    print("MODEL_TRAINED",
          "AUC",round(auc,4),
          "BRIER",round(brier,4),
          "BASELINE",round(base,4))

train()
