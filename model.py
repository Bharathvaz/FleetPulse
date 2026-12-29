"""Chronological next-day service ranking for a simulated fleet."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score
from xgboost import XGBClassifier

FEATURES = [
    "peak_temp_c",
    "avg_spread_mv",
    "energy_kwh",
    "min_soc",
    "max_soc",
    "stall_minutes",
]
LABEL = "service_next_day"


def split(data, days):
    # The service outcome for the last training row must already be known at test start.
    start = days - 3
    labeled = data[data[LABEL].notna()]
    return (
        labeled[labeled.day < start - 1],
        labeled[labeled.day.between(start, days - 2)],
        data[data.day == days - 1],
    )


def metrics(labels, scores):
    top = max(1, len(labels) // 10)
    idx = np.argsort(-np.asarray(scores), kind="stable")[:top]
    both = len(np.unique(labels)) == 2
    return {
        "roc_auc": round(float(roc_auc_score(labels, scores)), 5) if both else None,
        "average_precision": round(float(average_precision_score(labels, scores)), 5)
        if both
        else None,
        "cases_in_top_decile": int(np.asarray(labels)[idx].sum()),
        "reviewed": top,
    }


def fit(data, quality, out):
    train, test, current = split(data, quality["days"])
    if train[LABEL].nunique() != 2:
        raise ValueError(
            "Need both classes to train. Increase vehicles or change seed."
        )
    model = XGBClassifier(
        n_estimators=75,
        max_depth=3,
        learning_rate=0.06,
        subsample=0.9,
        colsample_bytree=0.85,
        min_child_weight=5,
        random_state=quality["seed"],
        tree_method="hist",
        n_jobs=2,
        eval_metric="logloss",
    )
    model.fit(train[FEATURES], train[LABEL].astype(int))
    y = test[LABEL].astype(int)
    pred = model.predict_proba(test[FEATURES])[:, 1]
    result = {
        "target": LABEL,
        "unit": "vehicle-day",
        "features": FEATURES,
        "synthetic": True,
        "train_rows": len(train),
        "train_last_day": int(train.day.max()),
        "test_rows": len(test),
        "test_first_day": int(test.day.min()),
        "test_last_day": int(test.day.max()),
        "positive_labels": int(y.sum()),
        "prevalence": round(float(y.mean()), 5),
        "xgboost": metrics(y, pred),
        "temperature_only": metrics(y, test.peak_temp_c),
        "brier": round(float(brier_score_loss(y, pred)), 5),
    }
    current = current[["vehicle", "day", *FEATURES]].copy()
    current["risk_score"] = model.predict_proba(current[FEATURES])[:, 1]
    current = current.sort_values(["risk_score", "vehicle"], ascending=[False, True])
    current.insert(0, "rank", range(1, len(current) + 1))
    model.save_model(Path(out) / "model.json")
    current.to_parquet(Path(out) / "scores.parquet", index=False)
    (Path(out) / "metrics.json").write_text(json.dumps(result, indent=2))
    return result, current


def predict(path, features):
    model = XGBClassifier(n_jobs=1)
    model.load_model(path)
    row = pd.DataFrame([features], columns=FEATURES)
    return float(model.predict_proba(row)[0, 1])
