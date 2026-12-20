from __future__ import annotations

import json

import pandas as pd
from sklearn.metrics import accuracy_score, confusion_matrix, f1_score


TONE_LABELS = ["supportive", "neutral", "critical", "hostile"]
STANCE_LABELS = ["agree", "disagree", "mixed", "unclear"]


def parse_model_labels(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for r in df.itertuples(index=False):
        if str(r.status).lower() != "ok":
            continue
        payload = json.loads(r.result)
        rows.append(
            {
                "comment_id": int(r.comment_id),
                "tone": payload["tone"],
                "stance": payload["stance"],
                "confidence": payload.get("confidence"),
            }
        )
    return pd.DataFrame(rows)


def score_against_human(human: pd.DataFrame, model: pd.DataFrame, field: str, labels: list[str]) -> dict:
    merged = human.merge(model, on="comment_id", suffixes=("_human", "_model"))
    y_true = merged[f"human_{field}"]
    y_pred = merged[field]
    return {
        "n": int(len(merged)),
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "f1_macro": float(f1_score(y_true, y_pred, labels=labels, average="macro", zero_division=0)),
        "confusion_matrix": confusion_matrix(y_true, y_pred, labels=labels).tolist(),
        "labels": labels,
    }
