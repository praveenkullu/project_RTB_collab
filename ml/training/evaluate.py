"""
Unified model evaluation report.
Loads all three models and runs them on held-out test sets.

Outputs:
  ml/models/evaluation_report.md   — Metrics summary in markdown
  ml/models/roc_curves.png          — ROC curves for CTR and Fraud models

Usage:
  python ml/training/evaluate.py [--avazu data/avazu/train.csv] [--td data/talkingdata/train.csv]
"""

import argparse
import json
import logging
import os
import pickle

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import xgboost as xgb
import lightgbm as lgb
from sklearn.metrics import (
    roc_auc_score, average_precision_score, log_loss,
    roc_curve, precision_recall_curve, f1_score
)

from train_ctr_xgboost import (
    load_data as load_avazu, temporal_split as avazu_split,
    encode_categoricals, parse_hour, FEATURE_COLS as CTR_FEATURES, TARGET_COL as CTR_TARGET
)
from train_lightgbm_fraud import (
    load_data as load_td, temporal_split as td_split,
    engineer_features, FEATURE_COLS as FRAUD_FEATURES, TARGET_COL as FRAUD_TARGET
)

log = logging.getLogger("evaluate")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

ROOT_DIR   = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MODELS_DIR = os.path.join(ROOT_DIR, "ml", "models")


def eval_ctr_model(data_path: str) -> dict:
    log.info("=== Evaluating CTR XGBoost model ===")
    model = xgb.Booster()
    model.load_model(os.path.join(MODELS_DIR, "ctr_xgboost.json"))
    with open(os.path.join(MODELS_DIR, "ctr_encoders.pkl"), "rb") as f:
        encoders = pickle.load(f)

    df = load_avazu(data_path, dev=True)
    time_feats = parse_hour(df["hour"])
    df = pd.concat([df, time_feats], axis=1)
    _, val_df = avazu_split(df)
    val_df, _ = encode_categoricals(val_df, encoders=encoders, fit=False)

    X_val = val_df[CTR_FEATURES].values.astype(np.float32)
    y_val = val_df[CTR_TARGET].astype(int).values
    dval  = xgb.DMatrix(X_val, feature_names=CTR_FEATURES)
    preds = model.predict(dval)

    return {
        "model":      "XGBoost CTR",
        "auc_roc":    float(roc_auc_score(y_val, preds)),
        "log_loss":   float(log_loss(y_val, preds)),
        "n_samples":  len(y_val),
        "pos_rate":   float(y_val.mean()),
        "y_true":     y_val,
        "y_pred":     preds,
    }


def eval_fraud_model(data_path: str) -> dict:
    log.info("=== Evaluating LightGBM Fraud model ===")
    model = lgb.Booster(model_file=os.path.join(MODELS_DIR, "lightgbm_fraud.txt"))

    df = load_td(data_path, dev=True)
    df = engineer_features(df)
    _, test_df = td_split(df)
    X_test = test_df[FRAUD_FEATURES].fillna(0).values.astype(np.float32)
    y_test = test_df[FRAUD_TARGET].values
    preds  = model.predict(X_test)

    thresholds = np.linspace(0.1, 0.9, 81)
    best_f1 = max(f1_score(y_test, preds > t, zero_division=0) for t in thresholds)

    return {
        "model":    "LightGBM Fraud",
        "auc_roc":  float(roc_auc_score(y_test, preds)),
        "pr_auc":   float(average_precision_score(y_test, preds)),
        "best_f1":  float(best_f1),
        "n_samples": len(y_test),
        "pos_rate": float(y_test.mean()),
        "y_true":   y_test,
        "y_pred":   preds,
    }


def plot_roc_curves(ctr_result: dict, fraud_result: dict, output_path: str):
    fig, axes = plt.subplots(1, 2, figsize=(12, 5))

    for ax, result, title in zip(axes, [ctr_result, fraud_result],
                                  ["CTR Model (XGBoost)", "Fraud Model (LightGBM)"]):
        fpr, tpr, _ = roc_curve(result["y_true"], result["y_pred"])
        ax.plot(fpr, tpr, label=f"AUC = {result['auc_roc']:.4f}", lw=2)
        ax.plot([0, 1], [0, 1], "k--", lw=1)
        ax.set_xlabel("False Positive Rate")
        ax.set_ylabel("True Positive Rate")
        ax.set_title(f"ROC Curve — {title}")
        ax.legend()
        ax.grid(True, alpha=0.3)

    plt.tight_layout()
    plt.savefig(output_path, dpi=150)
    log.info("Saved ROC curves -> %s", output_path)


def write_report(ctr: dict, fraud: dict, output_path: str):
    lines = [
        "# RTB System — Model Evaluation Report",
        "",
        "## CTR Prediction Model (XGBoost on Avazu)",
        "",
        f"| Metric      | Value  |",
        f"|-------------|--------|",
        f"| AUC-ROC     | {ctr['auc_roc']:.4f} |",
        f"| Log-Loss    | {ctr['log_loss']:.4f} |",
        f"| Val Samples | {ctr['n_samples']:,} |",
        f"| Pos Rate    | {ctr['pos_rate']:.4f} |",
        "",
        "## Fraud Detection Model (LightGBM on TalkingData)",
        "",
        f"| Metric      | Value  |",
        f"|-------------|--------|",
        f"| AUC-ROC     | {fraud['auc_roc']:.4f} |",
        f"| PR-AUC      | {fraud['pr_auc']:.4f} |",
        f"| Best F1     | {fraud['best_f1']:.4f} |",
        f"| Test Samples| {fraud['n_samples']:,} |",
        f"| Pos Rate    | {fraud['pos_rate']:.4f} |",
        "",
        "## Notes",
        "- CTR model uses temporal train/val split (80/20 by day)",
        "- Fraud model uses temporal train/test split (75/25 by day)",
        "- Fraud evaluation uses PR-AUC as primary metric due to class imbalance (~0.2% positive)",
        "- Isolation Forest evaluated separately in train_isolation_forest.py",
    ]
    with open(output_path, "w") as f:
        f.write("\n".join(lines))
    log.info("Saved evaluation report -> %s", output_path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--avazu", default=os.path.join(ROOT_DIR, "data", "avazu", "train.csv"))
    parser.add_argument("--td",    default=os.path.join(ROOT_DIR, "data", "talkingdata", "train.csv"))
    args = parser.parse_args()

    for m in ["ctr_xgboost.json", "ctr_encoders.pkl", "lightgbm_fraud.txt"]:
        if not os.path.exists(os.path.join(MODELS_DIR, m)):
            log.error("Model artifact not found: %s. Run training scripts first.", m)
            raise FileNotFoundError(m)

    ctr_result   = eval_ctr_model(args.avazu)
    fraud_result = eval_fraud_model(args.td)

    plot_roc_curves(
        ctr_result, fraud_result,
        os.path.join(MODELS_DIR, "roc_curves.png")
    )
    write_report(
        ctr_result, fraud_result,
        os.path.join(MODELS_DIR, "evaluation_report.md")
    )

    log.info("Evaluation complete.")


if __name__ == "__main__":
    main()
