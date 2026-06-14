"""
Offline LightGBM fraud classifier training on TalkingData dataset (Layer 3).

Saves:
  ml/models/lightgbm_fraud.txt      — LightGBM model
  ml/models/fraud_features.json     — Feature contract

Usage:
  python ml/training/train_lightgbm_fraud.py [--data data/talkingdata/train.csv] [--dev]
"""

import argparse
import json
import logging
import os

import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.metrics import roc_auc_score, average_precision_score, f1_score

log = logging.getLogger("train-lgbm-fraud")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

ROOT_DIR   = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MODELS_DIR = os.path.join(ROOT_DIR, "ml", "models")
os.makedirs(MODELS_DIR, exist_ok=True)

TARGET_COL = "is_attributed"

FEATURE_COLS = [
    "app", "device", "os", "channel",
    "hour", "day", "wday",
    "ip_click_count",
    "app_click_count",
    "channel_click_count",
    "device_click_count",
    "os_click_count",
    "ip_app_count",
    "ip_device_os_count",
    "mean_click_interval",
    "next_click_interval",
]


def load_data(path: str, dev: bool = False) -> pd.DataFrame:
    log.info("Loading %s ...", path)
    dtype = {
        "ip": str, "app": int, "device": int, "os": int, "channel": int,
        "is_attributed": int,
    }
    if dev:
        df = pd.read_csv(path, dtype=dtype, nrows=1_000_000)
    else:
        df = pd.read_csv(path, dtype=dtype)
    log.info("Loaded %d rows. Positive rate: %.4f", len(df), df[TARGET_COL].mean())
    return df


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Compute all features for the LightGBM model."""
    log.info("Engineering features...")

    df["click_time"] = pd.to_datetime(df["click_time"])
    df["hour"]  = df["click_time"].dt.hour
    df["day"]   = df["click_time"].dt.day
    df["wday"]  = df["click_time"].dt.dayofweek

    # Count-based frequency features
    for col in ["ip", "app", "channel", "device", "os"]:
        counts = df.groupby(col)[col].transform("count")
        df[f"{col}_click_count"] = counts

    # Interaction counts
    df["ip_app_count"]       = df.groupby(["ip", "app"])["ip"].transform("count")
    df["ip_device_os_count"] = df.groupby(["ip", "device", "os"])["ip"].transform("count")

    # Click intervals
    df = df.sort_values(["ip", "click_time"])
    df["prev_click_time"]    = df.groupby("ip")["click_time"].shift(1)
    df["mean_click_interval"] = (
        df.groupby("ip")["click_time"]
        .transform(lambda x: x.diff().dt.total_seconds().mean())
        .fillna(0.0)
    )
    df["next_click_interval"] = (
        df["click_time"] - df["prev_click_time"]
    ).dt.total_seconds().fillna(0.0)

    df = df.drop(columns=["click_time", "prev_click_time"])
    log.info("Feature engineering complete.")
    return df


def temporal_split(df: pd.DataFrame):
    """Split on day: first 3 days train, day 4+ test.
    Falls back to random 80/20 split when only one day is present."""
    days = sorted(df["day"].unique())
    n_train_days = max(1, int(len(days) * 0.75))
    train_days = set(days[:n_train_days])
    test_days = set(days) - train_days
    log.info("Train days: %s, Test days: %s", sorted(train_days), sorted(test_days))
    if not test_days:
        log.warning("Only one day in dataset — falling back to random 80/20 split.")
        train_df = df.sample(frac=0.8, random_state=42)
        test_df  = df.drop(train_df.index)
        return train_df.copy(), test_df.copy()
    train_mask = df["day"].isin(train_days)
    return df[train_mask].copy(), df[~train_mask].copy()


def train(data_path: str, dev: bool = False):
    df = load_data(data_path, dev=dev)
    df = engineer_features(df)

    train_df, test_df = temporal_split(df)
    log.info("Train: %d rows, Test: %d rows", len(train_df), len(test_df))

    X_train = train_df[FEATURE_COLS].fillna(0).values.astype(np.float32)
    y_train = train_df[TARGET_COL].values
    X_test  = test_df[FEATURE_COLS].fillna(0).values.astype(np.float32)
    y_test  = test_df[TARGET_COL].values

    # Handle class imbalance
    pos_rate = y_train.mean()
    scale_pos_weight = (1 - pos_rate) / max(pos_rate, 1e-9)
    log.info("scale_pos_weight = %.1f", scale_pos_weight)

    dtrain = lgb.Dataset(X_train, label=y_train, feature_name=FEATURE_COLS)
    dtest  = lgb.Dataset(X_test,  label=y_test,  feature_name=FEATURE_COLS, reference=dtrain)

    params = {
        "objective":       "binary",
        "metric":          ["binary_logloss", "auc"],
        "num_leaves":       63,
        "max_depth":        -1,
        "learning_rate":    0.05,
        "feature_fraction": 0.8,
        "bagging_fraction": 0.8,
        "bagging_freq":     5,
        "scale_pos_weight": scale_pos_weight,
        "min_child_samples": 20,
        "verbose":          -1,
        "seed":             42,
    }

    log.info("Training LightGBM fraud classifier...")
    model = lgb.train(
        params,
        dtrain,
        num_boost_round=500,
        valid_sets=[dtrain, dtest],
        valid_names=["train", "test"],
        callbacks=[
            lgb.early_stopping(stopping_rounds=30, verbose=True),
            lgb.log_evaluation(period=50),
        ],
    )

    # Evaluate
    test_preds = model.predict(X_test)
    auc     = roc_auc_score(y_test, test_preds)
    pr_auc  = average_precision_score(y_test, test_preds)
    # F1 at optimal threshold
    thresholds = np.linspace(0.1, 0.9, 81)
    best_f1 = max(f1_score(y_test, test_preds > t, zero_division=0) for t in thresholds)
    log.info("Test AUC-ROC: %.4f  PR-AUC: %.4f  Best-F1: %.4f", auc, pr_auc, best_f1)

    # Save model
    model_path = os.path.join(MODELS_DIR, "lightgbm_fraud.txt")
    model.save_model(model_path)
    log.info("Saved model -> %s", model_path)

    # Feature contract
    contract = {
        "feature_names":  FEATURE_COLS,
        "test_auc_roc":   float(auc),
        "test_pr_auc":    float(pr_auc),
        "test_best_f1":   float(best_f1),
        "n_estimators":   model.best_iteration,
    }
    contract_path = os.path.join(MODELS_DIR, "fraud_features.json")
    with open(contract_path, "w") as f:
        json.dump(contract, f, indent=2)
    log.info("Saved feature contract -> %s", contract_path)

    return model, auc, pr_auc


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default=os.path.join(ROOT_DIR, "data", "talkingdata", "train.csv"))
    parser.add_argument("--dev",  action="store_true", help="Use first 1M rows")
    args = parser.parse_args()

    if not os.path.exists(args.data):
        log.error("Data file not found: %s", args.data)
        raise FileNotFoundError(args.data)

    train(args.data, dev=args.dev)


if __name__ == "__main__":
    main()
