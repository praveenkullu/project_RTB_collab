"""
Offline Isolation Forest training for fraud anomaly detection (Layer 2).
Trains on IP-level aggregate features from TalkingData dataset.

Saves:
  ml/models/isolation_forest.pkl   — Trained Isolation Forest model
  ml/models/if_features.json       — Feature contract

Usage:
  python ml/training/train_isolation_forest.py [--data data/talkingdata/train.csv] [--dev]
"""

import argparse
import json
import logging
import os
import pickle

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import precision_score, recall_score, f1_score
from sklearn.preprocessing import StandardScaler

log = logging.getLogger("train-isolation-forest")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

ROOT_DIR   = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MODELS_DIR = os.path.join(ROOT_DIR, "ml", "models")
os.makedirs(MODELS_DIR, exist_ok=True)

# IP-level aggregate features
FEATURE_COLS = [
    "total_clicks",
    "unique_apps",
    "unique_devices",
    "unique_channels",
    "unique_os",
    "mean_click_interval_sec",
    "std_click_interval_sec",
    "attributed_rate",
]


def compute_ip_features(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate click records into per-IP feature vectors."""
    log.info("Computing IP-level features...")
    df["click_time"] = pd.to_datetime(df["click_time"])
    df = df.sort_values(["ip", "click_time"])

    # Click intervals per IP
    df["prev_click_time"] = df.groupby("ip")["click_time"].shift(1)
    df["click_interval"]  = (df["click_time"] - df["prev_click_time"]).dt.total_seconds()

    agg = df.groupby("ip").agg(
        total_clicks         =("ip",             "count"),
        unique_apps          =("app",            "nunique"),
        unique_devices       =("device",         "nunique"),
        unique_channels      =("channel",        "nunique"),
        unique_os            =("os",             "nunique"),
        mean_click_interval  =("click_interval", "mean"),
        std_click_interval   =("click_interval", "std"),
        attributed_rate      =("is_attributed",  "mean"),
    ).reset_index()

    agg = agg.rename(columns={
        "mean_click_interval": "mean_click_interval_sec",
        "std_click_interval":  "std_click_interval_sec",
    })
    agg[["mean_click_interval_sec", "std_click_interval_sec"]] = \
        agg[["mean_click_interval_sec", "std_click_interval_sec"]].fillna(0.0)
    agg["attributed_rate"] = agg["attributed_rate"].fillna(0.0)

    log.info("IP features computed: %d IPs", len(agg))
    return agg


def load_data(path: str, dev: bool = False) -> pd.DataFrame:
    log.info("Loading %s ...", path)
    dtype = {"ip": str, "app": str, "device": str, "os": str, "channel": str,
             "is_attributed": int}
    if dev:
        df = pd.read_csv(path, dtype=dtype, nrows=500_000)
    else:
        df = pd.read_csv(path, dtype=dtype)
    log.info("Loaded %d rows", len(df))
    return df


def train(data_path: str, dev: bool = False):
    df = load_data(data_path, dev=dev)
    ip_features = compute_ip_features(df)

    X = ip_features[FEATURE_COLS].values.astype(np.float32)
    y = (ip_features["attributed_rate"] == 0).astype(int)  # non-attributed IPs as normal

    # Scale features
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    log.info("Training Isolation Forest (n_estimators=100, contamination=0.1)...")
    model = IsolationForest(
        n_estimators=100,
        contamination=0.1,
        max_samples="auto",
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_scaled)

    # Evaluate: anomaly score -> fraud prediction
    scores = model.decision_function(X_scaled)   # lower = more anomalous
    # Normalize to [0, 1]: anomaly probability
    anomaly_prob = 1.0 - (scores - scores.min()) / (scores.max() - scores.min() + 1e-9)

    # Binary threshold at 0.5
    preds = (anomaly_prob > 0.5).astype(int)
    # Ground truth: IPs with is_attributed > 0 = not fraud (y=0), pure non-attributed = possible fraud (y=1)
    prec = precision_score(y, preds, zero_division=0)
    rec  = recall_score(y, preds, zero_division=0)
    f1   = f1_score(y, preds, zero_division=0)
    log.info("Isolation Forest — Precision: %.4f  Recall: %.4f  F1: %.4f", prec, rec, f1)

    # Save model + scaler
    artifact = {"model": model, "scaler": scaler}
    model_path = os.path.join(MODELS_DIR, "isolation_forest.pkl")
    with open(model_path, "wb") as f:
        pickle.dump(artifact, f)
    log.info("Saved model -> %s", model_path)

    # Feature contract
    contract = {
        "feature_names": FEATURE_COLS,
        "precision":     float(prec),
        "recall":        float(rec),
        "f1":            float(f1),
    }
    contract_path = os.path.join(MODELS_DIR, "if_features.json")
    with open(contract_path, "w") as f:
        json.dump(contract, f, indent=2)
    log.info("Saved feature contract -> %s", contract_path)

    return model, scaler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default=os.path.join(ROOT_DIR, "data", "talkingdata", "train.csv"))
    parser.add_argument("--dev",  action="store_true", help="Use first 500K rows")
    args = parser.parse_args()

    if not os.path.exists(args.data):
        log.error("Data file not found: %s", args.data)
        raise FileNotFoundError(args.data)

    train(args.data, dev=args.dev)


if __name__ == "__main__":
    main()
