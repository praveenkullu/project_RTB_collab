"""
Offline CTR model training using XGBoost on the Avazu dataset.

Temporal train/val split: first 9 days for training, last 2 days for validation.
Saves:
  ml/models/ctr_xgboost.json   — XGBoost model
  ml/models/ctr_encoders.pkl   — Label encoders for categorical features
  ml/models/ctr_features.json  — Feature contract (ordered list of features the model expects)

Usage:
  python ml/training/train_ctr_xgboost.py [--data data/avazu/train.csv] [--dev]
"""

import argparse
import json
import logging
import os
import pickle

import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.metrics import roc_auc_score, log_loss
from sklearn.preprocessing import LabelEncoder

log = logging.getLogger("train-ctr")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

ROOT_DIR   = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MODELS_DIR = os.path.join(ROOT_DIR, "ml", "models")
os.makedirs(MODELS_DIR, exist_ok=True)

CATEGORICAL_COLS = [
    "C1", "banner_pos", "site_id", "site_domain", "site_category",
    "app_id", "app_domain", "app_category", "device_id", "device_model",
    "device_type", "device_conn_type", "C14", "C15", "C16", "C17",
    "C18", "C19", "C20", "C21",
]

FEATURE_COLS = CATEGORICAL_COLS + ["hour_of_day", "day_of_week", "day_of_month"]
TARGET_COL   = "click"


def parse_hour(hour_series: pd.Series) -> pd.DataFrame:
    """Parse Avazu 'hour' field (YYMMDDHH) into time features."""
    hour_str = hour_series.astype(str).str.zfill(8)
    return pd.DataFrame({
        "day_of_month": hour_str.str[4:6].astype(int),
        "hour_of_day":  hour_str.str[6:8].astype(int),
        "day_of_week":  pd.to_datetime("20" + hour_str.str[:6], format="%Y%m%d").dt.dayofweek,
    })


def encode_categoricals(df: pd.DataFrame, encoders: dict = None, fit: bool = True) -> tuple:
    """Label-encode all categorical columns. Returns (encoded_df, encoders)."""
    if encoders is None:
        encoders = {}

    for col in CATEGORICAL_COLS:
        if col not in df.columns:
            df[col] = "unknown"
        df[col] = df[col].astype(str).fillna("unknown")

        if fit:
            le = LabelEncoder()
            # Include "unknown" so the encoder can handle unseen labels at inference time
            values = sorted(df[col].unique().tolist()) + ["unknown"]
            le.fit(values)
            df[col] = le.transform(df[col])
            encoders[col] = le
        else:
            le = encoders[col]
            known = set(le.classes_)
            df[col] = df[col].apply(lambda x: x if x in known else "unknown")
            df[col] = le.transform(df[col])

    return df, encoders


def load_data(path: str, dev: bool = False) -> pd.DataFrame:
    log.info("Loading %s ...", path)
    if dev:
        df = pd.read_csv(path, dtype=str, nrows=200_000)
    else:
        df = pd.read_csv(path, dtype=str)
    log.info("Loaded %d rows", len(df))
    return df


def temporal_split(df: pd.DataFrame):
    """Split on day: days 1-9 train, days 10-11 validation."""
    hour_str = df["hour"].astype(str).str.zfill(8)
    day = hour_str.str[4:6].astype(int)
    # Days are 21..31 in the Avazu dataset (October 2014)
    split_day = day.unique()
    split_day.sort()
    n_train_days = max(1, int(len(split_day) * 0.8))
    train_days = set(split_day[:n_train_days])
    train_mask = day.isin(train_days)
    log.info("Train days: %s, Val days: %s", sorted(train_days), sorted(set(split_day) - train_days))
    return df[train_mask].copy(), df[~train_mask].copy()


def train(data_path: str, dev: bool = False):
    df = load_data(data_path, dev=dev)

    # Parse time features
    time_feats = parse_hour(df["hour"])
    df = pd.concat([df, time_feats], axis=1)

    # Temporal split
    train_df, val_df = temporal_split(df)
    log.info("Train: %d rows, Val: %d rows", len(train_df), len(val_df))

    # Encode categoricals
    train_df, encoders = encode_categoricals(train_df, fit=True)
    val_df, _          = encode_categoricals(val_df, encoders=encoders, fit=False)

    X_train = train_df[FEATURE_COLS].values.astype(np.float32)
    y_train = train_df[TARGET_COL].astype(int).values
    X_val   = val_df[FEATURE_COLS].values.astype(np.float32)
    y_val   = val_df[TARGET_COL].astype(int).values

    log.info("Class balance — train positives: %.4f, val positives: %.4f",
             y_train.mean(), y_val.mean())

    dtrain = xgb.DMatrix(X_train, label=y_train, feature_names=FEATURE_COLS)
    dval   = xgb.DMatrix(X_val,   label=y_val,   feature_names=FEATURE_COLS)

    params = {
        "objective":       "binary:logistic",
        "eval_metric":     "logloss",
        "max_depth":        6,
        "eta":              0.1,
        "subsample":        0.8,
        "colsample_bytree": 0.8,
        "min_child_weight": 10,
        "tree_method":      "hist",
        "seed":             42,
    }

    log.info("Training XGBoost model...")
    model = xgb.train(
        params,
        dtrain,
        num_boost_round=300,
        evals=[(dtrain, "train"), (dval, "val")],
        early_stopping_rounds=20,
        verbose_eval=50,
    )

    # Evaluate
    val_preds = model.predict(dval)
    auc  = roc_auc_score(y_val, val_preds)
    loss = log_loss(y_val, val_preds)
    log.info("Validation AUC-ROC: %.4f  Log-loss: %.4f", auc, loss)

    # Save model
    model_path = os.path.join(MODELS_DIR, "ctr_xgboost.json")
    model.save_model(model_path)
    log.info("Saved model -> %s", model_path)

    # Save encoders
    enc_path = os.path.join(MODELS_DIR, "ctr_encoders.pkl")
    with open(enc_path, "wb") as f:
        pickle.dump(encoders, f)
    log.info("Saved encoders -> %s", enc_path)

    # Save feature contract
    contract = {
        "feature_names":      FEATURE_COLS,
        "categorical_cols":   CATEGORICAL_COLS,
        "val_auc_roc":        float(auc),
        "val_log_loss":       float(loss),
        "n_estimators":       getattr(model, "best_iteration", None) or getattr(model, "best_ntree_limit", None) or 300,
    }
    contract_path = os.path.join(MODELS_DIR, "ctr_features.json")
    with open(contract_path, "w") as f:
        json.dump(contract, f, indent=2)
    log.info("Saved feature contract -> %s", contract_path)

    return model, encoders, auc, loss


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default=os.path.join(ROOT_DIR, "data", "avazu", "train.csv"))
    parser.add_argument("--dev",  action="store_true", help="Use first 200K rows only")
    args = parser.parse_args()

    if not os.path.exists(args.data):
        log.error("Data file not found: %s", args.data)
        raise FileNotFoundError(args.data)

    train(args.data, dev=args.dev)


if __name__ == "__main__":
    main()
