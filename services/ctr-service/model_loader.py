"""Load CTR model and encoders at startup."""

import json
import logging
import os
import pickle

import xgboost as xgb

log = logging.getLogger("ctr-model-loader")

MODELS_DIR = os.environ.get("MODELS_DIR", "/app/models")

_model    = None
_encoders = None
_contract = None


def load_model():
    global _model, _encoders, _contract

    model_path    = os.path.join(MODELS_DIR, "ctr_xgboost.json")
    encoders_path = os.path.join(MODELS_DIR, "ctr_encoders.pkl")
    contract_path = os.path.join(MODELS_DIR, "ctr_features.json")

    if not os.path.exists(model_path):
        raise FileNotFoundError(f"CTR model not found at {model_path}. Run training first.")

    _model = xgb.Booster()
    _model.load_model(model_path)
    log.info("CTR XGBoost model loaded from %s", model_path)

    with open(encoders_path, "rb") as f:
        _encoders = pickle.load(f)
    log.info("Label encoders loaded from %s", encoders_path)

    with open(contract_path, "r") as f:
        _contract = json.load(f)
    log.info("Feature contract: %d features", len(_contract["feature_names"]))


def get_model() -> xgb.Booster:
    if _model is None:
        raise RuntimeError("Model not loaded. Call load_model() first.")
    return _model


def get_encoders() -> dict:
    if _encoders is None:
        raise RuntimeError("Encoders not loaded. Call load_model() first.")
    return _encoders


def get_contract() -> dict:
    if _contract is None:
        raise RuntimeError("Contract not loaded. Call load_model() first.")
    return _contract


def is_loaded() -> bool:
    return _model is not None and _encoders is not None
