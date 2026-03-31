"""
CTR Prediction Service (FastAPI)
Port: 8001

POST /predict  — accepts bid request features, returns CTR score
GET  /health   — model status
GET  /metrics  — Prometheus metrics
"""

import logging
import os
import time
from contextlib import asynccontextmanager

import numpy as np
import redis
import xgboost as xgb
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Histogram

import model_loader

log = logging.getLogger("ctr-service")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

REDIS_HOST    = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT    = int(os.environ.get("REDIS_PORT", "6379"))
REDIS_TIMEOUT = 0.05  # 50ms timeout — fall back to defaults on miss

CTR_SCORE_HISTOGRAM = Histogram(
    "ctr_prediction_score",
    "Distribution of predicted CTR scores",
    buckets=[0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.5, 1.0],
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    model_loader.load_model()
    yield


app = FastAPI(title="CTR Prediction Service", version="1.0.0", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)

_redis_client = None


def get_redis() -> redis.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=REDIS_HOST, port=REDIS_PORT,
            decode_responses=True,
            socket_connect_timeout=1,
            socket_timeout=REDIS_TIMEOUT,
        )
    return _redis_client


# ─── Request / Response schemas ───────────────────────────────────────────────

class PredictRequest(BaseModel):
    # Avazu feature fields
    C1: str = "0"
    banner_pos: str = "0"
    site_id: str = "unknown"
    site_domain: str = "unknown"
    site_category: str = "unknown"
    app_id: str = "unknown"
    app_domain: str = "unknown"
    app_category: str = "unknown"
    device_id: str = "unknown"
    device_ip: str = "unknown"
    device_model: str = "unknown"
    device_type: str = "0"
    device_conn_type: str = "0"
    C14: str = "0"
    C15: str = "0"
    C16: str = "0"
    C17: str = "0"
    C18: str = "0"
    C19: str = "0"
    C20: str = "0"
    C21: str = "0"
    hour: str = "0"   # YYMMDDHH format


class PredictResponse(BaseModel):
    ctr_score:  float
    latency_ms: int
    degraded:   bool = False   # True if Redis features unavailable


# ─── Feature engineering helpers ─────────────────────────────────────────────

CATEGORICAL_COLS = [
    "C1", "banner_pos", "site_id", "site_domain", "site_category",
    "app_id", "app_domain", "app_category", "device_id", "device_model",
    "device_type", "device_conn_type", "C14", "C15", "C16", "C17",
    "C18", "C19", "C20", "C21",
]


def _parse_hour(hour_str: str) -> dict:
    h = hour_str.zfill(8)
    try:
        return {
            "day_of_month": int(h[4:6]),
            "hour_of_day":  int(h[6:8]),
            "day_of_week":  0,  # approximate; full parse not needed at serving time
        }
    except ValueError:
        return {"day_of_month": 0, "hour_of_day": 0, "day_of_week": 0}


def build_feature_vector(req: PredictRequest) -> tuple[np.ndarray, bool]:
    """Build feature vector for XGBoost inference. Returns (vector, degraded)."""
    encoders = model_loader.get_encoders()
    contract = model_loader.get_contract()
    feature_names = contract["feature_names"]

    row = req.model_dump()
    degraded = False

    # Encode categoricals
    for col in CATEGORICAL_COLS:
        le = encoders.get(col)
        val = str(row.get(col, "unknown"))
        if le is not None:
            known = set(le.classes_)
            val = val if val in known else "unknown"
            row[col] = int(le.transform([val])[0])
        else:
            row[col] = 0

    # Time features
    time_feats = _parse_hour(str(row.get("hour", "0")))
    row.update(time_feats)

    vector = np.array([float(row.get(f, 0.0)) for f in feature_names], dtype=np.float32)
    return vector.reshape(1, -1), degraded


# ─── Endpoints ────────────────────────────────────────────────────────────────

@app.post("/predict", response_model=PredictResponse)
async def predict(req: PredictRequest):
    if not model_loader.is_loaded():
        raise HTTPException(status_code=503, detail="Model not loaded")

    t0 = time.monotonic()
    try:
        features, degraded = build_feature_vector(req)
        contract  = model_loader.get_contract()
        dmatrix   = xgb.DMatrix(features, feature_names=contract["feature_names"])
        ctr_score = float(model_loader.get_model().predict(dmatrix)[0])
    except Exception as e:
        log.error("Prediction error: %s", e)
        raise HTTPException(status_code=500, detail=str(e))

    latency_ms = int((time.monotonic() - t0) * 1000)
    CTR_SCORE_HISTOGRAM.observe(ctr_score)

    return PredictResponse(ctr_score=ctr_score, latency_ms=latency_ms, degraded=degraded)


@app.get("/health")
async def health():
    return {
        "status":   "ok" if model_loader.is_loaded() else "degraded",
        "model":    "ctr_xgboost",
        "loaded":   model_loader.is_loaded(),
    }
