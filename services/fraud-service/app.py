"""
Fraud Detection Service (FastAPI)
Port: 8002

POST /score   — accepts click event features, returns fraud score from 3-layer ensemble
GET  /health  — model status
GET  /metrics — Prometheus metrics
"""

import logging
import os
import pickle
import time
from contextlib import asynccontextmanager

import lightgbm as lgb
import numpy as np
import redis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter, Histogram

from rules import RuleEngine
from ensemble import combine, EnsembleResult

log = logging.getLogger("fraud-service")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

REDIS_HOST  = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT  = int(os.environ.get("REDIS_PORT", "6379"))
MODELS_DIR  = os.environ.get("MODELS_DIR", "/app/models")
FRAUD_THRESH = float(os.environ.get("FRAUD_SCORE_THRESHOLD", "0.7"))

FRAUD_SCORE_HIST = Histogram(
    "fraud_score_distribution",
    "Distribution of fraud ensemble scores",
    buckets=[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0],
)
FRAUD_LAYER_COUNTER = Counter(
    "fraud_layer_triggers_total",
    "Count of fraud detections by layer",
    ["layer"],
)

_lgb_model     = None
_if_artifact   = None   # {"model": IF, "scaler": Scaler}
_redis_client  = None
_rule_engine   = None


def _get_redis() -> redis.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=REDIS_HOST, port=REDIS_PORT,
            decode_responses=True,
            socket_connect_timeout=1,
            socket_timeout=0.05,
        )
    return _redis_client


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _lgb_model, _if_artifact, _rule_engine

    lgb_path = os.path.join(MODELS_DIR, "lightgbm_fraud.txt")
    if_path  = os.path.join(MODELS_DIR, "isolation_forest.pkl")

    if not os.path.exists(lgb_path):
        raise FileNotFoundError(f"LightGBM model not found: {lgb_path}")
    if not os.path.exists(if_path):
        raise FileNotFoundError(f"Isolation Forest not found: {if_path}")

    _lgb_model = lgb.Booster(model_file=lgb_path)
    log.info("LightGBM fraud model loaded from %s", lgb_path)

    with open(if_path, "rb") as f:
        _if_artifact = pickle.load(f)
    log.info("Isolation Forest loaded from %s", if_path)

    _rule_engine = RuleEngine(_get_redis())
    yield


app = FastAPI(title="Fraud Detection Service", version="1.0.0", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)


# ─── Request / Response schemas ───────────────────────────────────────────────

class ScoreRequest(BaseModel):
    # Identity fields (for rules)
    ip:         str = ""
    channel:    str = "0"
    device:     str = "0"
    os:         str = "0"
    app:        str = "0"

    # Pre-computed features (from Redis / Flink, or defaults)
    click_freq_1m:   float = 0.0
    click_freq_10m:  float = 0.0
    unique_apps_5m:  float = 0.0
    dl_ratio_1h:     float = 0.0
    hour:            int   = 0
    day:             int   = 1
    wday:            int   = 0

    # Count-based features
    ip_click_count:      float = 0.0
    app_click_count:     float = 0.0
    channel_click_count: float = 0.0
    device_click_count:  float = 0.0
    os_click_count:      float = 0.0
    ip_app_count:        float = 0.0
    ip_device_os_count:  float = 0.0
    mean_click_interval: float = 0.0
    next_click_interval: float = 0.0


class ScoreResponse(BaseModel):
    fraud_score:       float
    is_fraud:          bool
    rule_score:        float
    anomaly_score:     float
    supervised_score:  float
    reason:            str
    latency_ms:        int


# ─── Isolation Forest scorer ──────────────────────────────────────────────────

IF_FEATURES = [
    "total_clicks", "unique_apps", "unique_devices", "unique_channels",
    "unique_os", "mean_click_interval_sec", "std_click_interval_sec", "attributed_rate",
]


def _isolation_forest_score(req: ScoreRequest) -> float:
    """Map request features to IF feature space and return anomaly probability."""
    # Best-effort mapping: use available features
    vec = np.array([[
        req.click_freq_10m,         # proxy for total_clicks
        req.unique_apps_5m,         # proxy for unique_apps
        1.0,                        # unique_devices — not available at this level
        float(req.channel) if req.channel.isdigit() else 1.0,  # unique_channels proxy
        float(req.os)       if str(req.os).isdigit() else 1.0,  # unique_os proxy
        req.mean_click_interval,
        0.0,                        # std not available
        req.dl_ratio_1h,
    ]], dtype=np.float32)

    try:
        scaler = _if_artifact["scaler"]
        model  = _if_artifact["model"]
        vec_scaled = scaler.transform(vec)
        score  = float(model.decision_function(vec_scaled)[0])
        # Normalize to [0, 1] approximately (scores typically in [-0.5, 0.5])
        anomaly_prob = max(0.0, min(1.0, 0.5 - score))
        return anomaly_prob
    except Exception as e:
        log.warning("Isolation Forest scoring failed: %s", e)
        return 0.0


# ─── LightGBM scorer ─────────────────────────────────────────────────────────

LGB_FEATURE_ORDER = [
    "app", "device", "os", "channel",
    "hour", "day", "wday",
    "ip_click_count", "app_click_count", "channel_click_count",
    "device_click_count", "os_click_count", "ip_app_count",
    "ip_device_os_count", "mean_click_interval", "next_click_interval",
]


def _lgb_score(req: ScoreRequest) -> float:
    vec = np.array([[
        float(req.app)    if str(req.app).isdigit()    else 0.0,
        float(req.device) if str(req.device).isdigit() else 0.0,
        float(req.os)     if str(req.os).isdigit()     else 0.0,
        float(req.channel) if str(req.channel).isdigit() else 0.0,
        float(req.hour),
        float(req.day),
        float(req.wday),
        req.ip_click_count,
        req.app_click_count,
        req.channel_click_count,
        req.device_click_count,
        req.os_click_count,
        req.ip_app_count,
        req.ip_device_os_count,
        req.mean_click_interval,
        req.next_click_interval,
    ]], dtype=np.float32)

    try:
        return float(_lgb_model.predict(vec)[0])
    except Exception as e:
        log.warning("LightGBM scoring failed: %s", e)
        return 0.0


# ─── Endpoints ────────────────────────────────────────────────────────────────

@app.post("/score", response_model=ScoreResponse)
async def score(req: ScoreRequest):
    if _lgb_model is None:
        raise HTTPException(status_code=503, detail="Models not loaded")

    t0 = time.monotonic()

    # Layer 1: Rules
    rule_result = _rule_engine.evaluate(req.ip, req.channel, req.device)

    # Layer 2: Isolation Forest
    anomaly_score = _isolation_forest_score(req)

    # Layer 3: LightGBM
    supervised_score = _lgb_score(req)

    # Ensemble
    result = combine(
        rule_score=rule_result.score,
        anomaly_score=anomaly_score,
        supervised_score=supervised_score,
        fraud_threshold=FRAUD_THRESH,
        rule_reason=rule_result.reason,
    )

    # Metrics
    FRAUD_SCORE_HIST.observe(result.final_score)
    if rule_result.score >= 1.0:
        FRAUD_LAYER_COUNTER.labels(layer="rules").inc()
    if anomaly_score >= 0.7:
        FRAUD_LAYER_COUNTER.labels(layer="isolation_forest").inc()
    if supervised_score >= 0.7:
        FRAUD_LAYER_COUNTER.labels(layer="lightgbm").inc()
    if result.is_fraud:
        FRAUD_LAYER_COUNTER.labels(layer="ensemble").inc()

    latency_ms = int((time.monotonic() - t0) * 1000)

    return ScoreResponse(
        fraud_score=result.final_score,
        is_fraud=result.is_fraud,
        rule_score=result.rule_score,
        anomaly_score=result.anomaly_score,
        supervised_score=result.supervised_score,
        reason=result.reason,
        latency_ms=latency_ms,
    )


@app.get("/health")
async def health():
    return {
        "status":  "ok" if _lgb_model is not None else "degraded",
        "lgb_loaded": _lgb_model is not None,
        "if_loaded":  _if_artifact is not None,
    }
