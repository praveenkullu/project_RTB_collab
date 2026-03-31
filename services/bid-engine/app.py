"""
Bid Decision Engine (FastAPI)
Port: 8003

Consumes from 'enriched-bid-requests' Kafka topic.
Calls fraud-service and ctr-service, makes bid/no-bid decisions, logs to PostgreSQL.

GET /health  — service status
GET /stats   — real-time stats (last 5 min)
GET /metrics — Prometheus metrics
"""

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager

import httpx
from confluent_kafka import Consumer, KafkaError
from fastapi import FastAPI
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter, Histogram

import db_logger
from decision_logic import make_bid_decision, Decision

log = logging.getLogger("bid-engine")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

KAFKA_BROKERS   = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_IN        = os.environ.get("KAFKA_TOPIC_ENRICHED_BID", "enriched-bid-requests")
CTR_SERVICE_URL = os.environ.get("CTR_SERVICE_URL", "http://ctr-service:8001")
FRAUD_SERVICE_URL = os.environ.get("FRAUD_SERVICE_URL", "http://fraud-service:8002")
SERVICE_TIMEOUT = float(os.environ.get("SERVICE_TIMEOUT_MS", "200")) / 1000

BID_COUNTER = Counter(
    "bid_decision_total",
    "Total bid decisions by outcome",
    ["decision"],
)
BID_PRICE_HIST = Histogram(
    "bid_price_usd",
    "Distribution of bid prices",
    buckets=[0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0],
)
E2E_LATENCY_HIST = Histogram(
    "bid_e2e_latency_ms",
    "End-to-end bid decision latency in ms",
    buckets=[10, 25, 50, 100, 200, 500, 1000],
)

_consumer_task: asyncio.Task = None
_http_client:   httpx.AsyncClient = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _consumer_task, _http_client
    await db_logger.init_pool()
    _http_client = httpx.AsyncClient(timeout=SERVICE_TIMEOUT)
    _consumer_task = asyncio.create_task(consume_loop())
    yield
    _consumer_task.cancel()
    try:
        await _consumer_task
    except asyncio.CancelledError:
        pass
    await _http_client.aclose()
    await db_logger.close_pool()


app = FastAPI(title="Bid Decision Engine", version="1.0.0", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)


# ─── Kafka consumer loop ──────────────────────────────────────────────────────

async def consume_loop():
    """Background async consumer: poll Kafka, dispatch bid decisions."""
    loop = asyncio.get_event_loop()
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id":          "bid-engine",
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC_IN])
    log.info("Kafka consumer started on topic %s", TOPIC_IN)

    try:
        while True:
            # Non-blocking poll; run in thread to avoid blocking event loop
            msg = await loop.run_in_executor(None, lambda: consumer.poll(timeout=0.1))
            if msg is None:
                await asyncio.sleep(0.01)
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("Kafka error: %s", msg.error())
                continue

            try:
                record = json.loads(msg.value().decode("utf-8"))
                await process_bid_request(record)
            except Exception as e:
                log.warning("Failed to process message: %s", e)
    except asyncio.CancelledError:
        log.info("Kafka consumer shutting down")
    finally:
        consumer.close()


async def process_bid_request(record: dict):
    t0 = time.monotonic()

    ip         = record.get("device_ip", "")
    app_id     = record.get("app_id", "")
    device_id  = record.get("device_id", "")
    site_id    = record.get("site_id", "")
    request_id = record.get("request_id", "")

    # Call fraud-service and ctr-service in parallel
    fraud_task = asyncio.create_task(call_fraud_service(record))
    ctr_task   = asyncio.create_task(call_ctr_service(record))

    fraud_result, ctr_result = await asyncio.gather(fraud_task, ctr_task, return_exceptions=True)

    # Defaults on failure
    if isinstance(fraud_result, Exception):
        log.warning("Fraud service error: %s — defaulting to no-bid", fraud_result)
        fraud_result = {"fraud_score": 0.0, "is_fraud": False, "reason": "service_error"}
    if isinstance(ctr_result, Exception):
        log.warning("CTR service error: %s — defaulting to no-bid", ctr_result)
        ctr_result = {"ctr_score": 0.0}

    ctr_score   = float(ctr_result.get("ctr_score", 0.0))
    fraud_score = float(fraud_result.get("fraud_score", 0.0))
    is_fraud    = bool(fraud_result.get("is_fraud", False))

    bid = make_bid_decision(ctr_score, fraud_score, is_fraud)

    latency_ms = int((time.monotonic() - t0) * 1000)
    BID_COUNTER.labels(decision=bid.decision.value).inc()
    E2E_LATENCY_HIST.observe(latency_ms)
    if bid.decision == Decision.BID:
        BID_PRICE_HIST.observe(bid.bid_price)

    await db_logger.log_bid_decision({
        "request_id": request_id,
        "device_id":  device_id,
        "app_id":     app_id,
        "site_id":    site_id,
        "ip":         ip,
        "ctr_score":  ctr_score,
        "fraud_score": fraud_score,
        "decision":   bid.decision.value,
        "reason":     bid.reason,
        "bid_price":  bid.bid_price,
        "latency_ms": latency_ms,
    })


async def call_fraud_service(record: dict) -> dict:
    payload = {
        "ip":         record.get("device_ip", ""),
        "channel":    record.get("C14", "0"),
        "device":     record.get("device_type", "0"),
        "os":         record.get("device_conn_type", "0"),
        "app":        record.get("app_id", "0"),
        "click_freq_1m":  float(record.get("click_freq_1m",  0)),
        "click_freq_10m": float(record.get("click_freq_10m", 0)),
        "unique_apps_5m": float(record.get("unique_apps_5m", 0)),
        "dl_ratio_1h":    float(record.get("dl_ratio_1h",    0)),
    }
    resp = await _http_client.post(f"{FRAUD_SERVICE_URL}/score", json=payload)
    resp.raise_for_status()
    return resp.json()


async def call_ctr_service(record: dict) -> dict:
    payload = {k: str(record.get(k, "")) for k in [
        "C1", "banner_pos", "site_id", "site_domain", "site_category",
        "app_id", "app_domain", "app_category", "device_id", "device_ip",
        "device_model", "device_type", "device_conn_type",
        "C14", "C15", "C16", "C17", "C18", "C19", "C20", "C21", "hour",
    ]}
    resp = await _http_client.post(f"{CTR_SERVICE_URL}/predict", json=payload)
    resp.raise_for_status()
    return resp.json()


# ─── Endpoints ────────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {
        "status":           "ok",
        "kafka_consumer":   _consumer_task is not None and not _consumer_task.done(),
        "db_pool":          db_logger._pool is not None,
    }


@app.get("/stats")
async def stats():
    return await db_logger.get_stats()
