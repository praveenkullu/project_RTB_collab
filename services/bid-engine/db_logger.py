"""
Async PostgreSQL logger for bid decisions.
Batches inserts (up to 100 records or 1-second flush interval).
"""

import asyncio
import logging
import os
from typing import Any

import asyncpg

log = logging.getLogger("db-logger")

POSTGRES_DSN = (
    f"postgresql://{os.environ.get('POSTGRES_USER', 'rtb')}"
    f":{os.environ.get('POSTGRES_PASSWORD', 'rtb_password')}"
    f"@{os.environ.get('POSTGRES_HOST', 'postgres')}"
    f":{os.environ.get('POSTGRES_PORT', '5432')}"
    f"/{os.environ.get('POSTGRES_DB', 'rtb')}"
)

BATCH_SIZE    = int(os.environ.get("DB_BATCH_SIZE", "100"))
FLUSH_INTERVAL = float(os.environ.get("DB_FLUSH_INTERVAL", "1.0"))

_pool: asyncpg.Pool = None
_queue: asyncio.Queue = None
_flush_task: asyncio.Task = None


async def init_pool():
    global _pool, _queue, _flush_task
    _pool = await asyncpg.create_pool(POSTGRES_DSN, min_size=2, max_size=5)
    _queue = asyncio.Queue(maxsize=10_000)
    _flush_task = asyncio.create_task(_flush_loop())
    log.info("PostgreSQL connection pool initialized")


async def close_pool():
    global _flush_task, _pool
    if _flush_task:
        _flush_task.cancel()
        try:
            await _flush_task
        except asyncio.CancelledError:
            pass
    await _flush_remaining()
    if _pool:
        await _pool.close()


async def log_bid_decision(record: dict):
    """Enqueue a bid decision for async batch insert. Non-blocking."""
    if _queue is not None:
        try:
            _queue.put_nowait(record)
        except asyncio.QueueFull:
            log.warning("DB queue full — dropping record %s", record.get("request_id"))


async def _flush_loop():
    """Background task: flush queue every FLUSH_INTERVAL seconds or when BATCH_SIZE reached."""
    while True:
        try:
            await asyncio.sleep(FLUSH_INTERVAL)
            await _flush_remaining()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("Flush loop error: %s", e)


async def _flush_remaining():
    if _queue is None or _pool is None:
        return

    batch = []
    while not _queue.empty() and len(batch) < BATCH_SIZE:
        try:
            batch.append(_queue.get_nowait())
        except asyncio.QueueEmpty:
            break

    if not batch:
        return

    try:
        async with _pool.acquire() as conn:
            await conn.executemany(
                """
                INSERT INTO bid_logs
                  (request_id, device_id, app_id, site_id, ip,
                   ctr_score, fraud_score, decision, reason, bid_price, latency_ms)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
                """,
                [
                    (
                        r.get("request_id"),
                        r.get("device_id"),
                        r.get("app_id"),
                        r.get("site_id"),
                        r.get("ip"),
                        r.get("ctr_score"),
                        r.get("fraud_score"),
                        r.get("decision"),
                        r.get("reason"),
                        r.get("bid_price"),
                        r.get("latency_ms"),
                    )
                    for r in batch
                ],
            )
        log.debug("Flushed %d bid log records to PostgreSQL", len(batch))
    except Exception as e:
        log.error("Failed to write %d records to PostgreSQL: %s", len(batch), e)


async def get_stats() -> dict:
    """Return aggregate stats from bid_logs."""
    if _pool is None:
        return {}
    try:
        async with _pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT
                  COUNT(*) AS total,
                  COUNT(*) FILTER (WHERE decision='bid') AS bids,
                  COUNT(*) FILTER (WHERE decision='no-bid') AS no_bids,
                  COUNT(*) FILTER (WHERE decision='fraud-reject') AS fraud_rejects,
                  AVG(ctr_score) FILTER (WHERE ctr_score IS NOT NULL) AS avg_ctr,
                  AVG(fraud_score) AS avg_fraud_score,
                  AVG(latency_ms) AS avg_latency_ms
                FROM bid_logs
                WHERE timestamp > NOW() - INTERVAL '5 minutes'
                """
            )
            return dict(row)
    except Exception as e:
        log.error("Stats query failed: %s", e)
        return {}
