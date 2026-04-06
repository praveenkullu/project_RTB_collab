"""
Standalone Fraud feature extractor — no JVM/Flink required.
Replaces fraud_feature_job.py when PyFlink crashes due to memory pressure.

Consumes from 'click-events', updates Redis feature counters, publishes
enriched records to 'enriched-click-events'. Uses time-bucketed Redis keys
as an approximation of the Flink sliding/tumbling windows.

Redis keys written (same schema as Flink job):
  fraud:clickfreq1m:ip:{ip}    — ~1-min click count, 15-min TTL
  fraud:clickfreq10m:ip:{ip}   — ~10-min click count, 15-min TTL
  fraud:uniqueapps5m:ip:{ip}   — unique app count in ~5-min, 15-min TTL
  fraud:dlratio1h:ch:{channel} — download ratio per channel, 2h TTL
"""

import json
import logging
import os
import time

import redis as redis_lib
from confluent_kafka import Consumer, Producer, KafkaError

log = logging.getLogger("fraud-feature-standalone")

KAFKA_BROKERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_HOST    = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT    = int(os.environ.get("REDIS_PORT", "6379"))
TTL_SHORT     = int(os.environ.get("REDIS_TTL_SHORT", "900"))
TTL_LONG      = int(os.environ.get("REDIS_TTL_LONG", "7200"))

TOPIC_IN  = "click-events"
TOPIC_OUT = "enriched-click-events"


def main():
    r = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT,
                        decode_responses=True, socket_timeout=2)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id": "fraud-feature-standalone",
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    producer = Producer({
        "bootstrap.servers": KAFKA_BROKERS,
        "acks": "1",
    })

    consumer.subscribe([TOPIC_IN])
    log.info("Fraud feature standalone started — consuming %s → %s", TOPIC_IN, TOPIC_OUT)

    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                log.warning("Kafka error: %s", msg.error())
            continue

        try:
            record = json.loads(msg.value().decode())
        except Exception as e:
            log.warning("JSON parse error: %s", e)
            continue

        ip            = record.get("ip", "unknown")
        channel       = record.get("channel", "unknown")
        app           = record.get("app", "unknown")
        is_attributed = int(record.get("is_attributed", "0") or "0")
        now           = time.time()

        try:
            # ── Click freq 1-min: two 60s buckets ────────────────────────────
            b1 = int(now // 60)
            k1_cur  = f"fraud:cf1m:{ip}:{b1}"
            k1_prev = f"fraud:cf1m:{ip}:{b1 - 1}"
            r.incr(k1_cur)
            r.expire(k1_cur, 120)
            freq_1m = int(r.get(k1_cur) or 0) + int(r.get(k1_prev) or 0)
            r.set(f"fraud:clickfreq1m:ip:{ip}", str(freq_1m), ex=TTL_SHORT)

            # ── Click freq 10-min: two 600s buckets ──────────────────────────
            b10 = int(now // 600)
            k10_cur  = f"fraud:cf10m:{ip}:{b10}"
            k10_prev = f"fraud:cf10m:{ip}:{b10 - 1}"
            r.incr(k10_cur)
            r.expire(k10_cur, 1200)
            freq_10m = int(r.get(k10_cur) or 0) + int(r.get(k10_prev) or 0)
            r.set(f"fraud:clickfreq10m:ip:{ip}", str(freq_10m), ex=TTL_SHORT)

            # ── Unique apps per IP 5-min: Redis set with 300s bucket TTL ─────
            b5 = int(now // 300)
            apps_cur  = f"fraud:apps5m:{ip}:{b5}"
            apps_prev = f"fraud:apps5m:{ip}:{b5 - 1}"
            r.sadd(apps_cur, app)
            r.expire(apps_cur, 600)
            unique_apps = len(r.sunion(apps_cur, apps_prev))
            r.set(f"fraud:uniqueapps5m:ip:{ip}", str(unique_apps), ex=TTL_SHORT)

            # ── Click-to-download ratio per channel 1-hour ───────────────────
            b1h = int(now // 3600)
            ck = f"fraud:dlclicks:ch:{channel}:{b1h}"
            dk = f"fraud:dldl:ch:{channel}:{b1h}"
            r.incr(ck)
            r.expire(ck, 7200)
            if is_attributed:
                r.incr(dk)
                r.expire(dk, 7200)
            clicks_tot = int(r.get(ck) or 0)
            dl_tot     = int(r.get(dk) or 0)
            dl_ratio   = dl_tot / clicks_tot if clicks_tot > 0 else 0.0
            r.set(f"fraud:dlratio1h:ch:{channel}", str(dl_ratio), ex=TTL_LONG)

        except Exception as e:
            log.warning("Redis write error: %s", e)

        # Enrich record with current feature values from Redis
        try:
            record["click_freq_1m"]  = float(r.get(f"fraud:clickfreq1m:ip:{ip}") or 0)
            record["click_freq_10m"] = float(r.get(f"fraud:clickfreq10m:ip:{ip}") or 0)
            record["unique_apps_5m"] = float(r.get(f"fraud:uniqueapps5m:ip:{ip}") or 0)
            record["dl_ratio_1h"]    = float(r.get(f"fraud:dlratio1h:ch:{channel}") or 0)
        except Exception as e:
            log.warning("Redis read error: %s", e)
            record.setdefault("click_freq_1m", 0.0)
            record.setdefault("click_freq_10m", 0.0)
            record.setdefault("unique_apps_5m", 0.0)
            record.setdefault("dl_ratio_1h", 0.0)

        try:
            producer.produce(TOPIC_OUT, json.dumps(record).encode())
            producer.poll(0)
        except Exception as e:
            log.warning("Produce error: %s", e)

    consumer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    main()
