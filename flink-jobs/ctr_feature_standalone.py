"""
Standalone CTR feature extractor — no JVM/Flink required.
Replaces ctr_feature_job.py when PyFlink crashes due to memory pressure.

Consumes from 'bid-requests', updates Redis feature counters, publishes
enriched records to 'enriched-bid-requests'. Uses Redis counters with TTL
as an approximation of the Flink sliding windows.

Redis keys written (same schema as Flink job):
  ctr:app:{app_id}          — rolling CTR, 2h TTL
  imp:app:{app_id}          — rolling impression count, 2h TTL
  imp:device:{device_type}  — rolling impression count, 2h TTL
  lastclick:ip:{ip}         — epoch of last click for IP, 2h TTL
"""

import json
import logging
import os
import time

import redis as redis_lib
from confluent_kafka import Consumer, Producer, KafkaError

log = logging.getLogger("ctr-feature-standalone")

KAFKA_BROKERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_HOST    = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT    = int(os.environ.get("REDIS_PORT", "6379"))
TTL_LONG      = int(os.environ.get("REDIS_TTL_LONG", "7200"))

TOPIC_IN  = "bid-requests"
TOPIC_OUT = "enriched-bid-requests"


def main():
    r = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT,
                        decode_responses=True, socket_timeout=2)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id": "ctr-feature-standalone",
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    producer = Producer({
        "bootstrap.servers": KAFKA_BROKERS,
        "acks": "1",
    })

    consumer.subscribe([TOPIC_IN])
    log.info("CTR feature standalone started — consuming %s → %s", TOPIC_IN, TOPIC_OUT)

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

        app_id      = record.get("app_id", "unknown")
        device_type = record.get("device_type", "unknown")
        device_ip   = record.get("device_ip", "")
        is_click    = int(record.get("click", "0") or "0")

        try:
            pipe = r.pipeline(transaction=False)
            # Impression counter for app
            imp_key = f"imp:app:{app_id}"
            pipe.incr(imp_key)
            pipe.expire(imp_key, TTL_LONG)

            # Click counter for app
            click_key = f"clicks:app:{app_id}"
            if is_click:
                pipe.incr(click_key)
                pipe.expire(click_key, TTL_LONG)
                if device_ip:
                    pipe.set(f"lastclick:ip:{device_ip}", str(time.time()), ex=TTL_LONG)

            # Impression counter for device type
            dev_key = f"imp:device:{device_type}"
            pipe.incr(dev_key)
            pipe.expire(dev_key, TTL_LONG)

            pipe.execute()

            # Compute and cache CTR
            imp_count   = int(r.get(f"imp:app:{app_id}") or 0)
            click_count = int(r.get(f"clicks:app:{app_id}") or 0)
            ctr = click_count / imp_count if imp_count > 0 else 0.0
            r.set(f"ctr:app:{app_id}", str(ctr), ex=TTL_LONG)

            # Time since last click for IP
            if device_ip:
                last_ts = r.get(f"lastclick:ip:{device_ip}")
                record["time_since_last_click"] = (time.time() - float(last_ts)) if last_ts else -1.0
            else:
                record["time_since_last_click"] = -1.0

        except Exception as e:
            log.warning("Redis error: %s", e)
            record.setdefault("time_since_last_click", -1.0)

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
