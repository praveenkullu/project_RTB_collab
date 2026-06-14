"""
PyFlink job: CTR Feature Extraction
Consumes from 'bid-requests' topic and computes:
  - ctr_per_app_1h:            CTR per app_id over 1-hour sliding window (5-min slide)
  - impressions_per_device_1h: Impression count per device_type over 1-hour tumbling window
  - time_since_last_click_ip:  Seconds since last click for each device_ip

Writes features to Redis and forwards enriched records to 'enriched-bid-requests' topic.
"""

import json
import logging
import os
import time
from typing import Iterable

from pyflink.common import WatermarkStrategy, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Duration, Time
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    FlinkKafkaConsumer,
    FlinkKafkaProducer,
)
from pyflink.datastream.functions import (
    AggregateFunction,
    KeyedProcessFunction,
    ProcessWindowFunction,
    RuntimeContext,
)
from pyflink.common.watermark_strategy import TimestampAssigner


class WallClockTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return int(time.time() * 1000)
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.window import SlidingEventTimeWindows, TumblingEventTimeWindows

import redis_sink

log = logging.getLogger("ctr-feature-job")

KAFKA_BROKERS    = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_HOST       = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT       = int(os.environ.get("REDIS_PORT", "6379"))
TTL_LONG         = int(os.environ.get("REDIS_TTL_LONG", "7200"))
TTL_SHORT        = int(os.environ.get("REDIS_TTL_SHORT", "900"))

TOPIC_IN         = "bid-requests"
TOPIC_OUT        = "enriched-bid-requests"


# ─── Aggregation: CTR per app in sliding window ───────────────────────────────

class CTRAggregateFunction(AggregateFunction):
    """Accumulate (impressions, clicks) per app_id."""

    def create_accumulator(self):
        return {"impressions": 0, "clicks": 0}

    def add(self, value, accumulator):
        accumulator["impressions"] += 1
        accumulator["clicks"] += int(value.get("click", "0") or "0")
        return accumulator

    def get_result(self, accumulator):
        imps = accumulator["impressions"]
        clicks = accumulator["clicks"]
        ctr = clicks / imps if imps > 0 else 0.0
        return {"impressions": imps, "clicks": clicks, "ctr": ctr}

    def merge(self, acc_a, acc_b):
        return {
            "impressions": acc_a["impressions"] + acc_b["impressions"],
            "clicks": acc_a["clicks"] + acc_b["clicks"],
        }


class CTRWindowProcess(ProcessWindowFunction):
    """Emit (app_id, ctr_result) for each window."""

    def process(self, key, context, elements, agg_result):
        yield key, agg_result


# ─── Process function: time since last click per IP ───────────────────────────

class LastClickStateFunction(KeyedProcessFunction):
    """Track last click timestamp per IP; emit time_since_last_click."""

    def open(self, runtime_context: RuntimeContext):
        self._last_click_state = runtime_context.get_state(
            ValueStateDescriptor("last_click_ts", Types.FLOAT())
        )
        import redis as redis_lib
        self._redis = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT,
                                      decode_responses=True, socket_timeout=2)

    def process_element(self, record, ctx: KeyedProcessFunction.Context):
        now_ts = time.time()
        last_ts = self._last_click_state.value()

        if record.get("click") == "1":
            self._last_click_state.update(now_ts)

        time_since = (now_ts - last_ts) if last_ts else -1.0
        ip = record.get("device_ip", "")
        if ip:
            try:
                self._redis.set(f"lastclick:ip:{ip}", str(time_since), ex=TTL_LONG)
            except Exception:
                pass

        record["time_since_last_click"] = time_since
        yield record


# ─── Redis sink function for CTR features ─────────────────────────────────────

class CTRRedisWriter:
    """Write CTR window results to Redis."""

    def __init__(self):
        self._redis = None

    def open(self):
        import redis as redis_lib
        self._redis = redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT,
                                      decode_responses=True, socket_timeout=2)

    def write_ctr(self, app_id: str, result: dict):
        if self._redis is None:
            self.open()
        try:
            self._redis.set(f"ctr:app:{app_id}", str(result["ctr"]), ex=TTL_LONG)
            self._redis.set(f"imp:app:{app_id}", str(result["impressions"]), ex=TTL_LONG)
        except Exception as e:
            log.warning("Redis write failed for app %s: %s", app_id, e)


# ─── Impressions per device tumbling window ───────────────────────────────────

class ImpressionAgg(AggregateFunction):
    def create_accumulator(self):
        return 0

    def add(self, value, accumulator):
        return accumulator + 1

    def get_result(self, accumulator):
        return accumulator

    def merge(self, a, b):
        return a + b


class ImpressionWindowProcess(ProcessWindowFunction):
    def process(self, key, context, elements, count):
        yield key, count


# ─── Main job ─────────────────────────────────────────────────────────────────

def build_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)
    env.enable_checkpointing(30_000)

    # Kafka source
    consumer = FlinkKafkaConsumer(
        topics=TOPIC_IN,
        deserialization_schema=SimpleStringSchema(),
        properties={
            "bootstrap.servers": KAFKA_BROKERS,
            "group.id": "ctr-feature-job",
            "auto.offset.reset": "latest",
        },
    )
    consumer.set_start_from_latest()

    stream = (
        env.add_source(consumer, source_name="kafka-bid-requests")
        .map(lambda s: json.loads(s), output_type=Types.MAP(Types.STRING(), Types.STRING()))
        .assign_timestamps_and_watermarks(
            WatermarkStrategy
            .for_bounded_out_of_orderness(Duration.of_seconds(10))
            .with_timestamp_assigner(WallClockTimestampAssigner())
        )
    )

    # ── CTR per app: 1-hour sliding window, 5-min slide ──────────────────────
    # Note: CTRRedisWriter must NOT be .open()'d here — the connection cannot be
    # pickled by cloudpickle. Lazy init inside write_ctr() handles this.
    ctr_redis = CTRRedisWriter()

    (
        stream
        .key_by(lambda r: r.get("app_id", "unknown"))
        .window(SlidingEventTimeWindows.of(Time.hours(1), Time.minutes(5)))
        .aggregate(CTRAggregateFunction(), CTRWindowProcess())
        .map(lambda kv: ctr_redis.write_ctr(kv[0], kv[1]) or kv)
    )

    # ── Impressions per device_type: 1-hour tumbling window ──────────────────
    def write_impression(kv):
        import redis as redis_lib, os as _os
        device_type, count = kv
        try:
            r = redis_lib.Redis(host=_os.environ.get("REDIS_HOST", "redis"),
                                port=int(_os.environ.get("REDIS_PORT", "6379")),
                                decode_responses=True, socket_timeout=2)
            r.set(f"imp:device:{device_type}", str(count), ex=TTL_LONG)
        except Exception:
            pass
        return kv

    (
        stream
        .key_by(lambda r: r.get("device_type", "unknown"))
        .window(TumblingEventTimeWindows.of(Time.hours(1)))
        .aggregate(ImpressionAgg(), ImpressionWindowProcess())
        .map(write_impression)
    )

    # ── Time since last click per IP (stateful, per-event) ───────────────────
    enriched_stream = (
        stream
        .key_by(lambda r: r.get("device_ip", "unknown"))
        .process(LastClickStateFunction())
    )

    # Kafka sink — enriched records
    producer = FlinkKafkaProducer(
        topic=TOPIC_OUT,
        serialization_schema=SimpleStringSchema(),
        producer_config={"bootstrap.servers": KAFKA_BROKERS, "acks": "1"},
    )
    enriched_stream.map(json.dumps).add_sink(producer)

    return env


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    env = build_job()
    env.execute("CTR Feature Extraction Job")
