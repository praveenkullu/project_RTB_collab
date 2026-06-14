"""
PyFlink job: Fraud Feature Extraction
Consumes from 'click-events' topic and computes:
  - click_freq_ip_1min:            Click count per IP in 1-minute sliding window
  - click_freq_ip_10min:           Click count per IP in 10-minute sliding window
  - unique_apps_ip_5min:           Distinct app count per IP in 5-minute window
  - click_download_ratio_channel:  is_attributed ratio per channel in 1-hour window

Writes features to Redis and forwards enriched records to 'enriched-click-events' topic.
"""

import json
import logging
import os
import time
from typing import Iterable, Set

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
    ProcessWindowFunction,
    RuntimeContext,
    MapFunction,
)
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream.window import SlidingEventTimeWindows, TumblingEventTimeWindows


class WallClockTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return int(time.time() * 1000)

log = logging.getLogger("fraud-feature-job")

KAFKA_BROKERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_HOST    = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT    = int(os.environ.get("REDIS_PORT", "6379"))
TTL_SHORT     = int(os.environ.get("REDIS_TTL_SHORT", "900"))   # 15 min
TTL_LONG      = int(os.environ.get("REDIS_TTL_LONG", "7200"))   # 2 hr

TOPIC_IN      = "click-events"
TOPIC_OUT     = "enriched-click-events"


# ─── Count aggregation ────────────────────────────────────────────────────────

class CountAgg(AggregateFunction):
    def create_accumulator(self):
        return 0

    def add(self, value, acc):
        return acc + 1

    def get_result(self, acc):
        return acc

    def merge(self, a, b):
        return a + b


class CountWindowProcess(ProcessWindowFunction):
    def process(self, key, context, elements, count):
        yield key, count


# ─── Unique app count aggregation ────────────────────────────────────────────

class UniqueAppAgg(AggregateFunction):
    def create_accumulator(self):
        return set()

    def add(self, value, acc: set):
        acc.add(value.get("app", ""))
        return acc

    def get_result(self, acc: set):
        return len(acc)

    def merge(self, a: set, b: set):
        return a | b


class UniqueAppWindowProcess(ProcessWindowFunction):
    def process(self, key, context, elements, count):
        yield key, count


# ─── Click-to-download ratio aggregation ─────────────────────────────────────

class ClickDownloadAgg(AggregateFunction):
    def create_accumulator(self):
        return {"clicks": 0, "downloads": 0}

    def add(self, value, acc):
        acc["clicks"] += 1
        acc["downloads"] += int(value.get("is_attributed", "0") or "0")
        return acc

    def get_result(self, acc):
        ratio = acc["downloads"] / acc["clicks"] if acc["clicks"] > 0 else 0.0
        return ratio

    def merge(self, a, b):
        return {
            "clicks": a["clicks"] + b["clicks"],
            "downloads": a["downloads"] + b["downloads"],
        }


class ClickDownloadWindowProcess(ProcessWindowFunction):
    def process(self, key, context, elements, ratio):
        yield key, ratio


# ─── Redis writers ────────────────────────────────────────────────────────────

def _make_redis():
    import redis as redis_lib
    return redis_lib.Redis(host=REDIS_HOST, port=REDIS_PORT,
                           decode_responses=True, socket_timeout=2)


def write_click_freq_1m(kv):
    ip, count = kv
    try:
        _make_redis().set(f"fraud:clickfreq1m:ip:{ip}", str(count), ex=TTL_SHORT)
    except Exception:
        pass
    return kv


def write_click_freq_10m(kv):
    ip, count = kv
    try:
        _make_redis().set(f"fraud:clickfreq10m:ip:{ip}", str(count), ex=TTL_SHORT)
    except Exception:
        pass
    return kv


def write_unique_apps(kv):
    ip, count = kv
    try:
        _make_redis().set(f"fraud:uniqueapps5m:ip:{ip}", str(count), ex=TTL_SHORT)
    except Exception:
        pass
    return kv


def write_click_download_ratio(kv):
    channel, ratio = kv
    try:
        _make_redis().set(f"fraud:dlratio1h:ch:{channel}", str(ratio), ex=TTL_LONG)
    except Exception:
        pass
    return kv


# ─── Enrichment: attach Redis features to each event ─────────────────────────

class EnrichWithFeatures(MapFunction):
    def open(self, runtime_context: RuntimeContext):
        self._redis = _make_redis()

    def map(self, record: dict) -> dict:
        ip = record.get("ip", "")
        channel = record.get("channel", "")
        try:
            record["click_freq_1m"]  = float(self._redis.get(f"fraud:clickfreq1m:ip:{ip}") or 0)
            record["click_freq_10m"] = float(self._redis.get(f"fraud:clickfreq10m:ip:{ip}") or 0)
            record["unique_apps_5m"] = float(self._redis.get(f"fraud:uniqueapps5m:ip:{ip}") or 0)
            record["dl_ratio_1h"]    = float(self._redis.get(f"fraud:dlratio1h:ch:{channel}") or 0)
        except Exception:
            record.setdefault("click_freq_1m", 0.0)
            record.setdefault("click_freq_10m", 0.0)
            record.setdefault("unique_apps_5m", 0.0)
            record.setdefault("dl_ratio_1h", 0.0)
        return record


# ─── Main job ─────────────────────────────────────────────────────────────────

def build_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)
    env.enable_checkpointing(30_000)

    consumer = FlinkKafkaConsumer(
        topics=TOPIC_IN,
        deserialization_schema=SimpleStringSchema(),
        properties={
            "bootstrap.servers": KAFKA_BROKERS,
            "group.id": "fraud-feature-job",
            "auto.offset.reset": "latest",
        },
    )
    consumer.set_start_from_latest()

    stream = (
        env.add_source(consumer, source_name="kafka-click-events")
        .map(lambda s: json.loads(s), output_type=Types.MAP(Types.STRING(), Types.STRING()))
        .assign_timestamps_and_watermarks(
            WatermarkStrategy
            .for_bounded_out_of_orderness(Duration.of_seconds(10))
            .with_timestamp_assigner(WallClockTimestampAssigner())
        )
    )

    # ── Click frequency per IP: 1-min sliding window (30s slide) ─────────────
    (
        stream
        .key_by(lambda r: r.get("ip", "unknown"))
        .window(SlidingEventTimeWindows.of(Time.minutes(1), Time.seconds(30)))
        .aggregate(CountAgg(), CountWindowProcess())
        .map(write_click_freq_1m)
    )

    # ── Click frequency per IP: 10-min sliding window (1-min slide) ──────────
    (
        stream
        .key_by(lambda r: r.get("ip", "unknown"))
        .window(SlidingEventTimeWindows.of(Time.minutes(10), Time.minutes(1)))
        .aggregate(CountAgg(), CountWindowProcess())
        .map(write_click_freq_10m)
    )

    # ── Unique apps per IP: 5-min tumbling window ─────────────────────────────
    (
        stream
        .key_by(lambda r: r.get("ip", "unknown"))
        .window(TumblingEventTimeWindows.of(Time.minutes(5)))
        .aggregate(UniqueAppAgg(), UniqueAppWindowProcess())
        .map(write_unique_apps)
    )

    # ── Click-to-download ratio per channel: 1-hour tumbling window ──────────
    (
        stream
        .key_by(lambda r: r.get("channel", "unknown"))
        .window(TumblingEventTimeWindows.of(Time.hours(1)))
        .aggregate(ClickDownloadAgg(), ClickDownloadWindowProcess())
        .map(write_click_download_ratio)
    )

    # ── Enriched stream to output topic ──────────────────────────────────────
    enriched = stream.map(EnrichWithFeatures())
    producer = FlinkKafkaProducer(
        topic=TOPIC_OUT,
        serialization_schema=SimpleStringSchema(),
        producer_config={"bootstrap.servers": KAFKA_BROKERS, "acks": "1"},
    )
    enriched.map(json.dumps).add_sink(producer)

    return env


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    env = build_job()
    env.execute("Fraud Feature Extraction Job")
