"""
Kafka producer for Avazu CTR dataset -> bid-requests topic.

Usage:
  python avazu_producer.py --file data/avazu/train.csv --rate 1000 --loop
"""

import argparse
import csv
import logging
import os
import sys
import time

from confluent_kafka import Producer

from schemas import BidRequest

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("avazu-producer")


def delivery_report(err, msg):
    if err is not None:
        log.error("Delivery failed for %s: %s", msg.key(), err)


def token_bucket_sleep(rate: int, batch_size: int, elapsed: float):
    """Simple token bucket: sleep to maintain target rate."""
    expected = batch_size / rate
    if elapsed < expected:
        time.sleep(expected - elapsed)


def run(file_path: str, bootstrap_servers: str, topic: str, rate: int, loop: bool):
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "linger.ms": 5,
        "batch.num.messages": 500,
        "compression.type": "snappy",
        "acks": "1",
    }
    producer = Producer(conf)
    log.info("Connected to Kafka at %s, topic=%s, rate=%d msg/s", bootstrap_servers, topic, rate)

    total_sent = 0
    batch_size = max(1, rate // 10)  # flush roughly every 100ms
    run_count = 0

    while True:
        run_count += 1
        log.info("Pass %d: streaming %s", run_count, file_path)

        with open(file_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            batch_start = time.monotonic()
            batch_count = 0

            for row in reader:
                try:
                    msg = BidRequest.from_csv_row(row)
                    producer.produce(
                        topic=topic,
                        key=msg.partition_key(),
                        value=msg.to_json(),
                        on_delivery=delivery_report,
                    )
                    batch_count += 1
                    total_sent += 1

                    if batch_count >= batch_size:
                        producer.flush()
                        elapsed = time.monotonic() - batch_start
                        token_bucket_sleep(rate, batch_count, elapsed)
                        batch_start = time.monotonic()
                        batch_count = 0

                    if total_sent % 10_000 == 0:
                        log.info("Sent %d messages total", total_sent)

                except Exception as e:
                    log.warning("Skipping malformed row: %s", e)
                    continue

            producer.flush()
            log.info("Pass %d complete. Total sent: %d", run_count, total_sent)

        if not loop:
            break

    producer.flush()
    log.info("Producer finished. Total messages sent: %d", total_sent)


def main():
    parser = argparse.ArgumentParser(description="Avazu Kafka producer")
    parser.add_argument("--file", default=os.environ.get("AVAZU_FILE", "data/avazu/train.csv"))
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC_BID_REQUESTS", "bid-requests"))
    parser.add_argument("--rate", type=int, default=int(os.environ.get("PRODUCER_RATE", "1000")),
                        help="Target messages per second")
    parser.add_argument("--loop", action="store_true", help="Loop over file indefinitely")
    args = parser.parse_args()

    if not os.path.exists(args.file):
        log.error("Data file not found: %s", args.file)
        sys.exit(1)

    run(args.file, args.bootstrap_servers, args.topic, args.rate, args.loop)


if __name__ == "__main__":
    main()
