"""
Redis sink utility for Flink jobs.
Provides a batched, pipelined write function to Redis.
"""

import logging
import os
from typing import Iterable, Tuple

import redis

log = logging.getLogger("redis-sink")


def get_redis_client() -> redis.Redis:
    return redis.Redis(
        host=os.environ.get("REDIS_HOST", "redis"),
        port=int(os.environ.get("REDIS_PORT", "6379")),
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=2,
    )


def write_features(
    client: redis.Redis,
    entries: Iterable[Tuple[str, str, int]],
) -> int:
    """
    Batch-write key/value pairs to Redis using a pipeline.

    Args:
        client:  Redis connection.
        entries: Iterable of (key, value, ttl_seconds) tuples.

    Returns:
        Number of keys written.
    """
    count = 0
    pipe = client.pipeline(transaction=False)
    for key, value, ttl in entries:
        pipe.set(key, value, ex=ttl)
        count += 1
        if count % 500 == 0:
            pipe.execute()
            pipe = client.pipeline(transaction=False)
    if count % 500 != 0:
        pipe.execute()
    return count


def add_to_set(client: redis.Redis, key: str, *members: str, ttl: int = 3600) -> None:
    """Add members to a Redis SET and refresh TTL."""
    pipe = client.pipeline(transaction=False)
    pipe.sadd(key, *members)
    pipe.expire(key, ttl)
    pipe.execute()


def increment_counter(client: redis.Redis, key: str, ttl: int) -> int:
    """Increment a counter key and set TTL if key is new."""
    pipe = client.pipeline(transaction=False)
    pipe.incr(key)
    pipe.expire(key, ttl)
    results = pipe.execute()
    return results[0]
