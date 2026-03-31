"""
Layer 1: Rule-based fraud pre-filters.
Fetches real-time features from Redis to apply configurable thresholds.
"""

import logging
import os
from dataclasses import dataclass, field
from typing import Optional

import redis

log = logging.getLogger("fraud-rules")

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))

MAX_CLICKS_PER_MINUTE  = int(os.environ.get("MAX_CLICKS_PER_MINUTE", "100"))
MAX_UNIQUE_DEVICES_IP  = int(os.environ.get("MAX_UNIQUE_DEVICES_IP", "20"))
MAX_UNIQUE_APPS_IP_5M  = int(os.environ.get("MAX_UNIQUE_APPS_IP_5M", "30"))


@dataclass
class RuleResult:
    is_fraud:     bool
    score:        float               # 0.0 = clean, 1.0 = definite fraud
    triggered:    list[str] = field(default_factory=list)
    reason:       str = ""


class RuleEngine:
    def __init__(self, redis_client: Optional[redis.Redis] = None):
        if redis_client is not None:
            self._redis = redis_client
        else:
            self._redis = redis.Redis(
                host=REDIS_HOST, port=REDIS_PORT,
                decode_responses=True,
                socket_connect_timeout=1,
                socket_timeout=0.05,
            )

    def _get_float(self, key: str, default: float = 0.0) -> float:
        try:
            val = self._redis.get(key)
            return float(val) if val is not None else default
        except Exception:
            return default

    def _is_blacklisted(self, ip: str) -> bool:
        try:
            return bool(self._redis.sismember("fraud:blacklist", ip))
        except Exception:
            return False

    def evaluate(self, ip: str, channel: str = "", device_id: str = "") -> RuleResult:
        """
        Apply all rule layers. Returns RuleResult with triggered rules and score.
        Score is 1.0 if any hard rule fires, otherwise proportional to soft rules.
        """
        triggered = []

        # Hard rule: IP blacklist
        if ip and self._is_blacklisted(ip):
            return RuleResult(
                is_fraud=True, score=1.0,
                triggered=["ip_blacklisted"],
                reason=f"IP {ip} is in blacklist",
            )

        # Hard rule: click frequency > threshold per minute
        click_freq_1m = self._get_float(f"fraud:clickfreq1m:ip:{ip}")
        if click_freq_1m > MAX_CLICKS_PER_MINUTE:
            triggered.append("high_click_freq_1m")

        # Soft rule: unique apps per IP in 5 minutes
        unique_apps_5m = self._get_float(f"fraud:uniqueapps5m:ip:{ip}")
        if unique_apps_5m > MAX_UNIQUE_APPS_IP_5M:
            triggered.append("high_unique_apps_5m")

        # Soft rule: click frequency > 50/min (warning threshold)
        if click_freq_1m > MAX_CLICKS_PER_MINUTE * 0.5:
            triggered.append("elevated_click_freq_1m")

        if not triggered:
            return RuleResult(is_fraud=False, score=0.0)

        # Hard violations = score 1.0; soft = proportional
        hard = {"high_click_freq_1m"}
        hard_fired = bool(set(triggered) & hard)
        score = 1.0 if hard_fired else min(0.8, len(triggered) * 0.3)
        reason = ", ".join(triggered)

        return RuleResult(
            is_fraud=hard_fired,
            score=score,
            triggered=triggered,
            reason=reason,
        )
