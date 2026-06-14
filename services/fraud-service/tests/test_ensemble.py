"""Unit tests for fraud ensemble logic — no models needed."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ensemble import combine


class TestEnsemble:
    def test_all_zero_scores(self):
        r = combine(0.0, 0.0, 0.0)
        assert r.final_score == 0.0
        assert r.is_fraud is False

    def test_all_max_scores(self):
        r = combine(1.0, 1.0, 1.0)
        assert r.final_score == 1.0
        assert r.is_fraud is True

    def test_hard_rule_forces_fraud(self):
        # Even if anomaly and supervised are low, rule_score=1.0 forces fraud
        r = combine(1.0, 0.0, 0.0)
        assert r.is_fraud is True

    def test_below_threshold_not_fraud(self):
        r = combine(0.1, 0.1, 0.1, fraud_threshold=0.7)
        assert r.is_fraud is False

    def test_weighted_sum_correct(self):
        # 0.4*0.5 + 0.25*0.6 + 0.35*0.8 = 0.2 + 0.15 + 0.28 = 0.63
        r = combine(0.5, 0.6, 0.8, fraud_threshold=0.7)
        assert abs(r.final_score - 0.63) < 0.01
        assert r.is_fraud is False  # 0.63 < 0.7

    def test_score_clamped_to_one(self):
        r = combine(2.0, 2.0, 2.0)
        assert r.final_score <= 1.0

    def test_reason_includes_triggered_layers(self):
        r = combine(1.0, 0.8, 0.8, rule_reason="ip_blacklisted")
        assert "rules" in r.reason

    def test_layer_scores_preserved(self):
        r = combine(0.3, 0.4, 0.5)
        assert r.rule_score == 0.3
        assert r.anomaly_score == 0.4
        assert r.supervised_score == 0.5


class TestRuleEngine:
    def _make_engine(self, redis_data: dict = None):
        from unittest.mock import MagicMock
        from rules import RuleEngine

        mock_redis = MagicMock()
        # Default: return None for all GET calls (no features in Redis)
        mock_redis.get.side_effect = lambda key: redis_data.get(key) if redis_data else None
        mock_redis.sismember.return_value = False
        engine = RuleEngine(redis_client=mock_redis)
        return engine

    def test_clean_ip_no_triggers(self):
        engine = self._make_engine()
        result = engine.evaluate("1.2.3.4")
        assert result.is_fraud is False
        assert result.score == 0.0

    def test_high_click_freq_triggers(self):
        engine = self._make_engine({
            "fraud:clickfreq1m:ip:1.2.3.4": "150"
        })
        result = engine.evaluate("1.2.3.4")
        assert result.is_fraud is True
        assert "high_click_freq_1m" in result.triggered

    def test_blacklisted_ip(self):
        from unittest.mock import MagicMock
        from rules import RuleEngine
        mock_redis = MagicMock()
        mock_redis.sismember.return_value = True
        engine = RuleEngine(redis_client=mock_redis)
        result = engine.evaluate("evil.ip")
        assert result.is_fraud is True
        assert result.score == 1.0
        assert "ip_blacklisted" in result.triggered

    def test_elevated_but_not_hard_threshold(self):
        engine = self._make_engine({
            "fraud:clickfreq1m:ip:1.2.3.4": "60"  # > 50 (soft), < 100 (hard)
        })
        result = engine.evaluate("1.2.3.4")
        assert result.is_fraud is False
        assert result.score > 0.0
