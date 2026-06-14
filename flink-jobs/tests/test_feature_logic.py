"""
Unit tests for Flink feature computation logic.
Tests the aggregation and window functions in isolation (no Flink runtime needed).
"""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


class TestCTRAggregateFunction:
    """Test CTR aggregation logic without Flink."""

    def _make_agg(self):
        from ctr_feature_job import CTRAggregateFunction
        return CTRAggregateFunction()

    def test_empty_accumulator(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        assert acc == {"impressions": 0, "clicks": 0}

    def test_add_impression_no_click(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        acc = agg.add({"click": "0"}, acc)
        assert acc["impressions"] == 1
        assert acc["clicks"] == 0

    def test_add_click(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        acc = agg.add({"click": "1"}, acc)
        assert acc["clicks"] == 1

    def test_ctr_result(self):
        agg = self._make_agg()
        acc = {"impressions": 100, "clicks": 5}
        result = agg.get_result(acc)
        assert abs(result["ctr"] - 0.05) < 1e-9

    def test_ctr_zero_impressions(self):
        agg = self._make_agg()
        acc = {"impressions": 0, "clicks": 0}
        result = agg.get_result(acc)
        assert result["ctr"] == 0.0

    def test_merge(self):
        agg = self._make_agg()
        a = {"impressions": 10, "clicks": 2}
        b = {"impressions": 20, "clicks": 3}
        merged = agg.merge(a, b)
        assert merged["impressions"] == 30
        assert merged["clicks"] == 5


class TestUniqueAppAgg:
    """Test unique app count aggregation."""

    def _make_agg(self):
        from fraud_feature_job import UniqueAppAgg
        return UniqueAppAgg()

    def test_single_app(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        acc = agg.add({"app": "app1"}, acc)
        assert agg.get_result(acc) == 1

    def test_duplicate_apps_counted_once(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        for _ in range(5):
            acc = agg.add({"app": "app1"}, acc)
        assert agg.get_result(acc) == 1

    def test_multiple_unique_apps(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        for i in range(3):
            acc = agg.add({"app": f"app{i}"}, acc)
        assert agg.get_result(acc) == 3

    def test_merge(self):
        agg = self._make_agg()
        a = {"app1", "app2"}
        b = {"app2", "app3"}
        merged = agg.merge(a, b)
        assert len(merged) == 3


class TestClickDownloadAgg:
    """Test click-to-download ratio aggregation."""

    def _make_agg(self):
        from fraud_feature_job import ClickDownloadAgg
        return ClickDownloadAgg()

    def test_zero_ratio(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        for _ in range(10):
            acc = agg.add({"is_attributed": "0"}, acc)
        ratio = agg.get_result(acc)
        assert ratio == 0.0

    def test_full_ratio(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        for _ in range(5):
            acc = agg.add({"is_attributed": "1"}, acc)
        ratio = agg.get_result(acc)
        assert abs(ratio - 1.0) < 1e-9

    def test_partial_ratio(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        for _ in range(8):
            acc = agg.add({"is_attributed": "0"}, acc)
        for _ in range(2):
            acc = agg.add({"is_attributed": "1"}, acc)
        ratio = agg.get_result(acc)
        assert abs(ratio - 0.2) < 1e-9

    def test_empty_accumulator_ratio(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        assert agg.get_result(acc) == 0.0


class TestCountAgg:
    """Test simple count aggregation."""

    def _make_agg(self):
        from fraud_feature_job import CountAgg
        return CountAgg()

    def test_count(self):
        agg = self._make_agg()
        acc = agg.create_accumulator()
        for i in range(7):
            acc = agg.add({}, acc)
        assert agg.get_result(acc) == 7

    def test_merge(self):
        agg = self._make_agg()
        assert agg.merge(3, 4) == 7
