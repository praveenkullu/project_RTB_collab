"""Unit tests for bid decision logic — no I/O required."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from decision_logic import make_bid_decision, Decision


class TestMakeBidDecision:
    def test_clean_bid_placed(self):
        result = make_bid_decision(0.1, 0.1, False)
        assert result.decision == Decision.BID
        assert result.bid_price > 0

    def test_fraud_flag_rejects(self):
        result = make_bid_decision(0.5, 0.3, True)
        assert result.decision == Decision.FRAUD_REJECT
        assert result.bid_price == 0.0

    def test_high_fraud_score_rejects(self):
        result = make_bid_decision(0.5, 0.9, False, fraud_threshold=0.7)
        assert result.decision == Decision.FRAUD_REJECT

    def test_exactly_at_fraud_threshold_rejects(self):
        result = make_bid_decision(0.5, 0.7, False, fraud_threshold=0.7)
        assert result.decision == Decision.FRAUD_REJECT

    def test_below_fraud_threshold_not_rejected(self):
        result = make_bid_decision(0.1, 0.69, False, fraud_threshold=0.7)
        assert result.decision != Decision.FRAUD_REJECT

    def test_low_ctr_no_bid(self):
        result = make_bid_decision(0.001, 0.0, False, min_ctr=0.01)
        assert result.decision == Decision.NO_BID
        assert "ctr_score" in result.reason

    def test_bid_price_formula(self):
        # bid_price = base_cpm * ctr * (1 - fraud)
        result = make_bid_decision(0.1, 0.2, False, base_cpm=2.0)
        expected = 2.0 * 0.1 * 0.8
        assert abs(result.bid_price - expected) < 0.001

    def test_bid_price_below_min_no_bid(self):
        result = make_bid_decision(0.01, 0.0, False, base_cpm=2.0, min_bid_price=1.0)
        assert result.decision == Decision.NO_BID

    def test_zero_ctr_no_bid(self):
        result = make_bid_decision(0.0, 0.0, False)
        assert result.decision == Decision.NO_BID

    def test_nan_ctr_handled(self):
        result = make_bid_decision(None, None, False)
        assert result.decision in (Decision.NO_BID, Decision.FRAUD_REJECT)

    def test_fraud_checked_before_ctr(self):
        # Even if CTR is high, fraud should reject first
        result = make_bid_decision(0.9, 0.0, True)
        assert result.decision == Decision.FRAUD_REJECT

    def test_both_scores_at_boundary(self):
        result = make_bid_decision(0.01, 0.0, False, min_ctr=0.01, base_cpm=2.0, min_bid_price=0.01)
        # bid_price = 2.0 * 0.01 * 1.0 = 0.02 >= 0.01 → BID
        assert result.decision == Decision.BID
