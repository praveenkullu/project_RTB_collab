"""
Pure bid decision logic — no I/O, fully unit-testable.
"""

import os
from dataclasses import dataclass
from enum import Enum


class Decision(str, Enum):
    BID          = "bid"
    NO_BID       = "no-bid"
    FRAUD_REJECT = "fraud-reject"


@dataclass
class BidDecision:
    decision:    Decision
    bid_price:   float
    ctr_score:   float
    fraud_score: float
    reason:      str


FRAUD_THRESHOLD  = float(os.environ.get("FRAUD_SCORE_THRESHOLD", "0.7"))
MIN_CTR          = float(os.environ.get("MIN_CTR_THRESHOLD", "0.01"))
BASE_CPM         = float(os.environ.get("BASE_CPM", "2.0"))
MIN_BID_PRICE    = float(os.environ.get("MIN_BID_PRICE", "0.1"))


def make_bid_decision(
    ctr_score:       float,
    fraud_score:     float,
    is_fraud:        bool,
    fraud_threshold: float = FRAUD_THRESHOLD,
    min_ctr:         float = MIN_CTR,
    base_cpm:        float = BASE_CPM,
    min_bid_price:   float = MIN_BID_PRICE,
) -> BidDecision:
    """
    Combine CTR and fraud scores into a final bid/no-bid decision.

    Rules (applied in order):
    1. If is_fraud or fraud_score >= fraud_threshold → fraud-reject
    2. If ctr_score < min_ctr → no-bid (too low probability of click)
    3. Compute bid_price = base_cpm * ctr_score * (1 - fraud_score)
    4. If bid_price < min_bid_price → no-bid (not worth spending)
    5. Otherwise → bid

    Args:
        ctr_score:       Predicted click-through rate [0, 1]
        fraud_score:     Ensemble fraud probability [0, 1]
        is_fraud:        Hard fraud flag from fraud service
        fraud_threshold: Score above which we reject
        min_ctr:         Minimum CTR to place a bid
        base_cpm:        Base cost per 1000 impressions (USD)
        min_bid_price:   Minimum viable bid price

    Returns:
        BidDecision with decision, price, and reason.
    """
    # Guard NaN/None
    ctr_score   = max(0.0, min(1.0, float(ctr_score   or 0.0)))
    fraud_score = max(0.0, min(1.0, float(fraud_score  or 0.0)))

    # Rule 1: Fraud reject
    if is_fraud or fraud_score >= fraud_threshold:
        return BidDecision(
            decision=Decision.FRAUD_REJECT,
            bid_price=0.0,
            ctr_score=ctr_score,
            fraud_score=fraud_score,
            reason=f"fraud_score={fraud_score:.3f} threshold={fraud_threshold}",
        )

    # Rule 2: CTR too low
    if ctr_score < min_ctr:
        return BidDecision(
            decision=Decision.NO_BID,
            bid_price=0.0,
            ctr_score=ctr_score,
            fraud_score=fraud_score,
            reason=f"ctr_score={ctr_score:.4f} below min_ctr={min_ctr}",
        )

    # Rule 3 & 4: Compute price
    bid_price = base_cpm * ctr_score * (1.0 - fraud_score)
    if bid_price < min_bid_price:
        return BidDecision(
            decision=Decision.NO_BID,
            bid_price=bid_price,
            ctr_score=ctr_score,
            fraud_score=fraud_score,
            reason=f"bid_price={bid_price:.4f} below min={min_bid_price}",
        )

    return BidDecision(
        decision=Decision.BID,
        bid_price=round(bid_price, 4),
        ctr_score=ctr_score,
        fraud_score=fraud_score,
        reason="ok",
    )
