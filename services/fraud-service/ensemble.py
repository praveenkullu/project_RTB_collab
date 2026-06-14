"""
Weighted ensemble combining scores from all three fraud detection layers.
"""

import os
from dataclasses import dataclass

WEIGHT_RULES      = float(os.environ.get("FRAUD_WEIGHT_RULES", "0.4"))
WEIGHT_ANOMALY    = float(os.environ.get("FRAUD_WEIGHT_ANOMALY", "0.25"))
WEIGHT_SUPERVISED = float(os.environ.get("FRAUD_WEIGHT_SUPERVISED", "0.35"))


@dataclass
class EnsembleResult:
    final_score:    float
    rule_score:     float
    anomaly_score:  float
    supervised_score: float
    is_fraud:       bool
    reason:         str


def combine(
    rule_score:       float,
    anomaly_score:    float,
    supervised_score: float,
    fraud_threshold:  float = 0.7,
    rule_reason:      str = "",
) -> EnsembleResult:
    """
    Combine three layer scores into a final fraud score.

    Args:
        rule_score:        0.0–1.0 from Layer 1 (rules)
        anomaly_score:     0.0–1.0 from Layer 2 (Isolation Forest)
        supervised_score:  0.0–1.0 from Layer 3 (LightGBM)
        fraud_threshold:   threshold above which is_fraud=True
        rule_reason:       human-readable rule triggers

    Returns:
        EnsembleResult with final_score and is_fraud flag.
    """
    final_score = (
        WEIGHT_RULES      * rule_score
        + WEIGHT_ANOMALY  * anomaly_score
        + WEIGHT_SUPERVISED * supervised_score
    )
    final_score = min(1.0, max(0.0, final_score))

    # Hard rule: if rules fired at 1.0, always flag regardless of threshold
    is_fraud = (final_score >= fraud_threshold) or (rule_score >= 1.0)

    parts = []
    if rule_score >= 1.0:
        parts.append(f"rules({rule_reason})")
    if anomaly_score >= 0.7:
        parts.append("isolation_forest")
    if supervised_score >= 0.7:
        parts.append("lightgbm")
    reason = "+".join(parts) if parts else "ensemble_score"

    return EnsembleResult(
        final_score=round(final_score, 4),
        rule_score=rule_score,
        anomaly_score=anomaly_score,
        supervised_score=supervised_score,
        is_fraud=is_fraud,
        reason=reason,
    )
