# RTB Pipeline — End-to-End Evaluation Report

**Evaluation window:** last 1 hour(s)

## Throughput

| Metric             | Value                |
|--------------------|----------------------|
| Total Decisions    | 61,521 |
| Bid Rate           | 85.17% |
| Fraud Reject Rate  | 0.00% |
| Avg CTR Score      | 0.1673 |
| Avg Fraud Score    | 0.1249 |
| Avg Bid Price      | $0.3338 |

## Latency

| Percentile | Latency (ms) |
|------------|--------------|
| P50        | 51.0 |
| P95        | 94.0 |
| P99        | 117.0 |

## Decision Breakdown

| Decision       | Count    |
|----------------|----------|
| bid            | 52,397 |
| no-bid         | 9,124 |
| fraud-reject   | 0 |

## Notes
- CTR model offline metrics: see ml/models/evaluation_report.md
- Fraud model offline metrics: see ml/models/evaluation_report.md
- For ground-truth fraud evaluation, join bid_logs with TalkingData is_attributed labels by IP+time