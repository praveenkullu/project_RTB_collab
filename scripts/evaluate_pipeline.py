"""
End-to-end pipeline evaluation script.
Queries PostgreSQL for bid decisions, computes final metrics, outputs markdown report.

Prerequisites:
  - Full pipeline has been running and bid_logs table has records
  - Ground truth data available (avazu/train.csv for CTR, talkingdata/train.csv for fraud)

Usage:
  python scripts/evaluate_pipeline.py [--hours 1] [--output docs/evaluation.md]
"""

import argparse
import logging
import os

import asyncpg
import asyncio
import pandas as pd
import numpy as np
from sklearn.metrics import roc_auc_score, average_precision_score, f1_score

log = logging.getLogger("evaluate-pipeline")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

POSTGRES_DSN = (
    f"postgresql://{os.environ.get('POSTGRES_USER', 'rtb')}"
    f":{os.environ.get('POSTGRES_PASSWORD', 'rtb_password')}"
    f"@{os.environ.get('POSTGRES_HOST', 'localhost')}"
    f":{os.environ.get('POSTGRES_PORT', '5432')}"
    f"/{os.environ.get('POSTGRES_DB', 'rtb')}"
)


async def fetch_bid_logs(hours: int) -> pd.DataFrame:
    conn = await asyncpg.connect(POSTGRES_DSN)
    rows = await conn.fetch(
        f"""
        SELECT request_id, ip, app_id, ctr_score, fraud_score, decision,
               reason, bid_price, latency_ms, timestamp
        FROM bid_logs
        WHERE timestamp > NOW() - INTERVAL '{hours} hours'
        ORDER BY timestamp
        """
    )
    await conn.close()
    return pd.DataFrame([dict(r) for r in rows])


async def fetch_fraud_alerts(hours: int) -> pd.DataFrame:
    conn = await asyncpg.connect(POSTGRES_DSN)
    rows = await conn.fetch(
        f"""
        SELECT ip, fraud_score, layer, timestamp
        FROM fraud_alerts
        WHERE timestamp > NOW() - INTERVAL '{hours} hours'
        """
    )
    await conn.close()
    return pd.DataFrame([dict(r) for r in rows])


def compute_metrics(df: pd.DataFrame) -> dict:
    total     = len(df)
    bids      = (df["decision"] == "bid").sum()
    no_bids   = (df["decision"] == "no-bid").sum()
    fraud_rej = (df["decision"] == "fraud-reject").sum()

    return {
        "total_decisions":    int(total),
        "bid_count":          int(bids),
        "no_bid_count":       int(no_bids),
        "fraud_reject_count": int(fraud_rej),
        "bid_rate":           float(bids / total) if total > 0 else 0.0,
        "fraud_reject_rate":  float(fraud_rej / total) if total > 0 else 0.0,
        "avg_ctr_score":      float(df["ctr_score"].dropna().mean()) if total > 0 else 0.0,
        "avg_fraud_score":    float(df["fraud_score"].dropna().mean()) if total > 0 else 0.0,
        "avg_bid_price":      float(df.loc[df["decision"] == "bid", "bid_price"].dropna().mean()) if bids > 0 else 0.0,
        "p50_latency_ms":     float(df["latency_ms"].dropna().quantile(0.50)) if total > 0 else 0.0,
        "p95_latency_ms":     float(df["latency_ms"].dropna().quantile(0.95)) if total > 0 else 0.0,
        "p99_latency_ms":     float(df["latency_ms"].dropna().quantile(0.99)) if total > 0 else 0.0,
    }


def write_report(metrics: dict, output_path: str, hours: int):
    m = metrics
    lines = [
        "# RTB Pipeline — End-to-End Evaluation Report",
        "",
        f"**Evaluation window:** last {hours} hour(s)",
        "",
        "## Throughput",
        "",
        f"| Metric             | Value                |",
        f"|--------------------|----------------------|",
        f"| Total Decisions    | {m['total_decisions']:,} |",
        f"| Bid Rate           | {m['bid_rate']:.2%} |",
        f"| Fraud Reject Rate  | {m['fraud_reject_rate']:.2%} |",
        f"| Avg CTR Score      | {m['avg_ctr_score']:.4f} |",
        f"| Avg Fraud Score    | {m['avg_fraud_score']:.4f} |",
        f"| Avg Bid Price      | ${m['avg_bid_price']:.4f} |",
        "",
        "## Latency",
        "",
        f"| Percentile | Latency (ms) |",
        f"|------------|--------------|",
        f"| P50        | {m['p50_latency_ms']:.1f} |",
        f"| P95        | {m['p95_latency_ms']:.1f} |",
        f"| P99        | {m['p99_latency_ms']:.1f} |",
        "",
        "## Decision Breakdown",
        "",
        f"| Decision       | Count    |",
        f"|----------------|----------|",
        f"| bid            | {m['bid_count']:,} |",
        f"| no-bid         | {m['no_bid_count']:,} |",
        f"| fraud-reject   | {m['fraud_reject_count']:,} |",
        "",
        "## Notes",
        "- CTR model offline metrics: see ml/models/evaluation_report.md",
        "- Fraud model offline metrics: see ml/models/evaluation_report.md",
        "- For ground-truth fraud evaluation, join bid_logs with TalkingData is_attributed labels by IP+time",
    ]

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        f.write("\n".join(lines))
    log.info("Saved evaluation report -> %s", output_path)


async def main_async(hours: int, output: str):
    log.info("Fetching bid logs for last %d hour(s)...", hours)
    df = await fetch_bid_logs(hours)

    if df.empty:
        log.warning("No bid logs found. Has the pipeline been running?")
        return

    log.info("Fetched %d bid decisions.", len(df))
    metrics = compute_metrics(df)

    for k, v in metrics.items():
        log.info("  %-25s = %s", k, v)

    write_report(metrics, output, hours)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--hours",  type=int, default=1)
    parser.add_argument("--output", default=os.path.join(ROOT_DIR, "docs", "evaluation.md"))
    args = parser.parse_args()
    asyncio.run(main_async(args.hours, args.output))


if __name__ == "__main__":
    main()
