# RTB System - Development Guide

**Last Updated:** 2026-03-30

## Development Workflow Overview

This project is organized in development phases, allowing you to work on each component independently:

**Phase 1:** Infrastructure only (Kafka, Redis, PostgreSQL)
**Phase 2:** Data pipeline (Kafka producers)
**Phase 3:** Feature engineering (Flink jobs)
**Phase 4:** ML training (offline models)
**Phase 5:** ML serving (FastAPI services)
**Phase 6:** Bid decision engine (orchestration)

Each phase builds on the previous. You can develop Phase 2 without Phase 6, for example.

---

## Phase-by-Phase Development

### Phase 1: Infrastructure Only

**Develop/test database schema, Kafka topics, monitoring.**

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

# Start only infra services
docker compose up -d kafka kafka-init redis postgres jobmanager taskmanager prometheus grafana

# Wait for healthy status
sleep 30 && docker compose ps

# Test connectivity
docker compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
docker compose exec redis redis-cli PING
docker compose exec postgres pg_isready -U rtb
```

**Modify database schema:**
```bash
# Edit db/init.sql
vim db/init.sql

# Restart PostgreSQL to apply changes
docker compose restart postgres

# Verify with:
docker compose exec postgres psql -U rtb -d rtb -c "\dt"
```

**Test Kafka topics manually:**
```bash
# Create custom topic
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --topic test-topic \
  --partitions 1 --replication-factor 1

# Produce messages
docker compose exec kafka kafka-console-producer \
  --bootstrap-server kafka:29092 \
  --topic test-topic < /tmp/test_messages.txt

# Consume messages
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic test-topic \
  --from-beginning
```

---

### Phase 2: Data Pipeline (Producers)

**Develop/test Kafka producers that ingest CSV data.**

**Location:** `producers/`

**Files:**
- `schemas.py` — Message schema definitions (Pydantic dataclasses)
- `avazu_producer.py` — Avazu bid request producer
- `talkingdata_producer.py` — TalkingData click event producer
- `tests/test_schemas.py` — Unit tests

**Unit Testing:**

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab/producers

# Install test dependencies
pip install pytest

# Run tests (no Docker needed)
python -m pytest tests/ -v

# Expected output:
# test_schemas.py::test_bid_request_from_csv PASSED
# test_schemas.py::test_click_event_from_csv PASSED
```

**Development Workflow:**

1. **Modify schema:**
   ```python
   # producers/schemas.py
   @dataclass
   class BidRequest:
       # Add new field
       new_field: str = field(default="unknown")

       @classmethod
       def from_csv_row(cls, row: dict) -> "BidRequest":
           # Add field extraction
           new_field=row.get("new_field", "unknown")
   ```

2. **Write test:**
   ```python
   # producers/tests/test_schemas.py
   def test_new_field():
       row = {"new_field": "test_value", ...}
       req = BidRequest.from_csv_row(row)
       assert req.new_field == "test_value"
   ```

3. **Run test:**
   ```bash
   python -m pytest tests/test_schemas.py::test_new_field -v
   ```

4. **Test with Kafka:**
   ```bash
   # Start infra + Kafka
   docker compose up -d kafka kafka-init redis postgres

   # Run producer locally
   cd producers
   python avazu_producer.py \
     --file ../data/avazu/avazu_dev.csv \
     --bootstrap-servers localhost:9092 \
     --topic bid-requests

   # In another terminal, consume and verify
   docker compose exec kafka kafka-console-consumer \
     --bootstrap-server kafka:29092 \
     --topic bid-requests \
     --max-messages 5
   ```

**Common Modifications:**

| Goal | File | Changes |
|------|------|---------|
| Add field to message | `schemas.py` | Add dataclass field + from_csv_row logic |
| Change partition key | `schemas.py` | Modify `partition_key()` method |
| Increase rate | `docker-compose.yml` | Change `PRODUCER_RATE` env var |
| Filter records | `*_producer.py` | Add condition in for loop before produce() |
| Add preprocessing | `*_producer.py` | Transform row before creating schema object |

---

### Phase 3: Feature Engineering (Flink)

**Develop/test stream processing jobs.**

**Location:** `flink-jobs/`

**Files:**
- `ctr_feature_job.py` — CTR feature extraction
- `fraud_feature_job.py` — Fraud feature extraction
- `redis_sink.py` — Redis write utilities
- `tests/test_feature_logic.py` — Unit tests

**Unit Testing:**

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab/flink-jobs

# Install test dependencies
pip install pytest pyflink

# Run tests
python -m pytest tests/ -v

# Expected output:
# test_feature_logic.py::test_ctr_aggregation PASSED
# test_feature_logic.py::test_click_frequency PASSED
```

**Development Workflow:**

1. **Add new window in CTR job:**
   ```python
   # flink-jobs/ctr_feature_job.py

   # After existing windows:
   def write_custom_feature(kv):
       key, value = kv
       try:
           redis_client.set(f"custom:feature:{key}", str(value), ex=TTL_LONG)
       except Exception:
           pass
       return kv

   (
       stream
       .key_by(lambda r: r.get("custom_key", "unknown"))
       .window(TumblingEventTimeWindows.of(Time.minutes(30)))
       .aggregate(CustomAgg(), CustomWindowProcess())
       .map(write_custom_feature)
   )
   ```

2. **Test locally (without full Flink cluster):**
   ```python
   # Test aggregation function
   from ctr_feature_job import CTRAggregateFunction

   agg = CTRAggregateFunction()
   acc = agg.create_accumulator()
   result1 = agg.add({"click": "1"}, acc)
   result2 = agg.add({"click": "0"}, result1)
   final = agg.get_result(result2)

   assert final["ctr"] == 0.5
   ```

3. **Test with local Flink cluster:**
   ```bash
   # Start full stack
   docker compose up -d

   # Wait for jobmanager healthy
   sleep 20

   # Monitor job in UI
   open http://localhost:8081

   # Check logs
   docker compose logs -f flink-ctr-job
   ```

4. **Verify Redis features:**
   ```bash
   # Connect to Redis
   docker compose exec redis redis-cli

   # Check for features
   > KEYS "ctr:*"
   > GET ctr:app:123
   > KEYS "fraud:*"
   ```

**Common Modifications:**

| Goal | File | Changes |
|------|------|---------|
| Add feature | `*_feature_job.py` | Add window + Redis write function |
| Change window size | `*_feature_job.py` | Modify Time.minutes()/hours() in window() call |
| Change TTL | `*_feature_job.py` | Update ex= parameter in redis.set() |
| Change partition key | `*_feature_job.py` | Modify lambda in key_by() |
| Add stateful logic | `*_feature_job.py` | Extend KeyedProcessFunction |

**Testing Strategies:**

```bash
# 1. Unit test aggregation functions
python -m pytest tests/test_feature_logic.py::test_ctr_agg -v

# 2. Integration test with mock Kafka
# (Set KAFKA_BROKERS to test broker, or mock)

# 3. End-to-end test with Docker
docker compose up -d
# Run job, wait 30s, check Redis features
docker compose exec redis redis-cli KEYS "*" | wc -l
```

---

### Phase 4: ML Training (Offline)

**Develop/test machine learning models.**

**Location:** `ml/training/`

**Files:**
- `train_ctr_xgboost.py` — CTR model training
- `train_isolation_forest.py` — Anomaly detection training
- `train_lightgbm_fraud.py` — Fraud classification training
- `evaluate.py` — Model evaluation metrics
- `requirements.txt` — Python dependencies

**Development Workflow:**

1. **Modify training pipeline:**
   ```python
   # ml/training/train_ctr_xgboost.py

   # Add new feature
   FEATURE_COLS = CATEGORICAL_COLS + [
       "hour_of_day", "day_of_week", "day_of_month", "new_feature"
   ]

   # Add feature engineering
   def engineer_features(df):
       df["new_feature"] = df["some_col"].apply(custom_transform)
       return df
   ```

2. **Test training locally:**
   ```bash
   cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

   # Install dependencies
   pip install -r ml/training/requirements.txt

   # Train on small dataset
   python ml/training/train_ctr_xgboost.py --data data/avazu/avazu_dev.csv --dev

   # Check output
   ls -lh ml/models/ctr_*
   ```

3. **Evaluate model:**
   ```bash
   # After training:
   python ml/training/evaluate.py

   # Expected output: Metrics in JSON format to stdout
   ```

4. **Verify model contract:**
   ```python
   # ml/training/train_ctr_xgboost.py saves ml/models/ctr_features.json
   # This contains: {"feature_names": ["C1", "banner_pos", ...]}

   # Verify it matches the service expectation:
   import json
   with open("ml/models/ctr_features.json") as f:
       contract = json.load(f)
   print(contract["feature_names"])
   ```

**Common Modifications:**

| Goal | File | Changes |
|------|------|---------|
| Add feature | `train_*.py` | Add to FEATURE_COLS, implement engineering logic |
| Change train/val split | `train_*.py` | Modify temporal_split() function |
| Try new algorithm | `train_lightgbm_fraud.py` | Replace lgb.train() with different params/library |
| Add preprocessing | `train_*.py` | Implement preprocessing before fit() |
| Save additional metrics | `train_*.py` | Add to model artifact .json |

**Hyperparameter Tuning:**

```python
# ml/training/train_lightgbm_fraud.py
# After training data preparation:

import optuna

def objective(trial):
    param = {
        "num_leaves": trial.suggest_int("num_leaves", 20, 100),
        "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.1),
    }
    bst = lgb.train(param, train_data)
    preds = bst.predict(X_val)
    auc = roc_auc_score(y_val, preds)
    return auc

study = optuna.create_study(direction="maximize")
study.optimize(objective, n_trials=20)
print(study.best_params)
```

---

### Phase 5: ML Serving (FastAPI Services)

**Develop/test prediction services.**

**Location:** `services/`

**Subdirectories:**
- `ctr-service/` — CTR prediction service
  - `app.py` — FastAPI application
  - `model_loader.py` — Load models at startup
- `fraud-service/` — Fraud detection service
  - `app.py` — FastAPI application
  - `ensemble.py` — Ensemble scoring logic
  - `rules.py` — Rule engine (Layer 1)
  - `tests/test_ensemble.py` — Unit tests

**Unit Testing:**

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab/services/fraud-service

# Install test dependencies
pip install pytest httpx

# Run tests (no Docker needed)
python -m pytest tests/ -v

# Expected output:
# test_ensemble.py::test_combine_scores PASSED
# test_ensemble.py::test_hard_fraud_rule PASSED
```

**Development Workflow:**

1. **Modify fraud detection rules:**
   ```python
   # services/fraud-service/rules.py

   class RuleEngine:
       def evaluate(self, ip: str, channel: str = "", device_id: str = "") -> RuleResult:
           triggered = []

           # Add new rule
           suspicious_pattern = self._check_pattern(ip)
           if suspicious_pattern:
               triggered.append("suspicious_pattern")

           # ...rest of rules...

       def _check_pattern(self, ip: str) -> bool:
           # Implement pattern check
           return False
   ```

2. **Write test for new rule:**
   ```python
   # services/fraud-service/tests/test_rules.py
   def test_suspicious_pattern():
       rule_engine = RuleEngine()
       result = rule_engine.evaluate(ip="suspicious_ip")
       assert "suspicious_pattern" in result.triggered
   ```

3. **Test service endpoint:**
   ```bash
   # Start services only
   docker compose up -d ctr-service fraud-service redis
   sleep 10

   # Call endpoint
   curl -X POST http://localhost:8002/score \
     -H "Content-Type: application/json" \
     -d '{"ip":"192.168.1.1", ...}'
   ```

4. **Test with full stack:**
   ```bash
   # Start everything
   docker compose up -d
   sleep 60

   # Make request through bid-engine
   docker compose logs bid-engine | grep "fraud_score\|ctr_score"
   ```

**Common Modifications:**

| Goal | File | Changes |
|------|------|---------|
| Add rule | `rules.py` | Add new check in evaluate(), append to triggered |
| Change threshold | `app.py` or `rules.py` | Modify environment variable or constant |
| Change ensemble weight | `ensemble.py` | Modify WEIGHT_* constants |
| Add endpoint | `app.py` | Add @app.post() decorated function |
| Add metrics | `app.py` | Import prometheus_client Counter/Histogram |

**Local Testing Without Docker:**

```python
# Test fraud service logic without deployment
from services.fraud_service.ensemble import combine
from services.fraud_service.rules import RuleEngine

# Mock Redis client
class MockRedis:
    def get(self, key):
        return None  # Always miss

    def sismember(self, key, member):
        return False

# Test ensemble
result = combine(
    rule_score=0.0,
    anomaly_score=0.3,
    supervised_score=0.8,
    fraud_threshold=0.7
)
print(result)  # Should show final_score, is_fraud
```

---

### Phase 6: Bid Decision Engine (Orchestration)

**Develop/test bid decision logic and orchestration.**

**Location:** `services/bid-engine/`

**Files:**
- `app.py` — FastAPI application with Kafka consumer loop
- `decision_logic.py` — Pure bid decision function
- `db_logger.py` — PostgreSQL logging
- `tests/test_decision_logic.py` — Unit tests

**Unit Testing:**

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab/services/bid-engine

# Install test dependencies
pip install pytest

# Run tests (no Docker needed)
python -m pytest tests/ -v

# Expected output:
# test_decision_logic.py::test_bid_placed PASSED
# test_decision_logic.py::test_fraud_rejected PASSED
# test_decision_logic.py::test_no_bid_low_ctr PASSED
```

**Development Workflow:**

1. **Modify bid decision logic:**
   ```python
   # services/bid-engine/decision_logic.py

   def make_bid_decision(
       ctr_score: float,
       fraud_score: float,
       is_fraud: bool,
       fraud_threshold: float = 0.7,
       min_ctr: float = 0.01,
       base_cpm: float = 2.0,
       min_bid_price: float = 0.1,
       new_param: float = 1.0,  # Add new parameter
   ) -> BidDecision:
       # Add new decision logic
       if new_param > 2.0:
           return BidDecision(
               decision=Decision.NO_BID,
               bid_price=0.0,
               ctr_score=ctr_score,
               fraud_score=fraud_score,
               reason="new_param_exceeded",
           )
       # ...rest of logic...
   ```

2. **Write test for new logic:**
   ```python
   # services/bid-engine/tests/test_decision_logic.py
   def test_new_param_exceeded():
       bid = make_bid_decision(
           ctr_score=0.05,
           fraud_score=0.0,
           is_fraud=False,
           new_param=2.5,
       )
       assert bid.decision == Decision.NO_BID
       assert "new_param_exceeded" in bid.reason
   ```

3. **Test decision across range of inputs:**
   ```python
   # Parametrized testing
   import pytest

   @pytest.mark.parametrize("ctr_score,fraud_score,expected_decision", [
       (0.005, 0.0, Decision.NO_BID),    # CTR too low
       (0.05, 0.75, Decision.FRAUD_REJECT),  # Fraud
       (0.05, 0.6, Decision.BID),        # Normal bid
   ])
   def test_decisions(ctr_score, fraud_score, expected_decision):
       bid = make_bid_decision(ctr_score, fraud_score, False)
       assert bid.decision == expected_decision
   ```

4. **Test with full stack:**
   ```bash
   docker compose up -d
   sleep 90  # Wait for convergence

   # Check statistics
   docker compose exec postgres psql -U rtb -d rtb -c \
     "SELECT decision, COUNT(*) as count FROM bid_logs GROUP BY decision;"
   ```

**Common Modifications:**

| Goal | File | Changes |
|------|------|---------|
| Add decision rule | `decision_logic.py` | Add condition before return statements |
| Change bid price formula | `decision_logic.py` | Modify bid_price calculation |
| Add logging detail | `db_logger.py` | Add fields to log_bid_decision() |
| Change Kafka topic | `app.py` | Modify TOPIC_IN or subscription |
| Add metrics | `app.py` | Import Counter/Histogram, observe at decision point |

---

## Testing Strategy

### Test Pyramid

```
        Integration (Full Docker Stack)
           /                    \
         /                        \
    Service Tests               E2E Tests
    (Kafka + 1 service)         (All services)
         /                        \
       /                            \
    Unit Tests (Pure functions, no I/O)
```

### Unit Tests (No Docker)

```bash
# Test decision logic
cd services/bid-engine
python -m pytest tests/test_decision_logic.py -v

# Test fraud ensemble
cd services/fraud-service
python -m pytest tests/test_ensemble.py -v

# Test producers
cd producers
python -m pytest tests/test_schemas.py -v
```

### Service Integration Tests

```bash
# Start service + dependencies (not full stack)
docker compose up -d redis postgres ctr-service

# Run tests against service
pytest tests/test_ctr_service.py --ctr-url http://localhost:8001

# Stop
docker compose down
```

### End-to-End Tests

```bash
# Start full stack
docker compose up -d
sleep 90

# Run integration test script
bash scripts/integration_test.sh

# Or manual verification
docker compose exec postgres psql -U rtb -d rtb -c "SELECT COUNT(*) FROM bid_logs;"
```

---

## Environment Variable Reference

### Infrastructure Variables

| Variable | Default | Description | Phase |
|----------|---------|-------------|-------|
| KAFKA_BOOTSTRAP_SERVERS | kafka:9092 | Kafka broker addresses | 1+ |
| KAFKA_TOPIC_BID_REQUESTS | bid-requests | Bid request topic name | 2 |
| KAFKA_TOPIC_CLICK_EVENTS | click-events | Click event topic name | 2 |
| KAFKA_TOPIC_FRAUD_ALERTS | fraud-alerts | Fraud alert topic name | 5 |
| KAFKA_TOPIC_ENRICHED_BID | enriched-bid-requests | Enriched bid topic | 3 |
| KAFKA_TOPIC_ENRICHED_CLICK | enriched-click-events | Enriched click topic | 3 |
| REDIS_HOST | redis | Redis server hostname | 3+ |
| REDIS_PORT | 6379 | Redis server port | 3+ |
| REDIS_TTL_SHORT | 900 | Short TTL (15 min) for fraud features | 3 |
| REDIS_TTL_LONG | 7200 | Long TTL (2 hr) for CTR features | 3 |
| POSTGRES_HOST | postgres | PostgreSQL hostname | 6 |
| POSTGRES_PORT | 5432 | PostgreSQL port | 6 |
| POSTGRES_DB | rtb | Database name | 6 |
| POSTGRES_USER | rtb | Database user | 6 |
| POSTGRES_PASSWORD | rtb_password | Database password | 6 |

### Service Variables

| Variable | Default | Description | Phase |
|----------|---------|-------------|-------|
| PRODUCER_RATE | 1000 | Target messages/second | 2 |
| CTR_SERVICE_URL | http://ctr-service:8001 | CTR service address | 6 |
| FRAUD_SERVICE_URL | http://fraud-service:8002 | Fraud service address | 6 |
| FRAUD_SCORE_THRESHOLD | 0.7 | Fraud score cutoff | 6 |
| MIN_CTR_THRESHOLD | 0.01 | Minimum CTR to bid | 6 |
| BASE_CPM | 2.0 | Base cost per 1000 impressions (USD) | 6 |
| MIN_BID_PRICE | 0.1 | Minimum bid price (USD) | 6 |
| SERVICE_TIMEOUT_MS | 200 | Service call timeout (ms) | 6 |

### Ensemble & Rules Variables

| Variable | Default | Description | Phase |
|----------|---------|-------------|-------|
| FRAUD_WEIGHT_RULES | 0.4 | Ensemble weight for rule layer | 5 |
| FRAUD_WEIGHT_ANOMALY | 0.25 | Ensemble weight for Isolation Forest | 5 |
| FRAUD_WEIGHT_SUPERVISED | 0.35 | Ensemble weight for LightGBM | 5 |
| MAX_CLICKS_PER_MINUTE | 100 | Hard rule threshold for fraud | 5 |
| MAX_UNIQUE_APPS_IP_5M | 30 | Soft rule threshold for unique apps | 5 |
| MAX_UNIQUE_DEVICES_IP | 20 | Soft rule threshold for unique devices | 5 |

### Model & Training Variables

| Variable | Default | Description | Phase |
|----------|---------|-------------|-------|
| MODELS_DIR | /app/models | Directory containing trained models | 5 |
| AVAZU_FILE | data/avazu/train.csv | Path to Avazu training data | 4 |
| TD_FILE | data/talkingdata/train.csv | Path to TalkingData training data | 4 |

---

## Adding Features to Services

### Add New Feature to CTR Service

1. **Update training pipeline:**
   ```python
   # ml/training/train_ctr_xgboost.py
   FEATURE_COLS = [..., "new_feature"]

   def engineer_features(df):
       df["new_feature"] = ...
       return df
   ```

2. **Retrain model:**
   ```bash
   python ml/training/train_ctr_xgboost.py --data data/avazu/avazu_dev.csv --dev
   ```

3. **Update service request schema:**
   ```python
   # services/ctr-service/app.py
   class PredictRequest(BaseModel):
       ...
       new_feature: str = "default"
   ```

4. **Update feature building:**
   ```python
   # services/ctr-service/app.py
   def build_feature_vector(req: PredictRequest) -> tuple:
       ...
       row["new_feature"] = process_new_feature(req.new_feature)
   ```

5. **Test:**
   ```bash
   python -m pytest services/ctr-service/tests/ -v

   # Or manual test
   curl -X POST http://localhost:8001/predict \
     -d '{"new_feature":"value", ...}'
   ```

### Add New Feature to Fraud Service

1. **Add feature to Flink job:**
   ```python
   # flink-jobs/fraud_feature_job.py
   # Add new window that computes feature
   # Write to Redis as fraud:newfeature:...
   ```

2. **Update service request schema:**
   ```python
   # services/fraud-service/app.py
   class ScoreRequest(BaseModel):
       ...
       new_feature: float = 0.0
   ```

3. **Use feature in LightGBM or IF:**
   ```python
   # services/fraud-service/app.py
   def _lgb_score(req):
       vec = np.array([[..., req.new_feature, ...]])
       ...
   ```

4. **Retrain LightGBM model with new feature:**
   ```bash
   python ml/training/train_lightgbm_fraud.py --dev
   ```

5. **Test:**
   ```bash
   curl -X POST http://localhost:8002/score \
     -d '{"new_feature":5.0, ...}'
   ```

---

## Code Structure Conventions

### Naming Conventions

| Element | Convention | Example |
|---------|-----------|---------|
| Kafka topics | kebab-case | bid-requests, enriched-bid-requests |
| Redis keys | colon-separated, lowercase | ctr:app:123, fraud:clickfreq1m:ip:1.2.3.4 |
| Feature names | snake_case | ctr_score, fraud_score, click_freq_1m |
| Classes | PascalCase | BidRequest, RuleEngine, CTRWindowProcess |
| Functions | snake_case | make_bid_decision, build_feature_vector |
| Constants | UPPER_CASE | FRAUD_THRESHOLD, MAX_CLICKS_PER_MINUTE |
| Environment vars | UPPER_SNAKE_CASE | KAFKA_BOOTSTRAP_SERVERS, MODELS_DIR |

### Import Organization

```python
# Standard library
import os
import json
from typing import Dict, Optional

# Third-party
import numpy as np
import pandas as pd
from pydantic import BaseModel

# Local
from schemas import BidRequest
import db_logger
```

### Type Hints

```python
# Always use type hints for functions
def make_bid_decision(
    ctr_score: float,
    fraud_score: float,
    is_fraud: bool,
) -> BidDecision:
    """Docstring describing function purpose."""
    ...

# Use Optional for nullable values
def process_feature(value: Optional[str]) -> float:
    if value is None:
        return 0.0
    ...
```

### Error Handling

```python
# Use specific exceptions
try:
    result = model.predict(features)
except (ValueError, RuntimeError) as e:
    log.error("Prediction failed: %s", e)
    return None  # or sensible default

# Use context managers for resources
with redis.Redis(...) as r:
    r.get("key")
```

---

## Code Review Checklist

Before committing changes:

- [ ] Code follows naming conventions
- [ ] Type hints present for all functions
- [ ] Docstrings for complex logic
- [ ] Unit tests written for new functionality
- [ ] All tests pass: `pytest tests/ -v`
- [ ] No hardcoded secrets (use environment variables)
- [ ] Error cases handled gracefully
- [ ] Logging added for debugging
- [ ] Docker image rebuilt if dependencies changed: `docker compose build <service>`
- [ ] Integration tested on full stack

---

## Debugging Tips

### Enable Detailed Logging

```python
import logging

logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger(__name__)
logger.debug("Detailed message: %s", variable)
```

### Use Python Debugger

```python
import pdb

def suspicious_function():
    pdb.set_trace()  # Execution pauses here
    result = complex_calculation()
    return result

# Or use -m pdb to run script with debugger
python -m pdb ml/training/train_ctr_xgboost.py
```

### Inspect Kafka Messages

```bash
# See raw message content
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic bid-requests \
  --property print.key=true \
  --max-messages 5

# Pipe to jq for pretty-printing
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic bid-requests \
  --max-messages 5 | jq .
```

### Inspect Redis State

```bash
docker compose exec redis redis-cli

# Check keys
> KEYS "*"

# Inspect value
> GET ctr:app:123

# Check TTL
> TTL ctr:app:123

# Monitor all commands
> MONITOR
```

### Inspect PostgreSQL

```bash
docker compose exec postgres psql -U rtb -d rtb

-- Check row counts
SELECT COUNT(*) FROM bid_logs;

-- Check recent decisions
SELECT timestamp, decision, ctr_score, fraud_score, reason
FROM bid_logs
ORDER BY timestamp DESC
LIMIT 10;

-- Check fraud rejections
SELECT ip, fraud_score, reason, COUNT(*)
FROM bid_logs
WHERE decision='fraud-reject'
GROUP BY ip
ORDER BY COUNT(*) DESC;
```

### Inspect Prometheus Metrics

```bash
# Query metrics via HTTP API
curl 'http://localhost:9090/api/v1/query?query=bid_decision_total'

# Or use Prometheus UI
open http://localhost:9090

# Graph a metric
# Enter: rate(bid_decision_total[1m])
# Adjust time range
```

---

## Performance Profiling

### CPU Profiling

```python
# ml/training/train_ctr_xgboost.py
import cProfile
import pstats

profiler = cProfile.Profile()
profiler.enable()

# ... training code ...

profiler.disable()
stats = pstats.Stats(profiler)
stats.sort_stats('cumtime')
stats.print_stats(20)  # Top 20 functions by cumulative time
```

### Memory Profiling

```bash
# Install memory_profiler
pip install memory-profiler

# Add decorator
from memory_profiler import profile

@profile
def my_function():
    ...

# Run with profiler
python -m memory_profiler script.py
```

### Kafka Throughput Analysis

```bash
# Measure message rate
docker compose exec kafka kafka-consumer-perf-test \
  --bootstrap-server kafka:29092 \
  --topic bid-requests \
  --messages 10000 \
  --threads 1
```

---

## Common Development Tasks

### Updating a Model Artifact

```bash
# 1. Modify training code
vim ml/training/train_lightgbm_fraud.py

# 2. Retrain locally
python ml/training/train_lightgbm_fraud.py --data data/talkingdata/td_dev.csv --dev

# 3. Verify artifact created
ls -la ml/models/lightgbm_fraud.txt

# 4. Restart service
docker compose restart fraud-service

# 5. Verify service loaded new model
docker compose logs fraud-service | grep "loaded"

# 6. Test endpoint
curl http://localhost:8002/health | jq .
```

### Adding a New Kafka Topic

```bash
# 1. Add to docker-compose.yml kafka-init section
vim docker-compose.yml

# Find kafka-init.command, add:
# kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic new-topic

# 2. Restart kafka-init
docker compose up -d kafka-init

# 3. Verify created
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --list
```

### Scaling a Service

```bash
# 1. Update Docker Compose
vim docker-compose.yml

# Increase replicas (if service supports it)
# Or increase parallelism for Flink jobs

# 2. Rebuild and restart
docker compose build <service>
docker compose up -d <service>

# 3. Monitor metrics
open http://localhost:9090  # Check latency/throughput
```

---

## Reference Documentation

- `ARCHITECTURE.md` — System design and component details
- `RUNBOOK.md` — Operational procedures
- `README.md` — Quick start guide

---

## Need Help?

1. **Check logs:** `docker compose logs <service> -f`
2. **Check health:** `curl http://localhost:<port>/health`
3. **Check metrics:** http://localhost:9090
4. **Check database:** `docker compose exec postgres psql -U rtb -d rtb -c "\dt"`
5. **Read architecture docs:** `docs/ARCHITECTURE.md`
