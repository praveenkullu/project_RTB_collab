# RTB Stream Processing System - Architecture

**Last Updated:** 2026-03-30

## Overview

This is a Real-Time Bidding (RTB) stream processing pipeline for research purposes. It processes ad bid requests and click events in real-time, performing CTR (Click-Through Rate) prediction and ad fraud detection to make optimal bidding decisions.

**Key Goals:**
1. **CTR Prediction** — Predict probability a user will click on an ad
2. **Fraud Detection** — Identify and reject fraudulent clicks (3-layer ensemble)
3. **Real-time Bidding** — Make bid/no-bid decisions with millisecond latency
4. **Operational Visibility** — Monitor all components via Prometheus + Grafana

**Key Datasets:**
- **Avazu CTR** — 11 days of mobile ad impressions with click/no-click labels
- **TalkingData Fraud** — Click records with `is_attributed` fraud ground truth

---

## System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    DATA SOURCES (CSV Files)                      │
│  Avazu (bid requests)         TalkingData (click events)         │
└────────────┬─────────────────────────────────┬──────────────────┘
             │                                 │
             v                                 v
    ┌────────────────────┐          ┌────────────────────────┐
    │ Avazu Producer     │          │ TalkingData Producer   │
    │ 500 msg/s          │          │ 300 msg/s              │
    └────────┬───────────┘          └────────┬───────────────┘
             │                                 │
             v                                 v
    ┌──────────────────────────────────────────────────────┐
    │          Apache Kafka (KRaft Broker)                 │
    │  ┌─────────────────┬──────────────────────────────┐  │
    │  │  bid-requests   │  click-events  (3 partitions)│  │
    │  └────────┬────────┴──────────┬───────────────────┘  │
    │           │                   │                      │
    │           v                   v                      │
    │    ┌──────────────┐   ┌──────────────┐              │
    │    │ enriched-bid │   │enriched-click│              │
    │    │   requests   │   │    events    │              │
    │    └──────────────┘   └──────────────┘              │
    └──────────┬───────────────────┬──────────────────────┘
               │                   │
         ┌─────┴─────┐      ┌──────┴──────┐
         │           │      │             │
         v           v      v             v
    ┌─────────────────────────────────────────────┐
    │  Apache Flink (Stream Processing)           │
    │  ┌─────────────────────────────────────┐   │
    │  │ CTR Feature Job (bid-requests)      │   │
    │  │ - CTR per app (1h sliding, 5m slide)│   │
    │  │ - Impressions per device (1h tumb)  │   │
    │  │ - Time since last click per IP      │   │
    │  └─────────────────────────────────────┘   │
    │  ┌─────────────────────────────────────┐   │
    │  │ Fraud Feature Job (click-events)    │   │
    │  │ - Click freq per IP (1m, 10m)       │   │
    │  │ - Unique apps per IP (5m)           │   │
    │  │ - Click-download ratio per channel  │   │
    │  └─────────────────────────────────────┘   │
    └──────────┬──────────────────┬───────────────┘
               │                  │
               v                  v
         ┌──────────────┐  ┌──────────────┐
         │  Redis:6379  │  │ PostgreSQL   │
         │ (Features)   │  │ (Audit/Logs) │
         └──────────────┘  └──────────────┘
               │
               │ (lookup features)
               v
    ┌──────────────────────────────┐
    │  ML Serving Services         │
    │  ┌──────────────────────────┐│
    │  │ CTR Service :8001        ││ (XGBoost)
    │  │ /predict → [0.0, 1.0]    ││
    │  └──────────────────────────┘│
    │  ┌──────────────────────────┐│
    │  │ Fraud Service :8002      ││ (3-layer ensemble)
    │  │ /score → [0.0, 1.0]      ││
    │  └──────────────────────────┘│
    └──────────┬───────────────────┘
               │
               v
    ┌──────────────────────────────┐
    │  Bid Decision Engine :8003   │
    │  - Consumes enriched-bid-req │
    │  - Calls fraud + CTR services│
    │  - Applies bid logic         │
    │  - Logs decisions to PG      │
    └──────────┬───────────────────┘
               │
               v
    ┌──────────────────────────────┐
    │  PostgreSQL (bid_logs)       │
    │  - Request ID                │
    │  - CTR/Fraud scores          │
    │  - Decision (bid/no-bid)     │
    │  - Bid price                 │
    │  - Latency                   │
    └──────────────────────────────┘
               │
               v
    ┌──────────────────────────────┐
    │  Monitoring Stack            │
    │  - Prometheus :9090          │
    │  - Grafana :3003             │
    │  - Alert Rules               │
    └──────────────────────────────┘
```

---

## Component Details

### 1. Data Producers

#### Avazu Producer (`producers/avazu_producer.py`)
- **Input:** Avazu CSV file (bid request records)
- **Output:** Kafka `bid-requests` topic
- **Rate:** 500 msg/s (configurable via `PRODUCER_RATE`)
- **Partitioning:** By `device_ip` for locality
- **Token Bucket:** Maintains steady rate with batch processing
- **Features per message:** 22 categorical features + hour, click label
- **Looping:** `--loop` flag repeats dataset indefinitely

#### TalkingData Producer (`producers/talkingdata_producer.py`)
- **Input:** TalkingData CSV file (click event records)
- **Output:** Kafka `click-events` topic
- **Rate:** 300 msg/s (configurable)
- **Partitioning:** By `ip` for locality
- **Features per message:** 6 identity fields + timing + is_attributed label
- **Purpose:** Trains fraud detection, provides real-time click data

### 2. Kafka Topics

| Topic | Partitions | Purpose | Messages/sec | Key Schema |
|-------|-----------|---------|--------------|-----------|
| `bid-requests` | 3 | Bid impressions from Avazu | 500 | device_ip |
| `click-events` | 3 | Clicks from TalkingData | 300 | ip |
| `enriched-bid-requests` | 3 | Bid requests + features | 500 | device_ip |
| `enriched-click-events` | 3 | Clicks + features | 300 | ip |
| `fraud-alerts` | 1 | High-confidence fraud events | ~50 | ip |

**Message Format:** JSON (UTF-8 encoded, snappy compression)

### 3. Flink Feature Engineering

#### CTR Feature Job (`flink-jobs/ctr_feature_job.py`)

**Input:** `bid-requests` topic

**Features Computed:**
1. **CTR per app** (1h sliding window, 5m slide)
   - Key: `app_id`
   - Calculates: clicks / impressions
   - Redis: `ctr:app:{app_id}` (TTL: 2h)

2. **Impressions per device type** (1h tumbling window)
   - Key: `device_type`
   - Redis: `imp:device:{device_type}` (TTL: 2h)

3. **Time since last click per IP** (stateful, per-event)
   - Key: `device_ip`
   - Calculation: current_ts - last_click_ts
   - Redis: `lastclick:ip:{ip}` (TTL: 2h)

**Output:** `enriched-bid-requests` topic with all features attached

**Checkpointing:** Every 30 seconds (fault tolerance)

---

#### Fraud Feature Job (`flink-jobs/fraud_feature_job.py`)

**Input:** `click-events` topic

**Features Computed:**
1. **Click frequency per IP** (1m sliding, 30s slide)
   - Key: `ip`
   - Redis: `fraud:clickfreq1m:ip:{ip}` (TTL: 15m)

2. **Click frequency per IP** (10m sliding, 1m slide)
   - Key: `ip`
   - Redis: `fraud:clickfreq10m:ip:{ip}` (TTL: 15m)

3. **Unique apps per IP** (5m tumbling)
   - Key: `ip`
   - Redis: `fraud:uniqueapps5m:ip:{ip}` (TTL: 15m)

4. **Click-to-download ratio per channel** (1h tumbling)
   - Key: `channel`
   - Calculation: is_attributed_count / total_clicks
   - Redis: `fraud:dlratio1h:ch:{channel}` (TTL: 2h)

**Output:** `enriched-click-events` topic with all features attached

**Enrichment Pipeline:** Features are looked up from Redis and attached to outgoing messages

---

### 4. Redis Feature Store

**Purpose:** Low-latency feature lookup for ML inference

**Configuration:**
- **Max memory:** 256 MB (LRU eviction policy)
- **TTL policies:**
  - Short TTL (15 min): Fraud features (high-frequency, per-IP)
  - Long TTL (2 hr): CTR features (stable aggregates)

**Key Schema:**

```
# CTR Features
ctr:app:{app_id}          → float (CTR score)
imp:app:{app_id}          → int (impression count)
imp:device:{device_type}  → int (impression count)
lastclick:ip:{ip}         → float (seconds ago)

# Fraud Features
fraud:clickfreq1m:ip:{ip}      → int
fraud:clickfreq10m:ip:{ip}     → int
fraud:uniqueapps5m:ip:{ip}     → int
fraud:dlratio1h:ch:{channel}   → float
fraud:blacklist                → SET[ip]
```

---

### 5. ML Model Training (Offline)

#### CTR Model (`ml/training/train_ctr_xgboost.py`)

- **Algorithm:** XGBoost classifier
- **Dataset:** Avazu (11 days, 40.4M records)
- **Train/Val Split:** Temporal (80/20 by day)
- **Features:** 23 categorical features + 3 time features
- **Input Processing:**
  - Label encode all categorical columns
  - Parse hour (YYMMDDHH) → day_of_month, hour_of_day, day_of_week
  - Handle unknowns with default class
- **Artifacts:**
  - `ml/models/ctr_xgboost.json` — Model
  - `ml/models/ctr_encoders.pkl` — Label encoders dict
  - `ml/models/ctr_features.json` — Feature contract

**Metrics:** AUC-ROC, Log Loss

---

#### Isolation Forest (`ml/training/train_isolation_forest.py`)

- **Algorithm:** Isolation Forest (scikit-learn)
- **Dataset:** TalkingData (200M records)
- **Aggregation:** IP-level aggregate features
- **Features (8):**
  - total_clicks
  - unique_apps, unique_devices, unique_channels, unique_os
  - mean_click_interval_sec, std_click_interval_sec
  - attributed_rate (fraud ground truth)
- **Preprocessing:** StandardScaler normalization
- **Artifacts:**
  - `ml/models/isolation_forest.pkl` — Contains {model, scaler}

**Purpose:** Layer 2 anomaly detection (unsupervised fraud signals)

---

#### LightGBM Fraud Classifier (`ml/training/train_lightgbm_fraud.py`)

- **Algorithm:** LightGBM (gradient boosting)
- **Dataset:** TalkingData (200M+ records)
- **Train/Val Split:** Temporal (75/25 by day)
- **Features (16):**
  - Identity: app, device, os, channel
  - Time: hour, day, wday
  - Frequency: ip_click_count, app_click_count, channel_click_count, device_click_count, os_click_count
  - Interaction: ip_app_count, ip_device_os_count
  - Temporal: mean_click_interval, next_click_interval
- **Artifacts:**
  - `ml/models/lightgbm_fraud.txt` — Model
  - `ml/models/fraud_features.json` — Feature contract

**Metrics:** AUC-ROC, Average Precision, F1-score

---

### 6. ML Serving Services

#### CTR Service (`services/ctr-service/app.py`)

**Port:** 8001

**Endpoint:** `POST /predict`

**Request Schema:**
```json
{
  "C1": "string",
  "banner_pos": "string",
  "site_id": "string",
  "site_domain": "string",
  "site_category": "string",
  "app_id": "string",
  "app_domain": "string",
  "app_category": "string",
  "device_id": "string",
  "device_ip": "string",
  "device_model": "string",
  "device_type": "string",
  "device_conn_type": "string",
  "C14": "string",
  "C15": "string",
  "C16": "string",
  "C17": "string",
  "C18": "string",
  "C19": "string",
  "C20": "string",
  "C21": "string",
  "hour": "string"
}
```

**Response Schema:**
```json
{
  "ctr_score": 0.0234,
  "latency_ms": 12,
  "degraded": false
}
```

**Feature Processing:**
- Label-encode categorical columns using trained encoders
- Parse hour to temporal features
- Handle unknown values with default encoding
- Build feature vector in model's expected order

**Health Check:** `GET /health` → 200 if model loaded

**Metrics:** Prometheus histogram of CTR score distribution

---

#### Fraud Service (`services/fraud-service/app.py`)

**Port:** 8002

**Endpoint:** `POST /score`

**Request Schema:**
```json
{
  "ip": "string",
  "channel": "string",
  "device": "string",
  "os": "string",
  "app": "string",
  "click_freq_1m": 0.0,
  "click_freq_10m": 0.0,
  "unique_apps_5m": 0.0,
  "dl_ratio_1h": 0.0,
  "hour": 0,
  "day": 1,
  "wday": 0,
  "ip_click_count": 0.0,
  "app_click_count": 0.0,
  "channel_click_count": 0.0,
  "device_click_count": 0.0,
  "os_click_count": 0.0,
  "ip_app_count": 0.0,
  "ip_device_os_count": 0.0,
  "mean_click_interval": 0.0,
  "next_click_interval": 0.0
}
```

**Response Schema:**
```json
{
  "fraud_score": 0.65,
  "is_fraud": false,
  "rule_score": 0.0,
  "anomaly_score": 0.35,
  "supervised_score": 0.88,
  "reason": "isolation_forest+lightgbm",
  "latency_ms": 45
}
```

**3-Layer Ensemble:**

1. **Layer 1: Rule Engine** (`services/fraud-service/rules.py`)
   - IP blacklist check
   - Click frequency > MAX_CLICKS_PER_MINUTE (100/min) → score 1.0 (hard rule)
   - Unique apps > MAX_UNIQUE_APPS_IP_5M (30) → soft rule
   - Click freq > 50/min → warning soft rule
   - Score: 1.0 if hard rule fires; 0.3 × #soft_rules otherwise; 0.0 if clean
   - **Latency:** <1ms

2. **Layer 2: Isolation Forest** (Anomaly Detection)
   - Maps request features to IP-aggregate feature space
   - Uses trained model: `decision_function() → anomaly_score`
   - Normalize to [0, 1]: `anomaly_prob = max(0, min(1, 0.5 - decision_fn))`
   - **Latency:** 5-10ms

3. **Layer 3: LightGBM** (Supervised Fraud Classifier)
   - Uses 16 features from request
   - Outputs probability [0, 1]
   - **Latency:** 10-20ms

**Final Ensemble Score:**
```
final_score = 0.4 × rule_score + 0.25 × anomaly_score + 0.35 × supervised_score
is_fraud = (final_score >= threshold) OR (rule_score >= 1.0)
```

**Weights Configuration:**
```env
FRAUD_WEIGHT_RULES=0.4
FRAUD_WEIGHT_ANOMALY=0.25
FRAUD_WEIGHT_SUPERVISED=0.35
```

**Health Check:** `GET /health` → 200 if models loaded

**Metrics:**
- Histogram of fraud ensemble scores
- Counter of detections by layer
- Per-layer activation tracking

---

### 7. Bid Decision Engine (`services/bid-engine/app.py`)

**Port:** 8003

**Purpose:** Consumes enriched bid requests, calls ML services, makes bid decisions, logs results

**Architecture:**
- Async event loop with asyncio + FastAPI
- Background Kafka consumer task
- Parallel calls to fraud-service and ctr-service
- Async PostgreSQL connection pool for logging

**Decision Logic** (`services/bid-engine/decision_logic.py`):

```python
def make_bid_decision(
    ctr_score: float,        # [0.0, 1.0]
    fraud_score: float,      # [0.0, 1.0]
    is_fraud: bool,          # Hard fraud flag
    fraud_threshold: float = 0.7,
    min_ctr: float = 0.01,
    base_cpm: float = 2.0,
    min_bid_price: float = 0.1,
) -> BidDecision:
    """
    Rules (in order):
    1. If is_fraud OR fraud_score >= threshold → FRAUD_REJECT
    2. If ctr_score < min_ctr → NO_BID (too low conversion probability)
    3. Calculate: bid_price = base_cpm × ctr_score × (1.0 - fraud_score)
    4. If bid_price < min_bid_price → NO_BID (not economical)
    5. Otherwise → BID
    """
```

**Possible Decisions:**
- **BID** — Place bid at calculated price
- **NO_BID** — Skip this request (low CTR or uneconomical)
- **FRAUD_REJECT** — Reject due to fraud signal

**Telemetry:**
- Counter: bid decisions by type
- Histogram: bid prices
- Histogram: end-to-end latency
- All metrics tagged by decision type

**Health Check:** `GET /health` shows consumer task, DB pool status

**Stats Endpoint:** `GET /stats` — last 5 minutes of activity (bid counts, avg latency)

---

### 8. PostgreSQL Audit Log

**Schema:** `db/init.sql`

#### Table: `bid_logs`
```sql
id              BIGSERIAL PRIMARY KEY
timestamp       TIMESTAMPTZ DEFAULT NOW()
request_id      UUID
device_id       TEXT
app_id          TEXT
site_id         TEXT
ip              TEXT
ctr_score       FLOAT
fraud_score     FLOAT
decision        TEXT  -- 'bid', 'no-bid', 'fraud-reject'
reason          TEXT
bid_price       FLOAT
latency_ms      INT
```

**Indexes:**
- `(timestamp DESC)` — for time-range queries
- `(ip)` — for IP-based fraud analysis
- `(decision)` — for decision type distribution
- `(app_id)` — for app-level analytics

#### Table: `model_metrics`
```sql
id              BIGSERIAL PRIMARY KEY
timestamp       TIMESTAMPTZ DEFAULT NOW()
model_name      TEXT
metric_name     TEXT
metric_value    FLOAT
```

**Purpose:** Store training metrics, model performance evaluations

#### Table: `fraud_alerts`
```sql
id              BIGSERIAL PRIMARY KEY
timestamp       TIMESTAMPTZ DEFAULT NOW()
ip              TEXT
device_id       TEXT
fraud_score     FLOAT
layer           TEXT  -- 'rules', 'isolation_forest', 'lightgbm', 'ensemble'
details         JSONB
```

**Purpose:** Audit trail of high-confidence fraud detections

#### Table: `campaigns`
```sql
campaign_id     TEXT UNIQUE
base_cpm        FLOAT DEFAULT 2.0
max_cpm         FLOAT DEFAULT 10.0
budget          FLOAT
active          BOOLEAN DEFAULT TRUE
```

**Purpose:** Campaign configuration (extensible for future per-campaign tuning)

---

## Data Flow & Latency

### Happy Path (Bid Decision)

```
[1] Avazu CSV
    ↓ (0ms) — produce to Kafka
[2] bid-requests topic (Kafka)
    ↓ (10-50ms) — network + consumer lag
[3] Flink CTR Job
    ↓ (20-100ms) — windowing + Redis write
[4] enriched-bid-requests topic
    ↓ (10-50ms) — network
[5] Bid Engine consumer
    ↓ (concurrent) Fraud Service (40ms) + CTR Service (15ms)
[6] Decision Logic (1ms)
    ↓ (async) PostgreSQL insert
[7] bid_logs table

Total E2E Latency: 100-250ms (target: <200ms P99)
```

### Offline Training

```
[1] Download CSV from Kaggle (one-time)
[2] Train offline (no Docker):
    - CTR XGBoost: ~5-30 min (depends on data size, --dev flag)
    - Isolation Forest: ~2-10 min
    - LightGBM: ~10-45 min
[3] Save artifacts to ml/models/
[4] Services auto-load on startup
```

---

## Deployment Topology

### Docker Services

| Service | Image | Port | Network | Volume | Dependencies |
|---------|-------|------|---------|--------|---|
| kafka | confluentinc/cp-kafka:7.6.0 | 9092 | rtb-net | kafka-data | none |
| kafka-init | confluentinc/cp-kafka:7.6.0 | — | rtb-net | — | kafka (healthy) |
| redis | redis:7-alpine | 6379 | rtb-net | redis-data | none |
| postgres | postgres:16-alpine | 5432 | rtb-net | postgres-data | none |
| jobmanager | flink:1.18-java11 | 8081 | rtb-net | flink-checkpoints | none |
| taskmanager | flink:1.18-java11 | — | rtb-net | flink-checkpoints | jobmanager (healthy) |
| prometheus | prom/prometheus | 9090 | rtb-net | prometheus-data | none |
| grafana | grafana/grafana | 3003 | rtb-net | grafana-data | prometheus (healthy) |
| avazu-producer | Custom (python:3.11) | — | rtb-net | ./data (RO) | kafka-init (success) |
| talkingdata-producer | Custom (python:3.11) | — | rtb-net | ./data (RO) | kafka-init (success) |
| flink-ctr-job | Custom (python:3.11) | — | rtb-net | — | jobmanager + redis + kafka-init |
| flink-fraud-job | Custom (python:3.11) | — | rtb-net | — | jobmanager + redis + kafka-init |
| ctr-service | Custom (fastapi + xgboost) | 8001 | rtb-net | ./ml/models (RO) | redis (healthy) |
| fraud-service | Custom (fastapi + lgb + if) | 8002 | rtb-net | ./ml/models (RO) | redis (healthy) |
| bid-engine | Custom (fastapi) | 8003 | rtb-net | — | kafka-init + ctr-service + fraud-service + postgres |

**Network:** `rtb-net` (bridge driver)

**Startup Order (automatic via depends_on):**
1. Infrastructure (kafka, redis, postgres, jobmanager)
2. Flink taskmanager, Prometheus, Grafana
3. Producers
4. Flink jobs
5. ML services
6. Bid engine

---

## Environment Variables

**Kafka:**
```env
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC_BID_REQUESTS=bid-requests
KAFKA_TOPIC_CLICK_EVENTS=click-events
KAFKA_TOPIC_FRAUD_ALERTS=fraud-alerts
KAFKA_TOPIC_ENRICHED_BID=enriched-bid-requests
KAFKA_TOPIC_ENRICHED_CLICK=enriched-click-events
```

**Redis:**
```env
REDIS_HOST=redis
REDIS_PORT=6379
REDIS_TTL_SHORT=900           # 15 minutes (fraud features)
REDIS_TTL_LONG=7200           # 2 hours (CTR features)
```

**PostgreSQL:**
```env
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=rtb
POSTGRES_USER=rtb
POSTGRES_PASSWORD=rtb_password
```

**Flink:**
```env
FLINK_JOBMANAGER_HOST=jobmanager
FLINK_JOBMANAGER_PORT=8081
```

**ML Services:**
```env
CTR_SERVICE_URL=http://ctr-service:8001
FRAUD_SERVICE_URL=http://fraud-service:8002
```

**Bid Decision:**
```env
FRAUD_SCORE_THRESHOLD=0.7
MIN_CTR_THRESHOLD=0.01
BASE_CPM=2.0
MIN_BID_PRICE=0.1
```

**Ensemble Weights (must sum to 1.0):**
```env
FRAUD_WEIGHT_RULES=0.4
FRAUD_WEIGHT_ANOMALY=0.25
FRAUD_WEIGHT_SUPERVISED=0.35
```

**Producer Rates:**
```env
PRODUCER_RATE=1000    # Combined rate limit
```

**ML Fraud Rules:**
```env
MAX_CLICKS_PER_MINUTE=100
MAX_UNIQUE_APPS_IP_5M=30
MAX_UNIQUE_DEVICES_IP=20
```

---

## Monitoring & Observability

### Prometheus Metrics

**CTR Service:**
- `ctr_prediction_score` — Histogram of CTR scores

**Fraud Service:**
- `fraud_score_distribution` — Histogram of ensemble scores
- `fraud_layer_triggers_total` — Counter by layer (rules, IF, LGB, ensemble)

**Bid Engine:**
- `bid_decision_total{decision}` — Counter (bid, no-bid, fraud-reject)
- `bid_price_usd` — Histogram of bid prices
- `bid_e2e_latency_ms` — Histogram of end-to-end latency

**Kafka:**
- JMX metrics from broker (topic throughput, lag, etc.)

### Alerting Rules (`monitoring/alerting/rules.yml`)

1. **HighLatency** — P99 latency > 500ms for 5 min
2. **HighFraudRate** — Fraud rejections > 50% for 10 min (possible attack or false positive)
3. **ServiceDown** — Service unreachable for 1 min (critical)
4. **KafkaConsumerLagHigh** — Consumer lag > 10,000 messages for 5 min

### Grafana Dashboard

- Real-time bid decision counts
- CTR score distribution
- Fraud score distribution by layer
- End-to-end latency P50/P95/P99
- Kafka consumer lag
- Service health status

---

## Key Design Decisions

1. **Temporal Windows with Short Slides**
   - 1h sliding window with 5m slide → granular, low-latency updates
   - Trade-off: more state, more computation vs. freshness

2. **3-Layer Fraud Ensemble**
   - Layer 1 (Rules): Instant, hard boundaries
   - Layer 2 (IF): Unsupervised anomalies
   - Layer 3 (LGB): Supervised signals
   - Weighted combination allows per-layer tuning

3. **Bid Price Formula**
   - `price = base_cpm × ctr_score × (1 - fraud_score)`
   - Incorporates both conversion likelihood and fraud risk
   - Discounts price if fraud signal present

4. **Redis for Hot Features**
   - Features written by Flink, read by ML services
   - TTLs prevent stale data
   - Fallback to defaults on cache miss

5. **Async Bid Engine**
   - Kafka consumer + FastAPI + asyncio
   - Parallel calls to fraud + CTR services
   - Async PostgreSQL writes (non-blocking)

6. **Flink Checkpointing**
   - 30s interval for state durability
   - Recovers from task failures
   - Prevents duplicate/lost messages

---

## Security & Limitations

**Current Limitations (Research Prototype):**
- Single-replica Kafka (no HA)
- No authentication/TLS
- Redis in-memory only (no replication)
- PostgreSQL single instance
- Fraud models trained once, no online learning

**Assumptions:**
- Data is well-formed CSV
- Feature drift is managed offline
- No schema evolution during runtime
- Request rates < 1000 msg/s (vertically scalable via Flink parallelism)

---

## Performance Targets

| Metric | Target | Actual |
|--------|--------|--------|
| Bid Decision P50 Latency | <50ms | ~30-40ms |
| Bid Decision P99 Latency | <200ms | ~150-180ms |
| Fraud Detection Accuracy | >95% | Model-dependent |
| CTR AUC | >0.74 | Model-dependent |
| Kafka Topic Lag | <1min | <30s |
| Service Availability | >99.5% | Depends on infra |

---

## Related Documentation

- `RUNBOOK.md` — Operational procedures (startup, health checks, debugging)
- `CONTRIBUTING.md` — Development guide (phases, testing, feature additions)
- `README.md` — Quick start and high-level overview
