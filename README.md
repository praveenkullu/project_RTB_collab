# RTB Stream Processing System

A simplified Real-Time Bidding (RTB) stream processing pipeline for research purposes. Addresses **CTR prediction** and **Ad Fraud Detection** using Apache Kafka, Apache Flink, Redis, XGBoost, and LightGBM.

## Architecture

```mermaid
graph LR
    A[Avazu CSV] -->|avazu-producer| K1[Kafka: bid-requests]
    B[TalkingData CSV] -->|talkingdata-producer| K2[Kafka: click-events]

    K1 -->|Flink CTR Job| RC[(Redis: CTR features)]
    K2 -->|Flink Fraud Job| RF[(Redis: Fraud features)]

    K1 -->|enriched| K3[Kafka: enriched-bid-requests]
    K2 -->|enriched| K4[Kafka: enriched-click-events]

    K3 -->|consume| BE[Bid Engine]
    BE -->|POST /score| FS[Fraud Service :8002]
    BE -->|POST /predict| CS[CTR Service :8001]
    BE -->|async insert| PG[(PostgreSQL: bid_logs)]
    BE -->|publish| K5[Kafka: fraud-alerts]

    CS --- RC
    FS --- RF

    PG --> GR[Grafana :3000]
    CS -->|/metrics| PR[Prometheus :9090]
    FS -->|/metrics| PR
    BE -->|/metrics| PR
    PR --> GR
```

## Components

| Component | Technology | Port |
|-----------|-----------|------|
| Message Broker | Apache Kafka (KRaft) | 9092 |
| Stream Processing | Apache Flink + PyFlink | 8081 |
| Feature Store | Redis | 6379 |
| CTR Service | FastAPI + XGBoost | 8001 |
| Fraud Service | FastAPI + Isolation Forest + LightGBM | 8002 |
| Bid Engine | FastAPI + asyncpg | 8003 |
| Database | PostgreSQL | 5432 |
| Monitoring | Prometheus + Grafana | 9090 / 3000 |

## Datasets

1. **Avazu CTR Prediction** — 11 days of click/no-click data from Avazu mobile ad platform
2. **TalkingData Ad Tracking Fraud Detection** — Click records with `is_attributed` fraud labels

## Quick Start

### Prerequisites
- Docker and Docker Compose
- Python 3.11+ (for training scripts)
- Kaggle CLI (`pip install kaggle`) with `~/.kaggle/kaggle.json` configured
- At least 8GB RAM for full stack

### 1. Download and prepare data

```bash
./scripts/download_data.sh
python scripts/subsample_data.py   # creates dev subsets (100K + 50K rows)
```

### 2. Train ML models (offline)

```bash
cd ml/training
pip install -r requirements.txt

# Using dev subsets (fast)
python train_ctr_xgboost.py     --data ../../data/avazu/avazu_dev.csv     --dev
python train_isolation_forest.py --data ../../data/talkingdata/td_dev.csv  --dev
python train_lightgbm_fraud.py   --data ../../data/talkingdata/td_dev.csv  --dev

# For final results, use full datasets (omit --dev)
```

### 3. Start the pipeline

```bash
docker compose up -d
```

Service startup order: infra → Flink → producers → ML services → bid engine.
Bid decisions will appear in PostgreSQL within ~60 seconds.

### 4. Verify

```bash
./scripts/integration_test.sh
```

### 5. Monitor

- Grafana: http://localhost:3000 (admin/admin) → RTB Dashboard
- Flink:   http://localhost:8081
- Prometheus: http://localhost:9090

### 6. Evaluate

```bash
python scripts/evaluate_pipeline.py --hours 1
# Output: docs/evaluation.md
```

## Development (Phase by Phase)

### Phase 1: Infrastructure only

```bash
docker compose up -d kafka kafka-init redis postgres jobmanager taskmanager prometheus grafana
```

### Phase 2: Data pipeline (producers)

```bash
docker compose -f docker-compose.infra.yml -f docker-compose.pipeline.yml up -d
# Unit tests:
cd producers && python -m pytest tests/ -v
```

### Phase 3: Feature engineering (Flink)

```bash
docker compose -f docker-compose.infra.yml -f docker-compose.flink.yml up -d
# Unit tests:
cd flink-jobs && python -m pytest tests/ -v
```

### Phase 4: ML training (no Docker needed)

```bash
cd ml/training && pip install -r requirements.txt
python train_ctr_xgboost.py --dev
python train_isolation_forest.py --dev
python train_lightgbm_fraud.py --dev
python evaluate.py
```

### Phase 5: ML serving

```bash
docker compose -f docker-compose.infra.yml -f docker-compose.ml.yml up -d
# Unit tests:
cd services/fraud-service && python -m pytest tests/ -v
```

### Phase 6: Full integration

```bash
docker compose up -d
./scripts/integration_test.sh
```

## Configuration

All configuration via environment variables (see `.env`):

| Variable | Default | Description |
|----------|---------|-------------|
| `FRAUD_SCORE_THRESHOLD` | 0.7 | Fraud score above which bids are rejected |
| `MIN_CTR_THRESHOLD` | 0.01 | Minimum CTR to place a bid |
| `BASE_CPM` | 2.0 | Base cost per 1000 impressions (USD) |
| `MIN_BID_PRICE` | 0.1 | Minimum bid price in USD |
| `FRAUD_WEIGHT_RULES` | 0.4 | Ensemble weight for rule layer |
| `FRAUD_WEIGHT_ANOMALY` | 0.25 | Ensemble weight for Isolation Forest |
| `FRAUD_WEIGHT_SUPERVISED` | 0.35 | Ensemble weight for LightGBM |
| `PRODUCER_RATE` | 1000 | Messages per second per producer |
| `MAX_CLICKS_PER_MINUTE` | 100 | Rule: max clicks per IP per minute |

## Fraud Detection Pipeline

Three-layer ensemble:

1. **Layer 1 (Rules)** — IP blacklist, click frequency > 100/min, impossible patterns. Near-zero latency.
2. **Layer 2 (Isolation Forest)** — Anomaly detection on IP-level aggregate features.
3. **Layer 3 (LightGBM)** — Supervised classifier trained on labelled TalkingData data.

Final score: `0.4 × rules + 0.25 × anomaly + 0.35 × supervised`

## Flink Feature Windows

| Feature | Window | Key | TTL |
|---------|--------|-----|-----|
| CTR per app | 1h sliding (5m slide) | app_id | 2h |
| Impressions per device | 1h tumbling | device_type | 2h |
| Time since last click | Per-event stateful | device_ip | 2h |
| Click freq per IP | 1min sliding (30s slide) | ip | 15m |
| Click freq per IP | 10min sliding (1m slide) | ip | 15m |
| Unique apps per IP | 5min tumbling | ip | 15m |
| Click-to-download ratio | 1h tumbling | channel | 2h |

## Repository Structure

```
.
├── docker-compose.yml           # Full stack
├── docker-compose.infra.yml     # Infrastructure only
├── docker-compose.pipeline.yml  # + Kafka producers
├── docker-compose.flink.yml     # + Flink jobs
├── docker-compose.ml.yml        # + ML services
├── .env                         # Shared config
├── db/init.sql                  # PostgreSQL schema
├── producers/                   # Kafka data producers
├── flink-jobs/                  # PyFlink feature extraction jobs
├── ml/training/                 # Offline model training scripts
├── ml/models/                   # Trained model artifacts (gitignored)
├── services/
│   ├── ctr-service/             # CTR prediction FastAPI service
│   ├── fraud-service/           # Fraud detection FastAPI service
│   └── bid-engine/              # Bid decision engine
├── monitoring/
│   ├── prometheus/              # Prometheus config
│   ├── grafana/                 # Grafana provisioning + dashboards
│   └── alerting/                # Prometheus alerting rules
├── scripts/
│   ├── download_data.sh         # Kaggle data download
│   ├── subsample_data.py        # Create dev subsets
│   ├── integration_test.sh      # End-to-end smoke test
│   └── evaluate_pipeline.py     # Post-run evaluation report
└── data/                        # Datasets (gitignored)
```
