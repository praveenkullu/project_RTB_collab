# RTB System - Operational Runbook

**Last Updated:** 2026-03-31

## Prerequisites

### System Requirements

- **Docker & Docker Compose** — Latest version
  ```bash
  docker --version          # >= 24.0
  docker-compose --version  # >= 2.20
  ```

- **Python 3.11+** — For training scripts
  ```bash
  python3 --version  # >= 3.11
  ```

- **RAM:** Minimum 8GB (standalone feature jobs); 16GB required if running PyFlink mini-cluster mode
- **Disk:** 50GB free for data + models + Docker images
- **Network:** Stable internet connection (for Kaggle data download)

### Kaggle Data Setup (One-time)

```bash
# 1. Create Kaggle account and generate API token
# Visit: https://www.kaggle.com/account/api

# 2. Place token file
mkdir -p ~/.kaggle
# Copy kaggle.json to ~/.kaggle/
chmod 600 ~/.kaggle/kaggle.json

# 3. Verify
kaggle --version
```

### Local Directories

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

# Ensure these exist:
mkdir -p data/avazu data/talkingdata ml/models
```

---

## Full Stack Startup (Step-by-Step)

### Phase 1: Download & Prepare Data

```bash
# This downloads ~500MB total, takes 5-10 minutes depending on network
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

# Download from Kaggle (requires kaggle API configured)
bash scripts/download_data.sh

# Output:
# data/avazu/train.csv          (40M rows)
# data/talkingdata/train.csv    (190M rows)

# Create smaller dev subsets (100K + 50K rows) for fast testing
python scripts/subsample_data.py

# Output:
# data/avazu/avazu_dev.csv          (100K rows)
# data/talkingdata/td_dev.csv       (50K rows)
```

**Expected Times:**
- Avazu download: 2-3 min
- TalkingData download: 3-5 min
- Subsampling: <1 min

**If downloads fail:**
- Check internet connection
- Verify Kaggle auth: `kaggle competitions list`
- Check disk space: `df -h`

---

### Phase 2: Train ML Models (Offline, ~30-60 min)

**IMPORTANT:** This runs locally (not in Docker)

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

# Install training dependencies
pip install -r ml/training/requirements.txt

# Train on dev subsets (fast, 3-10 minutes total)
python ml/training/train_ctr_xgboost.py --data data/avazu/avazu_dev.csv --dev
python ml/training/train_isolation_forest.py --data data/talkingdata/td_dev.csv --dev
python ml/training/train_lightgbm_fraud.py --data data/talkingdata/td_dev.csv --dev

# Verify models created:
ls -lh ml/models/
# Expected outputs:
#   ctr_xgboost.json
#   ctr_encoders.pkl
#   ctr_features.json
#   isolation_forest.pkl
#   if_features.json
#   lightgbm_fraud.txt
#   fraud_features.json
```

**For production models (uses full datasets, 30-60 min):**
```bash
# Omit --dev flag:
python ml/training/train_ctr_xgboost.py --data data/avazu/train.csv
python ml/training/train_isolation_forest.py --data data/talkingdata/train.csv
python ml/training/train_lightgbm_fraud.py --data data/talkingdata/train.csv
```

**Troubleshooting:**
- Out of memory? Use `--dev` flag for smaller dataset
- Import errors? Verify requirements: `pip install --upgrade -r ml/training/requirements.txt`
- Slow training? Check CPU usage; disable other processes

---

### Phase 3: Start Docker Infrastructure

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

# Start all services (automatic dependency resolution)
docker compose up -d

# Monitor startup (takes 30-60 seconds)
docker compose logs -f
```

**Watch for these messages:**
```
kafka | broker 1 started
postgres | database system is ready
redis | ready to accept connections
jobmanager | TaskExecutor.java:... Starting TaskExecutor
```

**Verify services are healthy:**
```bash
# Should all be "healthy" or "running"
docker compose ps

# Check individual service health:
docker compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
docker compose exec redis redis-cli PING
docker compose exec postgres pg_isready -U rtb -d rtb
```

**Common Startup Issues:**

| Issue | Cause | Fix |
|-------|-------|-----|
| `port 5432 already in use` | PostgreSQL running locally | `sudo systemctl stop postgresql` or change port in docker-compose.yml |
| `port 9092 already in use` | Kafka running locally | Kill local Kafka process |
| `Insufficient memory` | Not enough RAM | Close other applications or increase Docker memory limit |
| `kafka-init failed` | Kafka not ready | Wait 30s, run `docker compose up -d` again |
| `jobmanager unhealthy` | Java OutOfMemory | Increase Docker memory (Settings > Resources) |

---

### Phase 4: Verify Topics Created

```bash
# Check Kafka topics
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --list

# Expected output:
# bid-requests
# click-events
# enriched-bid-requests
# enriched-click-events
# fraud-alerts
```

---

### Phase 5: Start Producers (Data Streaming)

Producers are started automatically by `docker compose up -d`, but you can manage them individually:

```bash
# View producer logs
docker compose logs -f avazu-producer
docker compose logs -f talkingdata-producer

# Expected output (every 10-20 seconds):
# avazu-producer: Sent 5000 messages total
# talkingdata-producer: Sent 3000 messages total
```

**Monitor Kafka consumer group lag:**
```bash
docker compose exec kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 \
  --describe \
  --group bid-engine
```

---

### Phase 6: Verify Feature Extraction Jobs

The feature extraction jobs run in one of two modes depending on available RAM (see Issue 2 for switching instructions):

**Standalone mode (default — no JVM, ~25 MB each):**
```bash
docker compose logs flink-ctr-job | tail -5
docker compose logs flink-fraud-job | tail -5

# Expected:
# CTR feature standalone started — consuming bid-requests → enriched-bid-requests
# Fraud feature standalone started — consuming click-events → enriched-click-events
```

In standalone mode the Flink web UI at http://localhost:8081 will show **0 running jobs** — this is correct.

**PyFlink mini-cluster mode (requires 16GB+ free RAM):**
```bash
docker compose logs flink-ctr-job | tail -5
docker compose logs flink-fraud-job | tail -5

# Expected: "CTR Feature Extraction Job" and "Fraud Feature Extraction Job" appear in:
open http://localhost:8081  # Flink UI > Running Jobs
```

**Verify enriched topic is receiving data (both modes):**
```bash
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic enriched-bid-requests
# Expected: non-zero offsets on all 3 partitions
```

---

### Phase 7: Verify ML Services Health

```bash
# Check service startup
docker compose logs ctr-service
docker compose logs fraud-service

# Wait until you see:
# ctr-service: Model loaded from /app/models/ctr_xgboost.json
# fraud-service: LightGBM fraud model loaded, Isolation Forest loaded
```

**Test endpoints manually:**
```bash
# CTR Service health
curl -s http://localhost:8001/health | jq .

# Expected: {"status":"ok","model":"ctr_xgboost","loaded":true}

# Fraud Service health
curl -s http://localhost:8002/health | jq .

# Expected: {"status":"ok","lgb_loaded":true,"if_loaded":true}

# Bid Engine health
curl -s http://localhost:8003/health | jq .

# Expected: {"status":"ok","kafka_consumer":true,"db_pool":true}
```

---

### Phase 8: Verify Data Flow (Bid Logs Appearing)

```bash
# Wait ~60 seconds for first bids to process, then query PostgreSQL
docker compose exec postgres psql -U rtb -d rtb -c \
  "SELECT COUNT(*) as total_bids,
          COUNT(CASE WHEN decision='bid' THEN 1 END) as bids_placed,
          COUNT(CASE WHEN decision='no-bid' THEN 1 END) as no_bids,
          COUNT(CASE WHEN decision='fraud-reject' THEN 1 END) as fraud_rejections
   FROM bid_logs;"

# Expected (after 1-2 minutes):
# total_bids | bids_placed | no_bids | fraud_rejections
# ———————————|—————————————|—————————|——————————————————
#      500   |     150     |   300   |        50
```

**If no rows appear:**
1. Check Kafka has messages: `docker compose logs avazu-producer | tail -20`
2. Check Flink jobs are running: `docker compose logs flink-ctr-job | tail -20`
3. Check ML services are healthy: `curl http://localhost:8001/health`
4. Check bid-engine logs: `docker compose logs bid-engine`

---

## Health Check URLs

| Service | URL | Expected Response |
|---------|-----|-------------------|
| Flink | http://localhost:8081 | Flink web UI with 2 running jobs |
| Kafka (JMX) | http://localhost:9101 | JMX metrics endpoint |
| Prometheus | http://localhost:9090 | Prometheus UI with metrics |
| Grafana | http://localhost:3000 | Login page (admin/admin) |
| CTR Service | http://localhost:8001/health | `{"status":"ok","loaded":true}` |
| Fraud Service | http://localhost:8002/health | `{"status":"ok","lgb_loaded":true,"if_loaded":true}` |
| Bid Engine | http://localhost:8003/health | `{"status":"ok","kafka_consumer":true,"db_pool":true}` |

---

## Integration Testing

### Automated Test Suite

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

# Run comprehensive smoke test
bash scripts/integration_test.sh

# This script:
# 1. Checks all services are healthy
# 2. Verifies Kafka topics have data
# 3. Calls each ML service endpoint
# 4. Checks PostgreSQL has bid_logs
# 5. Verifies Prometheus is scraping metrics
```

**Expected output:**
```
✓ All services healthy
✓ Kafka topics populated
✓ CTR service responding
✓ Fraud service responding
✓ Bid engine consuming
✓ PostgreSQL logging decisions
✓ Prometheus scraping metrics
Integration test PASSED
```

### Manual Endpoint Testing

```bash
# 1. Test CTR Service
curl -X POST http://localhost:8001/predict \
  -H "Content-Type: application/json" \
  -d '{
    "C1": "1005",
    "banner_pos": "1",
    "site_id": "85f751fd",
    "app_id": "ecad2386",
    "device_type": "1",
    "hour": "14102118"
  }' | jq .

# Expected: {"ctr_score": 0.0123, "latency_ms": 15, "degraded": false}

# 2. Test Fraud Service
curl -X POST http://localhost:8002/score \
  -H "Content-Type: application/json" \
  -d '{
    "ip": "192.168.1.100",
    "channel": "5",
    "device": "1",
    "app": "10",
    "click_freq_1m": 5.0,
    "click_freq_10m": 15.0,
    "unique_apps_5m": 3.0,
    "dl_ratio_1h": 0.05
  }' | jq .

# Expected: {"fraud_score": 0.32, "is_fraud": false, "reason": "ensemble_score", ...}

# 3. Query Bid Logs
docker compose exec postgres psql -U rtb -d rtb -c \
  "SELECT request_id, decision, ctr_score, fraud_score, bid_price, latency_ms
   FROM bid_logs
   ORDER BY timestamp DESC
   LIMIT 5;"
```

---

## Performance Validation

### Check Real-Time Throughput

```bash
# Monitor Kafka producer throughput
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic bid-requests \
  --from-beginning \
  --max-messages 1000 \
  --timeout-ms 5000 | wc -l

# Should show ~500 messages in 5 seconds = 100 msg/s (tokens available)
# Dev rate is lower to fit in test environment
```

### Check Latency Percentiles

```bash
# Query Prometheus for P50/P95/P99 latencies
curl -s 'http://localhost:9090/api/v1/query?query=histogram_quantile(0.99,bid_e2e_latency_ms)' | jq .
```

### Generate Evaluation Report

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

# Wait at least 5-10 minutes of streaming, then:
python scripts/evaluate_pipeline.py --hours 1

# Output: docs/evaluation.md
# Contains:
# - Bid decision breakdown (bid/no-bid/fraud-reject counts)
# - Average CTR score, fraud score distributions
# - Decision latencies (P50/P95/P99)
# - Hourly throughput
# - Top rejected IPs
```

---

## Monitoring & Dashboards

### Grafana Setup

```bash
# 1. Open http://localhost:3000
# 2. Login: admin / admin
# 3. Home > Dashboards > RTB Dashboard (pre-configured)

# Or create your own:
# - Data source already added: Prometheus (http://prometheus:9090)
# - Pre-built queries available
```

### Prometheus Queries

```bash
# Total bid decisions in last hour
curl -s 'http://localhost:9090/api/v1/query?query=increase(bid_decision_total[1h])' | jq .

# CTR score distribution (last 5 minutes)
curl -s 'http://localhost:9090/api/v1/query?query=rate(ctr_prediction_score_bucket[5m])' | jq .

# Fraud service latency P99
curl -s 'http://localhost:9090/api/v1/query?query=histogram_quantile(0.99,rate(http_request_duration_seconds_bucket{job="fraud-service"}[5m]))' | jq .
```

### Alert Rules (Active)

Check `/monitoring/alerting/rules.yml`:

| Alert | Condition | Severity | Action |
|-------|-----------|----------|--------|
| HighLatency | P99 > 500ms for 5 min | WARNING | Investigate service bottleneck |
| HighFraudRate | Fraud rejections > 50% for 10 min | WARNING | Check for attack or model drift |
| ServiceDown | Service unreachable for 1 min | CRITICAL | Restart service or investigate |
| KafkaConsumerLagHigh | Lag > 10K for 5 min | WARNING | Check Bid Engine processing |

---

## Common Issues & Troubleshooting

### Issue 1: Kafka KRaft Startup Failures

**Symptom:** `kafka-init` container exits with error, topics not created

**Cause:** Kafka broker not fully initialized when init container tries to create topics

**Fix:**
```bash
# Wait for healthy status
docker compose up -d kafka
docker compose wait kafka  # May not work; instead:

# Manual wait loop
for i in {1..30}; do
  docker compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 && break
  sleep 2
done

# Then create topics manually
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic bid-requests --partitions 3 --replication-factor 1
```

### Issue 2: PyFlink Job Failures / JVM Crash

**Symptom A:** Flink jobs show "FAILED" in web UI; container logs show Java errors

**Symptom B:** Container logs show `SIGSEGV` / `G1ParScanThreadState` JVM crash and containers restart repeatedly

**Cause of Symptom A:**
1. Java version mismatch
2. Python dependencies missing
3. Kafka connection timeout

**Cause of Symptom B:** Insufficient RAM. The PyFlink local mini-cluster requires ~1–1.5 GB JVM heap **per job** on top of the rest of the stack. On machines with less than ~4 GB free, the G1 GC crashes under memory pressure.

**Fix for Symptom A:**
```bash
# Check Flink logs
docker compose logs flink-ctr-job | grep -i error

# Rebuild Flink job images
docker compose build flink-ctr-job flink-fraud-job

# Ensure Kafka and Redis are healthy BEFORE starting Flink
docker compose up -d kafka redis
docker compose up -d jobmanager taskmanager
docker compose up -d flink-ctr-job flink-fraud-job
```

**Fix for Symptom B — Switch to standalone mode (no JVM):**

Edit `docker-compose.flink.yml` and change the two `command:` lines:
```yaml
# Standalone (no JVM, ~25 MB per job):
command: ["python3", "ctr_feature_standalone.py"]
command: ["python3", "fraud_feature_standalone.py"]

# PyFlink mini-cluster (needs ~1.5 GB free per job):
command: ["python3", "ctr_feature_job.py"]
command: ["python3", "fraud_feature_job.py"]
```

Then apply without rebuild (both scripts are already in the image):
```bash
docker compose -f docker-compose.infra.yml -f docker-compose.flink.yml up -d --no-deps flink-ctr-job flink-fraud-job
```

Standalone mode writes the same Redis keys with the same TTLs. The only difference is windowing: standalone uses time-bucketed Redis counters instead of proper Flink event-time windows.

### Issue 3: ML Services Won't Start (Model Not Found)

**Symptom:** CTR/Fraud service containers exit immediately

**Cause:** ML model files not in `ml/models/` directory

**Fix:**
```bash
# Check that models exist
ls -la ml/models/

# If missing, train them first:
python ml/training/train_ctr_xgboost.py --data data/avazu/avazu_dev.csv --dev
python ml/training/train_isolation_forest.py --data data/talkingdata/td_dev.csv --dev
python ml/training/train_lightgbm_fraud.py --data data/talkingdata/td_dev.csv --dev

# Then restart services
docker compose restart ctr-service fraud-service
```

### Issue 4: PostgreSQL Connection Refused

**Symptom:** Bid Engine logs: "could not connect to server: Connection refused"

**Cause:** PostgreSQL not ready or port already in use

**Fix:**
```bash
# Check if PostgreSQL is running
docker compose ps postgres

# If running, wait for health check to pass
docker compose wait postgres  # May not work; instead:
sleep 15 && docker compose exec postgres pg_isready -U rtb

# If port 5432 in use locally
# Stop local PostgreSQL:
sudo systemctl stop postgresql

# Or change Docker Compose port mapping:
# In docker-compose.yml, change postgres ports from "5432:5432" to "5433:5432"
```

### Issue 5: Redis Connection Timeout

**Symptom:** Flink jobs log warnings: "Connection refused (redis)"

**Cause:** Redis not started or slow startup

**Fix:**
```bash
# Ensure Redis is running
docker compose up -d redis

# Check connectivity
docker compose exec redis redis-cli PING

# If timeouts still occur, increase socket timeout in jobs:
# Edit flink-jobs/ctr_feature_job.py, fraud_feature_job.py
# Change socket_timeout=2 to socket_timeout=5
```

### Issue 6: Docker Network Split Across Compose Files

**Symptom:** Producers log `Failed to resolve 'kafka:29092': Name or service not known` or `Connection refused` even though Kafka container is running. `bid_logs` stays empty.

**Cause:** Docker Compose adds a project-name prefix to networks unless a `name:` field is set. If the infra stack (`docker-compose.infra.yml`) creates `rtb-net` but ML services are started with the main `docker-compose.yml` (no `name:` field), Docker creates a second network `project_rtb_collab_rtb-net`. Some containers end up on different networks and cannot reach each other.

**Diagnosis:**
```bash
docker network ls | grep rtb
# Problem: two rtb networks exist
#   project_rtb_collab_rtb-net   (ML services, Kafka)
#   rtb-net                       (producers, Flink jobs)

docker network inspect rtb-net --format '{{range .Containers}}{{.Name}} {{end}}'
docker network inspect project_rtb_collab_rtb-net --format '{{range .Containers}}{{.Name}} {{end}}'
# Kafka and producers should be on the SAME network
```

**Fix:** Connect split containers to the network where Kafka is actually listening, then restart them so rdkafka gets fresh DNS:
```bash
# Find which network Kafka is on:
docker inspect kafka --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}: {{$v.IPAddress}}{{"\n"}}{{end}}'

# Connect all other containers to that same network, e.g.:
docker network connect project_rtb_collab_rtb-net avazu-producer
docker network connect project_rtb_collab_rtb-net talkingdata-producer
docker network connect project_rtb_collab_rtb-net flink-ctr-job
docker network connect project_rtb_collab_rtb-net flink-fraud-job

# Restart containers to flush rdkafka's cached IP
docker restart avazu-producer talkingdata-producer flink-ctr-job flink-fraud-job
```

**Prevention:** Always start the full stack with a single compose command so all containers share one network definition:
```bash
docker compose up -d          # uses docker-compose.yml (defines rtb-net)
# OR
docker compose -f docker-compose.infra.yml -f docker-compose.flink.yml up -d
```
Never mix `docker compose up` (main file) with `docker compose -f docker-compose.infra.yml up` for different service groups.

---

### Issue 7: No Data Flowing (Empty bid_logs)

**Symptom:** After 2 minutes, `SELECT COUNT(*) FROM bid_logs;` returns 0

**Cause:**
1. Producers not running or not reaching Kafka (see Issue 6 for network split)
2. Feature extraction jobs not processing
3. Bid engine not consuming
4. ML services offline

**Diagnosis:**
```bash
# 1. Check producers are sending
docker compose logs avazu-producer | grep "Sent.*messages"
# If you see "Failed to resolve kafka" — see Issue 6 (network split)

# 2. Check Kafka has data
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic bid-requests

# 3. Check feature extraction jobs are running
docker compose logs flink-ctr-job | tail -5
# Standalone: expect "CTR feature standalone started"
# PyFlink: expect no JVM crash, job visible at http://localhost:8081

# 4. Check enriched topics have data
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic enriched-bid-requests
# Should show non-zero offsets

# 5. Check bid-engine consumer group is active
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group bid-engine

# 6. Check ML services are responding
curl http://localhost:8001/health
curl http://localhost:8002/health
```

---

## Scaling & Performance Tuning

### Increase Kafka Throughput

```yaml
# In docker-compose.yml, producers:
avazu-producer:
  environment:
    PRODUCER_RATE: "2000"  # was 500

talkingdata-producer:
  environment:
    PRODUCER_RATE: "1000"  # was 300
```

Then restart:
```bash
docker compose restart avazu-producer talkingdata-producer
```

### Increase Flink Parallelism (PyFlink mode only)

This applies only when running `ctr_feature_job.py` / `fraud_feature_job.py`. Standalone scripts are single-threaded.

```python
# In flink-jobs/ctr_feature_job.py:
env.set_parallelism(4)  # was 2

# In flink-jobs/fraud_feature_job.py:
env.set_parallelism(4)  # was 2
```

Rebuild and restart:
```bash
docker compose build flink-ctr-job flink-fraud-job
docker compose restart flink-ctr-job flink-fraud-job
```

### Increase PostgreSQL Connection Pool

```python
# In services/bid-engine/db_logger.py:
pool = await asyncpg.create_pool(
    min_size=10,  # was 5
    max_size=20,  # was 10
    ...
)
```

### Increase Redis Memory

```yaml
# In docker-compose.yml, redis:
command: >
  redis-server --maxmemory 512mb --maxmemory-policy allkeys-lru
```

Restart:
```bash
docker compose restart redis
```

---

## Graceful Shutdown

```bash
# Stop all containers (services save state)
docker compose down

# To remove volumes (reset state):
docker compose down -v

# To see what will be removed:
docker compose config --volumes
```

**Expected behavior:**
- Flink jobs checkpoint state before shutting down
- PostgreSQL closes connections gracefully
- Kafka flushes all messages

---

## Teardown & Cleanup

### Complete Cleanup

```bash
cd /home/praveen/LTU/MCS7013/project/dev/project_RTB_collab

# Stop all containers and remove volumes
docker compose down -v

# Remove generated artifacts (optional)
rm -rf ml/models/*
rm -rf data/*

# Remove Docker images (optional)
docker rmi ctr-service fraud-service bid-engine flink-ctr-job flink-fraud-job
```

### Selective Cleanup

```bash
# Just stop services without removing state
docker compose stop

# Remove only unused volumes
docker volume prune -f

# Remove only specific service
docker compose down --remove-orphans kafka
```

---

## Maintenance Tasks

### Weekly

```bash
# Check container resource usage
docker stats

# Check disk space
df -h

# Prune unused Docker images/volumes
docker image prune -f --filter "until=168h"
docker volume prune -f

# Backup PostgreSQL
docker compose exec postgres pg_dump -U rtb rtb > backup_$(date +%Y%m%d).sql
```

### Monthly

```bash
# Review alerting rules for noise
cat monitoring/alerting/rules.yml

# Check model drift via evaluation report
python scripts/evaluate_pipeline.py --hours 720  # last 30 days

# Update base images
docker compose pull
docker compose up -d
```

### Before Major Changes

```bash
# Backup entire state
docker compose exec postgres pg_dump -U rtb rtb > pre_change_backup.sql
docker compose exec redis redis-cli BGSAVE
tar czf flink_checkpoints_backup.tar.gz flink-checkpoints/

# Document current configuration
cp docker-compose.yml docker-compose.yml.bak
cp .env .env.bak
```

---

## Disaster Recovery

### Scenario 1: PostgreSQL Data Loss

```bash
# If you have a backup:
docker compose exec postgres psql -U rtb rtb < backup_20240101.sql

# Otherwise, restart from clean state:
docker compose down -v
docker compose up -d postgres
# Tables will be recreated from db/init.sql
```

### Scenario 2: Redis Cache Loss

```bash
# Redis is ephemeral; simply restart
docker compose restart redis

# Features will repopulate from Flink
# Services will use defaults if cache misses occur
```

### Scenario 3: Feature Extraction Job Stuck

**Standalone mode:**
```bash
# Simply restart the containers
docker compose restart flink-ctr-job flink-fraud-job

# Features will repopulate from live stream within seconds
```

**PyFlink mini-cluster mode:**
```bash
# Cancel via Flink REST API
curl -s http://localhost:8081/jobs | jq '.jobs[].id'
docker compose exec jobmanager flink cancel <JOB_ID>

# Or restart task manager
docker compose restart taskmanager

# Or restart all Flink:
docker compose restart jobmanager taskmanager flink-ctr-job flink-fraud-job
```

If PyFlink jobs keep crashing after restart (JVM SIGSEGV), switch to standalone mode — see Issue 2.

---

## Performance Baseline

**Expected Behavior (Dev Subset with 500 + 300 msg/s):**

| Metric | Expected | Upper Bound |
|--------|----------|-------------|
| End-to-end latency (P50) | 30-50ms | 100ms |
| End-to-end latency (P99) | 150-200ms | 500ms |
| Kafka consumer lag | <500 msgs | 10,000 msgs |
| Bid decision rate | ~800/sec | — |
| CTR service latency | 10-20ms | 50ms |
| Fraud service latency | 30-50ms | 100ms |
| PostgreSQL insert latency | <5ms | 20ms |
| CPU usage (bid-engine) | 10-20% | 50% |
| Memory usage (total stack) | 4-5 GB | 8 GB |

---

## Support & Debugging

### Enabling Debug Logging

```bash
# Bid Engine
docker compose set-environment bid-engine LOG_LEVEL=DEBUG
docker compose restart bid-engine

# Flink jobs
docker compose set-environment flink-ctr-job FLINK_ENV_LOG_LEVEL=DEBUG
docker compose restart flink-ctr-job
```

### Collecting Diagnostics

```bash
# Export all logs
docker compose logs --timestamps > logs_$(date +%Y%m%d_%H%M%S).txt

# Export service status
docker compose ps > status.txt
docker stats > stats.txt

# Export Prometheus metrics
curl -s http://localhost:9090/api/v1/targets > prometheus_targets.json

# Export database state
docker compose exec postgres pg_dump -U rtb rtb > db_backup.sql
```

### Getting Help

Collect diagnostics and check:
1. Recent logs: `docker compose logs --tail=100`
2. Prometheus alerts: http://localhost:9090/alerts
3. Grafana status dashboard
4. Service health endpoints
5. Kafka topic lag
6. Database row counts
