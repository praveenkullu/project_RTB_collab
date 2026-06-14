#!/usr/bin/env bash
# deploy.sh — Phased startup of the RTB pipeline using docker-compose.yml
# Runs on the remote server (/opt/rtb) via Terraform remote-exec provisioner.
# Idempotent: safe to re-run.
set -euo pipefail

WORKDIR="/opt/rtb"
cd "$WORKDIR"

echo "==> [deploy] Starting RTB pipeline in $WORKDIR"
echo "==> [deploy] $(date)"

# ─── Helper: wait for a container's health status ────────────────────────────
wait_healthy() {
    local container="$1"
    local timeout="${2:-180}"
    local elapsed=0
    echo "    Waiting for $container to be healthy (timeout: ${timeout}s)..."
    while true; do
        status=$(docker inspect --format='{{.State.Health.Status}}' "$container" 2>/dev/null || echo "missing")
        if [ "$status" = "healthy" ]; then
            echo "    $container is healthy."
            return 0
        fi
        if [ "$elapsed" -ge "$timeout" ]; then
            echo "ERROR: $container did not become healthy within ${timeout}s (last status: $status)"
            docker logs --tail 30 "$container" 2>/dev/null || true
            exit 1
        fi
        sleep 5
        elapsed=$((elapsed + 5))
    done
}

# ─── Helper: wait for a container to be running (no healthcheck) ─────────────
wait_running() {
    local container="$1"
    local timeout="${2:-60}"
    local elapsed=0
    echo "    Waiting for $container to be running (timeout: ${timeout}s)..."
    while true; do
        status=$(docker inspect --format='{{.State.Status}}' "$container" 2>/dev/null || echo "missing")
        if [ "$status" = "running" ]; then
            echo "    $container is running."
            return 0
        fi
        if [ "$status" = "exited" ] || [ "$status" = "dead" ]; then
            echo "ERROR: $container exited unexpectedly."
            docker logs --tail 30 "$container" 2>/dev/null || true
            exit 1
        fi
        if [ "$elapsed" -ge "$timeout" ]; then
            echo "ERROR: $container did not start within ${timeout}s (last status: $status)"
            exit 1
        fi
        sleep 5
        elapsed=$((elapsed + 5))
    done
}

# ─── Pre-flight: check required data and model files ─────────────────────────
echo "==> [deploy] Checking required files..."

REQUIRED_FILES=(
    "data/avazu/avazu_dev.csv"
    "data/talkingdata/td_dev.csv"
    "ml/models/ctr_xgboost.json"
    "ml/models/ctr_encoders.pkl"
    "ml/models/isolation_forest.pkl"
    "ml/models/lightgbm_fraud.txt"
)

missing=0
for f in "${REQUIRED_FILES[@]}"; do
    if [ ! -f "$WORKDIR/$f" ]; then
        echo "  MISSING: $f"
        missing=$((missing + 1))
    else
        echo "  OK: $f"
    fi
done

if [ "$missing" -gt 0 ]; then
    echo ""
    echo "ERROR: $missing required file(s) are missing."
    echo "Run the following from your local machine to upload them:"
    echo ""
    echo "  SERVER_IP=<ip from terraform output>"
    echo "  rsync -avz --progress data/ root@\$SERVER_IP:/opt/rtb/data/"
    echo "  rsync -avz --progress ml/models/ root@\$SERVER_IP:/opt/rtb/ml/models/"
    echo ""
    echo "Then re-run: ssh root@\$SERVER_IP 'cd /opt/rtb && /tmp/deploy.sh'"
    exit 1
fi

# ─── Install systemd service ──────────────────────────────────────────────────
echo "==> [deploy] Installing systemd service..."
cp /tmp/rtb-pipeline.service /etc/systemd/system/rtb-pipeline.service
systemctl daemon-reload
systemctl enable rtb-pipeline

# ─── Phase 1: Infrastructure ──────────────────────────────────────────────────
echo ""
echo "==> [deploy] Phase 1: Starting infrastructure services..."
docker compose up -d kafka redis postgres jobmanager taskmanager prometheus grafana

echo "    Waiting for Kafka..."
wait_healthy kafka 180

echo "    Waiting for Redis..."
wait_healthy redis 60

echo "    Waiting for PostgreSQL..."
wait_healthy postgres 60

echo "    Waiting for Flink JobManager..."
wait_healthy jobmanager 120

echo "    Starting kafka-init to create topics..."
docker compose up -d kafka-init

# kafka-init is a one-shot container; wait for it to exit 0
echo "    Waiting for kafka-init to complete..."
timeout=120
elapsed=0
while true; do
    status=$(docker inspect --format='{{.State.Status}}' kafka-init 2>/dev/null || echo "missing")
    exit_code=$(docker inspect --format='{{.State.ExitCode}}' kafka-init 2>/dev/null || echo "-1")
    if [ "$status" = "exited" ] && [ "$exit_code" = "0" ]; then
        echo "    kafka-init completed successfully (topics created)."
        break
    fi
    if [ "$status" = "exited" ] && [ "$exit_code" != "0" ]; then
        echo "ERROR: kafka-init exited with code $exit_code"
        docker logs kafka-init
        exit 1
    fi
    if [ "$elapsed" -ge "$timeout" ]; then
        echo "ERROR: kafka-init did not complete within ${timeout}s"
        docker logs kafka-init
        exit 1
    fi
    sleep 5
    elapsed=$((elapsed + 5))
done

echo "    Verifying Kafka topics..."
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo "==> [deploy] Phase 1 complete."

# ─── Phase 2: Kafka Producers ─────────────────────────────────────────────────
echo ""
echo "==> [deploy] Phase 2: Starting Kafka producers..."
docker compose up -d avazu-producer talkingdata-producer

wait_running avazu-producer 60
wait_running talkingdata-producer 60

echo "==> [deploy] Phase 2 complete."

# ─── Phase 3: Flink Feature Extraction Jobs ───────────────────────────────────
echo ""
echo "==> [deploy] Phase 3: Waiting for Flink TaskManager to register..."

# Wait for TaskManager to connect and report available slots
timeout=180
elapsed=0
while true; do
    slots=$(curl -sf http://localhost:8081/taskmanagers 2>/dev/null \
            | jq '.taskmanagers | length' 2>/dev/null || echo "0")
    if [ "$slots" -ge 1 ]; then
        echo "    Flink TaskManager registered ($slots task manager(s) available)."
        break
    fi
    if [ "$elapsed" -ge "$timeout" ]; then
        echo "ERROR: Flink TaskManager did not register within ${timeout}s"
        echo "    Flink JobManager logs:"
        docker logs --tail 30 jobmanager
        exit 1
    fi
    sleep 5
    elapsed=$((elapsed + 5))
done

echo "    Starting Flink PyFlink jobs..."
docker compose up -d flink-ctr-job flink-fraud-job

# PyFlink jobs take time to start their embedded mini-clusters; wait for running
wait_running flink-ctr-job 120
wait_running flink-fraud-job 120

echo "==> [deploy] Phase 3 complete."

# ─── Phase 4: ML Services + Bid Engine ───────────────────────────────────────
echo ""
echo "==> [deploy] Phase 4: Starting ML services and bid engine..."
docker compose up -d ctr-service fraud-service

wait_healthy ctr-service 120
wait_healthy fraud-service 120

docker compose up -d bid-engine
wait_healthy bid-engine 120

echo "==> [deploy] Phase 4 complete."

# ─── Summary ──────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════════════╗"
echo "║          RTB Pipeline Deployment Complete                        ║"
echo "╚══════════════════════════════════════════════════════════════════╝"
echo ""
echo "  Running containers:"
docker ps --format "  {{.Names}}\t{{.Status}}" | sort
echo ""
SERVER_IP=$(curl -sf http://169.254.169.254/hetzner/v1/metadata/public-ipv4 2>/dev/null \
         || curl -sf -H "X-aws-ec2-metadata-token: $(curl -sf -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null)" \
              http://169.254.169.254/latest/meta-data/public-ipv4 2>/dev/null \
         || hostname -I | awk '{print $1}')
echo "  Grafana:     http://$SERVER_IP:3000  (admin / admin)"
echo "  Flink UI:    http://$SERVER_IP:8081"
echo "  CTR Service: http://$SERVER_IP:8001/health"
echo "  Fraud Svc:   http://$SERVER_IP:8002/health"
echo "  Bid Engine:  http://$SERVER_IP:8003/health"
echo ""
echo "  To run integration tests:"
echo "    ./scripts/integration_test.sh"
echo ""
