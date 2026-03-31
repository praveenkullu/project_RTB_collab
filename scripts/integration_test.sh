#!/usr/bin/env bash
# End-to-end smoke test for the RTB pipeline.
# Requires: all services running via docker compose up -d
# Usage: ./scripts/integration_test.sh

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

PASS=0
FAIL=0

check() {
    local name="$1"
    local cmd="$2"
    if eval "$cmd" &>/dev/null; then
        echo "  [PASS] $name"
        ((PASS++)) || true
    else
        echo "  [FAIL] $name"
        ((FAIL++)) || true
    fi
}

echo ""
echo "==> Waiting for services to be healthy (up to 120s)..."
for service in ctr-service fraud-service bid-engine; do
    for i in $(seq 1 24); do
        port=$([ "$service" = "ctr-service" ] && echo 8001 || ([ "$service" = "fraud-service" ] && echo 8002 || echo 8003))
        if curl -sf "http://localhost:$port/health" &>/dev/null; then
            echo "    $service: healthy"
            break
        fi
        sleep 5
    done
done

echo ""
echo "==> Infrastructure checks..."
check "Kafka broker reachable"     "docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092"
check "Kafka topics exist"         "docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 | grep -q bid-requests"
check "Redis PING"                 "docker exec redis redis-cli PING | grep -q PONG"
check "PostgreSQL schema exists"   "docker exec postgres psql -U rtb -d rtb -c '\dt' | grep -q bid_logs"
check "Flink dashboard reachable"  "curl -sf http://localhost:8081/overview"

echo ""
echo "==> Service health checks..."
check "CTR service healthy"     "curl -sf http://localhost:8001/health | grep -q loaded"
check "Fraud service healthy"   "curl -sf http://localhost:8002/health | grep -q loaded"
check "Bid engine healthy"      "curl -sf http://localhost:8003/health | grep -q ok"

echo ""
echo "==> Waiting 60s for data to flow through pipeline..."
sleep 60

echo ""
echo "==> Data flow checks..."
check "Bid logs written to PostgreSQL" \
    "docker exec postgres psql -U rtb -d rtb -c 'SELECT COUNT(*) FROM bid_logs' | grep -E '[0-9]+ row'"
check "Redis CTR features exist" \
    "docker exec redis redis-cli KEYS 'ctr:app:*' | grep -v '(empty'"
check "Redis fraud features exist" \
    "docker exec redis redis-cli KEYS 'fraud:*' | grep -v '(empty'"

echo ""
echo "==> Prometheus metrics..."
check "CTR service metrics in Prometheus" \
    "curl -sf 'http://localhost:9090/api/v1/query?query=up{job=\"ctr-service\"}' | grep -q '\"value\"'"
check "Bid decision counter exists" \
    "curl -sf 'http://localhost:8003/metrics' | grep -q bid_decision_total"

echo ""
echo "==> CTR service prediction test..."
check "CTR /predict returns score" \
    "curl -sf -X POST http://localhost:8001/predict -H 'Content-Type: application/json' \
     -d '{\"C1\":\"1005\",\"banner_pos\":\"0\",\"site_id\":\"1fbe01fe\",\"app_id\":\"ecad2386\",\"device_ip\":\"ddd2926e\",\"hour\":\"14102100\"}' \
     | grep -q ctr_score"

echo ""
echo "==> Fraud service scoring test..."
check "Fraud /score returns score" \
    "curl -sf -X POST http://localhost:8002/score -H 'Content-Type: application/json' \
     -d '{\"ip\":\"1.2.3.4\",\"channel\":\"100\",\"device\":\"1\",\"os\":\"13\",\"app\":\"12\"}' \
     | grep -q fraud_score"

echo ""
echo "══════════════════════════════════════════════"
echo "Results: PASS=$PASS  FAIL=$FAIL"
echo "══════════════════════════════════════════════"

if [ "$FAIL" -gt 0 ]; then
    exit 1
fi
