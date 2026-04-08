#!/usr/bin/env bash
# provision.sh — Install Docker + Docker Compose plugin on Ubuntu 22.04
# Runs on the remote server via Terraform remote-exec provisioner.
# Idempotent: safe to re-run if provisioning fails mid-way.
set -euo pipefail

echo "==> [provision] Starting Docker installation on $(hostname)"

export DEBIAN_FRONTEND=noninteractive

# ── System update ─────────────────────────────────────────────────────────────
apt-get update -qq
apt-get install -y -qq \
    ca-certificates \
    curl \
    gnupg \
    lsb-release \
    jq \
    wget \
    htop

# ── Docker official repository ────────────────────────────────────────────────
if ! command -v docker &>/dev/null; then
    echo "==> [provision] Installing Docker..."
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
        | gpg --dearmor -o /etc/apt/keyrings/docker.gpg
    chmod a+r /etc/apt/keyrings/docker.gpg

    echo \
      "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
      https://download.docker.com/linux/ubuntu \
      $(lsb_release -cs) stable" \
      | tee /etc/apt/sources.list.d/docker.list > /dev/null

    apt-get update -qq
    apt-get install -y -qq \
        docker-ce \
        docker-ce-cli \
        containerd.io \
        docker-buildx-plugin \
        docker-compose-plugin
else
    echo "==> [provision] Docker already installed, skipping."
fi

# ── Enable and start Docker ───────────────────────────────────────────────────
systemctl enable docker
systemctl start docker

# ── Verify ────────────────────────────────────────────────────────────────────
echo "==> [provision] Docker version: $(docker --version)"
echo "==> [provision] Docker Compose version: $(docker compose version)"

# ── Tune kernel settings for Kafka + Flink ───────────────────────────────────
# Kafka recommends vm.max_map_count for JVM off-heap memory maps
sysctl -w vm.max_map_count=262144
echo "vm.max_map_count=262144" >> /etc/sysctl.d/99-rtb.conf

echo "==> [provision] Done. Docker is ready."
