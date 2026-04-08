terraform {
  required_version = ">= 1.3.0"

  required_providers {
    hcloud = {
      source  = "hetznercloud/hcloud"
      version = "~> 1.45"
    }
  }
}

provider "hcloud" {
  token = var.hcloud_token
}

# ─── SSH Key ──────────────────────────────────────────────────────────────────

resource "hcloud_ssh_key" "rtb" {
  name       = "${var.server_name}-key"
  public_key = file(pathexpand(var.ssh_public_key_path))

  labels = {
    project = "rtb-pipeline"
  }
}

# ─── Firewall ─────────────────────────────────────────────────────────────────

resource "hcloud_firewall" "rtb" {
  name = "${var.server_name}-fw"

  # SSH
  dynamic "rule" {
    for_each = var.allowed_ssh_cidrs
    content {
      direction  = "in"
      protocol   = "tcp"
      port       = "22"
      source_ips = [rule.value]
    }
  }

  # Grafana
  rule {
    direction  = "in"
    protocol   = "tcp"
    port       = "3000"
    source_ips = ["0.0.0.0/0", "::/0"]
  }

  # Flink UI
  rule {
    direction  = "in"
    protocol   = "tcp"
    port       = "8081"
    source_ips = ["0.0.0.0/0", "::/0"]
  }

  # Prometheus (optional)
  dynamic "rule" {
    for_each = var.expose_prometheus ? [1] : []
    content {
      direction  = "in"
      protocol   = "tcp"
      port       = "9090"
      source_ips = ["0.0.0.0/0", "::/0"]
    }
  }

  # Bid Engine health/stats (optional)
  dynamic "rule" {
    for_each = var.expose_bid_engine ? [1] : []
    content {
      direction  = "in"
      protocol   = "tcp"
      port       = "8003"
      source_ips = ["0.0.0.0/0", "::/0"]
    }
  }

  labels = {
    project = "rtb-pipeline"
  }
}

# ─── Server ───────────────────────────────────────────────────────────────────

resource "hcloud_server" "rtb" {
  name         = var.server_name
  server_type  = var.server_type
  image        = var.server_image
  location     = var.server_location
  ssh_keys     = [hcloud_ssh_key.rtb.id]
  firewall_ids = [hcloud_firewall.rtb.id]

  labels = {
    project     = "rtb-pipeline"
    environment = "dev"
  }

  # ── Step 1: Upload provisioning scripts ──────────────────────────────────

  provisioner "file" {
    source      = "${path.module}/../scripts/provision.sh"
    destination = "/tmp/provision.sh"

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.ipv4_address
    }
  }

  provisioner "file" {
    source      = "${path.module}/../scripts/deploy.sh"
    destination = "/tmp/deploy.sh"

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.ipv4_address
    }
  }

  provisioner "file" {
    source      = "${path.module}/../scripts/rtb-pipeline.service"
    destination = "/tmp/rtb-pipeline.service"

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.ipv4_address
    }
  }

  # ── Step 2: Install Docker on remote ─────────────────────────────────────

  provisioner "remote-exec" {
    inline = [
      "chmod +x /tmp/provision.sh",
      "/tmp/provision.sh"
    ]

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.ipv4_address
    }
  }

  # ── Step 3: Pack project locally and upload ───────────────────────────────
  # Runs on the local machine; archives the entire project (excluding .git,
  # venv, __pycache__, .terraform, terraform state) then SCPs to server.
  # PROJECT_ROOT is two levels up from deploy/terraform/.

  provisioner "local-exec" {
    command = <<-EOT
      set -e
      PROJECT_ROOT="${path.module}/../.."
      TARBALL="/tmp/rtb-project-$(date +%s).tar.gz"
      echo "==> Packing project from $PROJECT_ROOT ..."
      tar czf "$TARBALL" \
        -C "$PROJECT_ROOT" \
        --exclude='.git' \
        --exclude='venv' \
        --exclude='.venv' \
        --exclude='__pycache__' \
        --exclude='*.pyc' \
        --exclude='*.egg-info' \
        --exclude='.pytest_cache' \
        --exclude='deploy/terraform/.terraform' \
        --exclude='deploy/terraform/terraform.tfstate*' \
        --exclude='deploy/terraform/.terraform.lock.hcl' \
        --exclude='.ext' \
        .
      echo "==> Uploading project to ${self.ipv4_address} ..."
      scp -o StrictHostKeyChecking=no \
          -o UserKnownHostsFile=/dev/null \
          -i "${pathexpand(var.ssh_private_key_path)}" \
          "$TARBALL" \
          "root@${self.ipv4_address}:/tmp/rtb-project.tar.gz"
      rm -f "$TARBALL"
      echo "==> Upload complete."
    EOT
  }

  # ── Step 4: Extract project and run phased deployment ────────────────────

  provisioner "remote-exec" {
    inline = [
      "mkdir -p /opt/rtb",
      "tar xzf /tmp/rtb-project.tar.gz -C /opt/rtb",
      "rm -f /tmp/rtb-project.tar.gz",
      "chmod +x /tmp/deploy.sh",
      "cd /opt/rtb && /tmp/deploy.sh"
    ]

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.ipv4_address
    }
  }
}
