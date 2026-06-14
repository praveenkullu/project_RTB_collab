provider "aws" {
  region     = var.aws_region
  access_key = var.aws_access_key != "" ? var.aws_access_key : null
  secret_key = var.aws_secret_key != "" ? var.aws_secret_key : null
}

# ─── AMI ──────────────────────────────────────────────────────────────────────
# Latest Ubuntu 22.04 LTS from Canonical (owner 099720109477).
# Only looked up when ami_id variable is left empty.

data "aws_ami" "ubuntu" {
  count       = var.ami_id == "" ? 1 : 0
  most_recent = true
  owners      = ["099720109477"]

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd/ubuntu-jammy-22.04-amd64-server-*"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

locals {
  ami_id = var.ami_id != "" ? var.ami_id : data.aws_ami.ubuntu[0].id
}

# ─── SSH Key Pair ─────────────────────────────────────────────────────────────

resource "aws_key_pair" "rtb" {
  key_name   = "${var.server_name}-key"
  public_key = file(pathexpand(var.ssh_public_key_path))

  tags = {
    Project = "rtb-pipeline"
  }
}

# ─── VPC & Networking ─────────────────────────────────────────────────────────
# Dedicated VPC so terraform destroy removes everything cleanly.

resource "aws_vpc" "rtb" {
  cidr_block           = "10.10.0.0/24"
  enable_dns_hostnames = true
  enable_dns_support   = true

  tags = {
    Name    = "${var.server_name}-vpc"
    Project = "rtb-pipeline"
  }
}

resource "aws_internet_gateway" "rtb" {
  vpc_id = aws_vpc.rtb.id

  tags = {
    Name    = "${var.server_name}-igw"
    Project = "rtb-pipeline"
  }
}

resource "aws_subnet" "rtb" {
  vpc_id                  = aws_vpc.rtb.id
  cidr_block              = "10.10.0.0/24"
  map_public_ip_on_launch = true

  tags = {
    Name    = "${var.server_name}-subnet"
    Project = "rtb-pipeline"
  }
}

resource "aws_route_table" "rtb" {
  vpc_id = aws_vpc.rtb.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.rtb.id
  }

  tags = {
    Name    = "${var.server_name}-rt"
    Project = "rtb-pipeline"
  }
}

resource "aws_route_table_association" "rtb" {
  subnet_id      = aws_subnet.rtb.id
  route_table_id = aws_route_table.rtb.id
}

# ─── Security Group ───────────────────────────────────────────────────────────

resource "aws_security_group" "rtb" {
  name        = "${var.server_name}-sg"
  description = "RTB Pipeline — inbound rules matching Hetzner firewall"
  vpc_id      = aws_vpc.rtb.id

  # SSH
  dynamic "ingress" {
    for_each = var.allowed_ssh_cidrs
    content {
      description = "SSH"
      from_port   = 22
      to_port     = 22
      protocol    = "tcp"
      cidr_blocks = [ingress.value]
    }
  }

  # Grafana
  ingress {
    description = "Grafana"
    from_port   = 3000
    to_port     = 3000
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  # Flink UI
  ingress {
    description = "Flink UI"
    from_port   = 8081
    to_port     = 8081
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  # Prometheus (optional)
  dynamic "ingress" {
    for_each = var.expose_prometheus ? [1] : []
    content {
      description = "Prometheus"
      from_port   = 9090
      to_port     = 9090
      protocol    = "tcp"
      cidr_blocks = ["0.0.0.0/0"]
    }
  }

  # Bid Engine (optional)
  dynamic "ingress" {
    for_each = var.expose_bid_engine ? [1] : []
    content {
      description = "Bid Engine"
      from_port   = 8003
      to_port     = 8003
      protocol    = "tcp"
      cidr_blocks = ["0.0.0.0/0"]
    }
  }

  # All egress (required for Docker pulls and apt)
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name    = "${var.server_name}-sg"
    Project = "rtb-pipeline"
  }
}

# ─── EC2 Instance ─────────────────────────────────────────────────────────────

resource "aws_instance" "rtb" {
  ami                         = local.ami_id
  instance_type               = var.instance_type
  key_name                    = aws_key_pair.rtb.key_name
  subnet_id                   = aws_subnet.rtb.id
  vpc_security_group_ids      = [aws_security_group.rtb.id]
  associate_public_ip_address = true

  root_block_device {
    volume_type = "gp3"
    volume_size = var.root_volume_size
    encrypted   = true

    tags = {
      Name    = "${var.server_name}-root"
      Project = "rtb-pipeline"
    }
  }

  # Enable root SSH before provisioners run.
  # Ubuntu AMIs default to the 'ubuntu' user. cloud-init copies the
  # authorized_keys to root and enables PermitRootLogin. This keeps
  # provision.sh and deploy.sh unchanged (they assume root).
  user_data = <<-EOF
    #!/bin/bash
    set -e
    mkdir -p /root/.ssh
    cp /home/ubuntu/.ssh/authorized_keys /root/.ssh/authorized_keys
    chmod 700 /root/.ssh
    chmod 600 /root/.ssh/authorized_keys
    echo "PermitRootLogin prohibit-password" >> /etc/ssh/sshd_config
    systemctl restart sshd
  EOF

  # Spot instance (optional — ~60-70% cost savings)
  dynamic "instance_market_options" {
    for_each = var.use_spot_instance ? [1] : []
    content {
      market_type = "spot"
      spot_options {
        max_price                      = var.spot_max_price != "" ? var.spot_max_price : null
        instance_interruption_behavior = "stop"
      }
    }
  }

  tags = {
    Name        = var.server_name
    Project     = "rtb-pipeline"
    Environment = "dev"
  }

  # ── Step 0: Wait for cloud-init (enables root SSH) ──────────────────────
  # Connects as 'ubuntu' (available immediately from AWS key injection) and
  # waits until cloud-init finishes — which includes our root SSH setup script.

  provisioner "remote-exec" {
    inline = [
      "cloud-init status --wait",
      "echo 'cloud-init complete — root SSH is now enabled'"
    ]

    connection {
      type        = "ssh"
      user        = "ubuntu"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.public_ip
      timeout     = "5m"
    }
  }

  # ── Step 1: Upload provisioning scripts ──────────────────────────────────

  provisioner "file" {
    source      = "${path.module}/../../scripts/provision.sh"
    destination = "/tmp/provision.sh"

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.public_ip
    }
  }

  provisioner "file" {
    source      = "${path.module}/../../scripts/deploy.sh"
    destination = "/tmp/deploy.sh"

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.public_ip
    }
  }

  provisioner "file" {
    source      = "${path.module}/../../scripts/rtb-pipeline.service"
    destination = "/tmp/rtb-pipeline.service"

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.public_ip
    }
  }

  # ── Step 2: Install Docker on the remote instance ─────────────────────────

  provisioner "remote-exec" {
    inline = [
      "chmod +x /tmp/provision.sh",
      "/tmp/provision.sh"
    ]

    connection {
      type        = "ssh"
      user        = "root"
      private_key = file(pathexpand(var.ssh_private_key_path))
      host        = self.public_ip
    }
  }

  # ── Step 3: Pack project locally and upload ───────────────────────────────
  # PROJECT_ROOT is three levels up from deploy/terraform/aws/.

  provisioner "local-exec" {
    command = <<-EOT
      set -e
      PROJECT_ROOT="${path.module}/../../.."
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
        --exclude='deploy/terraform/aws/.terraform' \
        --exclude='deploy/terraform/aws/terraform.tfstate*' \
        --exclude='deploy/terraform/aws/.terraform.lock.hcl' \
        --exclude='.ext' \
        .
      echo "==> Uploading project to ${self.public_ip} ..."
      scp -o StrictHostKeyChecking=no \
          -o UserKnownHostsFile=/dev/null \
          -i "${pathexpand(var.ssh_private_key_path)}" \
          "$TARBALL" \
          "root@${self.public_ip}:/tmp/rtb-project.tar.gz"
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
      host        = self.public_ip
    }
  }
}
