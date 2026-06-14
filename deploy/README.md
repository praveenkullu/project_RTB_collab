# RTB Pipeline — Terraform Deployment (Hetzner Cloud)

Deploys the full RTB streaming pipeline with Flink enabled to a single Hetzner Cloud CX42 VM.

- **Cost:** ~$14.49/month (billed hourly — destroy when not in use)
- **VM:** CX42 — 4 vCPU / 16 GB RAM / 160 GB disk / Ubuntu 22.04
- **Region:** Falkenstein, Germany (fsn1)

## Prerequisites

1. **Terraform** ≥ 1.3 installed locally
   ```bash
   terraform -version
   ```

2. **Hetzner Cloud account** with an API token
   - Create at: https://console.hetzner.cloud → (your project) → Security → API Tokens
   - Use a **Read+Write** token

3. **SSH key pair** (default: `~/.ssh/id_rsa` / `~/.ssh/id_rsa.pub`)
   ```bash
   ls ~/.ssh/id_rsa.pub   # must exist
   ```

4. **Data files and ML models trained locally:**
   ```
   data/avazu/avazu_dev.csv
   data/talkingdata/td_dev.csv
   ml/models/ctr_xgboost.json
   ml/models/ctr_encoders.pkl
   ml/models/isolation_forest.pkl
   ml/models/lightgbm_fraud.txt
   ```
   If models are not yet trained, run from the project root:
   ```bash
   cd ml/training && pip install -r requirements.txt
   python train_ctr_xgboost.py --dev
   python train_isolation_forest.py --dev
   python train_lightgbm_fraud.py --dev
   ```

---

## Quick Start

### 1. Configure variables

```bash
cd deploy/terraform
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars` and set your `hcloud_token`. Optionally restrict SSH:

```hcl
hcloud_token      = "your-token-here"
allowed_ssh_cidrs = ["YOUR.IP.HERE/32"]   # find your IP: curl https://api.ipify.org
```

### 2. Initialize Terraform

```bash
terraform init
```

Downloads the Hetzner provider (~2 MB).

### 3. Preview the plan

```bash
terraform plan
```

Should show **3 resources to create**: `hcloud_firewall`, `hcloud_server`, `hcloud_ssh_key`.

### 4. Deploy

```bash
terraform apply
```

Type `yes` when prompted. This will:
- Create the Hetzner VM (~30 seconds)
- Install Docker on the server (~2 minutes)
- Upload the project files (~1–5 minutes depending on data size)
- Run the phased startup sequence (~10–15 minutes for first Docker build)

**Total time: approximately 15–20 minutes on first run.**

When complete, Terraform prints:

```
Outputs:
  grafana_url           = "http://<IP>:3000"
  flink_ui_url          = "http://<IP>:8081"
  ssh_command           = "ssh root@<IP>"
  server_ip             = "<IP>"
  monthly_cost_estimate = "~$14.49/month for cx42 ..."
```

### 5. Verify the deployment

```bash
# SSH into the server
ssh root@<IP>

# Check all containers are running
docker ps --format "table {{.Names}}\t{{.Status}}"

# Run the integration test
cd /opt/rtb && ./scripts/integration_test.sh
```

Expected: 14 containers in `Up` or `Up (healthy)` state.

Open in browser:
- **Grafana**: `http://<IP>:3000` (login: `admin` / `admin`)
- **Flink UI**: `http://<IP>:8081` (should show 2 running jobs)

---

## Teardown

```bash
terraform destroy
```

This removes the server and firewall from Hetzner. **Billing stops immediately.**

> Data on the server disk is permanently deleted. Back up anything you need first.

---

## Re-deploying

If you need to redeploy (e.g., after `terraform destroy`):

```bash
terraform apply
```

Terraform recreates the server and re-runs provisioning from scratch.

---

## Troubleshooting

### Provisioning failed mid-way

Terraform marks the server resource as "tainted". Fix the issue and re-apply:

```bash
terraform apply   # will destroy and recreate the server
```

Or, if the server is otherwise healthy, SSH in and re-run deploy manually:

```bash
ssh root@<IP>
cd /opt/rtb && /tmp/deploy.sh
```

### Data files were missing during deploy

If `deploy.sh` exits with "required file(s) are missing", upload them from local:

```bash
SERVER_IP=$(terraform output -raw server_ip)
rsync -avz --progress data/ root@$SERVER_IP:/opt/rtb/data/
rsync -avz --progress ml/models/ root@$SERVER_IP:/opt/rtb/ml/models/
ssh root@$SERVER_IP 'cd /opt/rtb && /tmp/deploy.sh'
```

### Flink UI shows no jobs

PyFlink jobs take 2–3 minutes to start their embedded mini-cluster. Wait and refresh.
If jobs are still missing after 5 minutes:

```bash
docker logs flink-ctr-job --tail 50
docker logs flink-fraud-job --tail 50
```

Common cause: Flink TaskManager not yet registered when jobs started. Fix:

```bash
docker compose restart flink-ctr-job flink-fraud-job
```

### OOM / containers restarting

If containers are OOM-killed (check with `docker events` or `dmesg | grep oom`):

```bash
# Change server_type in terraform.tfvars to cx52 (32 GB / ~$28/mo)
server_type = "cx52"
terraform apply   # recreates server with more RAM
```

### Services not persisting after reboot

Check systemd service:

```bash
systemctl status rtb-pipeline
journalctl -u rtb-pipeline -n 50
```

---

## File Structure

```
deploy/
├── terraform/
│   ├── main.tf                    # Hetzner provider, SSH key, firewall, server + provisioners
│   ├── variables.tf               # Input variables
│   ├── outputs.tf                 # Server IP, URLs
│   └── terraform.tfvars.example  # Template (copy to terraform.tfvars)
└── scripts/
    ├── provision.sh               # Installs Docker on Ubuntu 22.04
    ├── deploy.sh                  # Phased compose startup with health waits
    └── rtb-pipeline.service       # systemd unit for auto-restart on reboot
```

---

## Cost Reference

| Server Type | RAM | vCPU | Monthly | Use Case |
|------------|-----|------|---------|----------|
| cx32 | 8 GB | 4 | ~$7.49 | Standalone mode (no Flink) |
| **cx42** | **16 GB** | **4** | **~$14.49** | **Full Flink (recommended)** |
| cx52 | 32 GB | 8 | ~$28.49 | Full Flink + headroom |

Prices are for Falkenstein (fsn1). Ashburn (ash) is ~10% more.
