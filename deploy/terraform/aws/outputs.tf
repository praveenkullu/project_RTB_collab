output "server_ip" {
  description = "Public IPv4 address of the RTB pipeline instance"
  value       = aws_instance.rtb.public_ip
}

output "instance_id" {
  description = "EC2 instance ID (useful for aws ec2 stop-instances / start-instances)"
  value       = aws_instance.rtb.id
}

output "ssh_command" {
  description = "SSH command to connect to the server"
  value       = "ssh root@${aws_instance.rtb.public_ip}"
}

output "grafana_url" {
  description = "Grafana dashboard URL (login: admin / admin)"
  value       = "http://${aws_instance.rtb.public_ip}:3000"
}

output "flink_ui_url" {
  description = "Apache Flink Web UI"
  value       = "http://${aws_instance.rtb.public_ip}:8081"
}

output "prometheus_url" {
  description = "Prometheus UI (only accessible if expose_prometheus = true)"
  value       = var.expose_prometheus ? "http://${aws_instance.rtb.public_ip}:9090" : "disabled (set expose_prometheus = true to enable)"
}

output "bid_engine_url" {
  description = "Bid Engine health endpoint (only accessible if expose_bid_engine = true)"
  value       = var.expose_bid_engine ? "http://${aws_instance.rtb.public_ip}:8003/health" : "disabled (set expose_bid_engine = true to enable)"
}

output "monthly_cost_estimate" {
  description = "Rough monthly cost estimate"
  value       = var.use_spot_instance ? "~$35-45/month for t3.xlarge spot (+ $6.40 EBS) — run 'terraform destroy' to stop billing" : "~$120-135/month for t3.xlarge on-demand (+ $6.40 EBS) — consider use_spot_instance = true"
}
