output "server_ip" {
  description = "Public IPv4 address of the RTB pipeline server"
  value       = hcloud_server.rtb.ipv4_address
}

output "ssh_command" {
  description = "SSH command to connect to the server"
  value       = "ssh root@${hcloud_server.rtb.ipv4_address}"
}

output "grafana_url" {
  description = "Grafana dashboard URL (login: admin / admin)"
  value       = "http://${hcloud_server.rtb.ipv4_address}:3000"
}

output "flink_ui_url" {
  description = "Apache Flink Web UI"
  value       = "http://${hcloud_server.rtb.ipv4_address}:8081"
}

output "prometheus_url" {
  description = "Prometheus UI (only accessible if expose_prometheus = true)"
  value       = var.expose_prometheus ? "http://${hcloud_server.rtb.ipv4_address}:9090" : "disabled (set expose_prometheus = true to enable)"
}

output "bid_engine_url" {
  description = "Bid Engine health endpoint (only accessible if expose_bid_engine = true)"
  value       = var.expose_bid_engine ? "http://${hcloud_server.rtb.ipv4_address}:8003/health" : "disabled (set expose_bid_engine = true to enable)"
}

output "monthly_cost_estimate" {
  description = "Estimated monthly cost based on server type"
  value       = "~$14.49/month for cx42 (billed hourly — run 'terraform destroy' to stop billing)"
}
