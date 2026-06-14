variable "hcloud_token" {
  description = "Hetzner Cloud API token (get from https://console.hetzner.cloud -> Security -> API Tokens)"
  type        = string
  sensitive   = true
}

variable "ssh_public_key_path" {
  description = "Path to local SSH public key to register with Hetzner"
  type        = string
  default     = "~/.ssh/id_rsa.pub"
}

variable "ssh_private_key_path" {
  description = "Path to local SSH private key used by provisioners (never uploaded)"
  type        = string
  default     = "~/.ssh/id_rsa"
}

variable "server_name" {
  description = "Name for the Hetzner server"
  type        = string
  default     = "rtb-pipeline"
}

variable "server_type" {
  description = "Hetzner server type. cx42 = 4 vCPU / 16 GB RAM (~$14.49/mo). Use cx52 for 32 GB if OOM."
  type        = string
  default     = "cx42"

  validation {
    condition     = contains(["cx32", "cx42", "cx52", "cpx31", "cpx41"], var.server_type)
    error_message = "server_type must be one of: cx32, cx42, cx52, cpx31, cpx41."
  }
}

variable "server_location" {
  description = "Hetzner datacenter location (fsn1=Falkenstein, nbg1=Nuremberg, hel1=Helsinki, ash=Ashburn)"
  type        = string
  default     = "fsn1"

  validation {
    condition     = contains(["fsn1", "nbg1", "hel1", "ash", "hil"], var.server_location)
    error_message = "server_location must be one of: fsn1, nbg1, hel1, ash, hil."
  }
}

variable "server_image" {
  description = "OS image for the server"
  type        = string
  default     = "ubuntu-22.04"
}

variable "allowed_ssh_cidrs" {
  description = "List of CIDR blocks allowed to connect via SSH. Restrict to your IP for security: [\"YOUR.IP.HERE/32\"]"
  type        = list(string)
  default     = ["0.0.0.0/0", "::/0"]
}

variable "expose_prometheus" {
  description = "Whether to open port 9090 (Prometheus) in the firewall"
  type        = bool
  default     = false
}

variable "expose_bid_engine" {
  description = "Whether to open port 8003 (Bid Engine health/stats) in the firewall"
  type        = bool
  default     = false
}
