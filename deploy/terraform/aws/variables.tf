variable "aws_region" {
  description = "AWS region to deploy into (us-east-1 is cheapest for most instance types)"
  type        = string
  default     = "us-east-1"
}

variable "aws_access_key" {
  description = "AWS access key ID. Leave empty to use the AWS_PROFILE env var or ~/.aws/credentials."
  type        = string
  default     = ""
  sensitive   = true
}

variable "aws_secret_key" {
  description = "AWS secret access key. Leave empty to use the AWS_PROFILE env var or ~/.aws/credentials."
  type        = string
  default     = ""
  sensitive   = true
}

variable "instance_type" {
  description = "EC2 instance type. t3.xlarge = 4 vCPU / 16 GB RAM — matches Hetzner cx42."
  type        = string
  default     = "t3.xlarge"

  validation {
    condition     = contains(["t3.large", "t3.xlarge", "t3.2xlarge", "m6i.xlarge", "m6i.2xlarge"], var.instance_type)
    error_message = "instance_type must be one of: t3.large, t3.xlarge, t3.2xlarge, m6i.xlarge, m6i.2xlarge."
  }
}

variable "use_spot_instance" {
  description = "Use a spot instance for ~60-70% cost savings. Spot interruptions are rare for t3 instances."
  type        = bool
  default     = true
}

variable "spot_max_price" {
  description = "Maximum spot price per hour (USD). Empty string means up to on-demand price."
  type        = string
  default     = ""
}

variable "root_volume_size" {
  description = "Root EBS volume size in GB (gp3). 80 GB matches Hetzner cx42 disk."
  type        = number
  default     = 80
}

variable "ami_id" {
  description = "AMI ID to use. Leave empty to auto-select the latest Ubuntu 22.04 LTS from Canonical."
  type        = string
  default     = ""
}

variable "ssh_public_key_path" {
  description = "Path to local SSH public key to register as an EC2 key pair"
  type        = string
  default     = "~/.ssh/id_rsa.pub"
}

variable "ssh_private_key_path" {
  description = "Path to local SSH private key used by provisioners (never uploaded)"
  type        = string
  default     = "~/.ssh/id_rsa"
}

variable "server_name" {
  description = "Name tag applied to the EC2 instance and all associated resources"
  type        = string
  default     = "rtb-pipeline"
}

variable "allowed_ssh_cidrs" {
  description = "IPv4 CIDRs allowed SSH access. Restrict to your IP for security: [\"YOUR.IP.HERE/32\"]"
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "expose_prometheus" {
  description = "Whether to open port 9090 (Prometheus) in the security group"
  type        = bool
  default     = false
}

variable "expose_bid_engine" {
  description = "Whether to open port 8003 (Bid Engine health/stats) in the security group"
  type        = bool
  default     = false
}
