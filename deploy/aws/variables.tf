# ---------------------------------------------------------------- general
variable "region" {
  type        = string
  default     = "us-east-1"
  description = "AWS region. Use the region your Confluent cluster is in to keep latency and data-transfer cost down."
}

variable "name" {
  type    = string
  default = "stac-healthcheck"
}

variable "environment" {
  type        = string
  description = "Short environment label used in resource names, e.g. integration or production. One deployment per Kafka cluster."
}

# ---------------------------------------------------------------- existing network
variable "vpc_id" {
  type        = string
  description = "Existing VPC to deploy into."
}

variable "public_subnet_ids" {
  type        = list(string)
  description = "Subnets for the load balancer (at least two, in different AZs). Must route to an internet gateway."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Subnets for the ECS task. They need outbound internet (NAT gateway) to reach Confluent Cloud, ECR, Secrets Manager and CloudWatch."
}

variable "assign_public_ip" {
  type        = bool
  default     = false
  description = "Give the task a public IP. Only for the case where private_subnet_ids are really public subnets with no NAT."
}

variable "allowed_cidrs" {
  type        = list(string)
  default     = ["0.0.0.0/0"]
  description = "CIDR ranges allowed to reach the load balancer. Globus sign-in is the real gate; narrow this too if you can (campus / VPN ranges)."
}

variable "enable_deletion_protection" {
  type    = bool
  default = false
}

# ---------------------------------------------------------------- container
variable "container_image" {
  type        = string
  default     = ""
  description = "Full image URI. Leave empty to use <ecr repo>:<image_tag> from the repository this module creates."
}

variable "image_tag" {
  type    = string
  default = "latest"
}

variable "cpu" {
  type        = number
  default     = 512
  description = "Fargate CPU units (256, 512, 1024, ...)."
}

variable "memory" {
  type        = number
  default     = 1024
  description = "Fargate memory in MiB. Must be a valid pairing with cpu."
}

variable "cpu_architecture" {
  type        = string
  default     = "X86_64"
  description = "X86_64 or ARM64. Build the image for the same architecture (docker build --platform linux/amd64 on Apple Silicon)."
  validation {
    condition     = contains(["X86_64", "ARM64"], var.cpu_architecture)
    error_message = "cpu_architecture must be X86_64 or ARM64."
  }
}

variable "log_retention_days" {
  type    = number
  default = 30
}

# ---------------------------------------------------------------- application settings
variable "kafka_bootstrap_servers" {
  type        = string
  description = "e.g. pkc-xxxxx.us-east-1.aws.confluent.cloud:9092"
}

variable "kafka_sasl_mechanism" {
  type    = string
  default = "PLAIN"
}

variable "kafka_api_key" {
  type        = string
  sensitive   = true
  description = "Confluent Cloud API key (read-only service account: Describe+Read on topics, Describe on groups)."
}

variable "kafka_api_secret" {
  type      = string
  sensitive = true
}

variable "topics" {
  type        = list(string)
  description = "All topics to monitor (transactions, *.success, *.errors)."
}

variable "error_topics" {
  type    = list(string)
  default = []
}

variable "active_topics" {
  type        = list(string)
  default     = null
  description = "Topics whose freshness is checked. null = application default (all topics except error_topics)."
}

variable "extra_env" {
  type        = map(string)
  default     = {}
  description = "Any other application setting from .env.example, e.g. { STALE_WARN_SECONDS = \"600\", CORRELATION_WINDOW_SECONDS = \"86400\" }."
}

# ---------------------------------------------------------------- HTTPS
variable "hostname" {
  type        = string
  default     = ""
  description = "Fully qualified name for the dashboard, e.g. stac-status-integration.esgf-west.org. When set, Terraform creates the Route 53 alias record and (unless certificate_arn is given) a DNS-validated ACM certificate. Leave empty to use the load balancer's own DNS name with a self-signed certificate."
}

variable "route53_zone_name" {
  type        = string
  default     = "esgf-west.org"
  description = "Public Route 53 hosted zone (in this AWS account) that contains hostname."
}

variable "certificate_arn" {
  type        = string
  default     = ""
  description = "Existing ACM certificate (same region) to use instead of issuing one. Leave empty to issue one for hostname, or to generate a SELF-SIGNED certificate (browsers will warn) when no hostname is set."
}

# ---------------------------------------------------------------- Globus Auth (OIDC sign-in on the load balancer)
variable "globus_client_id" {
  type        = string
  default     = ""
  description = "Client ID of your registered Globus confidential client. While empty, the load balancer answers 503 and serves nothing."
}

variable "globus_client_secret" {
  type      = string
  default   = ""
  sensitive = true
}

variable "globus_allowed_domains" {
  type        = list(string)
  default     = []
  description = "Require sign-in with an identity from one of these domains (e.g. [\"uchicago.edu\"]). Sent to Globus as session_required_single_domain. Empty = ANY Globus identity can sign in."
}

variable "globus_issuer" {
  type    = string
  default = "https://auth.globus.org"
}

variable "globus_authorization_endpoint" {
  type    = string
  default = "https://auth.globus.org/v2/oauth2/authorize"
}

variable "globus_token_endpoint" {
  type    = string
  default = "https://auth.globus.org/v2/oauth2/token"
}

variable "globus_userinfo_endpoint" {
  type    = string
  default = "https://auth.globus.org/v2/oauth2/userinfo"
}

variable "session_timeout_seconds" {
  type    = number
  default = 28800
}
