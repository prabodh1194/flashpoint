variable "region" {
  type    = string
  default = "us-east-1"
}

variable "project" {
  type    = string
  default = "flashpoint"
}

variable "env" {
  type    = string
  default = "dev"
}

variable "vpc_cidr" {
  type    = string
  default = "10.0.0.0/16"
}

variable "availability_zones" {
  type    = list(string)
  default = ["us-east-1a", "us-east-1b", "us-east-1c"]
}

# When true: private subnets + VPC interface endpoints for ECR/CWL (no public IPs on compute).
# When false (default): public subnets, no NAT, no endpoints — zero idle cost for dev.
variable "enable_vpc_endpoints" {
  type    = bool
  default = false
}

# The gateway is the only always-on compute in the stack, so its size is the
# whole idle floor. t4g.micro (1 GB) runs the FastAPI control plane and halves
# the bill versus small; t4g.nano (0.5 GB) is the floor but is tight on memory
# while `uv sync` installs on first boot.
variable "gateway_instance_type" {
  type        = string
  default     = "t4g.micro"
  description = "EC2 instance type for the always-on gateway (t4g.micro default, t4g.small for headroom)"
}

variable "gateway_branch" {
  type        = string
  default     = "main"
  description = "Git branch to deploy on the gateway EC2 instance"
}
