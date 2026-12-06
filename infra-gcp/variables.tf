variable "project_id" {
  type        = string
  description = "GCP project ID with active billing"
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "zone" {
  type    = string
  default = "us-central1-a"
}

variable "project" {
  type    = string
  default = "flashpoint"
}

variable "env" {
  type    = string
  default = "dev"
}

variable "subnet_cidr" {
  type    = string
  default = "10.10.0.0/16"
}

# Keep false for zero idle cost (Compute instances use ephemeral external IPs + Private Google Access).
# Flip true for production private-only workers behind Cloud NAT.
variable "enable_private_nat" {
  type    = bool
  default = false
}

variable "gateway_enabled" {
  type        = bool
  default     = true
  description = "Provision the always-on gateway VM (set false for standalone Spark cluster benchmarks)"
}

variable "gateway_machine_type" {
  type        = string
  default     = "e2-micro"
  description = "GCE machine type for the gateway VM (e2-micro ~free-tier/minimal, e2-small for headroom)"
}

variable "gateway_branch" {
  type        = string
  default     = "main"
  description = "Git branch deployed onto the gateway VM"
}

variable "spark_cluster_enabled" {
  type        = bool
  default     = true
  description = "Provision the multi-node Spark 4.0.2 + DataFusion Comet driver and Spot workers"
}

variable "driver_machine_type" {
  type        = string
  default     = "n2d-standard-4"
  description = "Driver machine type (4 vCPU / 16 GB RAM on-demand, mirrors AWS 4 vCPU / 16 GB)"
}

variable "worker_machine_type" {
  type        = string
  default     = "n2d-standard-4"
  description = "Worker machine type (Spot preemptible VMs for parallel shuffle/Comet benchmarks)"
}

variable "worker_count" {
  type        = number
  default     = 3
  description = "Number of Spot Spark worker VMs joined to the driver"
}

variable "spot_workers" {
  type        = bool
  default     = true
  description = "Run Spark worker VMs on GCP Spot (preemptible) capacity"
}

variable "nvme_scratch_count" {
  type        = number
  default     = 1
  description = "Local SSD NVMe drives (375 GB each) attached per Spark VM for /mnt/nvme cache & shuffle"
}

variable "enable_log_retention_bucket" {
  type        = bool
  default     = false
  description = "Create a custom 1-day retention Cloud Logging bucket (disable for rapid re-create after teardown)"
}

variable "enable_firestore" {
  type        = bool
  default     = true
  description = "Provision Firestore Native database replacing DynamoDB state tables"
}

variable "iceberg_version" {
  type        = string
  default     = "1.10.0"
  description = "Apache Iceberg Spark 4.0 runtime and GCP bundle version"
}

variable "enable_metastore" {
  type        = bool
  default     = false
  description = "Provision managed Dataproc Metastore for Iceberg/Hive catalog (#14, ~$0.35/hr)"
}

variable "coldstart_tier" {
  type        = string
  default     = "C"
  description = "Cold-start tier (#6): C = cold GCE bootstrap, B = AppCDS + cached image, A = always-warm"

  validation {
    condition     = contains(["A", "B", "C"], var.coldstart_tier)
    error_message = "coldstart_tier must be one of A, B, or C."
  }
}

variable "tenant_prefixes" {
  type        = list(string)
  default     = []
  description = "Tenant IDs provisioned with isolated GCS prefix service accounts (#15)"
}
