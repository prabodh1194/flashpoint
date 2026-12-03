variable "project_id" {
  type        = string
  description = "GCP project hosting the Iceberg GCS bucket"
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "bucket_name" {
  type        = string
  default     = ""
  description = "Optional explicit GCS bucket name; defaults to flashpoint-sf-iceberg-<project_id>"
}

variable "database_name" {
  type    = string
  default = "FLASHPOINT_BENCH"
}

variable "warehouse_name" {
  type    = string
  default = "FLASHPOINT_BENCH_WH"
}

variable "warehouse_size" {
  type    = string
  default = "XSMALL"
}
