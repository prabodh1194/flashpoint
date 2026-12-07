terraform {
  required_version = ">= 1.8"

  required_providers {
    google = {
      source  = "registry.opentofu.org/hashicorp/google"
      version = "~> 6.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
  zone    = var.zone
}

data "google_project" "current" {
  project_id = var.project_id
}

# Enable required GCP APIs for Compute Engine, Storage, Artifact Registry, Firestore, and Logging.
resource "google_project_service" "apis" {
  for_each = toset([
    "compute.googleapis.com",
    "storage.googleapis.com",
    "artifactregistry.googleapis.com",
    "firestore.googleapis.com",
    "logging.googleapis.com",
    "iam.googleapis.com",
    "biglake.googleapis.com",
  ])

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# Optional Dataproc Metastore API (enable only when var.enable_metastore = true)
resource "google_project_service" "metastore" {
  count              = var.enable_metastore ? 1 : 0
  project            = var.project_id
  service            = "metastore.googleapis.com"
  disable_on_destroy = false
}
