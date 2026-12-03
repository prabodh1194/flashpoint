locals {
  bucket = var.bucket_name != "" ? var.bucket_name : "flashpoint-sf-iceberg-${var.project_id}"
  vol_sa = one([
    for row in snowflake_external_volume.iceberg.describe_output :
    jsondecode(row.value).STORAGE_GCP_SERVICE_ACCOUNT
    if row.name == "STORAGE_LOCATION_1"
  ])
}

resource "google_storage_bucket" "sf_iceberg" {
  name                        = local.bucket
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
}

resource "google_storage_bucket_iam_member" "sf_bucket_reader" {
  bucket = google_storage_bucket.sf_iceberg.name
  role   = "roles/storage.legacyBucketReader"
  member = "serviceAccount:${snowflake_storage_integration.gcs.storage_gcp_service_account}"
}

resource "google_storage_bucket_iam_member" "sf_object_admin" {
  bucket = google_storage_bucket.sf_iceberg.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${snowflake_storage_integration.gcs.storage_gcp_service_account}"
}

resource "google_storage_bucket_iam_member" "sf_vol_bucket_reader" {
  bucket = google_storage_bucket.sf_iceberg.name
  role   = "roles/storage.legacyBucketReader"
  member = "serviceAccount:${local.vol_sa}"
}

resource "google_storage_bucket_iam_member" "sf_vol_object_admin" {
  bucket = google_storage_bucket.sf_iceberg.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.vol_sa}"
}
