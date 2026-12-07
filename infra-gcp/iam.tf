resource "google_service_account" "gateway" {
  account_id   = "${local.prefix}-gateway"
  display_name = "Flashpoint Gateway Control Plane"
  depends_on   = [google_project_service.apis]
}

resource "google_service_account" "spark_task" {
  account_id   = "${local.prefix}-spark-task"
  display_name = "Flashpoint Spark Driver and Executors"
  depends_on   = [google_project_service.apis]
}

# Gateway permissions: orchestrate Compute Engine Spark VMs, read/write Firestore state & GCS results.
resource "google_project_iam_member" "gateway_compute" {
  project = var.project_id
  role    = "roles/compute.instanceAdmin.v1"
  member  = "serviceAccount:${google_service_account.gateway.email}"
}

resource "google_project_iam_member" "gateway_sa_user" {
  project = var.project_id
  role    = "roles/iam.serviceAccountUser"
  member  = "serviceAccount:${google_service_account.gateway.email}"
}

resource "google_project_iam_member" "gateway_firestore" {
  project = var.project_id
  role    = "roles/datastore.user"
  member  = "serviceAccount:${google_service_account.gateway.email}"
}

resource "google_storage_bucket_iam_member" "gateway_results" {
  bucket = google_storage_bucket.query_results.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.gateway.email}"
}

# Spark node permissions: read/write GCS query results, pull Artifact Registry images, emit logs.
resource "google_storage_bucket_iam_member" "spark_results" {
  bucket = google_storage_bucket.query_results.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.spark_task.email}"
}

resource "google_artifact_registry_repository_iam_member" "spark_reader" {
  location   = var.region
  repository = google_artifact_registry_repository.driver.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.spark_task.email}"
}

resource "google_project_iam_member" "spark_logging" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.spark_task.email}"
}

# Per-tenant GCP service accounts scoped to gs://<bucket>/tenants/<tenant>/* (#15)
resource "google_service_account" "tenant" {
  for_each     = toset(var.tenant_prefixes)
  account_id   = "${local.prefix}-t-${each.key}"
  display_name = "Flashpoint Tenant ${each.key}"
  depends_on   = [google_project_service.apis]
}

resource "google_service_account_iam_member" "gateway_impersonate_tenant" {
  for_each           = toset(var.tenant_prefixes)
  service_account_id = google_service_account.tenant[each.key].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${google_service_account.gateway.email}"
}

resource "google_storage_bucket_iam_member" "tenant_prefix_objects" {
  for_each = toset(var.tenant_prefixes)
  bucket   = google_storage_bucket.query_results.name
  role     = "roles/storage.objectAdmin"
  member   = "serviceAccount:${google_service_account.tenant[each.key].email}"

  condition {
    title       = "tenant-prefix-${each.key}"
    description = "Restrict GCS access strictly to tenants/${each.key}/ prefix"
    expression  = "resource.name.startsWith(\"projects/_/buckets/${google_storage_bucket.query_results.name}/objects/tenants/${each.key}/\")"
  }
}

resource "google_project_iam_member" "tenant_biglake_viewer" {
  for_each = toset(var.tenant_prefixes)
  project  = var.project_id
  role     = "roles/biglake.viewer"
  member   = "serviceAccount:${google_service_account.tenant[each.key].email}"
}
