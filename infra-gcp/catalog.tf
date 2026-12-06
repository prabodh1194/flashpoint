# Optional managed Dataproc Metastore for persistent Iceberg catalog across GCP Spark sessions (#14).
resource "google_dataproc_metastore_service" "iceberg" {
  count      = var.enable_metastore ? 1 : 0
  service_id = "${local.prefix}-metastore"
  location   = var.region
  tier       = "DEVELOPER"
  network    = google_compute_network.main.id
  labels     = local.labels

  hive_metastore_config {
    version = "3.1.2"
  }

  depends_on = [google_project_service.metastore, google_compute_network.main]
}

resource "google_project_iam_member" "spark_metastore" {
  count   = var.enable_metastore ? 1 : 0
  project = var.project_id
  role    = "roles/metastore.editor"
  member  = "serviceAccount:${google_service_account.spark_task.email}"
}
