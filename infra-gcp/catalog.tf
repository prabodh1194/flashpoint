# GCP Iceberg catalog bindings (#14): serverless BigLake Iceberg REST catalog (default, $0 idle)
# plus optional Dataproc Metastore Hive-Thrift bridge when var.enable_metastore = true.
resource "google_project_iam_member" "spark_biglake_editor" {
  project    = var.project_id
  role       = "roles/biglake.editor"
  member     = "serviceAccount:${google_service_account.spark_task.email}"
  depends_on = [google_project_service.apis]
}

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
