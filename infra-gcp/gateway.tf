resource "google_compute_instance" "gateway" {
  count        = var.gateway_enabled ? 1 : 0
  name         = "${local.prefix}-gateway"
  machine_type = var.gateway_machine_type
  zone         = var.zone
  tags         = ["flashpoint-gateway"]
  labels       = local.labels

  boot_disk {
    initialize_params {
      image = data.google_compute_image.debian_12.self_link
      size  = 10
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.main.id
    dynamic "access_config" {
      for_each = var.enable_private_nat ? [] : [1]
      content {}
    }
  }

  service_account {
    email  = google_service_account.gateway.email
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  metadata_startup_script = templatefile("${path.module}/gateway-init.sh", {
    project_id           = var.project_id
    region               = var.region
    zone                 = var.zone
    branch               = var.gateway_branch
    prefix               = local.prefix
    network              = google_compute_network.main.name
    subnet               = google_compute_subnetwork.main.name
    spark_sa_email       = google_service_account.spark_task.email
    warehouses_collection = "${local.prefix}-warehouses"
    meters_collection    = "${local.prefix}-meters"
    queries_collection   = "${local.prefix}-queries"
    query_results_bucket = google_storage_bucket.query_results.name
    artifact_repo        = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.driver.repository_id}"
  })
}
