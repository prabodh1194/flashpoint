data "google_compute_image" "debian_12" {
  family  = "debian-12"
  project = "debian-cloud"
}

# Driver VM — on-demand Spark Connect (:15002) + Standalone Master (:7077) + UI (:4040/:8080)
resource "google_compute_instance" "spark_driver" {
  count        = var.spark_cluster_enabled ? 1 : 0
  name         = "${local.prefix}-spark-driver"
  machine_type = var.driver_machine_type
  zone         = var.zone
  tags         = ["flashpoint-spark", "flashpoint-driver"]
  labels       = local.labels
  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = data.google_compute_image.debian_12.self_link
      size  = 40
      type  = "pd-ssd"
    }
  }

  dynamic "scratch_disk" {
    for_each = range(var.nvme_scratch_count)
    content {
      interface = "NVME"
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
    email  = google_service_account.spark_task.email
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  metadata = {
    enable-oslogin = "FALSE"
    coldstart-tier = var.coldstart_tier
  }

  metadata_startup_script = templatefile("${path.module}/spark-init.sh", {
    role            = "driver"
    project_id      = var.project_id
    master_host     = ""
    bucket          = google_storage_bucket.query_results.name
    driver_mem      = "12g"
    executor_mem    = "12g"
    iceberg_version = var.iceberg_version
    metastore_uri   = var.enable_metastore ? google_dataproc_metastore_service.iceberg[0].endpoint_uri : ""
    coldstart_tier  = var.coldstart_tier
  })
}

# Multi-node Spark Spot Workers joining the Driver master.
resource "google_compute_instance" "spark_worker" {
  count        = var.spark_cluster_enabled ? var.worker_count : 0
  name         = "${local.prefix}-spark-worker-${count.index}"
  machine_type = var.worker_machine_type
  zone         = var.zone
  tags         = ["flashpoint-spark", "flashpoint-worker"]
  labels       = local.labels
  allow_stopping_for_update = true

  scheduling {
    preemptible                 = var.spot_workers
    automatic_restart           = !var.spot_workers
    provisioning_model          = var.spot_workers ? "SPOT" : "STANDARD"
    instance_termination_action = var.spot_workers ? "DELETE" : null
  }

  boot_disk {
    initialize_params {
      image = data.google_compute_image.debian_12.self_link
      size  = 40
      type  = "pd-ssd"
    }
  }

  dynamic "scratch_disk" {
    for_each = range(var.nvme_scratch_count)
    content {
      interface = "NVME"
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
    email  = google_service_account.spark_task.email
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  metadata_startup_script = templatefile("${path.module}/spark-init.sh", {
    role            = "worker"
    project_id      = var.project_id
    master_host     = try(google_compute_instance.spark_driver[0].network_interface[0].network_ip, "")
    bucket          = google_storage_bucket.query_results.name
    driver_mem      = "12g"
    executor_mem    = "12g"
    iceberg_version = var.iceberg_version
    metastore_uri   = var.enable_metastore ? google_dataproc_metastore_service.iceberg[0].endpoint_uri : ""
    coldstart_tier  = var.coldstart_tier
  })
}
