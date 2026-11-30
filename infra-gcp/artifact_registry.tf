resource "google_artifact_registry_repository" "driver" {
  location      = var.region
  repository_id = "${local.prefix}-driver"
  format        = "DOCKER"
  description   = "Flashpoint Spark 4 Connect driver and executor images"
  labels        = local.labels
  depends_on    = [google_project_service.apis]

  cleanup_policies {
    id     = "keep-last-5"
    action = "KEEP"
    most_recent_versions {
      keep_count = 5
    }
  }
}
