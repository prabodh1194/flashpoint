resource "google_storage_bucket" "query_results" {
  name                        = "${local.prefix}-query-results-${var.project_id}"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
  labels                      = local.labels
  depends_on                  = [google_project_service.apis]

  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }
}
