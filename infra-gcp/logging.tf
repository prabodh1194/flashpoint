resource "google_logging_project_bucket_config" "flashpoint_logs" {
  project        = var.project_id
  location       = "global"
  bucket_id      = "${local.prefix}-logs"
  retention_days = 1
  depends_on     = [google_project_service.apis]
}

resource "google_logging_project_sink" "spark_sink" {
  name        = "${local.prefix}-spark-sink"
  destination = "logging.googleapis.com/${google_logging_project_bucket_config.flashpoint_logs.name}"
  filter      = "labels.project=\"${var.project}\" AND labels.environment=\"${var.env}\""
}
