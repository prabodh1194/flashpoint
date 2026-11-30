resource "google_logging_project_bucket_config" "flashpoint_logs" {
  count          = var.enable_log_retention_bucket ? 1 : 0
  project        = var.project_id
  location       = "global"
  bucket_id      = "${local.prefix}-logs"
  retention_days = 1
  depends_on     = [google_project_service.apis]
}

resource "google_logging_project_sink" "spark_sink" {
  count       = var.enable_log_retention_bucket ? 1 : 0
  name        = "${local.prefix}-spark-sink"
  destination = "logging.googleapis.com/${google_logging_project_bucket_config.flashpoint_logs[0].name}"
  filter      = "labels.project=\"${var.project}\" AND labels.environment=\"${var.env}\""
}
