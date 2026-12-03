resource "snowflake_database" "bench" {
  name = var.database_name
}

resource "snowflake_warehouse" "bench" {
  name           = var.warehouse_name
  warehouse_size = var.warehouse_size
  auto_suspend   = 60
  auto_resume    = true
}

resource "snowflake_storage_integration" "gcs" {
  name                      = "FP_SF_GCS_INT"
  type                      = "EXTERNAL_STAGE"
  storage_provider          = "GCS"
  enabled                   = true
  storage_allowed_locations = ["gcs://${local.bucket}/"]
}

resource "snowflake_external_volume" "iceberg" {
  name         = "FP_SF_ICEBERG_VOL"
  allow_writes = "true"
  storage_location {
    storage_location_name = "fp-sf-gcs-vol"
    storage_provider      = "GCS"
    storage_base_url      = "gcs://${local.bucket}/iceberg/"
  }
}

resource "snowflake_stage" "gcs" {
  name                = "FP_SF_GCS_STAGE"
  database            = snowflake_database.bench.name
  schema              = "PUBLIC"
  url                 = "gcs://${local.bucket}/"
  storage_integration = snowflake_storage_integration.gcs.name
}
