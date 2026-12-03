output "gcs_bucket" {
  value = google_storage_bucket.sf_iceberg.name
}

output "snowflake_database" {
  value = snowflake_database.bench.name
}

output "snowflake_warehouse" {
  value = snowflake_warehouse.bench.name
}

output "snowflake_stage" {
  value = "${snowflake_database.bench.name}.PUBLIC.${snowflake_stage.gcs.name}"
}

output "snowflake_external_volume" {
  value = snowflake_external_volume.iceberg.name
}
