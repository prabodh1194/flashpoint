output "vpc_id" {
  value = google_compute_network.main.id
}

output "subnet_id" {
  value = google_compute_subnetwork.main.id
}

output "query_results_bucket" {
  value = google_storage_bucket.query_results.name
}

output "artifact_registry_url" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.driver.repository_id}"
}

output "gateway_public_ip" {
  value = try(google_compute_instance.gateway[0].network_interface[0].access_config[0].nat_ip, null)
}

output "gateway_api" {
  value = try("http://${google_compute_instance.gateway[0].network_interface[0].access_config[0].nat_ip}:8080", null)
}

output "spark_driver_internal_ip" {
  value = try(google_compute_instance.spark_driver[0].network_interface[0].network_ip, null)
}

output "spark_driver_public_ip" {
  value = try(google_compute_instance.spark_driver[0].network_interface[0].access_config[0].nat_ip, null)
}

output "spark_connect_url" {
  value = try("sc://${google_compute_instance.spark_driver[0].network_interface[0].access_config[0].nat_ip}:15002", null)
}

output "spark_ui_url" {
  value = try("http://${google_compute_instance.spark_driver[0].network_interface[0].access_config[0].nat_ip}:4040", null)
}

output "spark_worker_internal_ips" {
  value = google_compute_instance.spark_worker[*].network_interface[0].network_ip
}

output "metastore_endpoint_uri" {
  value = var.enable_metastore ? google_dataproc_metastore_service.iceberg[0].endpoint_uri : null
}

output "tenant_service_accounts" {
  value = { for k, sa in google_service_account.tenant : k => sa.email }
}
