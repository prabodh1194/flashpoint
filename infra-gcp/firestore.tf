# Firestore Native replaces AWS DynamoDB tables (`warehouses`, `meters`, `queries`)
# using root collections with matching key schemas and TTL policies.
resource "google_firestore_database" "state" {
  count       = var.enable_firestore ? 1 : 0
  project     = var.project_id
  name        = "(default)"
  location_id = var.region
  type        = "FIRESTORE_NATIVE"
  depends_on  = [google_project_service.apis]
}

resource "google_firestore_field" "queries_ttl" {
  count      = var.enable_firestore ? 1 : 0
  project    = var.project_id
  database   = google_firestore_database.state[0].name
  collection = "${local.prefix}-queries"
  field      = "ttl"

  ttl_config {}
}
