resource "google_compute_network" "main" {
  name                    = "${local.prefix}-vpc"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.apis]
}

resource "google_compute_subnetwork" "main" {
  name                     = "${local.prefix}-subnet"
  ip_cidr_range            = var.subnet_cidr
  region                   = var.region
  network                  = google_compute_network.main.id
  private_ip_google_access = true
}

# Optional Cloud Router + Cloud NAT for private-only compute VMs.
resource "google_compute_router" "nat" {
  count   = var.enable_private_nat ? 1 : 0
  name    = "${local.prefix}-router"
  region  = var.region
  network = google_compute_network.main.id
}

resource "google_compute_router_nat" "nat" {
  count                              = var.enable_private_nat ? 1 : 0
  name                               = "${local.prefix}-nat"
  router                             = google_compute_router.nat[0].name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
}

# Internal Spark Connect (:15002), Standalone master (:7077), driver RPC (:7078),
# block manager (:7337), driver/worker UIs (:4040, :8080, :8081), and worker ports.
resource "google_compute_firewall" "spark_internal" {
  name    = "${local.prefix}-spark-internal"
  network = google_compute_network.main.name

  allow {
    protocol = "tcp"
    ports    = ["15002", "7077", "7078", "7337", "4040", "8080", "8081", "10000-65535"]
  }

  allow {
    protocol = "icmp"
  }

  source_ranges = [var.subnet_cidr]
  target_tags   = ["flashpoint-spark", "flashpoint-gateway"]
}

# Public access to Gateway (:8080), Spark Connect gRPC (:15002), and Spark UI (:4040 / :8080 on driver).
resource "google_compute_firewall" "gateway_public" {
  name    = "${local.prefix}-public-api"
  network = google_compute_network.main.name

  allow {
    protocol = "tcp"
    ports    = ["8080", "15002", "4040"]
  }

  source_ranges = ["0.0.0.0/0"]
  target_tags   = ["flashpoint-gateway", "flashpoint-driver"]
}

# Allow SSH only via GCP Identity-Aware Proxy (IAP) — no wide-open port 22.
resource "google_compute_firewall" "iap_ssh" {
  name    = "${local.prefix}-iap-ssh"
  network = google_compute_network.main.name

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }

  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["flashpoint-spark", "flashpoint-gateway"]
}
