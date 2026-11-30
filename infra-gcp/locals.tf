locals {
  prefix = "${var.project}-${var.env}"

  labels = {
    project     = var.project
    environment = var.env
    managed_by  = "opentofu"
  }
}
