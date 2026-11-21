locals {
  name = "gha-${var.environment}"
  labels = {
    projeto        = "gharchive-medallion"
    ambiente       = var.environment
    gerenciado_por = "terraform"
  }
}

resource "google_project_service" "apis" {
  for_each = toset([
    "storage.googleapis.com",
    "secretmanager.googleapis.com",
    "artifactregistry.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "sts.googleapis.com",
  ])
  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

module "storage" {
  source        = "../../modules/storage"
  project_id    = var.project_id
  prefix        = "${var.bucket_prefix}-${var.environment}"
  location      = var.location
  force_destroy = var.environment != "prd"
  labels        = local.labels
  depends_on    = [google_project_service.apis]
}

module "identity" {
  source            = "../../modules/identity"
  project_id        = var.project_id
  name              = local.name
  bucket_names      = values(module.storage.bucket_names)
  github_repository = var.github_repository
}

module "secrets" {
  source                   = "../../modules/secrets"
  project_id               = var.project_id
  accessor_service_account = module.identity.pipeline_service_account
  labels                   = local.labels
  depends_on               = [google_project_service.apis]
}

module "registry" {
  source     = "../../modules/registry"
  project_id = var.project_id
  region     = var.region
  labels     = local.labels
  depends_on = [google_project_service.apis]
}
