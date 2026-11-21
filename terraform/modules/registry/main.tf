resource "google_artifact_registry_repository" "images" {
  project       = var.project_id
  location      = var.region
  repository_id = var.repository_id
  format        = "DOCKER"
  description   = "Imagens da plataforma GH Archive (Airflow + Beam + Spark + DuckDB)"

  cleanup_policies {
    id     = "manter-ultimas-15"
    action = "KEEP"
    most_recent_versions {
      keep_count = 15
    }
  }

  labels = var.labels
}
