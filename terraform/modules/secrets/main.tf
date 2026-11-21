# Segredos do projeto. O Terraform cria só o "recipiente"; o valor é gravado
# fora do Terraform para não ficar no state:
#
#   echo -n "$GEMINI_API_KEY" | gcloud secrets versions add gemini-api-key --data-file=-

resource "google_secret_manager_secret" "this" {
  for_each  = toset(var.secret_ids)
  project   = var.project_id
  secret_id = each.value

  replication {
    auto {}
  }

  labels = var.labels
}

resource "google_secret_manager_secret_iam_member" "accessor" {
  for_each  = google_secret_manager_secret.this
  project   = var.project_id
  secret_id = each.value.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${var.accessor_service_account}"
}
