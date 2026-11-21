output "buckets" {
  value = module.storage.bucket_names
}

output "image_repository" {
  value = module.registry.repository_url
}

output "pipeline_service_account" {
  value = module.identity.pipeline_service_account
}

# Valores para configurar como variables do repositório no GitHub (não são segredos).
output "github_actions" {
  value = {
    GCP_WORKLOAD_IDENTITY_PROVIDER = module.identity.workload_identity_provider
    GCP_DEPLOYER_SERVICE_ACCOUNT   = module.identity.deployer_service_account
    GCP_IMAGE_REPOSITORY           = module.registry.repository_url
  }
}
