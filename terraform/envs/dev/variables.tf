variable "project_id" {
  type = string
}

variable "environment" {
  type    = string
  default = "dev"
  validation {
    condition     = contains(["dev", "hml", "prd"], var.environment)
    error_message = "environment deve ser dev, hml ou prd."
  }
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "location" {
  type    = string
  default = "US"
}

variable "bucket_prefix" {
  type        = string
  description = "Prefixo globalmente único dos buckets"
}

variable "github_repository" {
  type        = string
  description = "owner/repo do GitHub autorizado no Workload Identity Federation"
}
