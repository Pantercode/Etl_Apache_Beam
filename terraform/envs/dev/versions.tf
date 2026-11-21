terraform {
  required_version = ">= 1.9"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }

  # State remoto em bucket criado uma única vez fora deste código:
  #   terraform init -backend-config="bucket=<bucket-de-state>"
  backend "gcs" {
    prefix = "gharchive/dev"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}
