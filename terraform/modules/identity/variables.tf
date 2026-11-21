variable "project_id" {
  type = string
}

variable "name" {
  type        = string
  description = "Prefixo curto para contas e pool (até 20 caracteres)"
}

variable "bucket_names" {
  type = list(string)
}

variable "github_repository" {
  type        = string
  description = "owner/repo autorizado a fazer deploy"
}
