variable "project_id" {
  type = string
}

variable "secret_ids" {
  type    = list(string)
  default = ["gemini-api-key"]
}

variable "accessor_service_account" {
  type        = string
  description = "E-mail da service account que lê os segredos em runtime"
}

variable "labels" {
  type    = map(string)
  default = {}
}
