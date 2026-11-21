variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "repository_id" {
  type    = string
  default = "gharchive"
}

variable "labels" {
  type    = map(string)
  default = {}
}
