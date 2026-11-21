variable "project_id" {
  type = string
}

variable "prefix" {
  type        = string
  description = "Prefixo globalmente único dos buckets, ex.: gharchive-dev"
}

variable "location" {
  type    = string
  default = "US"
}

variable "force_destroy" {
  type    = bool
  default = false
}

variable "labels" {
  type    = map(string)
  default = {}
}
