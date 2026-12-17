variable "location" {
  type    = string
  default = "polandcentral"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "project_name" {
  type    = string
  default = "water-tracker"
}

variable "expected_api_key" {
  type      = string
  sensitive = true
}