variable "bucket" {
  type        = string
  description = "Reference to terraform remote state bucket from *.s3.tfbackend"
}

variable "region" {
  default = "eu-west-2"
}
