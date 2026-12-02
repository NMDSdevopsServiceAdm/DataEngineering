variable "commit_sha" {
  type        = string
  description = "Commit sha of the code being deployed, recorded in the archive run log"
  default     = "unknown"
}

variable "dpr_version" {
  type        = string
  description = "DPR dataset version (e.g. 2027.01), used as the version= S3 path segment in the DPR step functions"
  default     = "2027.01"
}

variable "region" {
  default = "eu-west-2"
}

variable "glue_database_name" {
  type        = string
  description = "The name of the glue database"
  default     = "data-engineering-database"
}
