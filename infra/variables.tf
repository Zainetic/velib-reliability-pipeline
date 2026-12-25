variable "aws_profile" {
  description = "AWS CLI profile configured for the least-privilege deployer user."
  type        = string
  default     = "velib"
}

variable "aws_region" {
  description = "AWS region for all Vélib’ collector resources."
  type        = string
  default     = "eu-north-1"
}

variable "bucket_name" {
  description = "Globally unique S3 bucket name for raw gzipped GBFS snapshots (must match velib-reliability-*)."
  type        = string
}

variable "alert_email" {
  description = "Email address subscribed to the SNS failure/staleness alert topic."
  type        = string
  sensitive   = true
}

variable "gbfs_url" {
  description = "Root GBFS discovery feed URL for Vélib’ Métropole."
  type        = string
  default     = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json"
}

variable "max_feed_age_seconds" {
  description = "Maximum allowed age of GBFS lastUpdatedOther before raising StaleFeedError (archives raw snapshot first)."
  type        = number
  default     = 900
}

variable "log_retention_days" {
  description = "CloudWatch log group retention in days."
  type        = number
  default     = 14
}
