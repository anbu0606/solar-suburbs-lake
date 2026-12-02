variable "region" {
  type    = string
  default = "ap-southeast-2"
}

variable "project" {
  description = "Short name used as a prefix for every resource."
  type        = string
  default     = "solar-suburbs-lake"
}

variable "alert_email" {
  description = "Email that receives pipeline alerts (you must click the SNS confirmation email)."
  type        = string
}

variable "glue_worker_type" {
  description = "G.1X = 4 vCPU / 16 GB per worker, the smallest Spark worker."
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "2 is the minimum for a Glue Spark job (1 driver + 1 executor)."
  type        = number
  default     = 2
}

variable "glue_timeout_minutes" {
  description = "Hard stop so a stuck job can't bill for hours."
  type        = number
  default     = 15
}

variable "athena_bytes_scanned_cutoff" {
  description = "Athena cancels any query that would scan more than this (cost guardrail). Minimum 10 MB."
  type        = number
  default     = 1073741824 # 1 GiB
}

variable "athena_results_retention_days" {
  description = "Athena writes a result file for every query; delete them after this many days."
  type        = number
  default     = 7
}
