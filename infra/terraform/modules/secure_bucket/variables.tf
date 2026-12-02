variable "name" {
  description = "Globally unique bucket name."
  type        = string
}

variable "force_destroy" {
  type    = bool
  default = true
}

variable "noncurrent_version_days" {
  type    = number
  default = 30
}

variable "expire_current_days" {
  description = "Delete current objects after this many days. null = keep forever."
  type        = number
  default     = null
}
