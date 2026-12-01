# Input variables for the Terraform code.
# Real values (like your email) go in terraform.tfvars, which is NOT committed.

variable "aws_region" {
  description = "AWS region for all resources (Mumbai)"
  type        = string
  default     = "ap-south-1"
}

variable "aws_profile" {
  description = "AWS CLI profile to use. No keys are written in code."
  type        = string
  default     = "default"
}

variable "project_name" {
  description = "Short name used as a prefix for every resource"
  type        = string
  default     = "nyc-taxi-dq"
}

variable "budget_email" {
  description = "Email address that receives the budget alert"
  type        = string
}

variable "budget_limit_usd" {
  description = "Monthly budget in USD. We alert when actual cost goes above this."
  type        = string
  default     = "1.0"
}

variable "athena_bytes_limit" {
  description = "Max bytes one Athena query may scan (100 MB). Protects us from expensive queries."
  type        = number
  default     = 104857600
}
