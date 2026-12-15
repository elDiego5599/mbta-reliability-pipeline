variable "aws_region" {
  description = "AWS region for the data lake and billing guardrails."
  type        = string
  default     = "us-east-1"
}

variable "aws_profile" {
  description = "AWS CLI named profile (IAM Identity Center SSO) used by Terraform."
  type        = string
  default     = "mbta-admin"
}

variable "aws_account_id" {
  description = "12-digit AWS account ID allowed for Terraform operations."
  type        = string
  default     = "079973677437"

  validation {
    condition     = can(regex("^[0-9]{12}$", var.aws_account_id))
    error_message = "aws_account_id must be a 12-digit AWS account ID."
  }
}

variable "project_name" {
  description = "Project prefix used for naming AWS resources."
  type        = string
  default     = "mbta-reliability"
}

variable "budget_alert_email" {
  description = "Email address that receives AWS Budgets threshold notifications."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_alert_email))
    error_message = "budget_alert_email must be a valid email address."
  }
}

variable "monthly_budget_warn_usd" {
  description = "Monthly warning budget threshold in USD."
  type        = string
  default     = "1"
}

variable "monthly_budget_cap_usd" {
  description = "Monthly cap budget threshold in USD."
  type        = string
  default     = "5"
}
