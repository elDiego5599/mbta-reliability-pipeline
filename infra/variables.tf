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

variable "github_repository" {
  description = "GitHub repository (owner/repo) allowed to assume the GitHub Pages read-only S3 role."
  type        = string
  default     = "elDiego5599/mbta-reliability-pipeline"

  validation {
    condition     = can(regex("^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", var.github_repository))
    error_message = "github_repository must use owner/repo format."
  }
}

variable "github_pages_branch" {
  description = "Branch ref allowed to assume the GitHub Pages OIDC role."
  type        = string
  default     = "main"

  validation {
    condition     = length(trimspace(var.github_pages_branch)) > 0
    error_message = "github_pages_branch must not be empty."
  }
}

variable "create_github_oidc_provider" {
  description = "Whether to create the account-level GitHub Actions OIDC provider (false looks up an existing provider)."
  type        = bool
  default     = true
}

variable "github_oidc_subject_prefix" {
  description = "Exact GitHub OIDC subject prefix (supports immutable repo:owner@id/repo@id). Falls back to repo:<github_repository> when empty."
  type        = string
  default     = "repo:elDiego5599@98672873/mbta-reliability-pipeline@1470763246"

  validation {
    condition     = var.github_oidc_subject_prefix == "" || can(regex("^repo:[A-Za-z0-9_.@-]+/[A-Za-z0-9_.@-]+$", var.github_oidc_subject_prefix))
    error_message = "github_oidc_subject_prefix must be empty or use repo:<owner>/<repo> (optionally with @id suffixes)."
  }
}
