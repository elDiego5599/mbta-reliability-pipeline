output "data_lake_bucket_name" {
  description = "Name of the private S3 data lake bucket."
  value       = aws_s3_bucket.data_lake.id
}

output "data_lake_bucket_arn" {
  description = "ARN of the private S3 data lake bucket."
  value       = aws_s3_bucket.data_lake.arn
}

output "budget_names" {
  description = "Names of the configured AWS Budgets resources."
  value = [
    aws_budgets_budget.monthly_warn.name,
    aws_budgets_budget.monthly_cap.name,
  ]
}

output "aws_region" {
  description = "AWS region targeted by this configuration."
  value       = var.aws_region
}
