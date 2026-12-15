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

output "glue_database_name" {
  description = "Name of the AWS Glue Catalog database for silver and mart Parquet tables."
  value       = aws_glue_catalog_database.mbta_reliability.name
}

output "athena_workgroup_name" {
  description = "Name of the AWS Athena Engine v3 workgroup."
  value       = aws_athena_workgroup.mbta_reliability.name
}

output "athena_table_names" {
  description = "Sorted list of Glue Catalog table names registered for Athena queries."
  value       = [for k in sort(keys(aws_glue_catalog_table.silver)) : aws_glue_catalog_table.silver[k].name]
}

output "athena_mart_table_names" {
  description = "Sorted list of Glue Catalog mart table names registered for Athena queries."
  value       = [for k in sort(keys(aws_glue_catalog_table.marts)) : aws_glue_catalog_table.marts[k].name]
}

output "github_pages_role_arn" {
  description = "ARN of the IAM role assumed by GitHub Actions to read S3 marts for Evidence builds."
  value       = aws_iam_role.github_pages_reader.arn
}

output "github_oidc_provider_arn" {
  description = "ARN of the GitHub Actions IAM OIDC provider used for role federation."
  value       = local.github_oidc_provider_arn
}
