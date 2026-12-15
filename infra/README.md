# AWS Minimal Baseline (Terraform)

This directory provisions the minimal AWS layer for the MBTA reliability pipeline:

- Two monthly AWS Budgets (`$1` warn and `$5` cap) with email alerts at 50% actual, 100% actual, and 100% forecasted spend.
- Account-level and bucket-level S3 Block Public Access (all 4 flags enabled).
- A single private SSE-S3 (`AES256`) data lake bucket with `BucketOwnerEnforced` ownership, a TLS-only bucket policy, 7-day incomplete multipart abort, a defensive 14-day expiration rule on `bronze/`, and a 7-day expiration rule on `athena-results/`.
- A serverless AWS Athena Engine v3 query layer over the three `silver/` Parquet feeds (`silver_vehicle_positions`, `silver_alerts`, `silver_trip_updates`) backed by an AWS Glue Data Catalog database and Partition Projection.

## Prerequisites

1. Authenticate via IAM Identity Center (SSO):

```bash
aws sso login --sso-session mbta
```

2. Create your local variables file (gitignored, never commit):

```bash
cp infra/terraform.tfvars.example infra/terraform.tfvars
```

Edit `infra/terraform.tfvars` and set `budget_alert_email` to your real alert address.

## Usage

```bash
terraform -chdir=infra init
terraform -chdir=infra plan
terraform -chdir=infra apply
```

## S3 Bucket Layout

- `silver/`: compacted hourly and daily Parquet tables synced in batches from the Mac.
- `static/`: GTFS static snapshots synced when updated.
- `marts/`: exported gold/mart Parquet tables for downstream querying and Phase 4 Evidence builds.
- `athena-results/`: Athena query result CSV and metadata files written by the workgroup, expired automatically after 7 days.
- `bronze/`: **local-only by default**. Raw poll snapshots stay on the Mac to keep S3 storage and PUT request counts minimal. If any object is ever uploaded under `bronze/`, the lifecycle rule expires it after 14 days as a defensive guardrail.

## Athena Query Layer

`infra/athena.tf` provisions a zero-idle-cost query layer over the synced `silver/` Parquet files:

- **Glue Catalog database**: `mbta_reliability` containing three `EXTERNAL_TABLE` definitions (`silver_vehicle_positions`, `silver_alerts`, and `silver_trip_updates`) with ZSTD Parquet SerDe settings.
- **Athena workgroup**: `mbta-reliability` running `Athena engine version 3` with `enforce_workgroup_configuration = true`, a 100 MiB per-query scan limit (`bytes_scanned_cutoff_per_query = 104857600`), CloudWatch metrics disabled, and SSE-S3 encrypted results written to `s3://<bucket>/athena-results/`.
- **Partition Projection**: Each table partitions on `snapshot_date` (`string`, `yyyy-MM-dd` from `2026-11-25` to `NOW`) mapped to `silver/<Feed>/date=${snapshot_date}/`, avoiding Glue Crawler runs and `MSCK REPAIR TABLE`.
- **Starter queries**: Three saved `aws_athena_named_query` smoke checks (`smoke_silver_vehicle_positions`, `smoke_silver_alerts`, `smoke_silver_trip_updates`). Always include a bounded `WHERE snapshot_date = 'YYYY-MM-DD'` predicate and explicit column projections instead of `SELECT *`.

## Athena Mart Layer

`infra/athena_marts.tf` registers the six unpartitioned mart Parquet tables in `mbta_reliability` (`mart_dim_routes`, `mart_dim_stops`, `mart_fct_headways`, `mart_fct_schedule_adherence`, `mart_fct_segment_speeds`, `mart_agg_route_hour_reliability`) pointing at `s3://<bucket>/marts/<table_dir>/` with ZSTD Parquet SerDe settings:

- **Export and sync**: Generate local Parquet marts with `make export-marts`, then upload them to S3 with `aws s3 sync data/marts s3://<bucket>/marts --delete`.
- **Analytical saved queries**: Three database-qualified `aws_athena_named_query` definitions (`mart_route_reliability_by_hour`, `mart_slowest_corridor_segments`, `mart_schedule_adherence_by_route`) using Athena Engine v3 SQL.

## GitHub Pages OIDC Role

`infra/github_pages_oidc.tf` provisions a read-only IAM role (`mbta-reliability-github-pages-reader`) federated to GitHub Actions OIDC (`token.actions.githubusercontent.com`):

- **Trust policy**: `StringEquals` on both `aud = sts.amazonaws.com` and `sub = <github_oidc_subject_prefix>:ref:refs/heads/<github_pages_branch>` (`github_oidc_subject_prefix` supports GitHub's immutable subject claims `repo:owner@id/repo@id`).
- **Permissions**: `s3:ListBucket` restricted via `s3:prefix` (`marts`, `marts/*`) and `s3:GetObject` on `s3://<bucket>/marts/*`.
- **Existing OIDC provider**: `create_github_oidc_provider` defaults to `true` (protected by `prevent_destroy = true`); set `-var="create_github_oidc_provider=false"` if the account already has a GitHub OIDC provider.
- **GitHub repository variables**: `.github/workflows/deploy-dashboard.yml` expects non-secret repo variables `AWS_PAGES_ROLE_ARN` (from `terraform output -raw github_pages_role_arn`), `AWS_REGION`, and `MBTA_LAKE_BUCKET` (from `terraform output -raw data_lake_bucket_name`).

## Terraform State Note

`terraform.tfstate` is stored locally and gitignored (`*.tfstate` and `*.tfstate.*` in `.gitignore`). Keep local backups or migrate to a private versioned S3 backend later if multi-machine applies are needed.
