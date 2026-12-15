# AWS Minimal Baseline (Terraform)

This directory provisions the minimal AWS layer for the MBTA reliability pipeline:

- Two monthly AWS Budgets (`$1` warn and `$5` cap) with email alerts at 50% actual, 100% actual, and 100% forecasted spend.
- Account-level and bucket-level S3 Block Public Access (all 4 flags enabled).
- A single private SSE-S3 (`AES256`) data lake bucket with `BucketOwnerEnforced` ownership, a TLS-only bucket policy, 7-day incomplete multipart abort, and a defensive 14-day expiration rule on `bronze/`.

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
- `bronze/`: **local-only by default**. Raw poll snapshots stay on the Mac to keep S3 storage and PUT request counts minimal. If any object is ever uploaded under `bronze/`, the lifecycle rule expires it after 14 days as a defensive guardrail.

## Terraform State Note

`terraform.tfstate` is stored locally and gitignored (`*.tfstate` and `*.tfstate.*` in `.gitignore`). Keep local backups or migrate to a private versioned S3 backend later if multi-machine applies are needed.
