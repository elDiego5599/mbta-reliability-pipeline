# ADR 0010: Minimal AWS Cloud Layer (Option A)

Status: accepted, 2026-12-14

## Context

[ADR 0007](0007-runtime-mac-then-vm.md) established that Phases 1 to 3 run on the Mac via `launchd` until collection and Dagster orchestration are stable, with a small Linux VM deferred until after Phase 3.

With 20 days of real data collected and Dagster shadow validation passing (`7/7` gates, schedules `STOPPED` pre-cutover), we evaluated whether to lift-and-shift compute to an EC2 free-tier micro instance (`t2.micro` or `t3.micro`) or keep compute local while adding a minimal, high-signal AWS storage, guardrail, and serving layer.

Observed local resource profile:
- `dbt build` runs in ~30s cold on DuckDB over 20 days of data.
- Dagster webserver, daemon, and DuckDB peak at 1.5 to 2 GiB RAM.
- A 1 GiB `t2.micro` or `t3.micro` instance cannot fit that 1.5 to 2 GiB peak without OOM kills or heavy swap thrashing.

## Decision

Adopt **Option A: Minimal AWS Cloud Layer**, complementing [ADR 0007](0007-runtime-mac-then-vm.md):

1. **Keep compute and collection on the Mac:** `launchd` polling, DuckDB transformations, and Dagster orchestration stay local with zero interruption to the collection window.
2. **Provision Terraform-managed AWS guardrails and storage (`infra/`):**
   - AWS Budgets at `$1` (warn) and `$5` (cap) per month, alerting at 50% actual, 100% actual, and 100% forecasted spend.
   - Account-wide and bucket-level S3 Block Public Access, `BucketOwnerEnforced` ownership, SSE-S3 (`AES256`) encryption, and a TLS-only bucket policy.
   - Single private data lake bucket (`silver/`, `static/`, `marts/`) fed by batched syncs. `bronze/` remains local-only, backed by a defensive 14-day S3 expiration rule and a 7-day incomplete multipart abort rule.
3. **Planned next AWS additions (subsequent phases):**
   - Serverless Athena DDL with partition projection over `silver/` and `marts/` Parquet.
   - Private S3 site bucket behind CloudFront Origin Access Control (OAC) for the Phase 4 Evidence static dashboard.
4. **Explicitly avoided services:** NAT Gateway, AWS Glue Crawlers, customer-managed KMS keys (CMK), RDS/Redshift/ALB, and public S3 buckets.

## Reasons

- Fits the `$0` cash budget against `$100` AWS credits (expected credit burn under `$1`/month) with hard `$1` and `$5` budget alerts.
- Avoids squeezing a 1.5 to 2 GiB DuckDB + Dagster workload onto a 1 GiB micro VM.
- Delivers clean Infrastructure-as-Code (Terraform), least-privilege private storage, and zero-ops maintenance while keeping the Mac poller untouched.

## Consequences

- Mac sleep or power-off behavior from ADR 0007 still applies to polling until a post-Phase-3 VM or cloud compute step is chosen.
- S3 syncs must remain batched (hourly or post-Dagster run) rather than per-poll to keep PUT requests low.
- `infra/terraform.tfvars` and `terraform.tfstate` remain local and gitignored; operators must authenticate via IAM Identity Center (`aws sso login --sso-session mbta`) before applying.
