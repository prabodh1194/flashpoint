# Infra (Snowflake + GCS Iceberg External Volume)

Standalone OpenTofu stack provisioning a Snowflake benchmark warehouse, database,
GCS storage integration, and Iceberg `EXTERNAL VOLUME` backed by a GCS bucket.

## Hard Rule — Cloud Spend Freeze ($0 Policy)

- **FROZEN:** NEVER run `tofu apply` or execute queries against live Snowflake warehouses without explicit user approval in the current turn (`tofu validate` / `tofu plan` only).

## Commands

```bash
cd infra-sf
tofu init
tofu validate
export SNOWFLAKE_ORGANIZATION_NAME=...
export SNOWFLAKE_ACCOUNT_NAME=...
export SNOWFLAKE_USER=...
export SNOWFLAKE_TOKEN=$(cat ~/.snowflake/bench_pat)
export SNOWFLAKE_AUTHENTICATOR=PROGRAMMATIC_ACCESS_TOKEN
tofu plan -var="project_id=<gcp-project-id>"
```
