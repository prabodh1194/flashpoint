# Infra (GCP)

OpenTofu translation of the AWS stack onto Google Cloud Platform (`hashicorp/google ~> 6.0`).

## Resource Mapping (AWS -> GCP)

| AWS (`infra/`) | GCP (`infra-gcp/`) | File |
|---|---|---|
| VPC + Subnets + NAT | VPC Network + Subnet (Private Google Access) + optional Cloud NAT | `vpc.tf` |
| S3 Query Results (7-day TTL) | GCS Bucket (`uniform_bucket_level_access` + 7-day lifecycle delete) | `storage.tf` |
| ECR Repo (keep last 5) | Artifact Registry Docker Repo (keep last 5 versions) | `artifact_registry.tf` |
| DynamoDB Tables (`warehouses`, `meters`, `queries`) | Firestore Native (`(default)` + `ttl` field policy) | `firestore.tf` |
| IAM Roles / Instance Profile | Service Accounts (`gateway`, `spark-task`) + least-privilege IAM | `iam.tf` |
| Gateway EC2 + `gateway-init.sh` | Gateway Compute Engine (`e2-micro` default, toggleable via `gateway_enabled`) | `gateway.tf` |
| ECS Fargate Driver + Spot Executors | GCE Driver VM (`:15002` Spark Connect + `:7077` Master + `:4040` UI) + N Spot Worker VMs | `compute_spark.tf` |
| CloudWatch Log Groups (1-day TTL) | Cloud Logging Bucket (1-day retention) + Project Sink | `logging.tf` |
| Glue Iceberg Catalog | BigLake Iceberg REST Catalog (`biglake.googleapis.com`, $0 idle) + optional DPMS | `catalog.tf` |
| IAM `sts:TagSession` Prefix Policy | Per-tenant SA + GCS CEL prefix condition (`tenants/<tenant>/`) | `iam.tf` |
| Cold-start Tier Ladder (`C`/`B`/`A`) | Cold GCE boot vs AppCDS + golden image (`coldstart_tier`) | `spark-init.sh` |

## Commands

```bash
cd infra-gcp
cp dev.tfvars.example dev.tfvars
tofu init
tofu validate
tofu plan -var-file=dev.tfvars
# Provision (creates GCP resources against active billing):
# tofu apply -var-file=dev.tfvars
# Zero-spend teardown:
# tofu destroy -var-file=dev.tfvars
```
