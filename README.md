# Flashpoint

Flashpoint is a serverless multi-node Apache Spark engine with a Snowflake-equivalent UI. It runs on Spot compute and bucket storage on AWS or GCP, with client connections over SQL REST or Spark Connect gRPC.

## Architecture

```
Client (SQL / DataFrame)
   │ REST :8080 or Spark Connect gRPC :15002
Gateway            warehouse routing, auth, HA    (stateless FastAPI)
   │
Spark driver       On-demand node                 (Spark 4.0.2 + Scala extensions)
   │
Workers ×N         Fargate Spot / GCE Spot        (ephemeral compute)
   │
Storage            S3 (AWS) / GCS (GCP) buckets   (Parquet & Iceberg tables)
   │
State              DynamoDB / durable metadata    (warehouses, meters, queries)
```

Because Flashpoint avoids cloud-locked managed Spark engines, it runs wherever Spot instances and object storage exist. It uses Apache Spark 4.0.2 with Spark Connect on `:15002` and custom Scala physical-plan extensions in `driver/ext/`, set up with OpenTofu in `infra/` for AWS and `infra-gcp/` for GCP. Workers run on ECS Fargate Spot on AWS or Compute Engine Spot on GCP, while Parquet, Iceberg, and query results go into Amazon S3 or Google Cloud Storage.

Development is tracked on https://github.com/users/prabodh1194/projects/3.

| Milestone | Scope |
|-----------|-------|
| Ember | Driver, multi-node Spot executors, hybrid shuffle, distributed benchmarks |
| Kindle | Warehouse manager, router, per-second metering, warehouse sizing |
| Forge | Iceberg / bucket catalogs, multi-tenant RBAC & isolation |
| Beacon | UI: worksheet, query-profile DAG, warehouse manager, data explorer |

## Try locally or deploy

Run `python3 scripts/e2e_demo.py` if you want to check the REST control plane, Spark Connect execution, catalog browser, and RBAC locally. When you deploy to AWS or GCP, see [docs/deploy.html](docs/deploy.html) with `infra/` for AWS or `infra-gcp/` for GCP, and tear resources down with `scripts/teardown.sh` or `scripts/teardown-gcp.sh`. More about benchmarks and the landing page is at <https://flashpointdb.com/>.

DataFlint is a Spark UI plugin that is partly commercial and has no serverless layer. Delight from Data Mechanics is a Spark monitoring UI that has been inactive since 2022. EMR Serverless and GCP Serverless Spark give you managed Spark, though neither has a standalone UI and both are cloud-specific.

Licensed under MIT.
