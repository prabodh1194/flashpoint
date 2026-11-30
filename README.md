# Flashpoint

Serverless multi-node Apache Spark on lowest-common-denominator cloud infrastructure (**Spot compute workers + S3/GCS bucket storage across AWS and GCP**), with a Snowflake-equivalent UI. Clients connect over SQL REST or Spark Connect (gRPC).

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

Multi-cloud lowest-common-infra: Flashpoint avoids cloud-locked managed Spark engines and runs anywhere Spot instances and object storage exist (`infra/` for AWS, `infra-gcp/` for GCP).

## Status

Actively developing. Tracking: https://github.com/users/prabodh1194/projects/3

| Milestone | Scope |
|-----------|-------|
| Ember | Driver, multi-node Spot executors, hybrid shuffle, distributed benchmarks |
| Kindle | Warehouse manager, router, per-second metering, warehouse sizing |
| Forge | Iceberg / bucket catalogs, multi-tenant RBAC & isolation |
| Beacon | UI: worksheet, query-profile DAG, warehouse manager, data explorer |

## Key dependencies

- Spot compute (`ECS Fargate Spot` on AWS, `Compute Engine Spot` on GCP) for workers.
- Bucket storage (`Amazon S3` or `Google Cloud Storage`) for Parquet, Iceberg, and query results.
- Apache Spark 4.0.2 + Spark Connect (`:15002`) + custom Scala physical-plan extensions (`driver/ext/`).
- OpenTofu: infrastructure-as-code for AWS (`infra/`) and GCP (`infra-gcp/`).

## Try locally or deploy to cloud

`scripts/e2e_demo.py` verifies the REST control plane, Spark Connect execution, catalog browser, and RBAC locally (`python3 scripts/e2e_demo.py`). For cloud deployment, see [docs/deploy.html](docs/deploy.html) (`infra/` for AWS or `infra-gcp/` for GCP, plus `scripts/teardown.sh` / `scripts/teardown-gcp.sh`). Landing page & benchmarks: <https://flashpointdb.com/>.

## Related work

- DataFlint — Spark UI plugin; partly commercial; no serverless layer.
- Delight (Data Mechanics) — Spark monitoring UI; inactive since 2022.
- EMR Serverless / GCP Serverless Spark — managed Spark; no standalone UI; cloud-specific.

## License

MIT
