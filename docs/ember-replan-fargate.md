# Ember milestone: revised Fargate plan

> Supersedes LMI-based plan. Date: 2026-06-01.

Compute moves from **Lambda Managed Instances to ECS Fargate** (see ADR-001). The thesis does not change: multi-node Spark Connect on AWS, benchmarked against Snowflake.

## Revised issue scope

### #3 Driver on Fargate

This replaces the LMI config in `capacity_provider.tf` and `driver.tf` with an ECS cluster and task definition. Strip the Lambda runtime loop from `entrypoint.sh` back to `exec spark-submit`. Each warehouse driver gets an arm64 On-Demand Fargate task with 4 vCPU and 16 GB of memory. The gateway launches it via `RunTask` and returns the private task IP, with inbound port 15002 open from the VPC CIDR.

Acceptance check: `RunTask` reaches `RUNNING`, `spark.sql("select 1")` succeeds via `sc://TASK_IP:15002`, and cold start time is recorded from task scheduling to gRPC ready.

### #24 EC2 gateway skeleton

Before Kindle #8 and #10 add DynamoDB, HA, reconnects, and reaping, a minimal `t4g.small` arm64 gateway on EC2 drives #3 and #4 end to end. It keeps an in-memory map from warehouses to task IPs. It also runs `RunTask` for the driver and N executors, gets private IPs from `describe-tasks`, and checks driver health. One API call must start a driver task and return `sc://TASK_IP:15002` for a working query, which unblocks #4.

### #4 Multi-node executors and #5 Option C hybrid shuffle

The driver task also runs as the Spark Standalone master on port 7077, with `spark.driver.port=7077` and `spark.blockManager.port=7337` pinned. The gateway (#24) spawns N Fargate Spot executor tasks running `CoarseGrainedExecutorBackend` pointed at the driver's private IP. Security groups allow traffic on 7077 and the shuffle port range. A 2-stage shuffle query must run on ≥2 executor tasks and show up distributed in the Spark UI.

Issue #5 does not change. Tasks write to local ephemeral storage, flush asynchronously to an S3 Files mount via `volumes` and `mountPoints`, and recover if an executor is lost.

### #6 Cold start tier ladder

Fast startup keeps the tier ladder, swapping Lambda SnapStart for Fargate:

| Tier | Mechanism | Expected cold start |
|---|---|---|
| C (build first) | Fargate On-Demand, no pre-warm | 30-60s |
| B | SOCI (lazy image pull) + AppCDS (JVM class warmup) + small pre-warmed pool | ~5s assignment |
| A | Dedicated always-warm task per warehouse | ~0s |

SOCI cuts image pull time on our 613 MB image from 20s down to ~2s because it lazy-pulls layers, while AppCDS handles JVM warmup.

## IaC and entrypoint changes

Live LMI resources in tofu state should be removed via `tofu destroy -target` or stripped from config:

- `terraform_data.capacity_provider` and `terraform_data.driver_function`
- `aws_iam_role.capacity_provider_operator` and `aws_iam_role.capacity_provider` with their attachments
- `infra/capacity_provider.tf` and `infra/driver.tf`

In their place, add `infra/ecs.tf` for the ECS cluster plus driver and executor task definitions. Add `infra/iam.tf` for the ECS execution and Spark task roles. Also add `infra/gateway.tf` for the EC2 gateway instance and its `RunTask` and `describe-tasks` permissions. Rename `aws_security_group.capacity_provider` to `..._task` and allow inbound 15002, 7077, and 7337 from the VPC CIDR. Keep `infra/ecr.tf`, `infra/vpc.tf`, `infra/vpc_endpoints.tf` (`enable_vpc_endpoints`), and `driver/Dockerfile` as-is. Only rename the log group in `infra/cloudwatch.tf` to `/flashpoint/driver`.

```bash
#!/usr/bin/env bash
set -euo pipefail

export SPARK_LOCAL_IP="0.0.0.0"

exec "${SPARK_HOME}/bin/spark-submit" \
  --class org.apache.spark.sql.connect.service.SparkConnectServer \
  --master "spark://${SPARK_MASTER_HOST:-localhost}:7077" \
  --conf spark.connect.grpc.binding.port=15002 \
  --conf spark.connect.grpc.arrow.maxBatchSize=134217728 \
  --conf spark.driver.host="${SPARK_DRIVER_HOST:-0.0.0.0}" \
  --conf spark.driver.port=7077 \
  --conf spark.blockManager.port=7337 \
  --conf spark.driver.memory="${SPARK_DRIVER_MEMORY:-12g}" \
  --conf spark.ui.enabled=false \
  "${SPARK_HOME}/jars/spark-connect_*.jar"
```

That drops the Lambda runtime API, hostname hacks, and `tee`/`grep` pipeline. For GitHub issues, reopen #3 as Driver on Fargate, update #4 for Spark Standalone on Fargate, and leave #5, #6, and #7 as they are.
