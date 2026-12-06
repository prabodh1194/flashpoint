# AWS ECS Fargate: technical deep dive for Flashpoint

> Status: working notes, not committed. Last updated: 2026-06-01.
> Sources: AWS docs, Kimi research, ADR-001.

## Why Fargate for Spark Connect

Spark Connect is a **persistent gRPC server** that keeps a `SparkSession` in memory. Because interactive warehouses hold HTTP/2 connections open for hours, need a stable private IP for executors, cannot hit an invocation timeout, and expose ports directly to VPC clients, Lambda is a poor fit. Fargate gives us long-lived containers without managing EC2 hosts.

## ECS fundamentals

```
ECS Cluster          → logical grouping of compute capacity
  └── Service        → maintains N running tasks, handles restarts, integrates with NLB
        └── Task     → one running instance of a task definition (your containers)
              └── Container → the actual Docker container
```

ECS offers two ways to run tasks. A **Service** keeps a desired count running, replaces failed tasks, and registers with an NLB target group, which fits long-lived Spark Connect drivers. **`RunTask`** starts N ephemeral tasks that run and exit with no service overhead, so executors only pay for job runtime. Under the Fargate launch type, AWS picks and runs the underlying EC2 fleet from your vCPU and memory spec, and `awsvpc` network mode gives each task its own ENI and private IP.

## Networking for persistent gRPC

### NLB vs ALB

For Spark Connect port 15002:

| | NLB (TCP) | ALB (HTTP/2) |
|--|-----------|--------------|
| Long-lived connections | ✅ No timeout | ⚠️ Idle timeout max 4000s |
| gRPC | ✅ Passthrough | ✅ Native but needs TLS |
| Complexity | Low | Medium |
| Health check | TCP | gRPC health proto |

Use NLB because Spark clients stay connected for hours on interactive warehouses, where ALB's idle timeout will drop them.

### Warehouse affinity and task discovery

Because each Spark Connect server holds **one SparkSession**, the warehouse is stateful and NLB TCP load balancing does not pin sessions on its own. You can either use client-side routing so the gateway assigns a client to a specific task IP directly, or give each warehouse its own Fargate task. **Flashpoint uses one driver task per warehouse**: the gateway launches a driver task when a warehouse starts and hands the private IP back to the client, so an NLB is optional or only sits in front of the control plane.

Every Fargate task in `awsvpc` mode gets a private IP in your subnet, which you read with `describe-tasks`:

```bash
aws ecs describe-tasks --cluster flashpoint --tasks TASK_ARN \
  --query 'tasks[0].attachments[0].details[?name==`privateIPv4Address`].value'
```

If you want DNS names instead of raw IPs, ECS Service Connect registers Service tasks in AWS Cloud Map automatically. For per-warehouse `RunTask` drivers, register instances yourself:

```bash
aws servicediscovery register-instance ...
```

## Task definition for Spark Connect driver

```hcl
resource "aws_ecs_task_definition" "driver" {
  family                   = "flashpoint-driver"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "4096"   # 4 vCPU
  memory                   = "16384"  # 16 GB
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.spark_task.arn

  container_definitions = jsonencode([{
    name      = "spark-connect"
    image     = "${aws_ecr_repository.driver.repository_url}:latest"
    essential = true

    portMappings = [
      { containerPort = 15002, protocol = "tcp" },  # Spark Connect gRPC
      { containerPort = 4040,  protocol = "tcp" }   # Spark UI (optional)
    ]

    environment = [
      { name = "SPARK_LOCAL_IP",       value = "0.0.0.0" },
      { name = "SPARK_DRIVER_MEMORY",  value = "12g" }
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = "/flashpoint/driver"
        awslogs-region        = "us-east-1"
        awslogs-stream-prefix = "ecs"
      }
    }

    # No healthCheck needed for RunTask pattern — gateway polls task status
  }])
}
```

Unlike LMI, there is no runtime API loop here, and the entrypoint is a plain `exec spark-submit`.

## Driver launch and executor fleet pattern

```bash
# Gateway launches a driver task per warehouse warehouse
TASK=$(aws ecs run-task \
  --cluster flashpoint \
  --task-definition flashpoint-driver \
  --launch-type FARGATE \
  --network-configuration "awsvpcConfiguration={
    subnets=[subnet-xxx],
    securityGroups=[sg-xxx],
    assignPublicIp=DISABLED
  }" \
  --query 'tasks[0].taskArn' --output text)

# Wait for RUNNING state (~30-60s cold start on Fargate)
aws ecs wait tasks-running --cluster flashpoint --tasks $TASK

# Get private IP
DRIVER_IP=$(aws ecs describe-tasks --cluster flashpoint --tasks $TASK \
  --query 'tasks[0].attachments[0].details[?name==`privateIPv4Address`].value' \
  --output text)

# Return sc://DRIVER_IP:15002 to client
```

By default, Spark launches executors in `local[*]` inside the driver task, which stays single-node. For multi-node execution, the driver has to reach executor JVMs over the network. You could run Spark on YARN or Kubernetes on EKS, where Fargate on EKS works but adds cluster complexity, or run Spark Standalone mode with workers registered to `spark://master:7077`.

Flashpoint uses **Spark Standalone on Fargate** so we get multi-node workers without Kubernetes overhead. The driver starts first, then the gateway calls `RunTask` to spawn N executor tasks that run `spark-class org.apache.spark.executor.CoarseGrainedExecutorBackend` and register with the driver at `spark://DRIVER_IP:7077`.

## Fargate Spot for executors

Fargate Spot runs up to **70% cheaper** than On-Demand, though AWS can interrupt a task with a 2-minute warning. Executors are safe on Spot because Spark's DAG scheduler retries failed tasks on other executors, and Option C hybrid shuffle from Ember #5 writes shuffle data to S3 Files so it survives executor loss. On `SIGTERM`, an executor has that 2-minute window to flush in-flight shuffle to S3. The driver itself stays On-Demand because losing the driver drops the warehouse.

```hcl
resource "aws_ecs_task_definition" "executor" {
  # ... same as driver but different cpu/memory
}

# In RunTask call for executors:
capacity_provider_strategy {
  capacity_provider = "FARGATE_SPOT"
  weight            = 100
}
```

## Scaling and cold start

For a shared warm driver pool, you can back an `aws_ecs_service` with `FARGATE` and scale it on a custom `ActiveWarehouses` metric with Application Auto Scaling:

```hcl
resource "aws_ecs_service" "driver_pool" {
  cluster         = aws_ecs_cluster.flashpoint.id
  task_definition = aws_ecs_task_definition.driver.arn
  desired_count   = 3  # warm minimum

  capacity_provider_strategy {
    capacity_provider = "FARGATE"
    weight            = 1
  }

  # No NLB needed for per-warehouse direct-IP model
}
```

```bash
aws application-autoscaling register-scalable-target \
  --service-namespace ecs \
  --resource-id service/flashpoint/driver-pool \
  --scalable-dimension ecs:service:DesiredCount \
  --min-capacity 1 \
  --max-capacity 50
```

Setting `desired_count = 0` scales the service to zero compute cost, though the next request hits a ~30-60s Fargate cold start for image pull and JVM boot.

| Phase | Time |
|-------|------|
| Fargate task scheduling | 5-15s |
| Container pull from ECR (same-region, cached) | 5-20s |
| JVM startup + Spark init | 10-15s |
| **Total (warm image cache)** | **20-50s** |
| **Total (cold image cache)** | **30-90s** |

Because our 613 MB image sits in same-region ECR with layers cached after the first pull per node, total start time is around ~20-30s. That means the ~10-15s Tier C target from the early plan does not hold on Fargate; 30-60s is realistic, while Tier A keeps `desired_count >= 1` for zero cold start.

## Storage, IAM, and OpenTofu resources

Each task gets 20 GB of ephemeral storage by default and can scale up to 200 GB via `ephemeral_storage.size_in_gib` for temporary local shuffle files, which are lost when the task stops. Tasks can also mount EFS and S3 Files (NFS over S3) through `volumes` and `mountPoints` using an EFS access point; Ember #5 writes shuffle locally and flushes asynchronously to that S3 Files mount.

Tasks use two IAM roles. The **execution role** is used by the ECS agent to pull images (`ecr:GetAuthorizationToken`, `ecr:BatchGetImage`) and write CloudWatch Logs (`logs:CreateLogStream`, `logs:PutLogEvents`), typically via `AmazonECSTaskExecutionRolePolicy`. The **task role** belongs to Spark code and grants `s3:GetObject` and `s3:PutObject` for shuffle and data lake storage, `glue:GetTable` and `glue:GetDatabase` for the Glue catalog in Forge, and `cloudwatch:PutMetricData` for metering in Kindle.

```
aws_ecs_cluster
aws_ecs_task_definition        (driver + executor separate)
aws_ecs_service                (driver pool — optional, for warm minimum)
aws_iam_role                   (execution role + task role)
aws_iam_role_policy_attachment (attach managed policies)
aws_cloudwatch_log_group       (driver + executor log groups)
aws_security_group             (task SG: inbound 15002 + shuffle ports)
```

You only need an NLB if you run a shared driver pool with client-side routing.

## Key gotchas

1. Because the driver holds the `SparkSession`, losing that task drops the warehouse, so the gateway must track the task ARN to warehouse mapping and watch for task failures.
2. In `awsvpc` mode, every task consumes one ENI slot. Accounts default to ~5 ENIs per subnet per AZ, so request a limit increase before scaling past ~50 tasks and size subnets to `/20` or `/18`.
3. Fargate has no GPU support, the same as LMI. GPU jobs need ECS on EC2.
4. Keep ECR in the same region as the ECS cluster so image pulls stay fast and avoid cross-region transfer charges.
5. Enable Container Insights on the cluster if you want task-level CPU and memory metrics, because it is off by default.
6. Executors connect to the driver on random high shuffle ports unless you pin `spark.driver.port` and `spark.blockManager.port` and open them in the security group.

## Flashpoint architecture and cost estimate

```
Client (pyspark-connect, worksheet)
  │ gRPC sc://IP:15002
  ▼
Gateway (Kindle #8) ─── RunTask(driver) ──▶ ECS Task: Spark Connect Driver
  │                      returns task IP       │ local[*] or standalone master
  │                                            │ port 15002 (gRPC)
  │                                            │ port 7077 (Spark master)
  │                                            ▼
  └─── RunTask(executor×N) ──▶ ECS Tasks: Spark Executors (Spot)
                                    register with driver:7077
                                    shuffle → S3 Files (Ember #5)
```

In `us-east-1` on arm64 Graviton:

| Resource | Spec | On-Demand/hr | Spot/hr |
|----------|------|-------------|---------|
| Driver task | 4 vCPU, 16 GB | ~$0.22 | N/A (On-Demand) |
| Executor task | 2 vCPU, 8 GB | ~$0.11 | ~$0.033 |
| NLB (if used) | — | ~$0.008/hr + LCU | — |

3 warm drivers running 24/7 cost ~$475/month, or ~$140/month if scaled to zero outside business hours, while executors bill by the second for job duration.
