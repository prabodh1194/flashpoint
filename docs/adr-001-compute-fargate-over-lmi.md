# ADR-001: ECS Fargate over Lambda Managed Instances for Spark compute

**Status:** Accepted  
**Date:** 2026-06-01  
**Context:** Ember milestone, choosing the compute substrate for the Spark driver and executors.

## Decision

Flashpoint will use **ECS Fargate** for both the Spark Connect driver and executor containers. We are dropping **Lambda Managed Instances (LMI)** as the compute layer.

## Why we tried LMI

When AWS launched Lambda Managed Instances in Nov 2025, it looked like a good fit because it runs EC2 containers in your VPC under the Lambda programming model with event triggers, supports arm64 Graviton hardware, and lets you get EC2 Reserved Instance discounts up to 60% with no cold start on the warm minimum. Our prototype in Ember #2 and #3 worked: the Spark Connect server starts in ~3s on an arm64 EC2 instance and binds the gRPC port cleanly.

## Why LMI fails for Flashpoint

1. **Persistent gRPC server vs. Lambda's request loop.** Spark Connect stays up long term, while Lambda expects a handler that returns. LMI has no `/init/ready` endpoint, so readiness only signals on `GET /runtime/invocation/next`. Every execution environment must run a fake Lambda runtime loop beside Spark forever, which is a hack and not the product.

2. **100 function versions per capacity provider.** Each `publish-version` call uses one slot. In a multi-tenant warehouse setup, one version per driver plus an executor pool and code deploys uses up 100 slots fast. That limit is built in, so AWS cannot raise it as a service quota.

3. **Scaling reacts to CPU instead of job arrival.** LMI scales out when existing instances hit CPU or concurrency saturation. Spark shuffle waits on S3 reads and writes, so CPU stays low right when a job wants more workers. With ECS `RunTask`, the gateway starts N tasks directly on demand without heuristics.

4. **Capacity provider VPC settings are immutable.** Subnet IDs and security groups cannot change once created. Changing subnets, AZs, or VPC endpoints means deleting every attached function version and rebuilding the provider.

5. **No direct port exposure primitive.** Clients connect on gRPC port 15002, yet LMI has no built-in NLB or Cloud Map support. Finding an instance IP takes an EC2 describe call by tag, and IPs shift on scale events.

6. **OpenTofu lacks native LMI resources.** As of 2026-06, `aws_lambda_capacity_provider` and `aws_lambda_function` with `capacity_provider_config` are missing from the AWS provider. Everything relies on `terraform_data` and `local-exec` CLI scripts. That leaves no plan-time checks, drift detection, or destroy handling.

7. **Container isolation instead of Firecracker.** Functions on the same capacity provider share EC2 hosts at the container boundary, which is weak for multi-tenant Flashpoint. ECS Fargate runs each task inside a Firecracker-backed microVM.

## Why Fargate

| Requirement | Fargate | LMI |
|---|---|---|
| Persistent gRPC server | Natural — just a container | Awkward — needs fake runtime loop |
| Dynamic executor launch/terminate | `RunTask` API | Burn a version slot |
| Scale to zero | Yes (service minCount=0) | No (minimum floor always running) |
| Stable endpoint for driver | NLB native integration | Raw IP, changes on restart |
| Service discovery for executors | ECS Service Connect / Cloud Map | DIY |
| Spot for executor cost savings | Fargate Spot (up to 70% cheaper) | No Spot equivalent |
| OpenTofu support | Full provider support | CLI workaround only |
| Spark shuffle networking | awsvpc ENI per task, direct IP-to-IP | Same (VPC) |
| Task isolation | Firecracker microVM per task | Container on shared EC2 |
| Version/slot limit | None | 100 hard cap per capacity provider |

## What changes and what stays

We remove `infra/capacity_provider.tf` and `infra/driver.tf` and add an ECS cluster, driver and executor task definitions, a Fargate service for the driver, and an NLB target group for port 15002. In `driver/entrypoint.sh`, we strip the `GET /invocation/next` runtime loop and go back to `exec spark-submit`. On each job, the gateway calls `ecs:RunTask` with N replicas and stops the tasks when the job ends, so no persistent executor service is needed.

Tasks run in `awsvpc` mode, so each gets its own ENI and private IP. Task security groups allow inbound 15002 plus the shuffle port range from the driver security group, while an NLB gives clients a stable DNS name and ECS Service Connect or Cloud Map handles executor lookup for the driver. On arm64 Graviton, Fargate On-Demand costs ~$0.04048/vCPU-hour and ~$0.004445/GB-hour, with up to 50% off via Fargate Savings Plans for the always-on driver. Executors use Fargate Spot at up to 70% off because Option C shuffle recovery on S3 Files lets Spark survive Spot interruptions.

The rest stays as-is: the `flashpoint-dev-driver` ECR repo is reused, `driver/Dockerfile` and the CloudWatch log group stay put, the VPC and subnets keep the same topology, and S3 Files for shuffle from Ember #5 works the same way.

## Ember milestone replan

| Issue | Previous plan | New plan |
|---|---|---|
| #3 Driver on Managed Instances | ~~LMI capacity provider~~ | Fargate service + NLB (reopen) |
| #4 Multi-node executors | ~~LMI executor functions~~ | `RunTask` API, Fargate Spot |
| #5 Option C shuffle | S3 Files — unchanged | S3 Files — unchanged |

We will reopen Issue #3 and re-scope it to "Driver on Fargate".
