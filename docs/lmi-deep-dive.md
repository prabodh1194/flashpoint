# AWS Lambda Managed Instances: technical deep dive

> Status: working notes, not committed. Last updated: 2026-06-01.
> Sources: AWS docs (API 2025-11-30), Kimi research, hands-on Ember #2/#3.

## What it is

Lambda Managed Instances (LMI) runs Lambda on EC2 Nitro instances in your own VPC instead of shared fleets. AWS installs, patches, and rotates the hosts while you pay EC2 On-Demand plus a 15% management fee. You get to pick EC2 hardware, handle multiple concurrent calls per worker container, and apply EC2 RIs or Savings Plans.

## Three-layer architecture

```
Capacity Provider     → defines VPC, instance types, scaling policy (your full control)
  └── Managed Instances  → EC2 launched in your VPC (AWS manages, 14-day rotation, no SSH)
        └── Execution Environments → containers running your function code
```

Workloads on the same capacity provider share EC2 hosts using container isolation instead of Firecracker microVMs. A compromised container could reach neighbors on the same host, so keep prod, dev, and tenants on separate capacity providers.

## Capacity provider

```bash
aws lambda create-capacity-provider \
  --capacity-provider-name my-cp \
  --vpc-config SubnetIds=[...],SecurityGroupIds=[...] \
  --permissions-config CapacityProviderOperatorRoleArn=arn:aws:iam::ACCT:role/operator \
  --instance-requirements Architectures=[arm64] \
  --capacity-provider-scaling-config ScalingMode=Auto,MaxVCpuCount=400
```

Once created, `VpcConfig`, `PermissionsConfig`, `InstanceRequirements`, and `KmsKeyArn` cannot change, so subnets, security groups, the operator role ARN, and allowed or excluded instance types stay fixed. Only `CapacityProviderScalingConfig` can change later for scaling mode, max vCPU, or target CPU. For IAM, the operator role is separate from the Lambda role: attach `AWSLambdaManagedEC2ResourceOperator` and set the trust principal to `scaler.lambda.amazonaws.com`.

| Limit | Value |
|-------|-------|
| Capacity providers per account/region | 1,000 |
| **Function versions per capacity provider** | **100 (hard, cannot be raised)** |
| Write API rate | 1 req/s (Create/Update/Delete) |

Capacity providers move from `Pending` to `Active` to `Deleting` or `Failed`. Before deleting one, remove every attached version first. Shutting down the EC2 hosts takes a few minutes.

## Function creation

```bash
aws lambda create-function \
  --function-name my-fn \
  --package-type Image \
  --code ImageUri=ACCOUNT.dkr.ecr.REGION.amazonaws.com/repo:tag \
  --role arn:aws:iam::ACCT:role/execution-role \
  --architectures arm64 \
  --memory-size 4096 \
  --timeout 900 \
  --capacity-provider-config 'LambdaManagedInstancesCapacityProviderConfig={
      CapacityProviderArn=arn:aws:lambda:REGION:ACCT:capacity-provider:my-cp,
      PerExecutionEnvironmentMaxConcurrency=8,
      ExecutionEnvironmentMemoryGiBPerVCpu=4
    }'
```

Set `CapacityProviderConfig` when you run `CreateFunction` because it stays locked afterward, and omit VPC settings on the function since networking comes from the capacity provider. Always call `publish-version`, because `$LATEST` never activates on LMI. Memory runs from **2 GB to 32 GB**, and anything over 10 GB needs `hashicorp/aws ≥ 6.29.0` in Terraform or OpenTofu.

`PerExecutionEnvironmentMaxConcurrency` caps parallel calls per container at up to 64 per vCPU. Java defaults to 32/vCPU and Node defaults to 64/vCPU. `ExecutionEnvironmentMemoryGiBPerVCpu` sets the memory ratio:

| Ratio | Use case |
|-------|----------|
| 2:1 | Compute-heavy (batch, data crunching) |
| 4:1 | Balanced (API handlers) |
| 8:1 | Memory-heavy (large datasets, ML models) |

Function states are `Pending` (provisioning), `Active` (ready), `ActiveNonInvocable` (CP issue or min=0), `Failed` (init timeout or error), and `Deactivated` or `Deactivating` (min and max both 0).

## Scaling

LMI scales on CPU load and concurrency limits, never on request volume. Spark shuffle waits on S3 with low CPU, so I/O-bound jobs will not scale out; watch `ExecutionEnvironmentConcurrency` instead of CPU there. Any traffic spike over 2× inside 5 minutes triggers 429 throttles while new instances boot.

By default, LMI keeps at least **3 execution environments** running (one per AZ for HA) and cannot scale to zero automatically. To stop billing, run `PutFunctionScalingConfig` with `MinExecutionEnvironments=0` and `MaxExecutionEnvironments=0`, which marks it `Deactivated`:

```bash
aws lambda put-function-scaling-config \
  --function-name my-fn:PUBLISHED \
  --scaling-config MinExecutionEnvironments=3,MaxExecutionEnvironments=50
```

You can wire EventBridge Scheduler to `PutFunctionScalingConfig` to scale down outside business hours.

## Runtime API and container environment

LMI serves the runtime API at `AWS_LAMBDA_RUNTIME_API=127.0.0.1:9001`:

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/2018-06-01/runtime/invocation/next` | GET | Pull next invocation; **doubles as init-complete signal** |
| `/2018-06-01/runtime/invocation/{id}/response` | POST | Send success response |
| `/2018-06-01/runtime/invocation/{id}/error` | POST | Report invocation error |
| `/2018-06-01/runtime/init/error` | POST | Report init failure before any invocation |

There is **no `/init/ready` endpoint**. Calling it returns 404. Init finishes only when the first worker calls `GET /invocation/next`, and multiple workers can poll `/next` at once up to `AWS_LAMBDA_MAX_CONCURRENCY`.

Inside the container, code runs as `sbx_user1051` instead of root, `/etc/hosts` is read-only, and the hostname is a UUID with no DNS entry. `/tmp` is writable and shared across concurrent calls, so use unique filenames or file locks. AWS also injects `AWS_*` credential variables; unset them before `spark-submit` so `SparkHadoopUtil.appendS3CredentialsFromEnvironment` does not crash trying to look up the UUID hostname.

### Working entrypoint pattern (Flashpoint Ember #3)

```bash
#!/usr/bin/env bash
set -euo pipefail

# Unset AWS creds so SparkHadoopUtil skips getLocalHost() call
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
export SPARK_LOCAL_IP=127.0.0.1
export SPARK_LOCAL_HOSTNAME=localhost

SPARK_LOG=/tmp/spark-connect.log

# stdbuf -oL: force line-buffered output so tee flushes each line immediately
stdbuf -oL spark-submit ... 2>&1 | tee "${SPARK_LOG}" &
SPARK_PID=$!

if [[ -n "${AWS_LAMBDA_RUNTIME_API:-}" ]]; then
  until grep -q "Spark Connect server started at" "${SPARK_LOG}" 2>/dev/null; do
    sleep 1
  done
  RUNTIME="http://${AWS_LAMBDA_RUNTIME_API}/2018-06-01/runtime"
  while kill -0 $SPARK_PID 2>/dev/null; do
    RESP=$(curl -sf "${RUNTIME}/invocation/next" 2>/dev/null || true)
    REQ_ID=$(echo "${RESP}" | grep -o '"awsRequestId":"[^"]*"' | cut -d'"' -f4 || true)
    [[ -n "${REQ_ID}" ]] && curl -sf -X POST \
      "${RUNTIME}/invocation/${REQ_ID}/response" -d '{"statusCode":200}' >/dev/null 2>&1 || true
  done
fi

wait $SPARK_PID
```

## Networking

A VPC is mandatory. Without outbound paths via NAT or VPC endpoints, code still runs while logs and traces drop silently. Since the capacity provider owns VPC settings, you can use a public subnet with a public IP for dev, a private subnet with a NAT gateway (~$32/month per NAT), or a private subnet with VPC endpoints for ECR DKR/API, S3 (free Gateway), and CloudWatch Logs (~$7.20/month per interface endpoint per AZ).

Managed instances show up in EC2 under the tag `aws_ec2_managed-launch:lambda-managed-instances`. Default `describe-instances` skips them unless you filter by that tag. Instances get raw VPC IPs that change when scaling, so use security groups on the capacity provider plus an NLB or AWS Cloud Map for stable ports.

## Cost model and limits

| Component | Standard Lambda | LMI |
|-----------|----------------|-----|
| Requests | $0.20/million | $0.20/million |
| Compute | Per GB-second | None |
| Infrastructure | None | EC2 On-Demand + 15% mgmt fee |

**EC2 commitment discounts apply:**
| Commitment | Standard Lambda | LMI |
|------------|----------------|-----|
| None | 0% | 0% |
| 1-yr Compute SP | 17% | 36% |
| 3-yr Compute SP | 17% | 56% |
| 1-yr EC2 RI | N/A | 40% |
| 3-yr EC2 RI | N/A | **60%** |

Break-even against standard Lambda is ~2.5M requests/month, and LMI gets cheaper quickly above that mark.

| Limit | Value |
|-------|-------|
| Memory | 2 GB – 32 GB |
| Max timeout | 15 min (900s) |
| Function versions per CP | **100 (hard)** |
| Capacity providers/account | 1,000 |
| Supported runtimes | Python 3.13+, Node 22+, Java 21+, .NET 8+, Rust |
| GPU instances | NOT supported |

## Flashpoint design

Do not publish a new Lambda version per Spark executor or per job because you will burn through the 100-version cap right away. Keep a fixed executor Lambda and pass per-job settings in the payload instead. Put the driver, the shared executor pool, and any future per-tenant workloads on separate capacity providers so they stay isolated. Since executors are CPU-bound during compute yet I/O-bound during shuffle, size the executor pool up front for peak job parallelism instead of waiting on dynamic scaling.

In IaC, upgrade `hashicorp/aws` from `~> 5.0` to `~> 6.29` for full LMI support, and set `enable_vpc_endpoints = true` anywhere logs must not be lost. While `AWS::Lambda::CapacityProvider` exists in CloudFormation and CDK, OpenTofu lacks `aws_lambda_capacity_provider` as of 2026-06, so `infra/capacity_provider.tf` uses `terraform_data` and `local-exec` AWS CLI scripts.
