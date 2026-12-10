# Track A Safe Canaries — Real Apache Iceberg WAP Branching (#79)

Executed on Spark 4.0.2 + `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0` (`hadoop` catalog).

| Gate | Result | Verification Detail |
|---|---|---|
| Zero-Copy Iceberg Branch | **PASS** | `4/4` base Parquet files shared by pointer (`ALTER TABLE ... CREATE BRANCH`) |
| Isolation During Write | **PASS** | `main` stayed `ee92c71840ba` == `ee92c71840ba` while `canary_plan` mutated to `ff1fed1428d9` |
| Atomic `fast_forward` Publish | **PASS** | `CALL iceberg.system.fast_forward` promoted `main` -> `ff1fed1428d9` == `ff1fed1428d9` |
| Local POSIX Negative Check (non-STS) | **PASS** | `chmod 000` on `tenant_beta/secret.parquet` denied read (`denied=True`; live GCP STS check is `scripts/verify_tenant_isolation.py`) |

