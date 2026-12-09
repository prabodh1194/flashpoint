# Scripts

| Script | Role |
|---|---|
| `e2e_demo.py` | full local demo: venv → local Spark Connect (`:15002`) → seed 1M customers × 10M orders to `/tmp/spark-data` → gateway via `local_dev.py` (`:8080`) → create warehouse → register views → join/group-by → print profile summary |
| `snowflake_bench.py` | Snowflake GCP `us-central1` comparison harness (`COPY INTO`, `USE_CACHED_RESULT=FALSE`, `QUERY_HISTORY()`, SHA-256 parity; **frozen unless `FLASHPOINT_ALLOW_CLOUD_SPEND=1`**) |
| `teardown.sh` | stop Fargate tasks → `tofu destroy` → verify zero remaining AWS resources |
| `teardown-gcp.sh` | run GCP `tofu destroy` → verify zero remaining GCE/GCS/image/firewall resources |

## Cloud Spend Freeze ($0 Policy)

All scripts that provision GCP/Snowflake compute or storage refuse to run unless `FLASHPOINT_ALLOW_CLOUD_SPEND=1` is exported after explicit user confirmation. Local `$0` scripts (`e2e_demo.py`, `shuffle_cost_bench.py`, `coldstart_bench.py --cloud local`, `verify_iceberg.py` on `/tmp`) remain unrestricted.

## e2e_demo.py

    python3 scripts/e2e_demo.py            # boot, run, stop on Ctrl-C
    python3 scripts/e2e_demo.py --keep     # leave Spark + gateway running
    python3 scripts/e2e_demo.py --reseed   # regenerate demo data
    python3 scripts/e2e_demo.py --skip-seed

Logs: `/tmp/flashpoint-demo/{spark-connect,gateway}.log`. Spark 4 needs JDK 17 or 21 —
the script prefers a Homebrew JDK when present. After a run: Spark UI on `:4040`, gateway
docs on `:8080/docs`, profile in the web UI at `#/history/<query_id>`.

## teardown.sh

    scripts/teardown.sh [tfvars-file]   # default: dev.tfvars

Uses `AWS_PROFILE=personal-aws-iam` unless overridden. Exits non-zero if any Flashpoint
resource survives the destroy.
