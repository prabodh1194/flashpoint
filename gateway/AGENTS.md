# Gateway

FastAPI control plane on EC2 (`:8080`). Stateless; DynamoDB is the single source of truth.
Owns warehouse lifecycle, query dispatch over Spark Connect, metering, cost center, and
query-profile parsing. Milestones: Kindle (warehouse layer), Beacon (profile + cost APIs).

Run from `gateway/` (`python main.py`, `python local_dev.py`).

## Modules

| Path | Role |
|---|---|
| `main.py` | app wiring, startup reconcile, idle-warehouse reaper, budget guard |
| `config.py` | env vars, sizes, hourly rates, timeouts, monthly budget |
| `local_dev.py` | AWS-mocked local server; entry point for `scripts/e2e_demo.py` |
| `domain/` | Pydantic models, ephemeral query state, DAG metric/treatment/transform, cost projections & console links |
| `infrastructure/` | DynamoDB codec & stores, ECS task helpers, Spark Connect cache, Spark UI DAG client, AWS Cost data |
| `application/` | metering, budget guard, reconciliation/reaper, query runner, warehouse lifecycle/ops, cost resources |
| `api/` | FastAPI routers (`warehouses`, `queries`, `query_results`, `history`, `costs`) |
| `dev/` | local-mode in-memory store, ECS, and Cost Center fakes |

## API surface

- `POST /warehouses`, `GET /warehouses`, `GET|DELETE /warehouses/{name}`
- `POST /warehouses/{name}/suspend|resume|resize`
- `POST /warehouses/{name}/query` (sync), `/query/async`, `/query/cancel`
- `GET /queries/{id}`, `GET /queries/{id}/result`
- `GET /history`, `DELETE /history`, `GET /history/{id}`
- `GET /resources`, `GET /costs?days=N`, `GET /healthz`

## Rules

- State in DynamoDB only. Never cache warehouse state in module globals.
- Create is atomic: `put_warehouse_if_absent` claims the name with a conditional PutItem;
  a launch failure stops orphan tasks and deletes the record. `MAX_WAREHOUSES` (default 3)
  caps concurrently running warehouses.
- Sync queries run on a bounded thread (`QUERY_TIMEOUT_S`); on timeout call
  `spark_client.interrupt(name, qid)` and return 504. Never let a wedged driver block the
  API thread.
- Async query IDs are content-addressed (`sql` + warehouse `created_at`) so a resubmit is a
  cache hit; records carry a `ttl` and expire after `QUERY_RESULT_TTL_DAYS`.
- `pyspark` is pinned to the driver image's Spark version — bump both together.
- `local_dev.py` patches `boto3` and installs `dev/` fakes before importing `main`.
- Metering starts at name-claim time (`session_started_at`), not at task RUNNING.

## Verification

Unit tests are banned (`gateway/tests/` does not exist). Verify via `python3 scripts/e2e_demo.py`,
`~/bin/code-guard`, `cd gateway && uv run ruff check . && uv run ty check`.
