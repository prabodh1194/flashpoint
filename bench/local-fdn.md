# Local $0 FDN Inbox Simulator & Real Redset Trace Replay (#80)

## 1. Executed Local Benchmarks (2M Orders x 200K Customers + 100K Delta, $0 Cloud)

| Path | Measured Latency | Slice Size | SHA-256 Parity |
|---|---:|---:|---|
| Python Row Fetch (`fetchall()`) | 812.6 ms | 1,007,014 filtered rows | — |
| **Real Apache Arrow ADBC** (`duckdb_adbc_init` C-API) | **50.0 ms** (**16.3x faster**) | 1,007,014 filtered rows | row-count verified |
| In-Process Arrow (`to_arrow_table()`) | 7.3 ms (**111.3x faster**) | 1,007,014 filtered rows | row-count verified |
| Gear-1 DuckDB Parquet (NVMe) | 32.2 ms | 1.14 MB | `8e3a61918fb1` |
| Gear-1 DuckDB Vortex (NVMe) | 30.3 ms | 4.21 MB | `8e3a61918fb1` |
| Gear-2 Local Spark 4.0.2 Parquet | 1846.5 ms | 1.14 MB | `8e3a61918fb1` |
| Differential Window Delta (+100K Day-31 rows) | incremental append | Day-31 only | `6c80f577bccc` == `6c80f577bccc` |

## 2. Real `amazon-science/redset` Serverless Trace Replay (`parts/0.parquet`)

- Replayed **2,673** non-cached analytical `SELECT` queries (from `127,673` real trace rows; **137** spilled to disk, **1,540** >60s idle wakeups across **842** active 15-min instance windows).
- Exact arrival-gap 60s wakeup billing + Gear-1 (`$0.169/hr`, `<50 GB`) / Gear-2 (`$0.55/hr`, `>=50 GB`) router:

| Execution Mode | Replayed Fleet Cost (USD) | vs Mode 1 (Native FDN) |
|---|---:|---:|
| Mode 1: Native FDN (SF Small `$4/hr` / Medium `$8/hr` on spill) | **$165.02** | 1.00x |
| Mode 2: Per-Query XS Pushdown + Flashpoint Join | **$57.81** | 2.85x |
| Mode 3: 15-min DIIT Shadow Inbox + Flashpoint Router | **$31.42** | **5.25x cheaper** |

