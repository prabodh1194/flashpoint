# Local $0 FDN Inbox Simulator & Analytical Cost Model (#80)

## 1. Executed Local Benchmarks (2M Orders x 200K Customers + 100K Delta, $0 Cloud)

| Path | Measured Latency | Slice Size | SHA-256 Parity |
|---|---:|---:|---|
| Pruned Transfer: Row Fetch (JDBC-like) | 809.3 ms | 1M filtered rows | — |
| Pruned Transfer: Arrow Columnar (ADBC-like) | 110.9 ms (**7.3x faster**) | 1M filtered rows | — |
| Gear-1 DuckDB Parquet (NVMe) | 34.3 ms | 1.14 MB | `8e3a61918fb1` |
| Gear-1 DuckDB Vortex (NVMe) | 31.7 ms | 4.21 MB | `8e3a61918fb1` |
| Gear-2 Local Spark 4.0.2 Parquet | 1919.2 ms | 1.14 MB | `8e3a61918fb1` |
| Differential Window Delta (+100K Day-31 rows) | incremental append | Day-31 only | `6c80f577bccc` == `6c80f577bccc` |

## 2. Analytical Snowset/Redset Burst & PVLDB Spill-Cliff Cost Model

- Snowflake: XS `$2.00/hr`, Small `$4.00/hr` (60s min floor), Medium `$8.00/hr` (`>16 GB` spill cliff).
- Flashpoint: Gear-1 `$0.169/hr` (`<50 GB`), Gear-2 16-vCPU `$0.55/hr` (driver+SSD+NVMe+IP).

### Scenario A: 10 GB BI Burst (Gear-1 DuckDB/Vortex, 6s FDN exec)

| Queries | Working Set | Router Gear | Mode 1: Native FDN | Mode 2: XS Pushdown | Mode 3: Shadow Inbox | Mode 3 Savings |
|---:|---:|---|---:|---:|---:|---:|
| 1 | 10 GB | Gear-1 (DuckDB/Vortex) | $0.0667 | $0.0335 | $0.0335 | **2.0x** |
| 5 | 10 GB | Gear-1 (DuckDB/Vortex) | $0.3333 | $0.1675 | $0.0342 | **9.8x** |
| 25 | 10 GB | Gear-1 (DuckDB/Vortex) | $1.6667 | $0.8374 | $0.0374 | **44.5x** |
| 100 | 10 GB | Gear-1 (DuckDB/Vortex) | $6.6667 | $3.3498 | $0.0498 | **134.0x** |

### Scenario B: 80 GB Skewed Join Burst (Gear-2 16-vCPU Spot vs SF Spill Cliff)

| Queries | Working Set | Router Gear | Mode 1: Native FDN | Mode 2: XS Pushdown | Mode 3: Shadow Inbox | Mode 3 Savings |
|---:|---:|---|---:|---:|---:|---:|
| 1 | 80 GB | Gear-2 (16-vCPU Spot Spark) | $0.6800 | $0.0339 | $0.0339 | **20.1x** |
| 5 | 80 GB | Gear-2 (16-vCPU Spot Spark) | $3.4000 | $0.1693 | $0.0360 | **94.4x** |
| 25 | 80 GB | Gear-2 (16-vCPU Spot Spark) | $17.0000 | $0.8467 | $0.0467 | **364.0x** |
| 100 | 80 GB | Gear-2 (16-vCPU Spot Spark) | $68.0000 | $3.3868 | $0.0868 | **783.4x** |
