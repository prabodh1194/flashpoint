# Track B x Comet: Zero-JVM Arrow IPC Durable Shuffle & Recovery (#77)

## 1. Local Arrow IPC (ZSTD) vs Row Serialization (1M Rows)

| Shuffle Serialization Path | Latency (ms) | Coalesced Size | Speedup | Recovery SHA |
|---|---:|---:|---:|---|
| Row-Object Serialization (JVM-like) | 72.1 | — | 1.0x | — |
| Zero-Copy Arrow IPC ZSTD Segment | 7.0 | 0.12 MB | **10.3x** | `20aeadd9be37` |

## 2. FlashpointShuffleDataIO Durable Manifest Flush (1M Rows, 16 Partitions)

- Durable flush wall time: **2165.9 ms** | Durable manifest files: **24** | Parity SHA: `092154318df6`.
- MinFlow `500`-partition GCS Class A PUTs: stock `500,000` (`$2.50`) -> MinFlow `500` (`$0.0025`).

