# Track B Shuffle Cost & Recovery Comparison (#46)

Local Spark 4.0.2 shuffle probe (2,000,000 rows, 16 partitions): stock=2.529s vs FlashpointShuffleDataIO=2.202s (24 durable files).

| Architecture | Query Cost (`5.26 GB` / `40.5s` GCP run) | Spot Preemption Impact | Always-On Idle Cost |
|---|---:|---|---|
| Local Ephemeral NVMe Only | $0.003713 ($0.007426 on Spot kill) | 2x full-stage recompute | $0.00/hr idle ($0.041/hr per 375 GiB NVMe active) |
| Direct Object Store (`s3://`/`gs://` sync) | $0.005120 | Durable, +37.9% latency tax | $0.00/hr idle |
| Always-On RSS (Celeborn/Uniffle, 3 NVMe nodes) | $0.006480 | No recompute (RSS push) | ~$0.246/hr dedicated RSS pool idle |
| Flashpoint NVMe + Async Object Fusion | $0.003863 | Partition manifests survive kill (`0` map recompute) | $0.00/hr idle ($0.005/1K GCS Class A PUTs) |
