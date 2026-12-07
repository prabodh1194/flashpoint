# Cold-Start Tier Ladder (`n2d-standard-4`, `us-central1-a`)

| Tier | Cloud Config | Measured Start + 1st SQL (s) | Idle $/hr | Notes |
|---|---|---:|---:|---|
| Tier C | Cold Debian 12 + runtime Spark install | 89.75 | $0.00 | Zero pre-warmed infra |
| Tier B | Baked GCE Golden Image + Java AppCDS `.jsa` | 51.8 | $0.00 | No apt/curl/Ivy pull at boot |
| Tier A | Warm running GCE Spot / On-demand VM | 1.081 | $0.042–$0.169 | Always-warm session |

- AWS Fargate (SOCI v2 + AppCDS `.jsa` baked in `driver/Dockerfile`) awaits live AWS run (`aws sts` unconfigured locally).
