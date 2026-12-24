---
"@reddb-io/cli": patch
---

`red health --grpc` now asks for a liveness response without collecting database diagnostics. This helps the check meet its two-second deadline just after a slow recovery. Regular gRPC Health and Ready requests keep their existing behavior.
