---
"@reddb-io/cli": patch
---

Seal bounded Prometheus collections into reusable time-series blocks at paged checkpoints. Queries can read the projection after sealing and reopening while the transactional rows remain authoritative.
