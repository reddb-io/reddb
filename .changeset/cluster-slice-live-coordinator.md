---
"@reddb-io/cli": patch
---

Split `crates/reddb-server/src/cluster/live_coordinator.rs` into cohesive production and unit-test sibling submodules under `crates/reddb-server/src/cluster/live_coordinator/` with zero behavior or API changes.
