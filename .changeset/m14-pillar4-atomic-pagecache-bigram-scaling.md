---
"@reddb-io/cli": patch
---

M-14 Pillar 4 Lock-Free Atomic Sharded `PageCache` & Big-RAM `HardwareEnvelope` Auto-Scaling: upgrade `PageCache` to scale up to 64–128 `#[repr(align(128))]` shards with exact capacity distribution, replace `std::sync::RwLock`/`Mutex` with 128-byte-isolated `parking_lot` locks, add 64-bit packed `(tag, visited, generation)` atomic slot state with zero-RMW read-before-write `mark_visited` and 8-way thread-striped `hits`/`misses` counters (preserving `BufferAccessStrategy` rings), and scale `HardwareEnvelope` / `BudgetSharePolicy` smoothly on `>= 4 GiB` servers up to 65% `PageCache`, 15% query/L2 cache, and 10% (`<= 2 GiB`) replication WAL buffer while keeping `< 4 GiB` / Serverless deployments razor-lean.
