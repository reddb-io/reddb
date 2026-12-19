---
"@reddb-io/cli": patch
---

Wave 5F-A (`M-12B`) Extreme-Stress Memory & Dirty-Page Governor: upgrade shared `MemoryAccounting` pool atomics to `#[repr(align(128))]` with per-thread `1 MiB` `LEDGER_SLACK` batching (`charge_batched` / `release_batched` / `ThreadLedgerGuard`), add a process-wide bulk-write dirty-page governor (`reddb_file::write_governor`, Linux `sync_file_range(SYNC_FILE_RANGE_WRITE)` kicks + ceiling backpressure, zero-cost no-op on non-Linux and ESP32 `nano`), add a PMD-safe `MADV_DONTNEED` page give-back utility (`reddb_file::pagegive`, splitting whole 2 MiB PMDs at 1 MiB to mitigate CVE-2026-74674), add a pre-touched emergency OOM `Rescue` reserve & per-statement condemnation hook (`utils/oom_rescue.rs`) wired into `HardwareGovernor`, and export live write-governor, ledger-flush, and OOM-rescue counters on `/metrics`.
