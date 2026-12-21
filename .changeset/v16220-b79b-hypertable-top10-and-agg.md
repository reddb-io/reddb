---
"@reddb-io/cli": patch
---

Wire `B-79a` hypertable necessary-time pruning and lazy 256-row physical block fences into backed Hypertable filtered `ORDER BY <time> DESC LIMIT K` scans (`table.rs`) and windowed `GROUP BY` aggregations (`aggregate.rs`) with strict `i64` timestamps, pre-committed `<= 75%` selectivity admission, full MVCC/overlay/tie parity, and zero eager write tax (`B-79b`).
