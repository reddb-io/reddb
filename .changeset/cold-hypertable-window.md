---
"@reddb-io/cli": patch
---

Speed up the first time-window query after reopening a hypertable. When full projection verification exceeds the memory budget, recovery can still build compact time bounds from disk and skip historical blocks outside the requested window.
