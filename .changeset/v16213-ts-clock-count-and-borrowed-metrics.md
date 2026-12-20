---
"@reddb-io/cli": patch
---

Add seal-time One-Bit Clock `ClockScheduleProof` fast path for exact sealed TimeSeries `COUNT(*)` under `SqlProjection` (preserving stock frame CRC validation, exact LZ4 fallback on ambiguity/missing/duplicates/sparse gaps, independent memory-pressure eviction, and `REDDB_DISABLE_TS_CLOCK_COUNT=1` rollback switch) and export live `reddb_borrowed_page_*` and `reddb_ts_clock_count_*` telemetry on `GET /metrics`.
