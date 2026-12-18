---
"@reddb-io/cli": patch
---

Generalize cluster WAL-delta recovery (`try_range_position`, `try_range_wal`, and `mirror_digest`) across all 6 `EntityKind` variants (SQL Table, Hypertable, Document, KV, Config, Probabilistic, TimeSeries, Vector, Graph, and Queue) plus exact-authority `UPDATE`/`DELETE` resume, add per-range fair-share `RecoveryWal` retention (`16,384` batches / `64 MiB`), eliminate O(N*S) TimeSeries series-dictionary and tag-index scans during snapshot capture and replica batch apply (`load_timeseries_series_tags_map` + `TimeseriesBatchInterner`), fix paged-base MVCC supersession during replicated updates, and stream snapshot batches lazily without sender-side double buffering.
