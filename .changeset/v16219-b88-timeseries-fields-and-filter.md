---
"@reddb-io/cli": patch
---

Fix native `CREATE TIMESERIES` persistence, filter resolution, and paged secondary index projection: initialize new writable paged and embedded databases on the current native codec (`>= V12`) before accepting WAL records so `TimeSeriesData.fields` survive checkpoints and crash-recovery, fail closed before write/WAL side effects on legacy `< V12` files, resolve `TimeSeriesData.fields` ahead of physical `id` fallback across compiled and generic SQL filters, support `WHERE rid = <N>` lookups on native time-series collections, and project `EntityData::TimeSeries` fields in paged hash and B-tree secondary indexes across checkpoints and reopens.
