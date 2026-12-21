---
"@reddb-io/cli": patch
---

Support native `CREATE TIMESERIES` (`EntityData::TimeSeries`) points and `EntityData::Row` tables using a `timestamp` column in `CA_REFRESH` source scans and earliest-timestamp bootstrap probes (`B-77b`), resolving `value`, `timestamp`/`ts`, and numeric `fields` consistently across both bootstrap and explicit-window refreshes.
