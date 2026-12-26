---
"@reddb-io/cli": patch
---

The limits `storage.time_series.max_series_per_collection` and `storage.time_series.collections.<name>.max_series` also apply after the server has saved its settings. Before, a save or a restart brought back the default of 1,000,000.
