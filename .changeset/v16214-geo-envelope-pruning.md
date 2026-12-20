---
"@reddb-io/cli": patch
---

Add Lazy 32-Byte 8-Sided Convex Geo Page-Envelope Pruning (`min/max` on `lat, lon, 2*lat ± lon`) and Existing-H3 Reuse (`H3CellLeafBloom` + `IndexStore` H3 reuse for Document aggregates/scans) wired into `DocBitmapCache` and `SEARCH SPATIAL` on paged Document collections, with hollow-ring/non-selective safe fallback, independent `REDDB_DISABLE_GEO_ENVELOPE=1` rollback switch, and `reddb_geo_envelope_*` `/metrics`.
