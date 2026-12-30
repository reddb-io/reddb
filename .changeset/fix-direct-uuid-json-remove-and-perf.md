---
"@reddb-io/sdk": patch
---

Fix N-API `queryDirect` eagerly parsing 36-character UUID-shaped JavaScript strings as `Value::Uuid` (which broke `TEXT` column inserts/updates and missed `TEXT` indexes while `UUID` columns already coerce strings to 16-byte binary UUIDs), add SQLite-compatible variadic `JSON_REMOVE(json, path1, ...)`, stop optimizer-attached `index_hint` from disabling `projected_decode`, `covering_scan`, and indexed fast paths, project narrow columns and honor bounded `LIMIT` early stops inside `execute_fast_point_lookup_core` / `paged_hash_index`, and extend `OrderedEnd` to composite B-tree prefix equality + trailing `ORDER BY ... LIMIT`.
