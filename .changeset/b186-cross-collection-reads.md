---
"@reddb-io/cli": patch
---

Reads across collections (`FROM ANY`, and `SELECT` with a `WHERE` but no `FROM`) now follow the access rules of each collection they cover, and their results are not kept in the result cache. While authentication is enabled, a materialized view must name its collections instead of using this source. A `SELECT` without a `FROM` returns one row when used as a derived table (B-186).
