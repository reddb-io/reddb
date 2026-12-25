---
"@reddb-io/cli": patch
---

Two saves shortly after each other could hold all writers for many seconds. When the first one had copied whole tables, the second took those copies for tables in use by a read, and wrote every row of them again. It now writes only what changed in between.
