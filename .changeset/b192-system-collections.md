---
"@reddb-io/cli": patch
---

System collections (`red`, `red.*`, `__red_schema_*`) are read-only for every request on every interface, and their undocumented stored records can only be read by a platform administrator. The documented `red.*` views and `SHOW CONFIG` / `SET CONFIG` work as before (B-192).
