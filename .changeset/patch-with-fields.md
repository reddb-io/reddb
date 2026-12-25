---
"@reddb-io/cli": patch
---

`PATCH /collections/{name}/entities/{rid}` with `{"fields": {...}}` on a document changes these fields and no longer also stores a field named `fields`. To remove such a field from a document, send `{"fields": null}`.
