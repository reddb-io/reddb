---
"@reddb-io/cli": patch
---

The gRPC call `CreateKv` keeps whole numbers, lists and objects (B-738). Before, it stored them as `NULL` and answered "ok"; text, `true`, `false` and numbers such as `1.5` were kept. Values that were stored as `NULL` before can't be restored; write them again. `tags` that aren't a list of strings are now refused, as over HTTP. Before, they were ignored.

Over HTTP, `PUT /collections/{name}/kvs/{key}` keeps numbers very close to zero, such as `1e-17`. Before, it stored 0.
