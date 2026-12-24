---
"@reddb-io/cli": patch
---

The gRPC call `PatchEntity` applies `operations`, as over HTTP (B-736). Before, it ignored them, answered "ok" and changed nothing. `CreateDocument` and `BulkCreateDocuments` store `metadata`. Before, they ignored it. Wrong `operations` or `metadata` are refused, and so is `dry_run`, which works only over HTTP.
