---
"@reddb-io/cli": patch
---

Fix vector metadata reads, filtering, RLS, IVF search, and clustering after checkpoint and cold reopen on paged collections (`B-50`), and persist vector/document metadata atomically in a single WAL record during `insert_auto_with_metadata`.
