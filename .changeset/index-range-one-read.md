---
"@reddb-io/cli": patch
---

A range query that uses a `BTREE` index reads fewer rows twice. Before, a result of more than 512 KiB of documents, or 64 KiB of table rows, was read twice in full; now only the part above that limit is.
