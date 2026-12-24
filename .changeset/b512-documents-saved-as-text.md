---
"@reddb-io/cli": patch
---

Fix documents that were saved with `storage.binary_document_body = false`: their fields can be used by name again. Before, `SELECT` returned NULL for them, and an `UPDATE` or `DELETE` with a condition such as `org NOT IN (...)` or `org IS NULL` changed every document. An event subscription with a condition on such a field missed them too. The setting is on by default, so only databases where it was turned off were affected. The documents don't have to be saved again.
