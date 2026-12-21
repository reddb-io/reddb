---
"@reddb-io/cli": patch
---

Pre-write sparse-delta overflow chains and sync file data off-lock before acquiring `vault_publication_lock`, shrinking checkpoint publication lock holds while preserving ownership-epoch reclamation and crash recovery (`B-114b-2`).
