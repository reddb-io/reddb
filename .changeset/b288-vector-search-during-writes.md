---
"@reddb-io/cli": patch
---

Keep vector search fast while vectors are being written. A search no longer reads the whole collection again after every write: it compares the changed vectors one by one and uses its compressed copy for the others.
