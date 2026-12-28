---
"@reddb-io/cli": patch
---

After a power cut during a save, a database with vector collections or full-text indexes could refuse every later save, because its stored search index named a page of a table. The pages of a stored search index are now written together with the save that uses them, and an index with such a page is written again (B-1191).
