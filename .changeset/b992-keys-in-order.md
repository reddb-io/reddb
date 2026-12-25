---
"@reddb-io/cli": patch
---

Loads no longer get slower as the table grows. The index of a primary key was stored in the order of a hash, so a load wrote nearly every page of it at each checkpoint. Indexes of new tables, and new indexes, now have the order of their keys: numbers, texts and UUIDs, also two columns together. Indexes that exist keep their order (B-992).
