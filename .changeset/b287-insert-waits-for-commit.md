---
"@reddb-io/cli": patch
---

Several document `INSERT`s with the same unique key at the same time no longer fail with `serialization conflict`. A later one waits for the commit of the first and then follows `ON CONFLICT`, or reports the duplicate key. A key that an open `BEGIN` holds is still refused at once.
