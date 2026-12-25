---
"@reddb-io/cli": patch
---

`BEGIN` and a prepared `SELECT` by key over the PostgreSQL port now run without a change of thread when nothing makes them wait.
