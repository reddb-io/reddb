---
"@reddb-io/cli": patch
---

A `SELECT` that runs while `VACUUM` removes deleted rows returns every row once. Before, it could miss rows, return some twice or fail.
