---
"@reddb-io/cli": patch
---

Whole numbers for a `BIGINT` or `FLOAT` column are stored faster. The server wrote each of them as text and read it again.
