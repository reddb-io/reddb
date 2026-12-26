---
"@reddb-io/cli": patch
---

`INSERT` and `UPDATE` refuse a value for a generated column. It was accepted and ignored, and the column kept the value of its expression.
