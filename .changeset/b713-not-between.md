---
"@reddb-io/cli": patch
---

`WHERE x NOT BETWEEN a AND b` works. Before, it was a syntax error, and only `NOT (x BETWEEN a AND b)` was accepted. Both choose the same rows.
