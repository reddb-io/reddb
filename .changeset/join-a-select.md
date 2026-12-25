---
"@reddb-io/cli": patch
---

`JOIN (SELECT ...) AS name` works, with every kind of join. Before, it was a syntax error. A SELECT that reads the other side of the join still takes `LATERAL`.
