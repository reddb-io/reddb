---
"@reddb-io/cli": patch
---

A transaction with `ISOLATION LEVEL READ COMMITTED` can change a row or a key that somebody else has changed and committed since its `BEGIN`. Until now its statement read the new value, but its `COMMIT` was refused with a `serialization conflict`. A change that others commit while the statement runs is still refused (B-1025).
