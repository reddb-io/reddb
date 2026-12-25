---
"@reddb-io/cli": patch
---

A tree that is made between `BEGIN` and `COMMIT` no longer disappears when the server is killed. Until now another transaction that was open at the same time could write older definitions with its `COMMIT`, if it had changed or made a tree, or written the first row of a new collection. If the server was then killed before its next checkpoint, the tree was missing after the start, although its `COMMIT` had been confirmed. (B-1006)
