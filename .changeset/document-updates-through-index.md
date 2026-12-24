---
"@reddb-io/cli": patch
---

`UPDATE` of documents through an index stays fast when several clients write to the same collection. Before, each one read the whole collection as soon as another write was running. Two clients that set a value in the same document no longer get `serialization conflict`; the second one waits.
