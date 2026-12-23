---
"@reddb-io/cli": patch
---

`UPDATE` and `DELETE` on documents now find a field inside an object the way `SELECT` does. Before, they saw such a field as empty: `DELETE FROM docs WHERE deep.org NOT IN (...)` removed every document, and `WHERE deep.org = ...` changed none.
