---
"@reddb-io/cli": patch
---

Two `ENUM` columns with different lists of values no longer match by their place in the list. Such a statement is now an error.
