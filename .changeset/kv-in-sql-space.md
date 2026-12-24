---
"@reddb-io/cli": patch
---

`KV(...)`, `NOW()` and similar functions are never answered from the result cache, also when an unusual space character stands before the parenthesis.
