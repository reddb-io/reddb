---
"@reddb-io/cli": patch
---

Store every `INSERT ... DOCUMENT ... ON CONFLICT ... DO UPDATE`. Once a document had been updated, the next one changed nothing, although the server answered with success: the answer only had no `affected_rows`. This was measured on v1.62.6, v1.62.8, v1.62.18, v1.62.20, v1.62.22 and v1.62.23. Where an application got such an answer, the value was not stored and has to be written again. Tables were not affected.
