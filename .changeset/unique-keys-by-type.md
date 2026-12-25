---
"@reddb-io/cli": patch
---

A `UNIQUE` index no longer refuses a value because one of another type has the same bytes, such as a text of eight characters and a number. Existing indexes stay as they are.
