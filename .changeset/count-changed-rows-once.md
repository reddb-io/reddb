---
"@reddb-io/cli": patch
---

Fixed writers that spent CPU on counting all changed rows of a table again and again while a checkpoint was not yet due.
