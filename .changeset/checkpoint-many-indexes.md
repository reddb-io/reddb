---
"@reddb-io/cli": patch
---

Fixed updates of a large table with several indexes: a checkpoint could copy the whole table and hold its writers for as long as that took.
