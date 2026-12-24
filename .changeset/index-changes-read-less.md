---
"@reddb-io/cli": patch
---

Saving changed index entries reads fewer pages. A new entry no longer reads the neighbouring index page, and a removed entry no longer reads its own page three times.
