---
"@reddb-io/cli": patch
---

Checkpoints change rows and index entries in nearly full pages without rebuilding the page from single entries for each change, so writers wait less.
