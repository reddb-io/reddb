---
"@reddb-io/cli": patch
---

One `UPDATE` can no longer give several rows the same value in a unique column. This also holds for several columns together and for generated columns (B-1125).
