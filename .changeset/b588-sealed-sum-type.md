---
"@reddb-io/cli": patch
---

`SUM` over whole numbers of a hypertable stays a whole number after a checkpoint. Since v1.62.20 it became a `FLOAT` once the rows were in a sealed column block, so a calculation with it could give another result, for example `67.5` instead of `67`. Databases of older versions open as before, and older versions can open the files of this one. The first `SUM` over such a hypertable after the upgrade reads its rows, and so do the next ones until the server has read them once in the background, about four seconds for one million rows. (B-588)
