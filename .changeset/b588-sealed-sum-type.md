---
"@reddb-io/cli": patch
---

`SUM` over whole numbers of a hypertable stays a whole number after a checkpoint. Since v1.62.20 it became a `FLOAT` once the rows were in a sealed column block, so a calculation with it could give another result, for example `67.5` instead of `67`. Databases of older versions open as before, and older versions can open the files of this one. The first checkpoint after the upgrade reads the rows of each such hypertable once. (B-588)
