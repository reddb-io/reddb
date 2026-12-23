---
"@reddb-io/cli": patch
---

`SUM` over whole numbers of a hypertable stays a whole number after a checkpoint. Since v1.62.20 it became a `FLOAT` once the rows were in a sealed column block, so a calculation with it could give another result, for example `67.5` instead of `67`. Databases of older versions open as before, and older versions can open the files of this one. For a hypertable that an older version has packed, `SUM` keeps the old type at first. The first one makes the server read the rows once in the background, about four seconds for one million rows, and then the type is right. (B-588)
