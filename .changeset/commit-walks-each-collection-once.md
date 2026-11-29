---
"@reddb-io/cli": patch
---

The commit of an explicit transaction no longer walks a collection once for every row it wrote.

- At commit, the check for other versions of each written row walked the whole collection, copying every resident row, once per written row. The other versions of all written rows now come from one walk of each collection. On a debug build, the commit of 6,000 updated rows in a 66,000-row table takes 0.19 s instead of 451 s.
