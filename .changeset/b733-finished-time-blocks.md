---
"@reddb-io/cli": patch
---

`COUNT` and `SUM` over a time range of a hypertable keep using the packed blocks while new rows arrive. Before, one new row stopped the use of every block, and the query read all rows again. The server now also packs finished blocks by itself, without a manual checkpoint, and reads only their new rows for it.
