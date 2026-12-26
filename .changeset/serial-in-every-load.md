---
"@reddb-io/cli": patch
---

`SERIAL` and identity columns get their numbers in every way to write rows (B-1187). Before, only SQL `INSERT` gave them. A bulk load over RedWire, `COPY`, and rows over HTTP and gRPC were refused with `missing required column`, and two of the bulk loads stored the column empty. Now they all take the numbers from the same counter as `INSERT`, one range for a whole load. A number that the load brings stays. In a cluster, such a load still has to name the column. Rows that were stored with an empty column are not changed.
