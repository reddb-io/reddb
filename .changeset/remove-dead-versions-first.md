---
"@reddb-io/cli": patch
---

`UPDATE`s run faster and stop for a shorter time. Before each save, the server removes the old versions of the changed rows that no open read can still see, so it no longer writes them to disk. The data file grows less.
