---
"@reddb-io/cli": patch
---

Large loads over HTTP, gRPC and RedWire, several `COPY ... FROM STDIN` of a PostgreSQL client one after the other, and queues with many new messages no longer copy the whole table while all writers wait (B-991). When the memory begins to fill, such a load now saves its new rows step by step, as an `INSERT` does. Before, its rows were saved only when the server ran short of memory, and each time it saved the whole table again: with 1 GiB of memory, writers waited up to 23 seconds. The first load of a table that fits into memory is as fast as before.
