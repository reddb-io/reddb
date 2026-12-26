---
"@reddb-io/cli": patch
---

`QUEUE PUSH`, `QUEUE MOVE` and `COPY` beside `DROP` and `TRUNCATE`: a message for a queue that is dropped at that moment is refused with "queue not found". Before, the queue came back without its definition. `COPY` stops with an error when its table is dropped or truncated between two of its batches. Before, it created the table again without its columns, or reported rows as stored that were gone.
