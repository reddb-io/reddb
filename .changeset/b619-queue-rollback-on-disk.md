---
"@reddb-io/cli": patch
---

`ROLLBACK` puts queue messages back also when they are only on disk (B-619). After a checkpoint or a restart, `QUEUE POP`, `ACK`, `PURGE`, `MOVE`, `TRUNCATE QUEUE` and a last `NACK` inside a transaction removed a message at once: after `ROLLBACK`, or when the client disconnected before `COMMIT`, it was lost.

- `QUEUE MOVE` works for messages that are only on disk. Before, it failed with "is no longer available".
- `ROLLBACK` after `QUEUE MOVE` leaves no copies in the destination queue, and other connections see the moved messages only after `COMMIT`.
- A message that an open transaction took isn't given to another consumer. Before, `QUEUE POP`, `READ` and `MOVE` on a second connection could take it too, so it was delivered twice, or lost when both transactions were rolled back.
