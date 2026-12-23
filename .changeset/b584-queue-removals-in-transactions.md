---
"@reddb-io/cli": patch
---

A message that a committed transaction took out of a queue stays out after a crash (B-584). Before, `QUEUE ACK`, `POP`, `PURGE`, `MOVE`, `TRUNCATE QUEUE` and a last `NACK` inside `BEGIN … COMMIT` could be lost when the server was killed: the messages were delivered again, although the other changes of the same transaction were kept.
