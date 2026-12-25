---
"@reddb-io/cli": patch
---

After a failed write to the log, for example on a full disk, a checkpoint that was waiting at that moment could start a new log, and a client could be told that its lost row was saved. The checkpoint now ends with the error, the log takes no more writes until the next start, and every client that waits for the lost row gets the error (B-1046).
