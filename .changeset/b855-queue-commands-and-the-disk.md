---
"@reddb-io/cli": patch
---

Writes to other tables no longer wait for the disk together with the queue commands `PUSH`, `READ`, `ACK`, `NACK` and `POP` on a server without replicas (B-855).
