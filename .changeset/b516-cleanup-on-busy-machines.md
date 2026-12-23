---
"@reddb-io/cli": patch
---

The cleanup of old row versions goes on while the machine is busy, in at most four short turns at a time (B-516). It stopped completely, so a server that its own updates kept busy never cleaned up.
