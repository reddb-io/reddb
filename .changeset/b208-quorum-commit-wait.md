---
"@reddb-io/cli": patch
---

Fix the `quorum` commit policy on a replication primary reporting success without waiting for replicas. A write now waits for the configured quorum. If the quorum is not reached, the client gets the same `commit_uncertain` error as with `ack_n`, and the write stays committed on the primary (B-208).
