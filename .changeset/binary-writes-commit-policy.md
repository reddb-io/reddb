---
"@reddb-io/cli": patch
---

The binary RedWire commands for queue pushes, row inserts, deletes, bulk streams and input streams now wait for the replicas that `RED_PRIMARY_COMMIT_POLICY` asks for. Before, they reported success as soon as the primary had stored the write. With `ack_n` or `quorum`, these commands take longer than before, and they answer `commit_uncertain` when the replicas do not confirm in time. The default policy `local` is not affected.
