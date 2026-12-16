---
"@reddb-io/cli": patch
---

In a managed sharded cluster, check the candidate's durable control log during pre-votes and votes. A data watermark alone cannot prove that the node has the latest range assignments. Reject heartbeats that fall behind the committed catalog or conflict with it.

The log position travels in gRPC metadata. A patched voter with a nonempty control log cannot vote for a legacy candidate that omits this position. Keep a voting majority available while upgrading. Primary/Replica elections are unchanged.
