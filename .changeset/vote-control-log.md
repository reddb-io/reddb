---
"@reddb-io/cli": patch
---

In a managed sharded cluster, check the candidate's durable control log during pre-votes and votes. A data watermark alone cannot prove that the node has the latest range assignments. Reject heartbeats that fall behind the committed catalog or conflict with it.

The elected coordinator confirms a current-term entry with a quorum and applies the inherited catalog before granting a lease. Late heartbeat replies from another term cannot renew the lease.

The log position travels in gRPC metadata. A patched voter with a nonempty control log cannot vote for a legacy candidate that omits this position. Upgrade all control voters before relying on the protection. Mixed versions can delay elections. Primary/Replica elections are unchanged.

HTTP topology now reports each range's local applied LSN as a decimal string. An unavailable or incomplete copy reports null. Matching placement alone does not imply the replica has caught up.
