---
"@reddb-io/cli": patch
---

Resume a repeated prefix of a partially installed range without deleting and reapplying verified chunks. The receiver checks the sender, term, epoch, slot bounds, watermark and ordered content. An interrupted installation remains fenced across restart. Bulk copies have separate time budgets from writes and elections.

When the owner advances during a full snapshot, an unassigned destination can prove its completed base and replay a retained suffix in the same term and epoch. The owner still has to publish the new replica before it can serve.

Cluster checkpoint scheduling now considers the 256 MiB WAL threshold even when only a few row IDs have changed. Disk use can exceed this threshold while the checkpoint runs.

HTTP cluster joins with automatic rebalancing acknowledge membership after quorum commit and schedule schema transfer and rebalancing in the background. Check the returned join_status and rebalance_status and monitor local range positions before treating the member as caught up.
