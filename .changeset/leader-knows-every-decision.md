---
"@reddb-io/cli": patch
---

In a cluster without `REDDB_CLUSTER_VOTERS`, a member that has missed a decision of the cluster no longer becomes leader. Until now it could, and then the members could disagree about who owns a part of a table.
