---
"@reddb-io/cli": patch
---

In a cluster without `REDDB_CLUSTER_VOTERS`, a member that has missed a decision of the cluster no longer becomes leader. Until now it could, and then the members could disagree about who owns a part of a table. Also, the member with the first name led the cluster again as soon as it was started, even if the others had elected another leader in the meantime. It now takes part in the election like every other member.
