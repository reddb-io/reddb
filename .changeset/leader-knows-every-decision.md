---
"@reddb-io/cli": patch
---

In a cluster without `REDDB_CLUSTER_VOTERS`, a member that has missed a decision of the cluster no longer becomes leader. Until now it could, and then the members could disagree about who owns a part of a table. Also, the member with the first name led the cluster again as soon as it was started, even if it had lost its files or the others had elected another leader in the meantime. It now takes part in the election like every other member. A member that lost its files no longer helps another one to become leader, unless all other members agree. The log names each server that refuses a vote, with its reason. A `CREATE TABLE` during a change of the leader is brought to the next leader instead of failing with "quorum unavailable" (B-1120, B-607).
