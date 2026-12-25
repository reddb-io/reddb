---
"@reddb-io/cli": patch
---

Replicas follow `main` when a server uses branches. Before, work on another branch reached the replicas as if it were a change of `main`, and `MERGE`, `RESET HARD`, `CHERRY PICK` and `REVERT` did not reach them at all. After a `MERGE` or `RESET` a replica also missed every later new row.

- Work on a branch stays on the primary until a `MERGE`. Branches, checkpoints and tags stay there too.
- `MERGE`, `RESET HARD`, `CHERRY PICK` and `REVERT` on `main` reach the replicas as one transaction. No replica shows half of one, also not after a takeover.
- A server that has or had replicas refuses such a command, before anything changes, if it is too large for one transaction: more than 65,536 row versions (a changed row is two), or more than half of `REDDB_GRPC_MAX_MESSAGE_BYTES` (32 MiB if not set). Go in smaller steps over the checkpoints in between. A server that never had a replica has no such limit.
- A row that was changed and changed back no longer stops a `MERGE` with "commit changes before merging".

(B-576)
