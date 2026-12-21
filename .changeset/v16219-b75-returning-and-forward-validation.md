---
"@reddb-io/cli": patch
---

Add typed `LOCAL_INSTALL_PENDING` fencing with verifiable snapshot-install progress waits and post-read cut revalidation for pure local cluster reads (such as `KV LIST` on returning nodes), enforce strict per-leg `(collection, owner, range_id, slot_start, slot_end, epoch)` validation before and after execution on both scatter coordinators and `handle_forward_query` receivers, and filter watch-only `kv` CDC notifications during cluster `CONFIG` range replication so `DELETE CONFIG` tombstones persist across all hot mirrors.
