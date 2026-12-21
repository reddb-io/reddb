---
"@reddb-io/cli": patch
---

Add typed `LOCAL_INSTALL_PENDING` fencing with verifiable snapshot-install progress waits and post-read cut revalidation for pure local cluster reads (such as `KV LIST` on returning nodes), and enforce strict per-leg `(collection, owner, range_id, slot_start, slot_end, epoch)` validation before and after execution on both scatter coordinators and `handle_forward_query` receivers so unchecked `(0,0)`, stale/future epochs, nonexistent ranges, and `A->B->A` epoch transitions are rejected explicitly.
