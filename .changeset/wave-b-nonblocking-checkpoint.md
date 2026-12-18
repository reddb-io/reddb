---
"@reddb-io/cli": patch
---

Eliminate global `vault_publication_lock` write stalls during checkpoints via non-blocking two-phase checkpoint preparation: stage all large dirty collections plus their key, count, and secondary indexes off-lock with streaming memory bounds, and apply only the bounded post-cutoff delta under the final publication lock instead of invalidating on concurrent writes.
