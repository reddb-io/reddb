---
"@reddb-io/cli": patch
---

Eliminate the `B-35a` post-publication standalone batch insert collapse and volume-checkpoint write-amplification storm (`scale=4`):

- Add O(1) `backing.max_entity_id` high-water-mark tracking (`BTree::last_key`, `CollectionRead::max_entity_id`, `BackingRead::max_entity_id`) so `SegmentManager::bulk_insert_with_mode`, `reject_backing_duplicate`, and `sparse_cold_row_tree` elide redundant published data B-tree seeks for append-only entity IDs strictly above the published base.
- Add conservative lock-free 8-byte key envelope tracking (`OverlayI64Bounds`) and off-lock Phase-1 published-base PK prechecking (`PublishedPackedPrecheck`, `SortedProbe::has_prefix`, `SecondaryIndexRead::any_digest_present_sorted`) so post-checkpoint and cold-reopened multi-row batches never serialize `row_constraint_lock` across SHA-256 + B-tree probes or pin index `Arc<BTree>` handles across checkpoints.
- Eliminate per-row `Vec<(String, Value)>` clones in columnar paged B-tree and paged HASH overlay batch inserts (`index_entity_insert_columnar_batch`, `BtreeProjection::project`).
- Raise `DELTA_CHECKPOINT_ROWS` from `4,096` to `12,288` (75% of `CHECKPOINT_MUTATIONS_MAX`) to amortize random-key secondary-index leaf rewrites and DWB flushes across 3x as many rows while keeping a 4,096-row statement margin.
