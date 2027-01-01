# Sharded cluster rejoin and scale-out checks

Use this checklist when changing automatic placement, online range transfers or
checkpoint scheduling. It covers a dynamically admitted sharded cluster with
three hot copies. It does not authorize automatic promotion in Primary/Replica.

## Invariants to preserve

* A displaced member must be healthy in one supervisor term for the stability
  window. Repair missing copies before moving owners. Drain owner moves per
  collection, then count mirrors across the whole catalog. A member that has
  just reappeared can still have incomplete ranges.
* A snapshot cannot prove the receiving owner is current while an insert is
  waiting for acknowledgements. A rollback changes the image even if the LSN
  is unchanged. An unanswered proposal can still commit. Persist the local
  write fence before submission. Resolve it through committed catalog order,
  including after a restart. Never release it on timeout alone.
* A missing reply is an unknown outcome. Count it as a client error even if
  every row can subsequently be read. Never retry a possibly committed
  non-idempotent write to improve a benchmark score.
* A pending install remains a fence on admission and reads of that range.
  Document projections can ignore markers only for proven unassigned ranges
  with no installation in progress. A new generation invalidates the read.
* Replay may include a departure followed by replacement of the missing mirror
  on a different member. Use the final mirror list for the same interval,
  owner and epoch. Cancel pending eviction on readmission. Keep the checks
  protecting staged snapshots, including after restart.

## Focused regression commands

Run in a disposable checkout with the repository toolchain. Use a larger Rust
test thread stack for the debug server. The filters below run ordinary tests.
The deterministic seed sweep is normally ignored and is invoked explicitly.

```sh
export RUST_MIN_STACK=16777216
cargo check --locked -p reddb-io-server
cargo test --locked -p reddb-io-file --lib -- control_store::
cargo test --locked -p reddb-io-server --lib -- \
  cluster:: replication:: result_cache_runtime:: checkpoint_work_tests:: \
  runtime::memory_admission::tests vector_filters_ \
  compiled_filter_matches_timeseries_native_fields overflow_checkpoint_undo_survives \
  cluster_attachment_deltas cluster_delta_checkpoint_recovers_the_cut_and_a_later_commit \
  --test-threads=2
cargo test --locked -p reddb-io-server --lib -- --ignored \
  replication::dst::tests::dst_seed_sweep --test-threads=1
cargo test --locked -p reddb-io-server --test server_storage_wal cold_append_checkpoint::
cargo test --locked -p reddb-io-server --test server_sql_query sql_table_projection:: -- --test-threads=1
cargo test --locked -p reddb-io-server --test server_cluster cluster_sharded_multi_writer_e2e:: -- --test-threads=1
```

For a short repetition pass, run the following three times. Range promotion
time in this test is different from time to the first successful client write.

```sh
cargo test --locked -p reddb-io-server --test server_cluster -- \
  cluster_sharded_multi_writer_e2e::restored_rf3_ \
  cluster_sharded_multi_writer_e2e::three_node_automatic_hot_mirror_failover_zero_loss_and_stale_epoch_fencing \
  cluster_sharded_multi_writer_e2e::chaos_kill_write_while_down_restart_and_auto_rejoin_catchup --test-threads=1 --nocapture
```

| Failure | Regression test name or filter |
| --- | --- |
| Returning node idle with no spare member | `restored_rf3_rebalances_after_displaced_member_returns` |
| Mirror skew across collections | `restored_rf3_finishes_owner_moves_before_balancing_mirrors_across_collections` |
| Old rows left on disk after a vacancy was filled elsewhere | `replaying_a_departure_and_its_replacement_evicts_only_the_displaced_rows` |
| Delayed eviction during a snapshot | `delayed_eviction_preserves_staged_snapshot_before_admission_and_after_restart` |
| Projection blocked by an obsolete mirror marker | `displaced_mirror_fence_does_not_block_document_projections` |
| Stale proposal overtakes a mirror update | `delayed_owner_proposal_cannot_override_a_committed_mirror_change` |
| Copy crosses a write waiting for an ACK | `handoff_waits_for_every_ack_and_rejects_a_rolled_back_snapshot_at_the_same_lsn` |
| Pending handoff lost on restart | `restart_retains_an_uncertain_owner_fence_until_a_committed_version_supersedes_it` |
| Lost reply interpreted as a definite rejection | `one_epoch_fence_cannot_authorize_rollback_after_another_ack_was_lost` |
| One-off large result written to the cache WAL | `large_result_needs_reuse_before_a_cache_wal_append` |
| Repeated leaf reads during checkpoint | `sparse_overflow_inserts_share_leaf_reads_and_survive_reopen` |
| Mixed large rows wait for an idle period | `mixed_receipts_and_attachments_do_not_wait_for_quiet_after_the_byte_cut` |
| Vector content and dimension predicates | `vector_filters_` |

## Black-box acceptance

1. Record the commit, binary hashes, data generator, storage, CPU, memory and
   lease settings. Use isolated test resources. Run one environment at a time.
   Verify 6,000 unique IDs and deterministic payloads across five partitioned
   tables totaling 1 GB. Keep sent, acknowledged and reconciled IDs separate.
2. Stop and restart members 1, 2 and 3 individually on their original volumes.
   Query survivors during each outage. Wait for full convergence after each
   return. Add members 4, 5 and 6 one at a time with auto-rebalance enabled.
   Measure admission latency separately from copying and catalog convergence.
3. Stop member 6, let surviving nodes fill vacancies, then restart it with
   the same volume. Do not issue a manual rebalance. Compare the catalog,
   lease, ownership epochs and holder LSNs across all nodes. For 13 collections
   of 12 ranges, expect 156 owners and 312 mirrors on distinct holders. At six
   members that is 26 primary ranges and 52 mirrors per member.
4. Verify the complete ID set on all entry points. Include projected document
   reads, vector equality and LIKE, time series, graph and KV. Report Queue,
   Config, HLL, Sketch and Filter separately. A local success is insufficient
   evidence of replication.
5. Observe WAL and allocated storage for 600 seconds without client traffic.
   Capture the final placement. Stop all servers and read **copies** of the six
   volumes in isolation. Compare each local ID set against its expected hash
   slots and each payload against the generator. Require exactly three distinct
   holders per ID, 18,000 physical rows and no stale non-holder rows. Counts
   alone cannot rule out compensating losses and duplicates.
6. Record every timeout, non-success response and failed check. Preserve the
   results before removing only resources created by this run. A successful
   data audit cannot override availability failures.

Run a separate sustained-write test with CPU pressure for the two-second
objective. Measure from each fault to the first confirmed write and audit the
acknowledged ID ledger after recovery. Do not infer that objective from
read probes, placement time or a supervisor election. Test homogeneous
versions first. Mixed-version online transfers require separate validation.
