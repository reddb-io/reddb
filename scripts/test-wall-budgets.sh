#!/usr/bin/env bash
# Run on a controlled host, after the concurrent suite. Build before measuring
# so a late linker cannot compete with a timed test. Never retry a failed run.
set -euo pipefail
cd "$(dirname "$0")/.."

cases=(
  replication::supervisor::tests::managed_inventory_probe_does_not_wait_for_wal_publication
  runtime::execution_watchdog::tests::resume_restarts_the_deadline
  truth_05_http_streaming_json_fidelity_and_entity_cache_scaling
  runtime::impl_replica_loop::tests::causal_replay_condvar_wakes_immediately_on_watermark_publish
  storage::manager::tests::a_delta_outwaits_a_scan_of_a_large_base_but_not_of_a_small_one
  storage::cache::sweeper::tests::concurrent_reads_never_block_during_sweep
  storage::unified::store::mvcc_reclaim::tests::maintenance_ticks_take_their_turn_on_a_busy_fence
  storage::unified::store::checkpoint_delta::reader_deferral_tests::a_due_checkpoint_waits_for_many_held_tables_within_one_budget
  storage::unified::store::checkpoint_delta::reader_deferral_tests::a_scan_that_never_ends_is_deferred_within_bounds_and_the_wal_stops_growing
  request_commit_policy_uses_global_default_and_honors_override
  multiple_waiters_single_delivery_uses_normal_arbitration
  wire::redwire::output_stream::memory_tests::socket_blocked_by_slow_reader_retains_charge_then_drains_on_clean_close
  e2e_comment_clustering::e2e_comments_embedding_cluster_label_and_writeback
  e2e_ml_classify::embed_returns_null_without_provider_config
  integration_vector_query_text::test_vector_search_with_text_source_uses_runtime_embeddings
)
cargo_test=(./scripts/cargo-fast.sh test --workspace --locked --lib --test perf_and_space_truth --test query_request_contract --test queue_read_wait_redwire_smoke --test grouped_ai_search)
"${cargo_test[@]}" --no-run

export REDDB_TEST_WALL_BUDGETS=1
log=$(mktemp)
trap 'rm -f "$log"' EXIT
"${cargo_test[@]}" -- --test-threads=1 --format pretty --exact "${cases[@]}" | tee "$log"

# A renamed test otherwise silently runs zero cases with --exact.
for name in "${cases[@]}"; do
  if ! grep -Fq "test $name ... ok" "$log"; then
    echo "Missing successful latency check: $name" >&2
    exit 1
  fi
done
