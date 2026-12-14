import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";

const repoRoot = path.resolve(import.meta.dirname, "..");

function read(relativePath) {
  return fs.readFileSync(path.join(repoRoot, relativePath), "utf8");
}

test("Blob Cache runtime evidence covers L1, TTL, invalidation, L2, and synopsis behavior", () => {
  const tests = read("crates/reddb-server/src/storage/cache/blob/cache/tests.rs");

  for (const symbol of [
    "fn put_get_and_exists_round_trip_blob()",
    "fn missing_key_updates_miss_counter()",
    "fn byte_capacity_evicts_with_sieve()",
    "fn hard_ttl_expires_entries_on_get_and_exists()",
    "fn absolute_expiry_is_hard_boundary()",
    "fn l1_admission_never_accepts_put_without_storing_l1_entry()",
    "fn priority_biases_sieve_eviction_toward_lower_priority_entries()",
    "fn invalidate_key_removes_one_entry_and_is_idempotent()",
    "fn invalidate_prefix_removes_matching_namespace_keys_only()",
    "fn invalidate_tag_and_dependency_use_indexes()",
    "fn namespace_flush_bumps_generation_and_old_entries_are_immediately_absent()",
    "fn l2_rehydrates_after_reopen_without_json_rows()",
    "fn l2_expired_entry_does_not_rehydrate_on_reopen()",
    "fn l2_invalidated_entry_does_not_resurrect_after_reopen()",
    "fn l2_metadata_last_hides_partial_blob_after_fault()",
    "fn l2_synopsis_negative_skip_avoids_metadata_read()",
    "fn l2_synopsis_maybe_present_verifies_authoritative_metadata()",
    "fn stale_synopsis_bits_after_delete_cannot_produce_present()",
    "fn stale_synopsis_bits_after_expiry_cannot_produce_present()",
    "fn l2_synopsis_rebuilds_from_metadata_on_reopen()",
  ]) {
    assert.match(tests, new RegExp(symbol.replace(/[()]/g, "\\$&")));
  }
});

test("Blob Cache result-cache adapter covers warm restart without a second implementation", () => {
  const runtime = read("crates/reddb-server/src/runtime/result_cache_runtime.rs");
  const integration = read(
    "tests/grouped/schema_query_core/e2e_statement_execution_contract.rs",
  );

  assert.match(runtime, /const RESULT_CACHE_BLOB_NAMESPACE: &str = "runtime\.result_cache"/);
  assert.match(runtime, /fn get_blob_result_cache_entry\(&self, key: &str, epoch: u64\)/);
  assert.match(
    runtime,
    /fn put_blob_result_cache_entry\(\s*&self,\s*key: &str,\s*entry: RuntimeResultCacheEntry,/,
  );
  assert.match(runtime, /fn result_cache_format_fence_and_warm_result_survive_restart\(\)/);
  assert.doesNotMatch(runtime, /LegacyResultCache|ShadowResultCache|shadow_backend/);

  for (const symbol of [
    "fn blob_result_cache_rehydrates_after_restart_with_tenant_and_auth_isolation()",
    "fn blob_result_cache_write_after_restart_invalidates_unrehydrated_l2_entries()",
    "fn blob_result_cache_recovers_table_result_after_restart()",
    "fn blob_result_cache_recovers_join_result_after_restart()",
    "fn blob_result_cache_promotes_volatile_result_after_writes_stop()",
  ]) {
    assert.match(integration, new RegExp(symbol.replace(/[()]/g, "\\$&")));
  }
});

test("Blob Cache benchmark and API review status is repeatable or explicitly split", () => {
  const bench = read("crates/reddb-server/benches/blob_cache_bench.rs");
  const benchDoc = read("docs/legacy/perf/blob-cache-bench-2026-05-06.md");
  const apiReview = read("docs/legacy/blob-cache-api-review-2026-05-06.md");
  const rollup = read("bench/blob-cache/results/sess-2026-05-11-redis-baseline.md");

  for (const workload of [
    "w1_hot_l1_hit",
    "w2_cold_l2_miss",
    "w3_cold_absent",
    "w4_large_blob_l2_hit",
    "w5_namespace_flush",
    "w6_dependency_invalidation",
    "w7_restart_warm_cache",
    "w8_mixed_blob_admission",
  ]) {
    assert.match(bench, new RegExp(`fn ${workload}\\(`));
  }
  assert.match(bench, /RedisBenchClient/);
  assert.match(bench, /REDIS_NO_PERSIST_ADDR/);
  assert.match(bench, /REDIS_AOF_ADDR/);
  assert.match(benchDoc, /Cited session id: `sess-2026-05-11-redis-baseline`/);
  assert.match(benchDoc, /Redis 7\.4/);
  assert.doesNotMatch(benchDoc, /\bTBD\b|\bdeferred\b/);
  assert.match(benchDoc, /SIEVE\s+hit-rate: 54\.2 %/);
  assert.match(rollup, /Session id: `sess-2026-05-11-redis-baseline`/);
  assert.match(rollup, /Redis image id:/);
  assert.match(rollup, /REDIS_NO_PERSIST_ADDR=127\.0\.0\.1:6379/);
  assert.match(rollup, /REDIS_AOF_ADDR=127\.0\.0\.1:6380/);

  assert.match(apiReview, /Public HTTP\/SQL exposure stays deferred/);
  assert.match(apiReview, /internal-only surface/);
});
