//! Runtime-backed virtual `red.*` schema tables.
//!
//! The SQL parser does not currently accept schema-qualified table
//! identifiers in `FROM`, so the runtime rewrites the small virtual
//! surface it owns (`red.collections`, `red.columns`, `red.describe`,
//! `red.show_create`, `red.show_indexes`, `red.indices`, `red.policies`,
//! `red.stats`, `red.subscriptions`) to internal identifiers before normal parsing.
//! Execution then intercepts that identifier and materializes rows from the live catalog snapshot.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use super::*;
use crate::auth::policies::{ActionPattern, Effect, Policy, ResourcePattern, Statement};
use crate::catalog::{CollectionModel, SchemaMode};
use crate::runtime::mvcc::current_connection_id;
use crate::storage::unified::EntityData;
use crate::storage::unified::UnifiedStore;
use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter, PolicyAction, TableSource, UnaryOp};
use reddb_rql::sql_lowering::{effective_table_filter, effective_table_projections};
use reddb_types::DataType;

pub(super) const COLLECTIONS: &str = "red.collections";
pub(super) const COLLECTIONS_INTERNAL: &str = "__red_schema_collections";
pub(super) const COLUMNS: &str = "red.columns";
pub(super) const COLUMNS_INTERNAL: &str = "__red_schema_columns";
pub(super) const DESCRIBE: &str = "red.describe";
pub(super) const DESCRIBE_INTERNAL: &str = "__red_schema_describe";
pub(super) const SHOW_CREATE: &str = "red.show_create";
pub(super) const SHOW_CREATE_INTERNAL: &str = "__red_schema_show_create";
pub(super) const SHOW_INDEXES: &str = "red.show_indexes";
pub(super) const SHOW_INDEXES_INTERNAL: &str = "__red_schema_show_indexes";
pub(super) const INDICES: &str = "red.indices";
pub(super) const INDICES_INTERNAL: &str = "__red_schema_indices";
pub(super) const POLICIES: &str = "red.policies";
pub(super) const POLICIES_INTERNAL: &str = "__red_schema_policies";
pub(super) const STATS: &str = "red.stats";
pub(super) const STATS_INTERNAL: &str = "__red_schema_stats";
pub(super) const SUBSCRIPTIONS: &str = "red.subscriptions";
pub(super) const SUBSCRIPTIONS_INTERNAL: &str = "__red_schema_subscriptions";
// Issue #580 — DeclarativeRetention slice 1. Per-collection retention
// state: `(name, retention_duration, oldest_row_ts,
// expired_row_count_estimate)`. Materialised views are not subject to
// source retention by default in this slice.
pub(super) const RETENTION: &str = "red.retention";
pub(super) const RETENTION_INTERNAL: &str = "__red_schema_retention";
// Issue #583 — ContinuousMaterializedView slice 10. Per-view runtime
// state: `(name, query_text, refresh_every_ms, last_refresh_at,
// last_refresh_duration_ms, last_error, current_row_count)`.
pub(super) const MATERIALIZED_VIEWS: &str = "red.materialized_views";
pub(super) const MATERIALIZED_VIEWS_INTERNAL: &str = "__red_schema_materialized_views";
// Issue #536 — QueueLifecycle slice 9. Per-row pending-delivery drill-
// down: `(queue, group, message_id, delivery_id, attempts,
// lock_deadline, locked_by)`. Cold-scan tier (no caching) so operators
// see live state when auditing stuck consumers.
pub(super) const QUEUE_PENDING: &str = "red.queue_pending";
pub(super) const QUEUE_PENDING_INTERNAL: &str = "__red_schema_queue_pending";
// Issue #535 — QueueLifecycle slice 8. Per-queue introspection with
// queue-shaped columns: `(name, mode, depth, total_pending,
// oldest_pending_age, dlq_target, attention, internal)`. Hot fields
// (mode, depth, dlq_target, attention) come from the catalog
// descriptor; total_pending / oldest_pending_age are computed via a
// single pass over `red.queue.meta` pending rows (`queue_pending`
// legacy and `queue_pending_lc` lifecycle) so they remain consistent
// with the source of truth. `internal` exists so the `SHOW QUEUES`
// desugar can hide DLQ-target queues by default and surface them
// under `SHOW QUEUES INCLUDING INTERNAL`, mirroring the
// `red.collections.internal` contract.
pub(super) const QUEUES: &str = "red.queues";
pub(super) const QUEUES_INTERNAL: &str = "__red_schema_queues";
// ADR 0090 — durable stream introspection views (`red.streams`,
// `red.stream_partitions`, `red.stream_groups`). `SHOW STREAMS` desugars to
// `red.streams` hiding `internal = true` unless `INCLUDING INTERNAL`.
pub(super) const STREAMS: &str = "red.streams";
pub(super) const STREAMS_INTERNAL: &str = "__red_schema_streams";
pub(super) const STREAM_PARTITIONS: &str = "red.stream_partitions";
pub(super) const STREAM_PARTITIONS_INTERNAL: &str = "__red_schema_stream_partitions";
pub(super) const STREAM_GROUPS: &str = "red.stream_groups";
pub(super) const STREAM_GROUPS_INTERNAL: &str = "__red_schema_stream_groups";
// Issue #1777 — store-fork observability. One row per fork rooted
// under the current persistent store's operational manifest.
pub(super) const FORKS: &str = "red.forks";
pub(super) const FORKS_INTERNAL: &str = "__red_schema_forks";
// Issue #577 — AnalyticsSchemaRegistry slice 2. Per-event-name schema
// versions: `(event_name, version, schema_json, registered_at)`.
pub(super) const SCHEMA_REGISTRY: &str = "red.schema_registry";
pub(super) const SCHEMA_REGISTRY_INTERNAL: &str = "__red_schema_schema_registry";
// Issue #784 — Analytics v0 metric descriptor catalog.
pub(super) const ANALYTICS_METRICS: &str = "red.analytics.metrics";
pub(super) const ANALYTICS_METRICS_INTERNAL: &str = "__red_schema_analytics_metrics";
// Issue #791 — Analytics v0 SLO descriptor catalog over SLI metrics.
pub(super) const ANALYTICS_SLOS: &str = "red.analytics.slos";
pub(super) const ANALYTICS_SLOS_INTERNAL: &str = "__red_schema_analytics_slos";
// Issue #787 — event-shaped analytics source profiles over normal collections.
pub(super) const ANALYTICS_SOURCES: &str = "red.analytics.sources";
pub(super) const ANALYTICS_SOURCES_INTERNAL: &str = "__red_schema_analytics_sources";
// Issue #655 — governance/evidence surfaces. These are read-only
// projections over runtime-owned stores, not SQL collections.
pub(super) const GOVERNANCE_REGISTRY: &str = "red.registry";
pub(super) const GOVERNANCE_REGISTRY_INTERNAL: &str = "__red_schema_registry";
pub(super) const GOVERNANCE_REGISTRY_HISTORY: &str = "red.registry_history";
pub(super) const GOVERNANCE_REGISTRY_HISTORY_INTERNAL: &str = "__red_schema_registry_history";
pub(super) const MANAGED_POLICIES: &str = "red.managed_policies";
pub(super) const MANAGED_POLICIES_INTERNAL: &str = "__red_schema_managed_policies";
pub(super) const CONTROL_EVENTS: &str = "red.control_events";
pub(super) const CONTROL_EVENTS_INTERNAL: &str = "__red_schema_control_events";
pub(super) const USERS: &str = "red.users";
pub(super) const USERS_INTERNAL: &str = "__red_schema_users";
pub(super) const API_KEYS: &str = "red.api_keys";
pub(super) const API_KEYS_INTERNAL: &str = "__red_schema_api_keys";
pub(super) const CONTROL_CAPABILITIES: &str = "red.control_capabilities";
pub(super) const CONTROL_CAPABILITIES_INTERNAL: &str = "__red_schema_control_capabilities";
// Issue #709 — ActionCatalog SQL surface. One row per entry in
// `auth::action_catalog::ACTIONS` so operators can browse the canonical
// list of policy action verbs from SQL.
pub(super) const POLICY_ACTIONS: &str = "red.policy.actions";
pub(super) const POLICY_ACTIONS_INTERNAL: &str = "__red_schema_policy_actions";
// Issue #745 — typed red.* model-shaped projections for Red UI toolbars.
// These are read-only projections over `red.collections`, declared
// column contracts, and the existing stat surfaces — *not* new sources
// of truth. The UI gains stable, type-specific columns without having
// to derive everything from the generic catalog.
pub(super) const TABLES: &str = "red.tables";
pub(super) const TABLES_INTERNAL: &str = "__red_schema_tables";
pub(super) const DOCUMENTS: &str = "red.documents";
pub(super) const DOCUMENTS_INTERNAL: &str = "__red_schema_documents";
pub(super) const KV: &str = "red.kv";
pub(super) const KV_INTERNAL: &str = "__red_schema_kv";
// Issue #746 — typed `red.vectors` / `red.graphs` model-shaped
// projections for Red UI toolbars. Like #745's trio, these are
// read-only projections over `red.collections` plus the catalog
// contract (and, for vectors, the optional introspection registry
// from #743). Rich fields that depend on later artifact / viewport
// publish points (e.g. `artifact_state`) surface explicit
// `unavailable` / NULL values rather than blocking on those slices.
pub(super) const VECTORS: &str = "red.vectors";
pub(super) const VECTORS_INTERNAL: &str = "__red_schema_vectors";
pub(super) const GRAPHS: &str = "red.graphs";
pub(super) const GRAPHS_INTERNAL: &str = "__red_schema_graphs";
// Issue #747 — typed `red.timeseries` / `red.metrics` projections for
// chart and KPI controls. `red.timeseries` is one row per `model =
// time_series` collection (with hypertable-derived chunk metadata when
// the collection was created via `CREATE HYPERTABLE`); `red.metrics`
// is one row per descriptor registered through `CREATE METRIC`,
// enriched with stable capability + retention columns the UI can lean
// on without parsing the generic catalog or the analytics descriptor
// surface.
pub(super) const TIMESERIES: &str = "red.timeseries";
pub(super) const TIMESERIES_INTERNAL: &str = "__red_schema_timeseries";
pub(super) const METRICS: &str = "red.metrics";
pub(super) const METRICS_INTERNAL: &str = "__red_schema_metrics";
// Issue #748 — per-chunk metadata for hypertables (range bounds,
// row count, sweep/expiry state) so the Red UI maintenance panel
// can render a chunks-per-hypertable table without scraping the
// internal registry.
pub(super) const HYPERTABLE_CHUNKS: &str = "red.hypertable_chunks";
pub(super) const HYPERTABLE_CHUNKS_INTERNAL: &str = "__red_schema_hypertable_chunks";
// Issue #748 — writes-by-cohort bucketing over hypertable rows.
// Emits one row per (hypertable, bucket_size_ms, bucket_start_ms)
// tuple covering the canonical 1m/5m/10m cohort sizes. `events_count`
// counts data rows by the hypertable's time column; `writes_count` is
// the actual write/throughput field — held at `NULL` (unavailable)
// until reliable WAL/operation telemetry exists, per the
// thread-discussion decision on #748.
pub(super) const TIMESERIES_WRITES: &str = "red.timeseries_writes";
pub(super) const TIMESERIES_WRITES_INTERNAL: &str = "__red_schema_timeseries_writes";
// ADR 0087 — standalone probabilistic sketches (`HLL`, `CountMinSketch`,
// `CuckooFilter`) live in `red.sketches` rather than `red.collections`.
pub(super) const SKETCHES: &str = "red.sketches";
pub(super) const SKETCHES_INTERNAL: &str = "__red_schema_sketches";
pub(super) const COMMITS: &str = "red.commits";
pub(super) const COMMITS_INTERNAL: &str = "__red_schema_commits";
pub(super) const BRANCHES: &str = "red.branches";
pub(super) const BRANCHES_INTERNAL: &str = "__red_schema_branches";
pub(super) const TAGS: &str = "red.tags";
pub(super) const TAGS_INTERNAL: &str = "__red_schema_tags";
pub(super) const STATUS: &str = "red.status";
pub(super) const STATUS_INTERNAL: &str = "__red_schema_status";
pub(super) const CONFLICTS: &str = "red.conflicts";
pub(super) const CONFLICTS_INTERNAL: &str = "__red_schema_conflicts";
pub(super) const VERSIONED: &str = "red.versioned";
pub(super) const VERSIONED_INTERNAL: &str = "__red_schema_versioned";
pub(super) const READ_ONLY_ERROR: &str = "system schema is read-only";

const COLLECTION_COLUMNS: [&str; 19] = [
    "name",
    "model",
    "schema_mode",
    "entities",
    "segments",
    "indices",
    "in_memory_bytes",
    "on_disk_bytes",
    "internal",
    "tenant_id",
    "queue_mode",
    "dimension",
    "metric",
    // Timeseries-only — populated when `CREATE TIMESERIES ... WITH
    // SESSION_KEY <col> SESSION_GAP <duration>` was used. NULL
    // otherwise. Issue #576 slice 1.
    "session_key",
    "session_gap_ms",
    "description",
    "description_generated",
    // ADR 0087 — trailing per ADR 0011 additive-only stability policy.
    "profile",
    "traits",
];

const COLUMN_COLUMNS: [&str; 9] = [
    "collection",
    "name",
    "type",
    "nullable",
    "default_value",
    "is_primary_key",
    "is_unique",
    "description",
    "description_generated",
];

const DESCRIBE_COLUMNS: [&str; 5] = ["name", "type", "nullable", "default", "indexed"];

const SHOW_CREATE_COLUMNS: [&str; 1] = ["ddl"];

const SHOW_INDEX_COLUMNS: [&str; 6] = [
    "name",
    "table",
    "columns",
    "kind",
    "unique",
    "entries_indexed",
];

const INDEX_COLUMNS: [&str; 10] = [
    "collection",
    "name",
    "kind",
    "declared",
    "operational",
    "enabled",
    "build_state",
    "in_sync",
    "queryable",
    "requires_rebuild",
];

const POLICY_COLUMNS: [&str; 8] = [
    "name",
    "collection",
    "kind",
    "effect",
    "actions",
    "principals",
    "predicate",
    "enabled",
];

// Issue #1787 — `red.stats` is the long-format profiling view served
// from the third, **computed** freshness tier: reading it runs an
// on-demand profiling scan (never a cached snapshot). Each row is one
// `(collection, entity, metric, value)` tuple. `entity` is the column
// name for per-column metrics and `NULL` for collection-wide metrics
// (e.g. `row_count`). Model-specific vocabularies are emitted through
// the same four-column shape.
const STATS_COLUMNS: [&str; 4] = ["collection", "entity", "metric", "value"];

const RETENTION_COLUMNS: [&str; 11] = [
    "name",
    "retention_duration",
    "oldest_row_ts",
    "expired_row_count_estimate",
    // Issue #584 slice 12 — sweeper observability columns.
    "last_sweep_at",
    "rows_swept_total",
    "segments_retired_total",
    "current_rows_pending_sweep_estimate",
    "ttl_rows_swept_total",
    "ttl_pending_sweep_estimate",
    "ttl_last_sweep_duration_ms",
];

const QUEUE_COLUMNS: [&str; 8] = [
    "name",
    "mode",
    "depth",
    "total_pending",
    "oldest_pending_age",
    "dlq_target",
    "attention",
    "internal",
];

const STREAM_COLUMNS: [&str; 12] = [
    "name",
    "partitions",
    "retention_ms",
    "max_events",
    "max_bytes",
    "cleanup_policy",
    "head_offset",
    "tail_offset",
    "last_stable_offset",
    "event_count",
    "active_groups",
    "internal",
];

const STREAM_PARTITION_COLUMNS: [&str; 9] = [
    "stream",
    "partition",
    "head_offset",
    "tail_offset",
    "last_stable_offset",
    "event_count",
    "bytes_estimated",
    "oldest_timestamp_ms",
    "newest_timestamp_ms",
];

const STREAM_GROUP_COLUMNS: [&str; 11] = [
    "stream",
    "group_name",
    "partition",
    "committed_offset",
    "head_offset",
    "tail_offset",
    "last_stable_offset",
    "lag",
    "expired_gap",
    "owner_consumer",
    "updated_at_ms",
];

const FORK_COLUMNS: [&str; 8] = [
    "name",
    "parent_store",
    "fork_lsn",
    "hydration_state",
    "collections_total",
    "shared_by_reference",
    "hydrating",
    "hydrated",
];

const QUEUE_PENDING_COLUMNS: [&str; 8] = [
    "queue",
    "group",
    "message_id",
    "delivery_id",
    "key",
    "attempts",
    "lock_deadline",
    "locked_by",
];

const MATERIALIZED_VIEW_COLUMNS: [&str; 7] = [
    "name",
    "query_text",
    "refresh_every_ms",
    "last_refresh_at",
    "last_refresh_duration_ms",
    "last_error",
    "current_row_count",
];

const SCHEMA_REGISTRY_COLUMNS: [&str; 4] =
    ["event_name", "version", "schema_json", "registered_at"];

const ANALYTICS_METRIC_COLUMNS: [&str; 8] = [
    "path",
    "kind",
    "role",
    "created_at",
    // Issue #790 — derived metric descriptor metadata. NULL on
    // non-derived (raw) descriptors. These are stable taxonomy
    // columns, not high-cardinality dimensions: they name the
    // *inputs* the future execution layer would consume.
    "source",
    "query",
    "window_ms",
    "time_field",
];

const ANALYTICS_SLO_COLUMNS: [&str; 5] = ["path", "metric", "target", "window_ms", "created_at"];

const ANALYTICS_SOURCE_COLUMNS: [&str; 8] = [
    "name",
    "collection",
    "time_field",
    "event_field",
    "actor_field",
    "session_field",
    "properties_field",
    "created_at",
];

const GOVERNANCE_REGISTRY_COLUMNS: [&str; 12] = [
    "id",
    "version",
    "resource_type",
    "schema",
    "mutability",
    "sensitivity",
    "managed",
    "required_action",
    "required_resource",
    "evidence_requirement",
    "updated_by",
    "updated_at",
];

const GOVERNANCE_REGISTRY_HISTORY_COLUMNS: [&str; 15] = [
    "id",
    "version",
    "resource_type",
    "schema",
    "mutability",
    "sensitivity",
    "managed",
    "required_action",
    "required_resource",
    "evidence_requirement",
    "updated_by",
    "updated_at",
    "superseded_by",
    "superseded_at",
    "change_reason",
];

const MANAGED_POLICY_COLUMNS: [&str; 9] = [
    "policy_id",
    "registry_id",
    "version",
    "schema",
    "required_action",
    "required_resource",
    "evidence_requirement",
    "updated_by",
    "updated_at",
];

const CONTROL_EVENT_COLUMNS: [&str; 14] = [
    "id",
    "ts",
    "kind",
    "outcome",
    "actor_kind",
    "actor_user_id",
    "scope",
    "action",
    "resource",
    "reason",
    "matched_policy_id",
    "request_id",
    "trace_id",
    "fields_json",
];

const USER_COLUMNS: [&str; 7] = [
    "username",
    "tenant_id",
    "role",
    "enabled",
    "created_at",
    "updated_at",
    "api_key_count",
];

const API_KEY_COLUMNS: [&str; 6] = [
    "owner",
    "tenant_id",
    "name",
    "role",
    "created_at",
    "key_fingerprint",
];

const CONTROL_CAPABILITY_COLUMNS: [&str; 4] = ["action", "resource_kind", "scope", "description"];

const POLICY_ACTION_COLUMNS: [&str; 6] = [
    "name",
    "category",
    "lifecycle_state",
    "replacement",
    "since_version",
    "gates_description",
];

// Issue #745 — typed `red.tables`. `has_primary_key` is the edit
// affordance the UI keys on: tables with a primary key support row-
// level edits; the rest are append-mostly.
const TABLE_COLUMNS: [&str; 10] = [
    "name",
    "schema_mode",
    "row_count",
    "column_count",
    "index_count",
    "has_primary_key",
    "in_memory_bytes",
    "on_disk_bytes",
    "tenant_id",
    "internal",
];

// Issue #745 — typed `red.documents`. `supports_json_path` is the
// stable capability indicator the UI uses to decide whether to expose
// JSON path edit affordances. Always true for the document model.
const DOCUMENT_COLUMNS: [&str; 8] = [
    "name",
    "schema_mode",
    "document_count",
    "inferred_field_count",
    "supports_json_path",
    "in_memory_bytes",
    "on_disk_bytes",
    "internal",
];

// Issue #745 — typed `red.kv`. `key_type`/`value_type` are the
// declared key/value shape hints. `supports_prefix_scan` is a stable
// capability flag — true for the KV model, which always supports
// prefix scans through `KEYS WITH PREFIX`.
const KV_COLUMNS: [&str; 8] = [
    "name",
    "entries",
    "key_type",
    "value_type",
    "supports_prefix_scan",
    "in_memory_bytes",
    "on_disk_bytes",
    "internal",
];

// Issue #746 — typed `red.vectors`. `search_capable` is the UI's edit
// affordance for SEARCH toolbars. `artifact_state` is a stable
// lifecycle bucket sourced from the vector introspection registry
// (#743); when no entry has been published it defaults to
// `unavailable`, never NULL, so the UI can render a stable badge
// without conditional rendering on missing data.
const VECTOR_COLUMNS: [&str; 10] = [
    "name",
    "dimensions",
    "metric",
    "vector_count",
    "search_capable",
    "artifact_state",
    "in_memory_bytes",
    "on_disk_bytes",
    "tenant_id",
    "internal",
];

// Issue #747 — typed `red.timeseries`. One row per `model =
// time_series` collection. Hypertable-derived columns (`time_column`,
// `chunk_interval_ms`, `chunk_count`, `oldest_ts_ms`, `newest_ts_ms`)
// are populated from the live `HypertableRegistry` when the collection
// was created via `CREATE HYPERTABLE`; standalone timeseries report
// `is_hypertable = false` and `NULL` for the chunk-derived columns.
// `retention_ms`, `session_key`, and `session_gap_ms` are sourced from
// the collection descriptor so the UI can show TTL/sessionization
// chips without a separate join.
// Issue #748 — extends the #747 column set with four operational
// indicators the Red UI hypertable / timeseries maintenance panels
// need: declared downsample policies, count and names of continuous
// aggregates that materialise from this collection, and a last-sweep
// timestamp (NULL today — per-collection sweep tracking is not yet
// wired into `RetentionRegistry::stats`, AC #3 wants missing optional
// features represented as unavailable rather than inferred).
const TIMESERIES_COLUMNS: [&str; 20] = [
    "name",
    "schema_mode",
    "is_hypertable",
    "time_column",
    "chunk_interval_ms",
    "chunk_count",
    "retention_ms",
    "session_key",
    "session_gap_ms",
    "row_count",
    "oldest_ts_ms",
    "newest_ts_ms",
    "in_memory_bytes",
    "on_disk_bytes",
    "tenant_id",
    "internal",
    "downsample_policies",
    "continuous_aggregate_count",
    "continuous_aggregate_names",
    "last_sweep_ms",
];

// Issue #748 — per-chunk hypertable metadata. One row per
// `(hypertable, chunk_start_ms)` covering the registry's chunk map.
// `min_ts_ms` / `max_ts_ms` come back `NULL` for empty chunks rather
// than reporting the sentinel `u64::MAX` minimum. `ttl_override_ms` is
// the per-chunk override (if any), `effective_ttl_ms` falls back to
// the hypertable-wide default, `expiry_ms` is `max_ts_ns +
// effective_ttl_ms` and `is_expired` is computed against `now()` at
// snapshot time — this is what the retention sweeper would drop on
// the next cycle.
const HYPERTABLE_CHUNK_COLUMNS: [&str; 12] = [
    "hypertable",
    "chunk_start_ms",
    "chunk_end_ms",
    "row_count",
    "min_ts_ms",
    "max_ts_ms",
    "sealed",
    "ttl_override_ms",
    "effective_ttl_ms",
    "expiry_ms",
    "is_expired",
    "tenant_id",
];

// Issue #748 — writes-by-cohort. `events_count` is the row count of
// the hypertable's time column falling inside this bucket; the
// thread-discussion decision (2026-05-27) on this issue requires we
// keep a *separate* column for actual write throughput that may stay
// `unavailable` until WAL/operation telemetry exists. `writes_count`
// is that field — pinned `NULL` today.
const TIMESERIES_WRITES_COLUMNS: [&str; 5] = [
    "collection",
    "bucket_size_ms",
    "bucket_start_ms",
    "events_count",
    "writes_count",
];

const COMMIT_COLUMNS: [&str; 11] = [
    "hash",
    "root_xid",
    "parents",
    "height",
    "author_name",
    "author_email",
    "committer_name",
    "committer_email",
    "message",
    "timestamp_ms",
    "signature",
];

const REF_COLUMNS: [&str; 4] = ["name", "kind", "target", "protected"];

const STATUS_COLUMNS: [&str; 10] = [
    "connection_id",
    "head_ref",
    "head_commit",
    "detached",
    "staged_changes",
    "working_changes",
    "unresolved_conflicts",
    "merge_state_id",
    "isolation_level",
    "effective_isolation_level",
];

const CONFLICT_COLUMNS: [&str; 8] = [
    "id",
    "collection",
    "entity_id",
    "base",
    "ours",
    "theirs",
    "conflicting_paths",
    "merge_state_id",
];

const VERSIONED_COLUMNS: [&str; 2] = ["collection", "versioned"];

// Issue #746 — typed `red.graphs`. `supports_viewport` is the stable
// capability indicator the Red UI graph explorer keys on (graph
// viewport contract #744 has landed). `supports_algorithms` is a
// stable capability flag (true — `GRAPH CENTRALITY / SHORTEST_PATH /
// ...` are always available against any graph collection).
// `node_labels` / `edge_labels` are deterministic, sorted arrays of
// the distinct labels observed in this collection's nodes / edges
// at snapshot time.
const GRAPH_COLUMNS: [&str; 10] = [
    "name",
    "node_count",
    "edge_count",
    "node_labels",
    "edge_labels",
    "supports_viewport",
    "supports_algorithms",
    "in_memory_bytes",
    "on_disk_bytes",
    "internal",
];

// Issue #747 — typed `red.metrics`. One row per metric descriptor
// registered through `CREATE METRIC`. `labels` / `unit` / `retention_ms`
// are columns the UI can render today but the descriptor catalog does
// not yet store them — populated as `NULL` until the catalog grows
// them, so the schema is stable. `supports_prometheus_query` is a
// stable capability indicator (true — every registered metric is
// queryable through the Prometheus adapter when written into a
// metrics collection).
const METRICS_COLUMNS: [&str; 8] = [
    "path",
    "kind",
    "role",
    "labels",
    "unit",
    "retention_ms",
    "supports_prometheus_query",
    "created_at_ms",
];

const SUBSCRIPTION_COLUMNS: [&str; 12] = [
    "name",
    "collection",
    "target_queue",
    "mode",
    "ops_filter",
    "where_filter",
    "redact_fields",
    "enabled",
    "outbox_lag_ms",
    "dlq_count",
    "created_at",
    "filter_error",
];

const SKETCH_COLUMNS: [&str; 5] = ["name", "kind", "estimate", "memory_bytes", "parameters"];

// Only reject an unambiguous non-match. In particular, leave leading
// comments and punctuation intact for the catalog recognizers.
pub(super) fn may_start_with_keyword(sql: &str, keyword: &[u8]) -> bool {
    let start = sql.trim_start().as_bytes();
    !start.first().is_some_and(u8::is_ascii_alphabetic)
        || start
            .get(..keyword.len())
            .is_none_or(|prefix| prefix.eq_ignore_ascii_case(keyword))
}

/// What a person writes and the name that the statement gets.
const VIEW_NAMES: &[(&str, &str)] = &[
    (COLLECTIONS, COLLECTIONS_INTERNAL),
    (COLUMNS, COLUMNS_INTERNAL),
    (DESCRIBE, DESCRIBE_INTERNAL),
    (SHOW_CREATE, SHOW_CREATE_INTERNAL),
    (SHOW_INDEXES, SHOW_INDEXES_INTERNAL),
    (INDICES, INDICES_INTERNAL),
    (POLICY_ACTIONS, POLICY_ACTIONS_INTERNAL),
    (POLICIES, POLICIES_INTERNAL),
    (STATS, STATS_INTERNAL),
    (SUBSCRIPTIONS, SUBSCRIPTIONS_INTERNAL),
    (RETENTION, RETENTION_INTERNAL),
    (MATERIALIZED_VIEWS, MATERIALIZED_VIEWS_INTERNAL),
    (QUEUE_PENDING, QUEUE_PENDING_INTERNAL),
    (QUEUES, QUEUES_INTERNAL),
    (STREAM_PARTITIONS, STREAM_PARTITIONS_INTERNAL),
    (STREAM_GROUPS, STREAM_GROUPS_INTERNAL),
    (STREAMS, STREAMS_INTERNAL),
    (FORKS, FORKS_INTERNAL),
    (ANALYTICS_METRICS, ANALYTICS_METRICS_INTERNAL),
    (ANALYTICS_SLOS, ANALYTICS_SLOS_INTERNAL),
    (ANALYTICS_SOURCES, ANALYTICS_SOURCES_INTERNAL),
    (SCHEMA_REGISTRY, SCHEMA_REGISTRY_INTERNAL),
    (
        GOVERNANCE_REGISTRY_HISTORY,
        GOVERNANCE_REGISTRY_HISTORY_INTERNAL,
    ),
    (GOVERNANCE_REGISTRY, GOVERNANCE_REGISTRY_INTERNAL),
    (MANAGED_POLICIES, MANAGED_POLICIES_INTERNAL),
    (CONTROL_EVENTS, CONTROL_EVENTS_INTERNAL),
    (USERS, USERS_INTERNAL),
    (API_KEYS, API_KEYS_INTERNAL),
    (CONTROL_CAPABILITIES, CONTROL_CAPABILITIES_INTERNAL),
    (TABLES, TABLES_INTERNAL),
    (DOCUMENTS, DOCUMENTS_INTERNAL),
    (KV, KV_INTERNAL),
    (VECTORS, VECTORS_INTERNAL),
    (GRAPHS, GRAPHS_INTERNAL),
    // `red.timeseries_writes` and `red.hypertable_chunks` must
    // run before `red.timeseries` because the substring rewrite
    // would otherwise turn `red.timeseries_writes` into
    // `__red_schema_timeseries_writes` (the wrong target).
    (TIMESERIES_WRITES, TIMESERIES_WRITES_INTERNAL),
    (HYPERTABLE_CHUNKS, HYPERTABLE_CHUNKS_INTERNAL),
    (TIMESERIES, TIMESERIES_INTERNAL),
    (METRICS, METRICS_INTERNAL),
    (SKETCHES, SKETCHES_INTERNAL),
    (COMMITS, COMMITS_INTERNAL),
    (BRANCHES, BRANCHES_INTERNAL),
    (TAGS, TAGS_INTERNAL),
    (STATUS, STATUS_INTERNAL),
    (CONFLICTS, CONFLICTS_INTERNAL),
    (VERSIONED, VERSIONED_INTERNAL),
];

/// Both names of the `red.*` view that `name` stands for, whichever it is.
pub(crate) fn view_names(name: &str) -> Option<(&'static str, &'static str)> {
    let starts = |prefix: &str| {
        name.get(..prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
    };
    if !starts("red.") && !starts("__red_schema_") {
        return None;
    }
    VIEW_NAMES
        .iter()
        .find(|(public, internal)| {
            name.eq_ignore_ascii_case(public) || name.eq_ignore_ascii_case(internal)
        })
        .copied()
}

pub(super) fn rewrite_virtual_names(query: &str) -> Option<String> {
    // Every virtual name contains this ASCII marker. Look only at dots and
    // leave quoting, identifier boundaries and rewrite order to the rewriter.
    if !query
        .match_indices('.')
        .any(|(dot, _)| dot >= 3 && query.as_bytes()[dot - 3..dot].eq_ignore_ascii_case(b"red"))
    {
        return None;
    }
    rewrite_virtual_names_full(query)
}

fn rewrite_virtual_names_full(query: &str) -> Option<String> {
    let mut rewritten = query.to_string();
    let mut changed = false;

    for (public, internal) in VIEW_NAMES {
        if let Some(next) = replace_case_insensitive_outside_quotes(&rewritten, public, internal) {
            rewritten = next;
            changed = true;
        }
    }

    changed.then_some(rewritten)
}

/// Whether `red.` stands anywhere in `query` outside quotes. In `shared.n` it
/// is only the end of a longer name.
pub(super) fn references_system_schema(query: &str) -> bool {
    const PREFIX: &str = "red.";
    let mut start = 0;
    while let Some(found) = find_case_insensitive_outside_quotes(&query[start..], PREFIX) {
        let at = start + found;
        let before = query[..at]
            .trim_end_matches(|c: char| c.is_alphanumeric() || c == '_')
            .len();
        // The lexer reads `1red` as a number and a name.
        let ends_a_name = query[before..at]
            .chars()
            .next()
            .is_some_and(|first| !first.is_numeric());
        if !ends_a_name {
            return true;
        }
        start = at + PREFIX.len();
    }
    false
}

pub(super) fn is_computed_stats_query(query: &str) -> bool {
    let mut tokens = query
        .trim_start()
        .split(|c: char| c.is_whitespace() || c == '(' || c == ';');
    let show_stats = tokens
        .next()
        .is_some_and(|token| token.eq_ignore_ascii_case("SHOW"))
        && tokens
            .next()
            .is_some_and(|token| token.eq_ignore_ascii_case("STATS"));
    show_stats
        || contains_case_insensitive_outside_quotes(query, STATS)
        || contains_case_insensitive_outside_quotes(query, STATS_INTERNAL)
}

pub(super) fn is_system_schema_write(query: &str) -> bool {
    let trimmed = query.trim_start();
    let mut tokens = trimmed.split(|c: char| c.is_whitespace() || c == '(' || c == ';');
    let first = tokens.next().unwrap_or("");
    let second = tokens.next().unwrap_or("");
    if first.eq_ignore_ascii_case("DELETE")
        && matches_ignore_ascii_case(second, &["SECRET", "CONFIG", "VAULT"])
    {
        return false;
    }
    matches_ignore_ascii_case(first, &["INSERT", "UPDATE", "DELETE", "TRUNCATE"])
        && references_system_schema(query)
}

pub(super) fn is_virtual_table(table: &str) -> bool {
    table.eq_ignore_ascii_case(COLLECTIONS_INTERNAL)
        || table.eq_ignore_ascii_case(COLLECTIONS)
        || table.eq_ignore_ascii_case(COLUMNS_INTERNAL)
        || table.eq_ignore_ascii_case(COLUMNS)
        || table.eq_ignore_ascii_case(DESCRIBE_INTERNAL)
        || table.eq_ignore_ascii_case(DESCRIBE)
        || table.eq_ignore_ascii_case(SHOW_CREATE_INTERNAL)
        || table.eq_ignore_ascii_case(SHOW_CREATE)
        || table.eq_ignore_ascii_case(SHOW_INDEXES_INTERNAL)
        || table.eq_ignore_ascii_case(SHOW_INDEXES)
        || table.eq_ignore_ascii_case(INDICES_INTERNAL)
        || table.eq_ignore_ascii_case(INDICES)
        || table.eq_ignore_ascii_case(POLICIES_INTERNAL)
        || table.eq_ignore_ascii_case(POLICIES)
        || table.eq_ignore_ascii_case(STATS_INTERNAL)
        || table.eq_ignore_ascii_case(STATS)
        || table.eq_ignore_ascii_case(SUBSCRIPTIONS_INTERNAL)
        || table.eq_ignore_ascii_case(SUBSCRIPTIONS)
        || table.eq_ignore_ascii_case(RETENTION_INTERNAL)
        || table.eq_ignore_ascii_case(RETENTION)
        || table.eq_ignore_ascii_case(MATERIALIZED_VIEWS_INTERNAL)
        || table.eq_ignore_ascii_case(MATERIALIZED_VIEWS)
        || table.eq_ignore_ascii_case(QUEUE_PENDING_INTERNAL)
        || table.eq_ignore_ascii_case(QUEUE_PENDING)
        || table.eq_ignore_ascii_case(QUEUES_INTERNAL)
        || table.eq_ignore_ascii_case(QUEUES)
        || table.eq_ignore_ascii_case(STREAMS_INTERNAL)
        || table.eq_ignore_ascii_case(STREAMS)
        || table.eq_ignore_ascii_case(STREAM_PARTITIONS_INTERNAL)
        || table.eq_ignore_ascii_case(STREAM_PARTITIONS)
        || table.eq_ignore_ascii_case(STREAM_GROUPS_INTERNAL)
        || table.eq_ignore_ascii_case(STREAM_GROUPS)
        || table.eq_ignore_ascii_case(FORKS_INTERNAL)
        || table.eq_ignore_ascii_case(FORKS)
        || table.eq_ignore_ascii_case(ANALYTICS_METRICS_INTERNAL)
        || table.eq_ignore_ascii_case(ANALYTICS_METRICS)
        || table.eq_ignore_ascii_case(ANALYTICS_SLOS_INTERNAL)
        || table.eq_ignore_ascii_case(ANALYTICS_SLOS)
        || table.eq_ignore_ascii_case(ANALYTICS_SOURCES_INTERNAL)
        || table.eq_ignore_ascii_case(ANALYTICS_SOURCES)
        || table.eq_ignore_ascii_case(SCHEMA_REGISTRY_INTERNAL)
        || table.eq_ignore_ascii_case(SCHEMA_REGISTRY)
        || table.eq_ignore_ascii_case(GOVERNANCE_REGISTRY_INTERNAL)
        || table.eq_ignore_ascii_case(GOVERNANCE_REGISTRY)
        || table.eq_ignore_ascii_case(GOVERNANCE_REGISTRY_HISTORY_INTERNAL)
        || table.eq_ignore_ascii_case(GOVERNANCE_REGISTRY_HISTORY)
        || table.eq_ignore_ascii_case(MANAGED_POLICIES_INTERNAL)
        || table.eq_ignore_ascii_case(MANAGED_POLICIES)
        || table.eq_ignore_ascii_case(CONTROL_EVENTS_INTERNAL)
        || table.eq_ignore_ascii_case(CONTROL_EVENTS)
        || table.eq_ignore_ascii_case(USERS_INTERNAL)
        || table.eq_ignore_ascii_case(USERS)
        || table.eq_ignore_ascii_case(API_KEYS_INTERNAL)
        || table.eq_ignore_ascii_case(API_KEYS)
        || table.eq_ignore_ascii_case(CONTROL_CAPABILITIES_INTERNAL)
        || table.eq_ignore_ascii_case(CONTROL_CAPABILITIES)
        || table.eq_ignore_ascii_case(POLICY_ACTIONS_INTERNAL)
        || table.eq_ignore_ascii_case(POLICY_ACTIONS)
        || table.eq_ignore_ascii_case(TABLES_INTERNAL)
        || table.eq_ignore_ascii_case(TABLES)
        || table.eq_ignore_ascii_case(DOCUMENTS_INTERNAL)
        || table.eq_ignore_ascii_case(DOCUMENTS)
        || table.eq_ignore_ascii_case(KV_INTERNAL)
        || table.eq_ignore_ascii_case(KV)
        || table.eq_ignore_ascii_case(VECTORS_INTERNAL)
        || table.eq_ignore_ascii_case(VECTORS)
        || table.eq_ignore_ascii_case(GRAPHS_INTERNAL)
        || table.eq_ignore_ascii_case(GRAPHS)
        || table.eq_ignore_ascii_case(TIMESERIES_INTERNAL)
        || table.eq_ignore_ascii_case(TIMESERIES)
        || table.eq_ignore_ascii_case(METRICS_INTERNAL)
        || table.eq_ignore_ascii_case(METRICS)
        || table.eq_ignore_ascii_case(HYPERTABLE_CHUNKS_INTERNAL)
        || table.eq_ignore_ascii_case(HYPERTABLE_CHUNKS)
        || table.eq_ignore_ascii_case(TIMESERIES_WRITES_INTERNAL)
        || table.eq_ignore_ascii_case(TIMESERIES_WRITES)
        || table.eq_ignore_ascii_case(SKETCHES_INTERNAL)
        || table.eq_ignore_ascii_case(SKETCHES)
        || table.eq_ignore_ascii_case(COMMITS_INTERNAL)
        || table.eq_ignore_ascii_case(COMMITS)
        || table.eq_ignore_ascii_case(BRANCHES_INTERNAL)
        || table.eq_ignore_ascii_case(BRANCHES)
        || table.eq_ignore_ascii_case(TAGS_INTERNAL)
        || table.eq_ignore_ascii_case(TAGS)
        || table.eq_ignore_ascii_case(STATUS_INTERNAL)
        || table.eq_ignore_ascii_case(STATUS)
        || table.eq_ignore_ascii_case(CONFLICTS_INTERNAL)
        || table.eq_ignore_ascii_case(CONFLICTS)
        || table.eq_ignore_ascii_case(VERSIONED_INTERNAL)
        || table.eq_ignore_ascii_case(VERSIONED)
}

pub(super) fn catalog_collection_visible(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    collection: &str,
) -> bool {
    tenant.is_none_or(|tenant| {
        collection_tenant(runtime.db().store().as_ref(), collection)
            .is_none_or(|owner| owner == tenant)
    }) && runtime
        .check_collection_privilege(PolicyAction::Select, collection)
        .is_ok()
}

/// The rows of `red.collections`, `red.columns` and `red.indices` about what
/// the caller may read. Unlike the views, these ask for no right on the view
/// and for no tenant: drivers read the PostgreSQL catalog for every user.
impl RedDBRuntime {
    pub(crate) fn collections_for_caller(&self) -> RedDBResult<Vec<UnifiedRecord>> {
        catalog_views::collections_snapshot(
            self,
            super::execution_context::current_tenant().as_deref(),
            None,
            &TableQuery::new(COLLECTIONS_INTERNAL),
        )
    }

    pub(crate) fn columns_for_caller(&self) -> RedDBResult<Vec<UnifiedRecord>> {
        // The columns of a document collection are read from its rows.
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let _snapshot = super::execution_context::CurrentSnapshotGuard::install(snapshot);
        catalog_views::columns_snapshot(self, &self.ai_scope(), None, None)
    }

    pub(crate) fn indexes_for_caller(&self) -> RedDBResult<Vec<UnifiedRecord>> {
        let hidden = self.hidden_collections_for_caller();
        let visible = (!hidden.is_empty()).then(|| {
            let names = self.db().store().list_collections().into_iter();
            names
                .filter(|name| !hidden.contains(name))
                .collect::<HashSet<_>>()
        });
        catalog_views::indices_snapshot(self, visible.as_ref())
    }
}

/// The column with the collection of a listing, and the columns that count its
/// rows or take something from them.
fn columns_from_rows(kind: VirtualTableKind) -> Option<(&'static str, &'static [&'static str])> {
    Some(match kind {
        VirtualTableKind::Tables => ("name", &["row_count"]),
        VirtualTableKind::Documents => ("name", &["document_count", "inferred_field_count"]),
        VirtualTableKind::Kv => ("name", &["entries"]),
        VirtualTableKind::Vectors => ("name", &["vector_count"]),
        VirtualTableKind::Graphs => (
            "name",
            &["node_count", "edge_count", "node_labels", "edge_labels"],
        ),
        VirtualTableKind::Timeseries => (
            "name",
            &["chunk_count", "row_count", "oldest_ts_ms", "newest_ts_ms"],
        ),
        VirtualTableKind::Queues => ("name", &["depth", "total_pending", "oldest_pending_age"]),
        VirtualTableKind::Retention => (
            "name",
            &[
                "oldest_row_ts",
                "expired_row_count_estimate",
                "rows_swept_total",
                "segments_retired_total",
                "current_rows_pending_sweep_estimate",
                "ttl_rows_swept_total",
                "ttl_pending_sweep_estimate",
            ],
        ),
        VirtualTableKind::MaterializedViews => ("name", &["current_row_count"]),
        VirtualTableKind::Subscriptions => ("collection", &["dlq_count"]),
        VirtualTableKind::ShowIndexes => ("table", &["entries_indexed"]),
        _ => return None,
    })
}

/// A listing shows no number and no name from rows that the caller can't read.
fn leave_out_row_counts(
    runtime: &RedDBRuntime,
    kind: VirtualTableKind,
    records: &mut [UnifiedRecord],
) {
    let Some((name, columns)) = columns_from_rows(kind) else {
        return;
    };
    for record in records {
        let limited = matches!(record.get(name), Some(Value::Text(collection))
            if super::rls_injection::caller_reads_a_part(runtime, collection));
        if limited {
            for column in columns {
                record.set(column, Value::Null);
            }
        }
    }
}

/// Whether each row of a listing is about one object that the caller may not be
/// allowed to read. The listings that check that on their own aren't among
/// them, and neither are the policies and the control events: they are the
/// record of who may do what and who did what.
fn lists_objects(kind: VirtualTableKind) -> bool {
    matches!(
        kind,
        VirtualTableKind::ShowIndexes
            | VirtualTableKind::Indices
            | VirtualTableKind::Stats
            | VirtualTableKind::Subscriptions
            | VirtualTableKind::Retention
            | VirtualTableKind::QueuePending
            | VirtualTableKind::Queues
            | VirtualTableKind::AnalyticsSources
            | VirtualTableKind::Tables
            | VirtualTableKind::Documents
            | VirtualTableKind::Kv
            | VirtualTableKind::Vectors
            | VirtualTableKind::Graphs
            | VirtualTableKind::Timeseries
            | VirtualTableKind::Metrics
            | VirtualTableKind::HypertableChunks
            | VirtualTableKind::TimeseriesWrites
            | VirtualTableKind::Versioned
    )
}

/// Labels of nodes and edges, names of metrics and the most common values of a
/// column come out of stored rows. A listing leaves them out where the caller
/// can't read them: masked, denied, or perhaps from a row that a row policy
/// hides. The numbers beside them stay.
fn leave_out_stored_values(
    runtime: &RedDBRuntime,
    kind: VirtualTableKind,
    records: &mut Vec<UnifiedRecord>,
) {
    let name = match kind {
        VirtualTableKind::Graphs => "name",
        VirtualTableKind::Stats => "collection",
        _ => return,
    };
    let mut known = HashMap::new();
    let mut is_hidden = |collection: &str, column: &str| -> bool {
        let key = (collection.to_string(), column.to_string());
        *known.entry(key).or_insert_with_key(|(collection, column)| {
            let plan = runtime.masking_plan_for_caller(collection);
            plan.is_some_and(|plan| plan.function_for(column).is_some())
                || runtime.check_columns_read(collection, [column]).is_err()
        })
    };
    let limited = super::execution_context::row_policies_limit_caller();
    let hides_rows =
        |collection: &str| limited && super::rls_injection::rls_is_enabled(runtime, collection);
    // The columns of the server's own collections hold names and values of all
    // the others.
    let mut system_values = None;
    let mut hides_system_values = || {
        *system_values.get_or_insert_with(|| {
            let closed = runtime.closed_stored_lists();
            closed.contains(&super::authz::privilege::VALUE_LIST)
        })
    };
    let sees_all_tenants = runtime.caller_is_platform_admin();
    let store = runtime.db().store();
    records.retain_mut(|record| {
        let Some(Value::Text(collection)) = record.get(name) else {
            return true;
        };
        let collection = collection.clone();
        let mut hidden = |column: &str| is_hidden(&collection, column);
        if matches!(kind, VirtualTableKind::Graphs) {
            let rows = hides_rows(&collection);
            // A node without a type repeats its label there.
            let nodes = rows || hidden("label") || hidden("node_type");
            let edges = rows || hidden("label");
            for (column, hidden) in [("node_labels", nodes), ("edge_labels", edges)] {
                if hidden {
                    record.set(column, Value::Null);
                }
            }
            return true;
        }
        let (Some(Value::Text(metric)), Some(Value::Text(entity))) =
            (record.get("metric"), record.get("entity"))
        else {
            return true;
        };
        let hidden = match metric.as_ref() {
            "node_label_count" => hidden("label") || hidden("node_type"),
            "edge_label_count" => hidden("label"),
            "metric_point_count" => hidden("metric"),
            "null_count" | "distinct_count" | "coverage" | "value_type_count" => return true,
            metric if metric.starts_with("type_count:") => return true,
            // Parts of the memory and of the file, which are no collection.
            _ if store.get_collection(&collection).is_none() => return true,
            // Whatever else is known about a column is taken from its values.
            _ => !sees_all_tenants || hidden(entity),
        };
        !(hidden
            || hides_rows(&collection)
            || super::impl_ddl::is_system_schema_name(&collection) && hides_system_values())
    });
}

pub(super) fn red_query(
    runtime: &RedDBRuntime,
    virtual_name: &str,
    query: &TableQuery,
    frame: &dyn super::statement_frame::ReadFrame,
) -> RedDBResult<UnifiedResult> {
    if !is_virtual_table(virtual_name) {
        return Err(RedDBError::Query(format!(
            "unknown system schema relation `{virtual_name}`"
        )));
    }
    let virtual_kind = virtual_table_kind(virtual_name)?;
    let projections = effective_table_projections(query);
    let whole_rows = projections.is_empty()
        || projections
            .iter()
            .any(|projection| matches!(projection, Projection::All));
    if whole_rows {
        let columns = virtual_kind.columns().iter().copied();
        runtime.check_columns_read(&query.table, columns.chain(["*"]))?;
    }
    // `COUNT`, `GROUP BY`, `DISTINCT` and window functions run on the finished
    // rows, and what comes after them, like `ORDER BY` and `LIMIT`, does too.
    let steps = super::view_select::needs_all_rows(query).then_some(query);
    let every_row = steps.map(|query| TableQuery {
        select_items: vec![reddb_rql::ast::SelectItem::Wildcard],
        columns: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
        ..query.clone()
    });
    let query = every_row.as_ref().unwrap_or(query);

    let caller_is_admin = frame.identity().is_some_and(|(_, role)| role.can_admin())
        || (frame.identity().is_none() && frame.effective_scope().is_none());
    // Whoever may use branches without a tenant can also list them. They are
    // names, no data.
    let lists_branches = matches!(
        virtual_kind,
        VirtualTableKind::Branches | VirtualTableKind::Tags
    ) && frame.identity().is_some_and(|(_, role)| role.can_write());
    if !caller_is_admin && !lists_branches && frame.effective_scope().is_none() {
        return Err(RedDBError::Query(format!(
            "{} requires an active tenant",
            virtual_kind.public_name()
        )));
    }

    let tenant = frame.effective_scope();
    let visible_collections = if caller_is_admin {
        None
    } else {
        frame.visible_collections()
    };
    let db = runtime.db();
    // The visible set follows the grants, and an administrator has none. What
    // a policy denies the caller, and the materialized views of other tenants,
    // are taken out here.
    let refused: Vec<String> = if runtime.authentication_enabled().is_none() {
        Vec::new()
    } else if lists_objects(virtual_kind) {
        // A platform administrator sees all tenants, whichever is chosen.
        let tenant = tenant.filter(|_| !runtime.caller_is_platform_admin());
        let hidden = runtime.hidden_collections(tenant).into_iter();
        hidden
            .filter(|name| !super::impl_ddl::is_system_schema_name(name))
            .collect()
    } else if caller_is_admin {
        super::authz::privilege::refused_views(db.store().as_ref(), None)?
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    } else {
        Vec::new()
    };
    let without_refused = (!refused.is_empty()).then(|| {
        let mut names: HashSet<String> = match visible_collections {
            Some(visible) => visible.clone(),
            None => db.store().list_collections().into_iter().collect(),
        };
        for name in &refused {
            names.remove(name);
        }
        names
    });
    let visible_collections = without_refused.as_ref().or(visible_collections);
    let mut _event_snapshot = None;
    let control_events = matches!(virtual_kind, VirtualTableKind::ControlEvents);
    let mut records = match virtual_kind {
        VirtualTableKind::Collections => {
            catalog_views::collections_snapshot(runtime, tenant, visible_collections, query)?
        }
        VirtualTableKind::Columns => {
            catalog_views::columns_snapshot(runtime, frame, visible_collections, Some(query))?
        }
        VirtualTableKind::Describe => {
            catalog_views::describe_snapshot(runtime, visible_collections, query)?
        }
        VirtualTableKind::ShowCreate => {
            catalog_views::show_create_snapshot(runtime, visible_collections, query)?
        }
        VirtualTableKind::ShowIndexes => {
            catalog_views::show_indexes_snapshot(runtime, visible_collections)?
        }
        VirtualTableKind::Indices => catalog_views::indices_snapshot(runtime, visible_collections)?,
        VirtualTableKind::Policies => {
            governance_views::policies_snapshot(runtime, tenant, visible_collections)
        }
        VirtualTableKind::Stats => {
            catalog_views::stats_snapshot(runtime, visible_collections, query)?
        }
        VirtualTableKind::Subscriptions => {
            ops_views::subscriptions_snapshot(runtime, visible_collections)?
        }
        VirtualTableKind::Retention => ops_views::retention_snapshot(runtime, visible_collections)?,
        VirtualTableKind::MaterializedViews => {
            let mut views = ops_views::materialized_views_snapshot(runtime);
            if runtime.authentication_enabled().is_some() || tenant.is_some() {
                views.retain(|view| match view.get("name") {
                    Some(Value::Text(name)) => catalog_collection_visible(runtime, tenant, name),
                    _ => false,
                });
            }
            views
        }
        VirtualTableKind::QueuePending => {
            ops_views::queue_pending_snapshot(runtime, visible_collections)?
        }
        VirtualTableKind::Queues => {
            ops_views::queues_snapshot(runtime, tenant, visible_collections)?
        }
        VirtualTableKind::Streams => {
            ops_views::streams_snapshot(runtime, tenant, visible_collections)?
        }
        VirtualTableKind::StreamPartitions => {
            ops_views::stream_partitions_snapshot(runtime, tenant, visible_collections)?
        }
        VirtualTableKind::StreamGroups => {
            ops_views::stream_groups_snapshot(runtime, visible_collections)
        }
        VirtualTableKind::Forks => ops_views::forks_snapshot(runtime)?,
        VirtualTableKind::AnalyticsMetrics => ops_views::analytics_metrics_snapshot(runtime),
        VirtualTableKind::AnalyticsSlos => ops_views::analytics_slos_snapshot(runtime),
        VirtualTableKind::AnalyticsSources => {
            ops_views::analytics_sources_snapshot(runtime, visible_collections)
        }
        VirtualTableKind::SchemaRegistry => ops_views::schema_registry_snapshot(runtime),
        VirtualTableKind::GovernanceRegistry => {
            governance_views::governance_registry_snapshot(runtime)
        }
        VirtualTableKind::GovernanceRegistryHistory => {
            governance_views::governance_registry_history_snapshot(runtime)
        }
        VirtualTableKind::ManagedPolicies => governance_views::managed_policies_snapshot(runtime),
        VirtualTableKind::ControlEvents => {
            let mut snapshot = control_event_reads::read(runtime, tenant, query)?;
            let records = std::mem::take(&mut snapshot.records);
            _event_snapshot = Some(snapshot);
            records
        }
        VirtualTableKind::Users => governance_views::users_snapshot(runtime, tenant),
        VirtualTableKind::ApiKeys => governance_views::api_keys_snapshot(runtime, tenant),
        VirtualTableKind::ControlCapabilities => governance_views::control_capabilities_snapshot(),
        VirtualTableKind::PolicyActions => governance_views::policy_actions_snapshot(),
        VirtualTableKind::Tables => {
            model_views::tables_snapshot(runtime, tenant, visible_collections)?
        }
        VirtualTableKind::Documents => {
            model_views::documents_snapshot(runtime, tenant, visible_collections)?
        }
        VirtualTableKind::Kv => model_views::kv_snapshot(runtime, tenant, visible_collections)?,
        VirtualTableKind::Vectors => {
            model_views::vectors_snapshot(runtime, tenant, visible_collections)?
        }
        VirtualTableKind::Graphs => {
            model_views::graphs_snapshot(runtime, tenant, visible_collections)?
        }
        VirtualTableKind::Timeseries => {
            model_views::timeseries_snapshot(runtime, tenant, visible_collections)?
        }
        VirtualTableKind::Metrics => {
            model_views::metrics_snapshot(runtime, tenant, visible_collections)
        }
        VirtualTableKind::HypertableChunks => {
            model_views::hypertable_chunks_snapshot(runtime, tenant, visible_collections)
        }
        VirtualTableKind::TimeseriesWrites => {
            model_views::timeseries_writes_snapshot(runtime, tenant, visible_collections, query)
        }
        VirtualTableKind::Sketches => {
            let mut sketches = catalog_views::sketches_snapshot(runtime);
            runtime.retain_listable(&mut sketches, |sketch| match sketch.get("name") {
                Some(Value::Text(name)) => Some(name.as_ref()),
                _ => None,
            });
            sketches
        }
        VirtualTableKind::Commits => vcs_views::commits_snapshot(runtime, query)?,
        VirtualTableKind::Branches => vcs_views::refs_snapshot(runtime, Some("refs/heads/"))?,
        VirtualTableKind::Tags => vcs_views::refs_snapshot(runtime, Some("refs/tags/"))?,
        VirtualTableKind::Status => vcs_views::status_snapshot(runtime)?,
        VirtualTableKind::Conflicts => vcs_views::conflicts_snapshot(runtime)?,
        VirtualTableKind::Versioned => vcs_views::versioned_snapshot(runtime, visible_collections)?,
    };
    leave_out_row_counts(runtime, virtual_kind, &mut records);
    leave_out_stored_values(runtime, virtual_kind, &mut records);

    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref();
    if !matches!(
        virtual_kind,
        VirtualTableKind::Describe | VirtualTableKind::ShowCreate | VirtualTableKind::ControlEvents
    ) {
        if let Some(filter) = effective_table_filter(query) {
            records.retain(|record| {
                super::join_filter::evaluate_runtime_filter_with_db(
                    Some(db.as_ref()),
                    record,
                    &filter,
                    Some(table_name),
                    table_alias,
                )
            });
        }
    }

    if let Some(steps) = steps {
        return run_steps(runtime, &db, steps, virtual_kind, &records);
    }

    if !control_events && !query.order_by.is_empty() {
        // Issue #769 — cap the materialized sort buffer.
        crate::runtime::materialization_limit::guard(db.as_ref(), "sort", records.len())?;
        super::join_filter::try_sort_records_by_order_by_with_db(
            Some(db.as_ref()),
            &mut records,
            &query.order_by,
            Some(table_name),
            table_alias,
        )?;
    }

    if let Some(offset) = query.offset.filter(|_| !control_events) {
        let offset = offset as usize;
        if offset >= records.len() {
            records.clear();
        } else {
            records.drain(..offset);
        }
    }
    if let Some(limit) = query.limit.filter(|_| !control_events) {
        records.truncate(limit as usize);
    }

    if !whole_rows {
        records = records
            .iter()
            .map(|record| {
                super::join_filter::project_runtime_record_with_db(
                    Some(db.as_ref()),
                    record,
                    &projections,
                    Some(table_name),
                    table_alias,
                    false,
                    false,
                )
            })
            .collect::<crate::RedDBResult<Vec<_>>>()?;
    }

    let columns = if whole_rows {
        virtual_kind
            .columns()
            .iter()
            .map(|name| name.to_string())
            .collect()
    } else {
        super::join_filter::projected_columns(&records, &projections)
    };

    Ok(UnifiedResult {
        columns,
        stats: crate::storage::query::unified::QueryStats {
            rows_scanned: records.len() as u64,
            ..Default::default()
        },
        records,
        pre_serialized_json: None,
    })
}

/// Run `query` on the rows of a list. They are filtered already.
fn run_steps(
    runtime: &RedDBRuntime,
    db: &crate::RedDB,
    query: &TableQuery,
    kind: VirtualTableKind,
    records: &[UnifiedRecord],
) -> RedDBResult<UnifiedResult> {
    super::materialization_limit::guard(db, "system view", records.len())?;
    super::query_budget::charge(u64::try_from(records.len()).unwrap_or(u64::MAX))?;
    let names = kind.columns();
    // The steps work on a copy of the rows.
    let bytes = records
        .iter()
        .flat_map(|record| names.iter().filter_map(move |name| record.get(name)))
        .map(crate::storage::unified::memory_size::value_heap_bytes)
        .fold(
            records.len() * names.len() * std::mem::size_of::<Expr>(),
            usize::saturating_add,
        );
    let _copy = runtime
        .try_reserve_query_buffer_for_result(bytes)
        .ok_or_else(|| {
            let used = runtime.memory_accounting();
            used.record_admission_denied();
            RedDBError::MaterializationLimitExceeded {
                executor: "system view",
                limit: usize::try_from(runtime.memory_budget().resolved_bytes)
                    .unwrap_or(usize::MAX),
                current: usize::try_from(used.total_used_bytes())
                    .unwrap_or(usize::MAX)
                    .saturating_add(1),
            }
        })?;
    let value = |record: &UnifiedRecord, name: &str| {
        Expr::lit(record.get(name).cloned().unwrap_or(Value::Null))
    };
    let query = TableQuery {
        source: Some(TableSource::Values {
            columns: names.iter().map(|name| name.to_string()).collect(),
            rows: records
                .iter()
                .map(|record| names.iter().map(|name| value(record, name)).collect())
                .collect(),
        }),
        alias: Some(query.alias.clone().unwrap_or_else(|| query.table.clone())),
        where_expr: None,
        filter: None,
        ..query.clone()
    };
    let mut result = super::query_exec::execute_runtime_table_query(db, &query, None)?;
    result.stats.rows_scanned = records.len() as u64;
    Ok(result)
}

#[derive(Debug, Clone, Copy)]
enum VirtualTableKind {
    Collections,
    Columns,
    Describe,
    ShowCreate,
    ShowIndexes,
    Indices,
    Policies,
    Stats,
    Subscriptions,
    Retention,
    MaterializedViews,
    QueuePending,
    Queues,
    Streams,
    StreamPartitions,
    StreamGroups,
    Forks,
    AnalyticsMetrics,
    AnalyticsSlos,
    AnalyticsSources,
    SchemaRegistry,
    GovernanceRegistry,
    GovernanceRegistryHistory,
    ManagedPolicies,
    ControlEvents,
    Users,
    ApiKeys,
    ControlCapabilities,
    PolicyActions,
    Tables,
    Documents,
    Kv,
    Vectors,
    Graphs,
    Timeseries,
    Metrics,
    HypertableChunks,
    TimeseriesWrites,
    Sketches,
    Commits,
    Branches,
    Tags,
    Status,
    Conflicts,
    Versioned,
}

impl VirtualTableKind {
    fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Collections => &COLLECTION_COLUMNS,
            Self::Columns => &COLUMN_COLUMNS,
            Self::Describe => &DESCRIBE_COLUMNS,
            Self::ShowCreate => &SHOW_CREATE_COLUMNS,
            Self::ShowIndexes => &SHOW_INDEX_COLUMNS,
            Self::Indices => &INDEX_COLUMNS,
            Self::Policies => &POLICY_COLUMNS,
            Self::Stats => &STATS_COLUMNS,
            Self::Subscriptions => &SUBSCRIPTION_COLUMNS,
            Self::Retention => &RETENTION_COLUMNS,
            Self::MaterializedViews => &MATERIALIZED_VIEW_COLUMNS,
            Self::QueuePending => &QUEUE_PENDING_COLUMNS,
            Self::Queues => &QUEUE_COLUMNS,
            Self::Streams => &STREAM_COLUMNS,
            Self::StreamPartitions => &STREAM_PARTITION_COLUMNS,
            Self::StreamGroups => &STREAM_GROUP_COLUMNS,
            Self::Forks => &FORK_COLUMNS,
            Self::AnalyticsMetrics => &ANALYTICS_METRIC_COLUMNS,
            Self::AnalyticsSlos => &ANALYTICS_SLO_COLUMNS,
            Self::AnalyticsSources => &ANALYTICS_SOURCE_COLUMNS,
            Self::SchemaRegistry => &SCHEMA_REGISTRY_COLUMNS,
            Self::GovernanceRegistry => &GOVERNANCE_REGISTRY_COLUMNS,
            Self::GovernanceRegistryHistory => &GOVERNANCE_REGISTRY_HISTORY_COLUMNS,
            Self::ManagedPolicies => &MANAGED_POLICY_COLUMNS,
            Self::ControlEvents => &CONTROL_EVENT_COLUMNS,
            Self::Users => &USER_COLUMNS,
            Self::ApiKeys => &API_KEY_COLUMNS,
            Self::ControlCapabilities => &CONTROL_CAPABILITY_COLUMNS,
            Self::PolicyActions => &POLICY_ACTION_COLUMNS,
            Self::Tables => &TABLE_COLUMNS,
            Self::Documents => &DOCUMENT_COLUMNS,
            Self::Kv => &KV_COLUMNS,
            Self::Vectors => &VECTOR_COLUMNS,
            Self::Graphs => &GRAPH_COLUMNS,
            Self::Timeseries => &TIMESERIES_COLUMNS,
            Self::Metrics => &METRICS_COLUMNS,
            Self::HypertableChunks => &HYPERTABLE_CHUNK_COLUMNS,
            Self::TimeseriesWrites => &TIMESERIES_WRITES_COLUMNS,
            Self::Sketches => &SKETCH_COLUMNS,
            Self::Commits => &COMMIT_COLUMNS,
            Self::Branches | Self::Tags => &REF_COLUMNS,
            Self::Status => &STATUS_COLUMNS,
            Self::Conflicts => &CONFLICT_COLUMNS,
            Self::Versioned => &VERSIONED_COLUMNS,
        }
    }

    fn public_name(self) -> &'static str {
        match self {
            Self::Collections => COLLECTIONS,
            Self::Columns => COLUMNS,
            Self::Describe => DESCRIBE,
            Self::ShowCreate => SHOW_CREATE,
            Self::ShowIndexes => SHOW_INDEXES,
            Self::Indices => INDICES,
            Self::Policies => POLICIES,
            Self::Stats => STATS,
            Self::Subscriptions => SUBSCRIPTIONS,
            Self::Retention => RETENTION,
            Self::MaterializedViews => MATERIALIZED_VIEWS,
            Self::QueuePending => QUEUE_PENDING,
            Self::Queues => QUEUES,
            Self::Streams => STREAMS,
            Self::StreamPartitions => STREAM_PARTITIONS,
            Self::StreamGroups => STREAM_GROUPS,
            Self::Forks => FORKS,
            Self::AnalyticsMetrics => ANALYTICS_METRICS,
            Self::AnalyticsSlos => ANALYTICS_SLOS,
            Self::AnalyticsSources => ANALYTICS_SOURCES,
            Self::SchemaRegistry => SCHEMA_REGISTRY,
            Self::GovernanceRegistry => GOVERNANCE_REGISTRY,
            Self::GovernanceRegistryHistory => GOVERNANCE_REGISTRY_HISTORY,
            Self::ManagedPolicies => MANAGED_POLICIES,
            Self::ControlEvents => CONTROL_EVENTS,
            Self::Users => USERS,
            Self::ApiKeys => API_KEYS,
            Self::ControlCapabilities => CONTROL_CAPABILITIES,
            Self::PolicyActions => POLICY_ACTIONS,
            Self::Tables => TABLES,
            Self::Documents => DOCUMENTS,
            Self::Kv => KV,
            Self::Vectors => VECTORS,
            Self::Graphs => GRAPHS,
            Self::Timeseries => TIMESERIES,
            Self::Metrics => METRICS,
            Self::HypertableChunks => HYPERTABLE_CHUNKS,
            Self::TimeseriesWrites => TIMESERIES_WRITES,
            Self::Sketches => SKETCHES,
            Self::Commits => COMMITS,
            Self::Branches => BRANCHES,
            Self::Tags => TAGS,
            Self::Status => STATUS,
            Self::Conflicts => CONFLICTS,
            Self::Versioned => VERSIONED,
        }
    }
}

fn virtual_table_kind(name: &str) -> RedDBResult<VirtualTableKind> {
    if name.eq_ignore_ascii_case(COLLECTIONS_INTERNAL) || name.eq_ignore_ascii_case(COLLECTIONS) {
        return Ok(VirtualTableKind::Collections);
    }
    if name.eq_ignore_ascii_case(COLUMNS_INTERNAL) || name.eq_ignore_ascii_case(COLUMNS) {
        return Ok(VirtualTableKind::Columns);
    }
    if name.eq_ignore_ascii_case(DESCRIBE_INTERNAL) || name.eq_ignore_ascii_case(DESCRIBE) {
        return Ok(VirtualTableKind::Describe);
    }
    if name.eq_ignore_ascii_case(SHOW_CREATE_INTERNAL) || name.eq_ignore_ascii_case(SHOW_CREATE) {
        return Ok(VirtualTableKind::ShowCreate);
    }
    if name.eq_ignore_ascii_case(SHOW_INDEXES_INTERNAL) || name.eq_ignore_ascii_case(SHOW_INDEXES) {
        return Ok(VirtualTableKind::ShowIndexes);
    }
    if name.eq_ignore_ascii_case(INDICES_INTERNAL) || name.eq_ignore_ascii_case(INDICES) {
        return Ok(VirtualTableKind::Indices);
    }
    if name.eq_ignore_ascii_case(POLICIES_INTERNAL) || name.eq_ignore_ascii_case(POLICIES) {
        return Ok(VirtualTableKind::Policies);
    }
    if name.eq_ignore_ascii_case(STATS_INTERNAL) || name.eq_ignore_ascii_case(STATS) {
        return Ok(VirtualTableKind::Stats);
    }
    if name.eq_ignore_ascii_case(SUBSCRIPTIONS_INTERNAL) || name.eq_ignore_ascii_case(SUBSCRIPTIONS)
    {
        return Ok(VirtualTableKind::Subscriptions);
    }
    if name.eq_ignore_ascii_case(RETENTION_INTERNAL) || name.eq_ignore_ascii_case(RETENTION) {
        return Ok(VirtualTableKind::Retention);
    }
    if name.eq_ignore_ascii_case(MATERIALIZED_VIEWS_INTERNAL)
        || name.eq_ignore_ascii_case(MATERIALIZED_VIEWS)
    {
        return Ok(VirtualTableKind::MaterializedViews);
    }
    if name.eq_ignore_ascii_case(QUEUE_PENDING_INTERNAL) || name.eq_ignore_ascii_case(QUEUE_PENDING)
    {
        return Ok(VirtualTableKind::QueuePending);
    }
    if name.eq_ignore_ascii_case(QUEUES_INTERNAL) || name.eq_ignore_ascii_case(QUEUES) {
        return Ok(VirtualTableKind::Queues);
    }
    if name.eq_ignore_ascii_case(STREAMS_INTERNAL) || name.eq_ignore_ascii_case(STREAMS) {
        return Ok(VirtualTableKind::Streams);
    }
    if name.eq_ignore_ascii_case(STREAM_PARTITIONS_INTERNAL)
        || name.eq_ignore_ascii_case(STREAM_PARTITIONS)
    {
        return Ok(VirtualTableKind::StreamPartitions);
    }
    if name.eq_ignore_ascii_case(STREAM_GROUPS_INTERNAL)
        || name.eq_ignore_ascii_case(STREAM_GROUPS)
    {
        return Ok(VirtualTableKind::StreamGroups);
    }
    if name.eq_ignore_ascii_case(FORKS_INTERNAL) || name.eq_ignore_ascii_case(FORKS) {
        return Ok(VirtualTableKind::Forks);
    }
    if name.eq_ignore_ascii_case(ANALYTICS_METRICS_INTERNAL)
        || name.eq_ignore_ascii_case(ANALYTICS_METRICS)
    {
        return Ok(VirtualTableKind::AnalyticsMetrics);
    }
    if name.eq_ignore_ascii_case(ANALYTICS_SLOS_INTERNAL)
        || name.eq_ignore_ascii_case(ANALYTICS_SLOS)
    {
        return Ok(VirtualTableKind::AnalyticsSlos);
    }
    if name.eq_ignore_ascii_case(ANALYTICS_SOURCES_INTERNAL)
        || name.eq_ignore_ascii_case(ANALYTICS_SOURCES)
    {
        return Ok(VirtualTableKind::AnalyticsSources);
    }
    if name.eq_ignore_ascii_case(SCHEMA_REGISTRY_INTERNAL)
        || name.eq_ignore_ascii_case(SCHEMA_REGISTRY)
    {
        return Ok(VirtualTableKind::SchemaRegistry);
    }
    if name.eq_ignore_ascii_case(GOVERNANCE_REGISTRY_INTERNAL)
        || name.eq_ignore_ascii_case(GOVERNANCE_REGISTRY)
    {
        return Ok(VirtualTableKind::GovernanceRegistry);
    }
    if name.eq_ignore_ascii_case(GOVERNANCE_REGISTRY_HISTORY_INTERNAL)
        || name.eq_ignore_ascii_case(GOVERNANCE_REGISTRY_HISTORY)
    {
        return Ok(VirtualTableKind::GovernanceRegistryHistory);
    }
    if name.eq_ignore_ascii_case(MANAGED_POLICIES_INTERNAL)
        || name.eq_ignore_ascii_case(MANAGED_POLICIES)
    {
        return Ok(VirtualTableKind::ManagedPolicies);
    }
    if name.eq_ignore_ascii_case(CONTROL_EVENTS_INTERNAL)
        || name.eq_ignore_ascii_case(CONTROL_EVENTS)
    {
        return Ok(VirtualTableKind::ControlEvents);
    }
    if name.eq_ignore_ascii_case(USERS_INTERNAL) || name.eq_ignore_ascii_case(USERS) {
        return Ok(VirtualTableKind::Users);
    }
    if name.eq_ignore_ascii_case(API_KEYS_INTERNAL) || name.eq_ignore_ascii_case(API_KEYS) {
        return Ok(VirtualTableKind::ApiKeys);
    }
    if name.eq_ignore_ascii_case(CONTROL_CAPABILITIES_INTERNAL)
        || name.eq_ignore_ascii_case(CONTROL_CAPABILITIES)
    {
        return Ok(VirtualTableKind::ControlCapabilities);
    }
    if name.eq_ignore_ascii_case(POLICY_ACTIONS_INTERNAL)
        || name.eq_ignore_ascii_case(POLICY_ACTIONS)
    {
        return Ok(VirtualTableKind::PolicyActions);
    }
    if name.eq_ignore_ascii_case(TABLES_INTERNAL) || name.eq_ignore_ascii_case(TABLES) {
        return Ok(VirtualTableKind::Tables);
    }
    if name.eq_ignore_ascii_case(DOCUMENTS_INTERNAL) || name.eq_ignore_ascii_case(DOCUMENTS) {
        return Ok(VirtualTableKind::Documents);
    }
    if name.eq_ignore_ascii_case(KV_INTERNAL) || name.eq_ignore_ascii_case(KV) {
        return Ok(VirtualTableKind::Kv);
    }
    if name.eq_ignore_ascii_case(VECTORS_INTERNAL) || name.eq_ignore_ascii_case(VECTORS) {
        return Ok(VirtualTableKind::Vectors);
    }
    if name.eq_ignore_ascii_case(GRAPHS_INTERNAL) || name.eq_ignore_ascii_case(GRAPHS) {
        return Ok(VirtualTableKind::Graphs);
    }
    if name.eq_ignore_ascii_case(TIMESERIES_INTERNAL) || name.eq_ignore_ascii_case(TIMESERIES) {
        return Ok(VirtualTableKind::Timeseries);
    }
    if name.eq_ignore_ascii_case(METRICS_INTERNAL) || name.eq_ignore_ascii_case(METRICS) {
        return Ok(VirtualTableKind::Metrics);
    }
    if name.eq_ignore_ascii_case(HYPERTABLE_CHUNKS_INTERNAL)
        || name.eq_ignore_ascii_case(HYPERTABLE_CHUNKS)
    {
        return Ok(VirtualTableKind::HypertableChunks);
    }
    if name.eq_ignore_ascii_case(TIMESERIES_WRITES_INTERNAL)
        || name.eq_ignore_ascii_case(TIMESERIES_WRITES)
    {
        return Ok(VirtualTableKind::TimeseriesWrites);
    }
    if name.eq_ignore_ascii_case(SKETCHES_INTERNAL) || name.eq_ignore_ascii_case(SKETCHES) {
        return Ok(VirtualTableKind::Sketches);
    }
    if name.eq_ignore_ascii_case(COMMITS_INTERNAL) || name.eq_ignore_ascii_case(COMMITS) {
        return Ok(VirtualTableKind::Commits);
    }
    if name.eq_ignore_ascii_case(BRANCHES_INTERNAL) || name.eq_ignore_ascii_case(BRANCHES) {
        return Ok(VirtualTableKind::Branches);
    }
    if name.eq_ignore_ascii_case(TAGS_INTERNAL) || name.eq_ignore_ascii_case(TAGS) {
        return Ok(VirtualTableKind::Tags);
    }
    if name.eq_ignore_ascii_case(STATUS_INTERNAL) || name.eq_ignore_ascii_case(STATUS) {
        return Ok(VirtualTableKind::Status);
    }
    if name.eq_ignore_ascii_case(CONFLICTS_INTERNAL) || name.eq_ignore_ascii_case(CONFLICTS) {
        return Ok(VirtualTableKind::Conflicts);
    }
    if name.eq_ignore_ascii_case(VERSIONED_INTERNAL) || name.eq_ignore_ascii_case(VERSIONED) {
        return Ok(VirtualTableKind::Versioned);
    }
    Err(RedDBError::Query(format!(
        "unknown system schema relation `{name}`"
    )))
}

mod catalog_views;
mod control_event_reads;
#[cfg(test)]
mod denied_objects_tests;
mod governance_views;
pub(crate) use governance_views::render_filter_for_catalog;
mod helpers;
pub(in crate::runtime) use helpers::{collection_creator, creator_key, CREATOR_KEYS};
pub(crate) use helpers::{set_collection_tenant, tenant_of_new_collection};
mod model_views;
mod ops_views;
mod vcs_views;

use helpers::*;

#[cfg(test)]
#[path = "aggregates_tests.rs"]
mod aggregates_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_that_ends_in_red_is_not_the_system_schema() {
        for write in [
            "UPDATE shared SET n = shared.n + 1",
            "DELETE FROM Shared WHERE SHARED.n = 1",
            "INSERT INTO shared (n) SELECT _red.n FROM _red",
            "UPDATE t SET n = db2red.n",
            "UPDATE t SET n = \u{e9}red.n",
            "UPDATE t SET n = 'red.x'",
            "TRUNCATE TABLE shared",
        ] {
            assert!(!is_system_schema_write(write), "{write}");
        }
        for write in [
            "UPDATE red.config SET n = 1",
            "UPDATE RED.config SET n = 1",
            "UPDATE\u{a0}red.config SET n = 1",
            "DELETE FROM red.collections",
            "TRUNCATE TABLE red.stats",
            "INSERT INTO shared (n) SELECT shared.n FROM shared, red.stats",
            "INSERT INTO shared (n) SELECT n FROM (red.stats)",
            "UPDATE shared SET n = 1red.x",
            "UPDATE shared SET n = $1red.x",
            "INSERT INTO x.red.y (n) VALUES (1)",
        ] {
            assert!(is_system_schema_write(write), "{write}");
        }
    }

    #[test]
    fn collection_columns_includes_queue_mode() {
        assert!(COLLECTION_COLUMNS.contains(&"profile"));
        assert!(COLLECTION_COLUMNS.contains(&"traits"));
        assert!(COLLECTION_COLUMNS.contains(&"queue_mode"));
        // Two timeseries session columns were added by #576 slice 1.
        assert!(COLLECTION_COLUMNS.contains(&"session_key"));
        assert!(COLLECTION_COLUMNS.contains(&"session_gap_ms"));
        assert_eq!(COLLECTION_COLUMNS.len(), 19);
    }

    #[test]
    fn subscription_columns_match_status_contract() {
        assert_eq!(
            SUBSCRIPTION_COLUMNS,
            [
                "name",
                "collection",
                "target_queue",
                "mode",
                "ops_filter",
                "where_filter",
                "redact_fields",
                "enabled",
                "outbox_lag_ms",
                "dlq_count",
                "created_at",
                "filter_error",
            ]
        );
    }

    #[test]
    fn b147f_virtual_names_match_full_rewriter_at_every_offset() {
        for marker in [
            "red.", "Red.", "rEd.", "reD.", "REd.", "ReD.", "rED.", "RED.",
        ] {
            for offset in 0..=64 {
                let sql = format!("{}{marker}collections", " ".repeat(offset));
                let full = rewrite_virtual_names_full(&sql);
                assert!(full.is_some());
                assert_eq!(rewrite_virtual_names(&sql), full, "{sql:?}");
            }
            for template in [
                "@",
                "@config",
                "SELECT '@tables', '@config' FROM @tables",
                r#"SELECT "@columns" FROM "@collections""#,
                "SELECT 'it''s @tables' FROM @timeseries_writes",
                "WITH c AS (SELECT * FROM @collections) SELECT * FROM c",
                "SELECT name FROM @indices WHERE name IN (SELECT name FROM @tables)",
                "SELECT \u{3bb}.\u{3b1}, t.x FROM t JOIN @registry_history ON t.x = 1",
                "SELECT *@tables_suffix, shared.tables, @tables.n FROM @config",
                "/* @tables */ SELECT 1 -- @columns",
            ] {
                let sql = template.replace('@', marker);
                assert_eq!(
                    rewrite_virtual_names(&sql),
                    rewrite_virtual_names_full(&sql),
                    "{sql:?}"
                );
            }
        }
        for sql in [
            "",
            ".",
            "\u{e9}.",
            "\u{1f980}.x",
            "re.",
            "red",
            "SELECT t.id FROM t",
            "INSERT INTO t VALUES (1.25) ON CONFLICT DO NOTHING",
        ] {
            assert_eq!(
                rewrite_virtual_names(sql),
                rewrite_virtual_names_full(sql),
                "{sql:?}"
            );
        }
    }

    #[test]
    fn b147f_prefix_filter_defers_ambiguous_input() {
        for keyword in [b"CREATE".as_slice(), b"SHOW".as_slice()] {
            for sql in [
                "/* note */ CREATE RANKING r",
                "-- note\nSHOW RANKINGS",
                " /*",
                "\u{e9}",
                "(SELECT 1)",
                "",
            ] {
                assert!(may_start_with_keyword(sql, keyword), "{sql:?}");
            }
            for sql in [
                "SELECT * FROM t",
                "\nINSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
                "UPDATE t SET a=1",
            ] {
                assert!(!may_start_with_keyword(sql, keyword), "{sql:?}");
            }
        }
    }

    #[test]
    fn rewrite_skips_quoted_literals() {
        let rewritten =
            rewrite_virtual_names("SELECT 'red.collections' AS x FROM red.collections").unwrap();
        assert_eq!(
            rewritten,
            "SELECT 'red.collections' AS x FROM __red_schema_collections"
        );
    }

    #[test]
    fn rewrite_handles_multiple_virtual_tables() {
        let rewritten = rewrite_virtual_names(
            "SELECT * FROM red.indices WHERE collection IN (SELECT name FROM red.collections)",
        )
        .unwrap();
        assert_eq!(
            rewritten,
            "SELECT * FROM __red_schema_indices WHERE collection IN (SELECT name FROM __red_schema_collections)"
        );
    }

    // Issue #745 — typed `red.tables` / `red.documents` / `red.kv`
    // each rewrite to their own dedicated internal identifier so the
    // model-shaped projections do not collide with `red.collections`.
    #[test]
    fn rewrite_handles_typed_model_relations() {
        let tables = rewrite_virtual_names("SELECT * FROM red.tables").expect("tables");
        assert_eq!(tables, "SELECT * FROM __red_schema_tables");
        let documents = rewrite_virtual_names("SELECT * FROM red.documents").expect("documents");
        assert_eq!(documents, "SELECT * FROM __red_schema_documents");
        let kv = rewrite_virtual_names("SELECT * FROM red.kv").expect("kv");
        assert_eq!(kv, "SELECT * FROM __red_schema_kv");
    }

    // Issue #746 — typed `red.vectors` / `red.graphs` join the trio
    // from #745 with the same public→internal rewrite contract.
    #[test]
    fn rewrite_handles_typed_vector_and_graph_relations() {
        let vectors = rewrite_virtual_names("SELECT * FROM red.vectors").expect("vectors");
        assert_eq!(vectors, "SELECT * FROM __red_schema_vectors");
        let graphs = rewrite_virtual_names("SELECT * FROM red.graphs").expect("graphs");
        assert_eq!(graphs, "SELECT * FROM __red_schema_graphs");
    }

    #[test]
    fn rewrite_leaves_canonical_backing_collections_unchanged() {
        assert_eq!(
            rewrite_virtual_names("SELECT * FROM red.timeseries.meta"),
            None
        );
        assert_eq!(
            rewrite_virtual_names("SELECT * FROM red.timeseries.series"),
            None
        );
        assert_eq!(rewrite_virtual_names("SELECT * FROM red.queue.meta"), None);
        assert_eq!(
            rewrite_virtual_names("SELECT * FROM red.sketches.state"),
            None
        );
        assert_eq!(
            rewrite_virtual_names("SELECT * FROM red.sketches").as_deref(),
            Some("SELECT * FROM __red_schema_sketches")
        );
    }

    #[test]
    fn rewrite_handles_red_subscriptions() {
        let rewritten = rewrite_virtual_names("SELECT * FROM red.subscriptions").unwrap();
        assert_eq!(rewritten, "SELECT * FROM __red_schema_subscriptions");
    }

    // Issue #709 — `red.policy.actions` is a new sibling of
    // `red.policies` and must rewrite to its own internal name even
    // though the public name shares the `red.po` prefix.
    #[test]
    fn rewrite_handles_red_policy_actions_and_red_policies_independently() {
        let actions =
            rewrite_virtual_names("SELECT * FROM red.policy.actions").expect("policy.actions");
        assert_eq!(actions, "SELECT * FROM __red_schema_policy_actions");
        let policies = rewrite_virtual_names("SELECT * FROM red.policies").expect("policies");
        assert_eq!(policies, "SELECT * FROM __red_schema_policies");
    }

    // Issue #709 — Active rows surface NULL for the deprecation
    // columns and Deprecated rows surface the replacement +
    // since_version pair. The snapshot encoder is the single source
    // of truth shared by the SQL virtual table and the HTTP
    // introspection surface; both contracts pivot on this shape.
    #[test]
    fn policy_actions_snapshot_encodes_lifecycle_columns() {
        use reddb_types::Value;
        let rows = super::governance_views::policy_actions_snapshot();
        assert_eq!(rows.len(), crate::auth::action_catalog::ACTIONS.len());

        let active = rows
            .iter()
            .find(|row| row.get("name") == Some(&Value::text("policy:put")))
            .expect("policy:put row");
        assert_eq!(active.get("category"), Some(&Value::text("policy")));
        assert_eq!(active.get("lifecycle_state"), Some(&Value::text("active")));
        assert_eq!(active.get("replacement"), Some(&Value::Null));
        assert_eq!(active.get("since_version"), Some(&Value::Null));
        assert!(matches!(
            active.get("gates_description"),
            Some(Value::Text(_))
        ));

        let deprecated = rows
            .iter()
            .find(|row| row.get("name") == Some(&Value::text("vault:unseal_history")))
            .expect("vault:unseal_history row");
        assert_eq!(
            deprecated.get("lifecycle_state"),
            Some(&Value::text("deprecated"))
        );
        assert_eq!(
            deprecated.get("replacement"),
            Some(&Value::text("vault:reveal_history"))
        );
        assert_eq!(deprecated.get("since_version"), Some(&Value::text("0.5.0")));
    }
}
