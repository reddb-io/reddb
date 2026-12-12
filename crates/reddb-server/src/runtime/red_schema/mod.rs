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
use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter, PolicyAction, UnaryOp};
use reddb_rql::sql_lowering::{effective_table_filter, effective_table_projections};
use reddb_types::DataType;

pub(super) const READ_ONLY_ERROR: &str = "system schema is read-only";

struct VirtualTableSpec {
    kind: VirtualTableKind,
    public: &'static str,
    internal: &'static str,
    columns: &'static [&'static str],
}

macro_rules! define_virtual_tables {
    ($( $variant:ident => ($public:expr, $internal:expr, [$($col:expr),* $(,)?]) ),+ $(,)?) => {
        #[derive(Debug, Clone, Copy)]
        pub(super) enum VirtualTableKind {
            $( $variant, )+
        }

        // Order matters for `rewrite_virtual_names`: longer prefixes such as
        // `red.policy.actions`, `red.registry_history`, `red.timeseries_writes`,
        // and `red.hypertable_chunks` precede shorter shared prefixes.
        const VIRTUAL_TABLES: &[VirtualTableSpec] = &[
            $(
                VirtualTableSpec {
                    kind: VirtualTableKind::$variant,
                    public: $public,
                    internal: $internal,
                    columns: &[$($col),*],
                },
            )+
        ];

        impl VirtualTableKind {
            pub(super) fn columns(self) -> &'static [&'static str] {
                match self {
                    $( Self::$variant => &[$($col),*], )+
                }
            }

            pub(super) fn public_name(self) -> &'static str {
                match self {
                    $( Self::$variant => $public, )+
                }
            }
        }
    };
}

define_virtual_tables! {
    Collections => ("red.collections", "__red_schema_collections", [
        "name", "model", "schema_mode", "entities", "segments", "indices", "in_memory_bytes",
        "on_disk_bytes", "internal", "tenant_id", "queue_mode", "dimension", "metric",
        "session_key", "session_gap_ms", "description", "description_generated",
    ]),
    Columns => ("red.columns", "__red_schema_columns", [
        "collection", "name", "type", "nullable", "default_value", "is_primary_key",
        "is_unique", "description", "description_generated",
    ]),
    Describe => ("red.describe", "__red_schema_describe", [
        "name", "type", "nullable", "default", "indexed",
    ]),
    ShowCreate => ("red.show_create", "__red_schema_show_create", ["ddl"]),
    ShowIndexes => ("red.show_indexes", "__red_schema_show_indexes", [
        "name", "table", "columns", "kind", "unique", "entries_indexed",
    ]),
    Indices => ("red.indices", "__red_schema_indices", [
        "collection", "name", "kind", "declared", "operational", "enabled",
        "build_state", "in_sync", "queryable", "requires_rebuild",
    ]),
    PolicyActions => ("red.policy.actions", "__red_schema_policy_actions", [
        "name", "category", "lifecycle_state", "replacement", "since_version", "gates_description",
    ]),
    Policies => ("red.policies", "__red_schema_policies", [
        "name", "collection", "kind", "effect", "actions", "principals", "predicate", "enabled",
    ]),
    Stats => ("red.stats", "__red_schema_stats", [
        "collection", "entity", "metric", "value",
    ]),
    Subscriptions => ("red.subscriptions", "__red_schema_subscriptions", [
        "name", "collection", "target_queue", "mode", "ops_filter", "where_filter",
        "redact_fields", "enabled", "outbox_lag_ms", "dlq_count", "created_at",
    ]),
    Retention => ("red.retention", "__red_schema_retention", [
        "name", "retention_duration", "oldest_row_ts", "expired_row_count_estimate",
        "last_sweep_at", "rows_swept_total", "segments_retired_total",
        "current_rows_pending_sweep_estimate", "ttl_rows_swept_total",
        "ttl_pending_sweep_estimate", "ttl_last_sweep_duration_ms",
    ]),
    MaterializedViews => ("red.materialized_views", "__red_schema_materialized_views", [
        "name", "query_text", "refresh_every_ms", "last_refresh_at",
        "last_refresh_duration_ms", "last_error", "current_row_count",
    ]),
    QueuePending => ("red.queue_pending", "__red_schema_queue_pending", [
        "queue", "group", "message_id", "delivery_id", "key", "attempts",
        "lock_deadline", "locked_by",
    ]),
    Queues => ("red.queues", "__red_schema_queues", [
        "name", "mode", "depth", "total_pending", "oldest_pending_age",
        "dlq_target", "attention", "internal",
    ]),
    Forks => ("red.forks", "__red_schema_forks", [
        "name", "parent_store", "fork_lsn", "hydration_state",
        "collections_total", "shared_by_reference", "hydrating", "hydrated",
    ]),
    AnalyticsMetrics => ("red.analytics.metrics", "__red_schema_analytics_metrics", [
        "path", "kind", "role", "created_at", "source", "query", "window_ms", "time_field",
    ]),
    AnalyticsSlos => ("red.analytics.slos", "__red_schema_analytics_slos", [
        "path", "metric", "target", "window_ms", "created_at",
    ]),
    AnalyticsSources => ("red.analytics.sources", "__red_schema_analytics_sources", [
        "name", "collection", "time_field", "event_field", "actor_field",
        "session_field", "properties_field", "created_at",
    ]),
    SchemaRegistry => ("red.schema_registry", "__red_schema_schema_registry", [
        "event_name", "version", "schema_json", "registered_at",
    ]),
    GovernanceRegistryHistory => ("red.registry_history", "__red_schema_registry_history", [
        "id", "version", "resource_type", "schema", "mutability", "sensitivity", "managed",
        "required_action", "required_resource", "evidence_requirement", "updated_by",
        "updated_at", "superseded_by", "superseded_at", "change_reason",
    ]),
    GovernanceRegistry => ("red.registry", "__red_schema_registry", [
        "id", "version", "resource_type", "schema", "mutability", "sensitivity", "managed",
        "required_action", "required_resource", "evidence_requirement", "updated_by", "updated_at",
    ]),
    ManagedPolicies => ("red.managed_policies", "__red_schema_managed_policies", [
        "policy_id", "registry_id", "version", "schema", "required_action",
        "required_resource", "evidence_requirement", "updated_by", "updated_at",
    ]),
    ControlEvents => ("red.control_events", "__red_schema_control_events", [
        "id", "ts", "kind", "outcome", "actor_kind", "actor_user_id", "scope", "action",
        "resource", "reason", "matched_policy_id", "request_id", "trace_id", "fields_json",
    ]),
    Users => ("red.users", "__red_schema_users", [
        "username", "tenant_id", "role", "enabled", "created_at", "updated_at", "api_key_count",
    ]),
    ApiKeys => ("red.api_keys", "__red_schema_api_keys", [
        "owner", "tenant_id", "name", "role", "created_at", "key_fingerprint",
    ]),
    ControlCapabilities => ("red.control_capabilities", "__red_schema_control_capabilities", [
        "action", "resource_kind", "scope", "description",
    ]),
    Tables => ("red.tables", "__red_schema_tables", [
        "name", "schema_mode", "row_count", "column_count", "index_count",
        "has_primary_key", "in_memory_bytes", "on_disk_bytes", "tenant_id", "internal",
    ]),
    Documents => ("red.documents", "__red_schema_documents", [
        "name", "schema_mode", "document_count", "inferred_field_count",
        "supports_json_path", "in_memory_bytes", "on_disk_bytes", "internal",
    ]),
    Kv => ("red.kv", "__red_schema_kv", [
        "name", "entries", "key_type", "value_type", "supports_prefix_scan",
        "in_memory_bytes", "on_disk_bytes", "internal",
    ]),
    Vectors => ("red.vectors", "__red_schema_vectors", [
        "name", "dimensions", "metric", "vector_count", "search_capable",
        "artifact_state", "in_memory_bytes", "on_disk_bytes", "tenant_id", "internal",
    ]),
    Graphs => ("red.graphs", "__red_schema_graphs", [
        "name", "node_count", "edge_count", "node_labels", "edge_labels",
        "supports_viewport", "supports_algorithms", "in_memory_bytes", "on_disk_bytes", "internal",
    ]),
    TimeseriesWrites => ("red.timeseries_writes", "__red_schema_timeseries_writes", [
        "collection", "bucket_size_ms", "bucket_start_ms", "events_count", "writes_count",
    ]),
    HypertableChunks => ("red.hypertable_chunks", "__red_schema_hypertable_chunks", [
        "hypertable", "chunk_start_ms", "chunk_end_ms", "row_count", "min_ts_ms", "max_ts_ms",
        "sealed", "ttl_override_ms", "effective_ttl_ms", "expiry_ms", "is_expired", "tenant_id",
    ]),
    Timeseries => ("red.timeseries", "__red_schema_timeseries", [
        "name", "schema_mode", "is_hypertable", "time_column", "chunk_interval_ms", "chunk_count",
        "retention_ms", "session_key", "session_gap_ms", "row_count", "oldest_ts_ms",
        "newest_ts_ms", "in_memory_bytes", "on_disk_bytes", "tenant_id", "internal",
        "downsample_policies", "continuous_aggregate_count", "continuous_aggregate_names",
        "last_sweep_ms",
    ]),
    Metrics => ("red.metrics", "__red_schema_metrics", [
        "path", "kind", "role", "labels", "unit", "retention_ms",
        "supports_prometheus_query", "created_at_ms",
    ]),
    Commits => ("red.commits", "__red_schema_commits", [
        "hash", "root_xid", "parents", "height", "author_name", "author_email",
        "committer_name", "committer_email", "message", "timestamp_ms", "signature",
    ]),
    Branches => ("red.branches", "__red_schema_branches", [
        "name", "kind", "target", "protected",
    ]),
    Tags => ("red.tags", "__red_schema_tags", [
        "name", "kind", "target", "protected",
    ]),
    Status => ("red.status", "__red_schema_status", [
        "connection_id", "head_ref", "head_commit", "detached", "staged_changes",
        "working_changes", "unresolved_conflicts", "merge_state_id",
        "isolation_level", "effective_isolation_level",
    ]),
    Conflicts => ("red.conflicts", "__red_schema_conflicts", [
        "id", "collection", "entity_id", "base", "ours", "theirs",
        "conflicting_paths", "merge_state_id",
    ]),
    Versioned => ("red.versioned", "__red_schema_versioned", [
        "collection", "versioned",
    ]),
}

pub(super) fn rewrite_virtual_names(query: &str) -> Option<String> {
    let mut rewritten = query.to_string();
    let mut changed = false;

    for spec in VIRTUAL_TABLES {
        if let Some(next) =
            replace_case_insensitive_outside_quotes(&rewritten, spec.public, spec.internal)
        {
            rewritten = next;
            changed = true;
        }
    }

    changed.then_some(rewritten)
}

pub(super) fn references_system_schema(query: &str) -> bool {
    contains_case_insensitive_outside_quotes(query, "red.")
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
        || contains_case_insensitive_outside_quotes(query, "red.stats")
        || contains_case_insensitive_outside_quotes(query, "__red_schema_stats")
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
    virtual_table_kind(table).is_ok()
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

    let caller_is_admin = frame.identity().is_some_and(|(_, role)| role.can_admin())
        || (frame.identity().is_none() && frame.effective_scope().is_none());
    if !caller_is_admin && frame.effective_scope().is_none() {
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
    let mut _event_snapshot = None;
    let control_events = matches!(virtual_kind, VirtualTableKind::ControlEvents);
    let mut records = match virtual_kind {
        VirtualTableKind::Collections => {
            catalog_views::collections_snapshot(runtime, tenant, visible_collections, query)?
        }
        VirtualTableKind::Columns => {
            catalog_views::columns_snapshot(runtime, frame, visible_collections)?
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
        VirtualTableKind::MaterializedViews => ops_views::materialized_views_snapshot(runtime),
        VirtualTableKind::QueuePending => {
            ops_views::queue_pending_snapshot(runtime, visible_collections)?
        }
        VirtualTableKind::Queues => {
            ops_views::queues_snapshot(runtime, tenant, visible_collections)?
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
        VirtualTableKind::Commits => vcs_views::commits_snapshot(runtime, query)?,
        VirtualTableKind::Branches => vcs_views::refs_snapshot(runtime, Some("refs/heads/"))?,
        VirtualTableKind::Tags => vcs_views::refs_snapshot(runtime, Some("refs/tags/"))?,
        VirtualTableKind::Status => vcs_views::status_snapshot(runtime)?,
        VirtualTableKind::Conflicts => vcs_views::conflicts_snapshot(runtime)?,
        VirtualTableKind::Versioned => vcs_views::versioned_snapshot(runtime, visible_collections)?,
    };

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

    let projections = effective_table_projections(query);
    if !projections.is_empty()
        && !projections
            .iter()
            .any(|projection| matches!(projection, Projection::All))
    {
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

    let columns = if projections.is_empty()
        || projections
            .iter()
            .any(|projection| matches!(projection, Projection::All))
    {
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

fn virtual_table_kind(name: &str) -> RedDBResult<VirtualTableKind> {
    VIRTUAL_TABLES
        .iter()
        .find(|spec| {
            name.eq_ignore_ascii_case(spec.internal) || name.eq_ignore_ascii_case(spec.public)
        })
        .map(|spec| spec.kind)
        .ok_or_else(|| RedDBError::Query(format!("unknown system schema relation `{name}`")))
}

mod catalog_views;
mod control_event_reads;
mod governance_views;
pub(crate) use governance_views::render_filter_for_catalog;
mod helpers;
mod model_views;
mod ops_views;
mod vcs_views;

use helpers::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_columns_includes_queue_mode() {
        let cols = VirtualTableKind::Collections.columns();
        assert!(cols.contains(&"queue_mode"));
        assert!(cols.contains(&"session_key"));
        assert!(cols.contains(&"session_gap_ms"));
        assert_eq!(cols.len(), 17);
    }

    #[test]
    fn subscription_columns_match_status_contract() {
        assert_eq!(
            VirtualTableKind::Subscriptions.columns(),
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
            ]
        );
    }

    #[test]
    fn rewrite_virtual_names_matrix() {
        for (sql, expected) in [
            (
                "SELECT 'red.collections' AS x FROM red.collections",
                Some("SELECT 'red.collections' AS x FROM __red_schema_collections"),
            ),
            (
                "SELECT * FROM red.indices WHERE collection IN (SELECT name FROM red.collections)",
                Some("SELECT * FROM __red_schema_indices WHERE collection IN (SELECT name FROM __red_schema_collections)"),
            ),
            ("SELECT * FROM red.tables", Some("SELECT * FROM __red_schema_tables")),
            ("SELECT * FROM red.documents", Some("SELECT * FROM __red_schema_documents")),
            ("SELECT * FROM red.kv", Some("SELECT * FROM __red_schema_kv")),
            ("SELECT * FROM red.vectors", Some("SELECT * FROM __red_schema_vectors")),
            ("SELECT * FROM red.graphs", Some("SELECT * FROM __red_schema_graphs")),
            ("SELECT * FROM red.subscriptions", Some("SELECT * FROM __red_schema_subscriptions")),
            ("SELECT * FROM red.policy.actions", Some("SELECT * FROM __red_schema_policy_actions")),
            ("SELECT * FROM red.policies", Some("SELECT * FROM __red_schema_policies")),
            ("SELECT * FROM red.timeseries.meta", None),
            ("SELECT * FROM red.timeseries.series", None),
            ("SELECT * FROM red.queue.meta", None),
        ] {
            assert_eq!(rewrite_virtual_names(sql).as_deref(), expected, "{sql}");
        }
    }

    #[test]
    fn policy_actions_snapshot_encodes_lifecycle_columns() {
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
