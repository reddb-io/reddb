//! Architectural port traits and hook registries owned by the embedded runtime core.
//!
//! Server-only modules (`cluster`, `ec`, `auth::browser_token`, `wire`, `replication::reconnect`)
//! implement these ports from the upper server layer (`crate::server_ports`), keeping the runtime
//! core free of upward imports into server-only crates and modules.

use std::any::Any;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use reddb_rql::ast::{InsertQuery, PartitionSpec, PlacementOptionsSpec, QueryExpr};
use reddb_types::Value;

use crate::api::{RedDBError, RedDBResult};
use crate::replication::cdc::{ChangeRecord, RangeAuthority};
use crate::replication::CommitPolicy;
use crate::runtime::write_gate::CooperativeHandoffOutcome;
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::unified::store::{BootConfigSnapshot, DenseCheckpointRows};
use crate::storage::unified::{EntityId, UnifiedEntity, UnifiedStore};

pub(crate) type ConnectionPeerResolver = fn() -> Option<IpAddr>;

static CONNECTION_PEER_RESOLVER: OnceLock<ConnectionPeerResolver> = OnceLock::new();

pub(crate) fn register_connection_peer_resolver(resolver: ConnectionPeerResolver) {
    let _ = CONNECTION_PEER_RESOLVER.set(resolver);
}

#[inline]
pub(crate) fn resolve_ingress_peer_ip() -> Option<IpAddr> {
    CONNECTION_PEER_RESOLVER
        .get()
        .and_then(|resolver| resolver())
}

pub(crate) trait ClusterExecHooks: Send + Sync {
    fn in_cluster_local_exec(&self) -> bool;
    fn is_scatter_read_scoped(&self, table: &str) -> bool;
    fn reset_scatter_read_attempt(&self, table: &str);
    fn scatter_read_accepts_entity(
        &self,
        table: &str,
        entity: &UnifiedEntity,
        fallback_schema: Option<&[String]>,
    ) -> bool;
    fn mark_scatter_read_enforced(&self, table: &str);
    fn record_scatter_read_hash_probe(&self, table: &str);
    fn record_scatter_read_sorted_probe(&self, table: &str);
    fn is_range_write_scoped(&self, table: &str) -> bool;
    fn filter_range_write_targets(
        &self,
        store: &UnifiedStore,
        table: &str,
        ids: Vec<EntityId>,
    ) -> RedDBResult<Vec<EntityId>>;
    fn record_skipped_row(&self, query: &InsertQuery, id: EntityId);
    fn capture_insert_ids(&self, query: &InsertQuery) -> bool;
    fn record_insert_ids(&self, ids: &mut dyn Iterator<Item = EntityId>);
    fn value_to_shard_key_bytes(&self, value: &Value) -> Vec<u8>;
    fn validate_alter_placement(&self, options: &PlacementOptionsSpec) -> RedDBResult<()>;
    fn validate_create_table_placement(
        &self,
        table_name: &str,
        placement: Option<&PlacementOptionsSpec>,
        partition_by: Option<&PartitionSpec>,
    ) -> RedDBResult<()>;
    fn is_bloom_shadow_config_key(&self, key: &str) -> bool;
    fn parse_bloom_shadow_config_value(
        &self,
        key: &str,
        value: &Value,
    ) -> RedDBResult<Box<dyn Any + Send>>;
}

static CLUSTER_EXEC_HOOKS: OnceLock<&'static dyn ClusterExecHooks> = OnceLock::new();

pub(crate) fn register_cluster_exec_hooks(hooks: &'static dyn ClusterExecHooks) {
    let _ = CLUSTER_EXEC_HOOKS.set(hooks);
}

#[inline]
pub(crate) fn in_cluster_local_exec() -> bool {
    CLUSTER_EXEC_HOOKS
        .get()
        .is_some_and(|hooks| hooks.in_cluster_local_exec())
}

#[inline]
pub(crate) fn is_cluster_scatter_read_scoped(table: &str) -> bool {
    CLUSTER_EXEC_HOOKS
        .get()
        .is_some_and(|hooks| hooks.is_scatter_read_scoped(table))
}

#[inline]
pub(crate) fn reset_cluster_scatter_read_attempt(table: &str) {
    if let Some(hooks) = CLUSTER_EXEC_HOOKS.get() {
        hooks.reset_scatter_read_attempt(table);
    }
}

#[inline]
pub(crate) fn cluster_scatter_read_accepts_entity(
    table: &str,
    entity: &UnifiedEntity,
    fallback_schema: Option<&[String]>,
) -> bool {
    CLUSTER_EXEC_HOOKS
        .get()
        .is_none_or(|hooks| hooks.scatter_read_accepts_entity(table, entity, fallback_schema))
}

#[inline]
pub(crate) fn mark_cluster_scatter_read_enforced(table: &str) {
    if let Some(hooks) = CLUSTER_EXEC_HOOKS.get() {
        hooks.mark_scatter_read_enforced(table);
    }
}

#[inline]
pub(crate) fn record_cluster_scatter_read_hash_probe(table: &str) {
    if let Some(hooks) = CLUSTER_EXEC_HOOKS.get() {
        hooks.record_scatter_read_hash_probe(table);
    }
}

#[inline]
pub(crate) fn record_cluster_scatter_read_sorted_probe(table: &str) {
    if let Some(hooks) = CLUSTER_EXEC_HOOKS.get() {
        hooks.record_scatter_read_sorted_probe(table);
    }
}

#[inline]
pub(crate) fn is_cluster_range_write_scoped(table: &str) -> bool {
    CLUSTER_EXEC_HOOKS
        .get()
        .is_some_and(|hooks| hooks.is_range_write_scoped(table))
}

#[inline]
pub(crate) fn filter_cluster_range_write_targets(
    store: &UnifiedStore,
    table: &str,
    ids: Vec<EntityId>,
) -> RedDBResult<Vec<EntityId>> {
    match CLUSTER_EXEC_HOOKS.get() {
        Some(hooks) => hooks.filter_range_write_targets(store, table, ids),
        None => Ok(ids),
    }
}

#[inline]
pub(crate) fn record_skipped_row(query: &InsertQuery, id: EntityId) {
    if let Some(hooks) = CLUSTER_EXEC_HOOKS.get() {
        hooks.record_skipped_row(query, id);
    }
}

#[inline]
pub(crate) fn capture_insert_ids(query: &InsertQuery) -> bool {
    CLUSTER_EXEC_HOOKS
        .get()
        .is_some_and(|hooks| hooks.capture_insert_ids(query))
}

#[inline]
pub(crate) fn record_insert_ids(ids: impl Iterator<Item = EntityId>) {
    if let Some(hooks) = CLUSTER_EXEC_HOOKS.get() {
        let mut iter = ids;
        hooks.record_insert_ids(&mut iter);
    }
}

#[inline]
pub(crate) fn value_to_shard_key_bytes(value: &Value) -> Vec<u8> {
    match CLUSTER_EXEC_HOOKS.get() {
        Some(hooks) => hooks.value_to_shard_key_bytes(value),
        None => Vec::new(),
    }
}

pub(crate) fn validate_alter_placement(options: &PlacementOptionsSpec) -> RedDBResult<()> {
    match CLUSTER_EXEC_HOOKS.get() {
        Some(hooks) => hooks.validate_alter_placement(options),
        None if !options.is_empty() => Err(RedDBError::query(
            "table placement policies require RedDB built with the `server` feature",
        )),
        None => Ok(()),
    }
}

pub(crate) fn validate_create_table_placement(
    table_name: &str,
    placement: Option<&PlacementOptionsSpec>,
    partition_by: Option<&PartitionSpec>,
) -> RedDBResult<()> {
    match CLUSTER_EXEC_HOOKS.get() {
        Some(hooks) => hooks.validate_create_table_placement(table_name, placement, partition_by),
        None => {
            if placement.is_some_and(|p| !p.is_empty()) {
                return Err(RedDBError::query(
                    "table placement policies require RedDB built with the `server` feature",
                ));
            }
            if partition_by.is_some_and(|spec| {
                spec.list_partitions
                    .iter()
                    .any(|def| def.placement.as_ref().is_some_and(|p| !p.is_empty()))
            }) {
                return Err(RedDBError::query(
                    "partition placement policies require RedDB built with the `server` feature",
                ));
            }
            Ok(())
        }
    }
}

pub(crate) fn parse_bloom_shadow_config_if_matching(
    key: &str,
    value: &Value,
) -> RedDBResult<Option<Box<dyn Any + Send>>> {
    let Some(hooks) = CLUSTER_EXEC_HOOKS.get() else {
        return Ok(None);
    };
    if !hooks.is_bloom_shadow_config_key(key) {
        return Ok(None);
    }
    hooks.parse_bloom_shadow_config_value(key, value).map(Some)
}

pub(crate) trait ClusterPort: Send + Sync + Any {
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
    fn third_replica_rows(&self, collection: &str) -> Option<DenseCheckpointRows>;
    fn intercept_query(
        &self,
        sql: &str,
        params: &[Value],
        commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        allow_internal: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>>;
    fn intercept_query_with_expr(
        &self,
        sql: &str,
        params: &[Value],
        preparsed: Option<&QueryExpr>,
        commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        allow_internal: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>>;
    fn in_usable_transaction(&self, runtime: &RedDBRuntime) -> bool;
    fn has_copy_of_every_range(&self, collection: &str) -> bool;
    fn local_node_owns_collection_range(&self, collection: &str, key: Option<&[u8]>) -> bool;
    fn local_node_owns_entity(&self, collection: &str, entity: &UnifiedEntity) -> bool;
    fn placed_shard_column(&self, collection: &str) -> Option<String>;
    fn repair_active(&self) -> bool;
    fn degraded_or_installing_active(&self) -> bool;
    fn initial_delta_checkpoint_threshold(&self, base_rows: usize) -> usize;
    fn checkpoint_quiet_period(&self) -> Option<Duration>;
    fn apply_bloom_shadow_config_value(&self, parsed: Box<dyn Any + Send>);
}

pub(crate) trait BrowserTokenPort: Send + Sync + Any {
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
    fn revoke_all_for(&self, username: &str, tenant: Option<&str>) -> RedDBResult<()>;
    fn require_live_opaque(
        &self,
        credential: &(dyn Any + Send + Sync),
        now_ms: u128,
    ) -> RedDBResult<()>;
}

pub(crate) trait EcPort: Send + Sync + Any {
    fn as_any(&self) -> &(dyn Any + Send + Sync);
    fn load_from_boot_config(&self, boot_config: &BootConfigSnapshot);
    fn try_load_from_config_store(&self, store: &UnifiedStore) -> RedDBResult<()>;
    fn read_settings_opaque(&self, store: &UnifiedStore) -> RedDBResult<Box<dyn Any + Send>>;
    fn replace_settings_opaque(&self, settings: Box<dyn Any + Send>);
    fn start_worker_if_needed(
        &self,
        runtime: &RedDBRuntime,
        cutover: &parking_lot::RwLockWriteGuard<'_, ()>,
    );
    fn stop_worker(&self);
}

pub(crate) type EcPortFactory = fn() -> Arc<dyn EcPort>;

static EC_PORT_FACTORY: OnceLock<EcPortFactory> = OnceLock::new();

pub(crate) fn register_ec_port_factory(factory: EcPortFactory) {
    let _ = EC_PORT_FACTORY.set(factory);
}

pub(crate) fn create_ec_port() -> Option<Arc<dyn EcPort>> {
    EC_PORT_FACTORY.get().map(|factory| factory())
}

pub(crate) trait ReplicaLinkMetricsPort: Send + Sync + Any {
    fn reconnects_total(&self) -> u64;
    fn observe_state(&self, state: &str);
}

pub(crate) type ReplicaLinkMetricsFactory = fn() -> Arc<dyn ReplicaLinkMetricsPort>;

static REPLICA_LINK_METRICS_FACTORY: OnceLock<ReplicaLinkMetricsFactory> = OnceLock::new();

pub(crate) fn register_replica_link_metrics_factory(factory: ReplicaLinkMetricsFactory) {
    let _ = REPLICA_LINK_METRICS_FACTORY.set(factory);
}

pub(crate) fn create_replica_link_metrics() -> Option<Arc<dyn ReplicaLinkMetricsPort>> {
    REPLICA_LINK_METRICS_FACTORY.get().map(|factory| factory())
}

pub(crate) struct FetchedReplicaCopy {
    pub(crate) snapshot_lsn: Option<u64>,
    pub(crate) metadata_binary: Option<Vec<u8>>,
    pub(crate) metadata_json: Option<Vec<u8>>,
}

pub(crate) trait ReplicaBootstrapPort: Send + Sync {
    fn validate_env(&self) -> Result<Option<String>, Box<dyn std::error::Error>>;
    fn fetch_first_copy(
        &self,
        endpoint: &str,
        replica_id: &str,
        dest: &mut std::fs::File,
    ) -> Result<Option<FetchedReplicaCopy>, Box<dyn std::error::Error>>;
}

static REPLICA_BOOTSTRAP_PORT: OnceLock<&'static dyn ReplicaBootstrapPort> = OnceLock::new();

pub(crate) fn register_replica_bootstrap_port(port: &'static dyn ReplicaBootstrapPort) {
    let _ = REPLICA_BOOTSTRAP_PORT.set(port);
}

#[inline]
pub(crate) fn replica_bootstrap_port() -> Option<&'static dyn ReplicaBootstrapPort> {
    REPLICA_BOOTSTRAP_PORT.get().copied()
}

pub(crate) type AskSideEffectsForwardFn = fn(
    endpoint: String,
    payload_json: String,
    daily_cost_cap_field: &'static str,
) -> RedDBResult<()>;

static ASK_SIDE_EFFECTS_FORWARDER: OnceLock<AskSideEffectsForwardFn> = OnceLock::new();

pub(crate) fn register_ask_side_effects_forwarder(forwarder: AskSideEffectsForwardFn) {
    let _ = ASK_SIDE_EFFECTS_FORWARDER.set(forwarder);
}

pub(crate) fn submit_ask_side_effects_to_primary(
    endpoint: String,
    payload_json: String,
    daily_cost_cap_field: &'static str,
) -> RedDBResult<()> {
    let forwarder = ASK_SIDE_EFFECTS_FORWARDER.get().ok_or_else(|| {
        RedDBError::query(
            "ask_primary_sync_unavailable: requires RedDB built with the `server` feature",
        )
    })?;
    forwarder(endpoint, payload_json, daily_cost_cap_field)
}

pub(crate) trait OwnershipAdmissionPort: Send + Sync + std::fmt::Debug {
    fn check_admit(&self, kind_label: &'static str) -> RedDBResult<()>;
    fn is_fenced(&self) -> bool;
    fn promote_primary_replica_owner(
        &self,
        new_owner_subject: &str,
        new_term: u64,
    ) -> RedDBResult<()>;
    fn assume_primary_replica_owner(
        &self,
        self_owner_subject: &str,
        new_term: u64,
    ) -> RedDBResult<()>;
    fn sync_primary_replica_term(&self, term: u64);
    fn register_primary_replica_hot_mirror(&self, mirror_subject: &str) -> RedDBResult<()>;
    fn cooperative_handoff_primary_replica_owner(
        &self,
        new_owner_subject: &str,
        new_term: u64,
        target_lsn: u64,
        commit_watermark: u64,
    ) -> RedDBResult<CooperativeHandoffOutcome>;
    fn primary_replica_range_authority(&self) -> Option<RangeAuthority>;
    #[cfg(test)]
    fn install_primary_replica_owner_for_test(&self, owner_subject: &str, term: u64);
}

pub(crate) type OwnershipAdmissionFactory =
    fn(primary_replica_term: Option<u64>) -> Box<dyn OwnershipAdmissionPort>;

static OWNERSHIP_ADMISSION_FACTORY: OnceLock<OwnershipAdmissionFactory> = OnceLock::new();

pub(crate) fn register_ownership_admission_factory(factory: OwnershipAdmissionFactory) {
    let _ = OWNERSHIP_ADMISSION_FACTORY.set(factory);
}

pub(crate) fn create_ownership_admission(
    primary_replica_term: Option<u64>,
) -> Option<Box<dyn OwnershipAdmissionPort>> {
    OWNERSHIP_ADMISSION_FACTORY
        .get()
        .map(|factory| factory(primary_replica_term))
}

pub(crate) type ReplicaLoopRunnerFn = fn(
    runtime: &RedDBRuntime,
    primary_addr: String,
    stopped: Arc<std::sync::atomic::AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
);

static REPLICA_LOOP_RUNNER: OnceLock<ReplicaLoopRunnerFn> = OnceLock::new();

pub(crate) fn register_replica_loop_runner(runner: ReplicaLoopRunnerFn) {
    let _ = REPLICA_LOOP_RUNNER.set(runner);
}

#[inline]
pub(crate) fn has_replica_loop_runner() -> bool {
    REPLICA_LOOP_RUNNER.get().is_some()
}

pub(crate) fn run_replica_loop(
    runtime: &RedDBRuntime,
    primary_addr: String,
    stopped: Arc<std::sync::atomic::AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
) {
    if let Some(runner) = REPLICA_LOOP_RUNNER.get() {
        runner(runtime, primary_addr, stopped, shutdown_notify);
    }
}

pub(crate) trait OpDedupReplicationPort: Send + Sync {
    fn verify_record(&self, rec: &ChangeRecord, fence: Option<&RangeAuthority>) -> RedDBResult<()>;
    fn stage_record(&self, store: &UnifiedStore, rec: &ChangeRecord) -> RedDBResult<()>;
}

static OP_DEDUP_REPLICATION_PORT: OnceLock<&'static dyn OpDedupReplicationPort> = OnceLock::new();

pub(crate) fn register_op_dedup_replication_port(port: &'static dyn OpDedupReplicationPort) {
    let _ = OP_DEDUP_REPLICATION_PORT.set(port);
}

#[inline]
pub(crate) fn op_dedup_replication_port() -> Option<&'static dyn OpDedupReplicationPort> {
    OP_DEDUP_REPLICATION_PORT.get().copied()
}

pub(crate) type CommandCatalogLookupFn = fn(command_id: &str) -> bool;

static COMMAND_CATALOG_LOOKUP: OnceLock<CommandCatalogLookupFn> = OnceLock::new();

pub(crate) fn register_command_catalog_lookup(lookup: CommandCatalogLookupFn) {
    let _ = COMMAND_CATALOG_LOOKUP.set(lookup);
}

#[inline]
pub(crate) fn command_catalog_has(command_id: &str) -> bool {
    COMMAND_CATALOG_LOOKUP
        .get()
        .is_none_or(|lookup| lookup(command_id))
}

pub(crate) type RedDbEcConsolidateAllFn =
    fn(&crate::storage::unified::devx::RedDB) -> Result<u64, Box<dyn std::error::Error>>;

static REDDB_EC_CONSOLIDATE_ALL: OnceLock<RedDbEcConsolidateAllFn> = OnceLock::new();

pub(crate) fn register_reddb_ec_consolidate_all(handler: RedDbEcConsolidateAllFn) {
    let _ = REDDB_EC_CONSOLIDATE_ALL.set(handler);
}

pub(crate) fn consolidate_reddb_ec_all(
    db: &crate::storage::unified::devx::RedDB,
) -> Result<u64, Box<dyn std::error::Error>> {
    match REDDB_EC_CONSOLIDATE_ALL.get() {
        Some(handler) => handler(db),
        None => Ok(0),
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FastLookupSimPoint {
    CandidateReady,
    ResidentMiss,
    BeforeBackingRetry,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FastLookupSimDecision {
    Continue,
    StopBeforeNextStage,
}

#[cfg(test)]
pub(crate) type FastLookupSimArriveFn =
    fn(&RedDBRuntime, FastLookupSimPoint) -> FastLookupSimDecision;

#[cfg(test)]
static FAST_LOOKUP_SIM_ARRIVE: OnceLock<FastLookupSimArriveFn> = OnceLock::new();

#[cfg(test)]
pub(crate) fn register_fast_lookup_sim_arrive(handler: FastLookupSimArriveFn) {
    let _ = FAST_LOOKUP_SIM_ARRIVE.set(handler);
}

#[cfg(test)]
#[inline]
pub(crate) fn fast_lookup_sim_arrive(
    runtime: &RedDBRuntime,
    point: FastLookupSimPoint,
) -> FastLookupSimDecision {
    match FAST_LOOKUP_SIM_ARRIVE.get() {
        Some(handler) => handler(runtime, point),
        None => FastLookupSimDecision::Continue,
    }
}

#[cfg(test)]
pub(crate) mod boundary_audit_tests {
    use std::collections::BTreeSet;
    use std::path::{Path, PathBuf};

    const SERVER_MODULE_PREFIXES: &[&str] = &[
        "crate::cluster",
        "crate::grpc",
        "crate::ec",
        "crate::wire",
        "crate::server",
        "crate::server_ports",
        "crate::mcp",
        "crate::acp",
        "crate::edge_sync",
        "crate::backup_bootstrap",
        "crate::streams",
        "crate::notifications",
        "crate::modules",
        "crate::document_migration",
        "crate::pager_zone_migration",
        "crate::service_cli",
        "crate::service_router",
        "crate::cli",
        "crate::regress",
        "crate::auth::browser_token",
        // Split literal so `engine_layers_do_not_import_presentation` does not match this audit table.
        concat!("crate::presen", "tation::query_result_json"),
        concat!("crate::presen", "tation::query_result_server"),
        concat!("crate::presen", "tation::query_result_toon"),
        concat!("crate::presen", "tation::query_view"),
        "crate::replication::election",
        "crate::replication::failover",
        "crate::replication::reconnect",
        "crate::replication::topology_advertiser",
        "crate::replication::control_plane",
        "crate::replication::dst",
        "crate::replication::mirror_shipper",
        "crate::replication::request_auth",
        "crate::replication::rollback",
        "crate::replication::signal_plane",
        "crate::replication::supervisor",
        "crate::replication::witness",
    ];

    const SERVER_CRATE_PREFIXES: &[&str] = &[
        "reddb_topology::",
        "reddb_grpc_proto::",
        "tonic::",
        "axum::",
        "hyper::",
        "prost::",
    ];

    const SERVER_ROOT_REEXPORTS: &[&str] = &[
        "RedDBServer",
        "RedDBGrpcServer",
        "GrpcServerOptions",
        "GrpcTlsOptions",
        "ServerOptions",
        "LiveClusterCoordinator",
        "ClusterConfig",
        "BrowserTokenAuthority",
        "SupervisorNode",
    ];

    /// Strict shrinking allowlist across the entire slim embedded core under
    /// `crates/reddb-server/src/` (both production code and `#[cfg(test)]` modules) for files
    /// that still hold direct references to server-only modules or crates.
    /// Every slim module (`storage/`, `runtime/`, `replication/` slim files, `presentation/` slim
    /// files, `operational_bootstrap.rs`, `rpc_stdio.rs`, `ai.rs`, `api.rs`, etc.) now has zero
    /// upward references — in both production and unit tests — except the single composition-root
    /// `crate::server_ports::install_server_ports()` bootstrap call in `runtime/impl_lifecycle.rs`
    /// until physical `crates/reddb-runtime` crate extraction.
    const UPWARD_SERVER_REF_ALLOWLIST: &[&str] = &["runtime/impl_lifecycle.rs"];

    fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_rs_files(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                out.push(path);
            }
        }
    }

    fn is_ident_char(b: u8) -> bool {
        b.is_ascii_alphanumeric() || b == b'_'
    }

    fn contains_token(line: &str, token: &str) -> bool {
        let bytes = line.as_bytes();
        let tbytes = token.as_bytes();
        let mut start = 0;
        while let Some(pos) = line[start..].find(token) {
            let abs = start + pos;
            let before_ok = abs == 0 || !is_ident_char(bytes[abs - 1]);
            let after = abs + tbytes.len();
            let after_ok =
                token.ends_with("::") || after >= bytes.len() || !is_ident_char(bytes[after]);
            if before_ok && after_ok {
                return true;
            }
            start = abs + 1;
        }
        false
    }

    fn strip_string_literals(line: &str) -> String {
        let mut out = String::with_capacity(line.len());
        let mut chars = line.chars().peekable();
        let mut in_str = false;
        while let Some(ch) = chars.next() {
            if in_str {
                if ch == '\\' {
                    let _ = chars.next();
                } else if ch == '"' {
                    in_str = false;
                    out.push(' ');
                }
            } else if ch == '"' {
                in_str = true;
                out.push(' ');
            } else {
                out.push(ch);
            }
        }
        out
    }

    fn has_upward_server_ref(rel: &str, source: &str) -> Option<(usize, String)> {
        for (idx, raw_line) in source.lines().enumerate() {
            let trimmed = raw_line.trim();
            if trimmed.starts_with("//") || trimmed.starts_with('*') || trimmed.starts_with('"') {
                continue;
            }
            if rel == "replication/mod.rs" && trimmed.starts_with("pub use supervisor::") {
                continue;
            }
            let code = strip_string_literals(trimmed.split("//").next().unwrap_or(""));
            for prefix in SERVER_MODULE_PREFIXES
                .iter()
                .chain(SERVER_CRATE_PREFIXES.iter())
                .chain(SERVER_ROOT_REEXPORTS.iter())
            {
                if contains_token(&code, prefix) {
                    return Some((idx + 1, format!("{prefix} in `{trimmed}`")));
                }
            }
        }
        None
    }

    const SERVER_TOP_LEVEL_EXCLUDES: &[&str] = &[
        "acp",
        "backup_bootstrap",
        "cli",
        "cluster",
        "document_migration",
        "ec",
        "edge_sync",
        "grpc",
        "lib",
        "mcp",
        "modules",
        "notifications",
        "pager_zone_migration",
        "regress",
        "server",
        "server_ports",
        "server_unit_tests",
        "service_cli",
        "service_router",
        "streams",
        "wire",
    ];

    const SERVER_SUBMODULE_EXCLUDES: &[&str] = &[
        "auth/browser_token",
        "presentation/admin_json.rs",
        "presentation/capabilities_json.rs",
        "presentation/catalog_json.rs",
        "presentation/cluster_status_json.rs",
        "presentation/deployment_json.rs",
        "presentation/graph_json.rs",
        "presentation/native_json.rs",
        "presentation/native_state_json.rs",
        "presentation/ops_json.rs",
        "presentation/query_json.rs",
        "presentation/query_plan_json.rs",
        "presentation/query_result_json.rs",
        "presentation/query_result_server.rs",
        "presentation/query_result_toon.rs",
        "presentation/query_view.rs",
        "presentation/serverless_json.rs",
        "replication/control_plane",
        "replication/dst",
        "replication/election",
        "replication/failover",
        "replication/mirror_shipper",
        "replication/reconnect",
        "replication/request_auth",
        "replication/rollback",
        "replication/signal_plane",
        "replication/supervisor",
        "replication/topology_advertiser",
        "replication/witness",
        "transport/ingress_connection.rs",
    ];

    pub(crate) fn is_server_only_source(rel: &str) -> bool {
        let top = rel.split('/').next().unwrap_or("").trim_end_matches(".rs");
        SERVER_TOP_LEVEL_EXCLUDES.contains(&top)
            || SERVER_SUBMODULE_EXCLUDES.iter().any(|prefix| {
                rel == *prefix
                    || rel.starts_with(&format!("{prefix}/"))
                    || rel.starts_with(&format!("{prefix}."))
            })
    }

    #[test]
    fn runtime_and_storage_upward_server_refs_confined_to_allowlist() {
        let src_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        collect_rs_files(&src_root, &mut files);
        files.sort();

        let allowlist: BTreeSet<&str> = UPWARD_SERVER_REF_ALLOWLIST.iter().copied().collect();
        let mut found_in_allowlist = BTreeSet::new();
        let mut violations = Vec::new();

        for path in files {
            let rel = path
                .strip_prefix(&src_root)
                .expect("under src")
                .to_string_lossy()
                .replace('\\', "/");
            if is_server_only_source(&rel) {
                continue;
            }
            let content = std::fs::read_to_string(&path).expect("read source");
            let scan_source = if rel == "runtime/ports.rs" {
                let prod_section = content
                    .split("pub(crate) mod boundary_audit_tests")
                    .next()
                    .unwrap_or(&content);
                assert!(
                    !prod_section.contains(r#"feature = "server""#),
                    "runtime/ports.rs must remain feature-agnostic"
                );
                prod_section
            } else {
                &content
            };
            if let Some((line, detail)) = has_upward_server_ref(&rel, scan_source) {
                if allowlist.contains(rel.as_str()) {
                    if rel == "runtime/impl_lifecycle.rs" {
                        assert!(
                            detail.contains("crate::server_ports::install_server_ports()"),
                            "runtime/impl_lifecycle.rs may only reference crate::server_ports::install_server_ports(), found line {line}: {detail}"
                        );
                    }
                    found_in_allowlist.insert(rel);
                } else {
                    violations.push(format!("{rel}:{line}: {detail}"));
                }
            }
        }

        assert!(
            violations.is_empty(),
            "unexpected upward server references outside UPWARD_SERVER_REF_ALLOWLIST \
             (route new server hooks through crate::runtime::ports):\n{}",
            violations.join("\n")
        );

        let stale: Vec<&str> = allowlist
            .iter()
            .copied()
            .filter(|entry| !found_in_allowlist.contains(*entry))
            .collect();
        assert!(
            stale.is_empty(),
            "remove cleaned files from UPWARD_SERVER_REF_ALLOWLIST so the boundary ratchet tightens: {stale:?}"
        );
    }
}
