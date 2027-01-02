//! Server-layer implementations of the runtime port traits defined in `crate::runtime::ports`.
//!
//! This module lives in the upper server layer (`feature = "server"`, non-wasm) and binds
//! `cluster`, `ec`, `auth::browser_token`, `wire`, and `replication::reconnect` into the
//! runtime core without introducing upward imports inside `runtime/`.

use std::any::Any;
use std::sync::{Arc, Once};
use std::time::Duration;

use reddb_rql::ast::{InsertQuery, PartitionSpec, PlacementOptionsSpec, QueryExpr};
use reddb_types::Value;

use crate::api::{RedDBError, RedDBResult};
use crate::auth::browser_token::{
    BrowserTokenAuthority, BrowserTokenError, VerifiedBrowserCredential,
};
use crate::cluster::live_coordinator::{
    self, ClusterBloomShadowMode, LiveClusterCoordinator, CLUSTER_BLOOM_SHADOW_CONFIG_KEY,
};
use crate::cluster::op_dedup_store::OpDedupStoreExt;
use crate::cluster::range_causal_wait::IndexedWatermarkProvider;
use crate::cluster::CollectionId;
use crate::ec::config::{EcFieldConfig, EcRegistry};
use crate::ec::worker::EcWorker;
use crate::replication::reconnect::ReplicaLinkMetrics;
use crate::replication::CommitPolicy;
use crate::runtime::index_store::{IndexLifecycleState, IndexStore};
use crate::runtime::ports::{
    self, BrowserTokenPort, ClusterExecHooks, ClusterPort, EcPort, ReplicaLinkMetricsPort,
};
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::unified::store::{BootConfigSnapshot, DenseCheckpointRows};
use crate::storage::unified::{EntityId, UnifiedEntity, UnifiedStore};

static SERVER_PORTS_INSTALLED: Once = Once::new();

pub(crate) fn install_server_ports() {
    SERVER_PORTS_INSTALLED.call_once(|| {
        ports::register_connection_peer_resolver(crate::wire::admission::connection_peer);
        ports::register_cluster_exec_hooks(&LIVE_CLUSTER_EXEC_HOOKS);
        ports::register_ec_port_factory(|| Arc::new(ServerEcPort::new()));
        ports::register_replica_link_metrics_factory(|| Arc::new(ReplicaLinkMetrics::default()));
        ports::register_replica_bootstrap_port(&SERVER_REPLICA_BOOTSTRAP_PORT);
        ports::register_ask_side_effects_forwarder(submit_ask_side_effects_grpc);
        ports::register_ownership_admission_factory(
            crate::cluster::ownership_gate::create_ownership_admission,
        );
        ports::register_replica_loop_runner(|runtime, primary_addr, stopped, shutdown_notify| {
            crate::grpc::replica_loop::run_replica_loop(
                runtime,
                primary_addr,
                stopped,
                shutdown_notify,
            );
        });
        ports::register_op_dedup_replication_port(&SERVER_OP_DEDUP_REPLICATION_PORT);
        ports::register_command_catalog_lookup(|command_id| {
            crate::server::command_catalog()
                .command(command_id)
                .is_some()
        });
        ports::register_reddb_ec_consolidate_all(|db| {
            crate::ec::RedDBEcExt::ec_consolidate_all(db)
        });
        #[cfg(test)]
        ports::register_fast_lookup_sim_arrive(fast_lookup_sim_arrive_bridge);
    });
}

#[cfg(test)]
fn fast_lookup_sim_arrive_bridge(
    runtime: &RedDBRuntime,
    point: ports::FastLookupSimPoint,
) -> ports::FastLookupSimDecision {
    use crate::cluster::live_coordinator::deterministic_sim::{Decision, Point};
    let sim_point = match point {
        ports::FastLookupSimPoint::CandidateReady => Point::CandidateReady,
        ports::FastLookupSimPoint::ResidentMiss => Point::ResidentMiss,
        ports::FastLookupSimPoint::BeforeBackingRetry => Point::BeforeBackingRetry,
    };
    match runtime.fast_lookup_sim_arrive(sim_point) {
        Decision::Continue => ports::FastLookupSimDecision::Continue,
        Decision::StopBeforeNextStage | Decision::FailIo => {
            ports::FastLookupSimDecision::StopBeforeNextStage
        }
    }
}

struct ServerOpDedupReplicationPort;

static SERVER_OP_DEDUP_REPLICATION_PORT: ServerOpDedupReplicationPort =
    ServerOpDedupReplicationPort;

fn decode_and_verify_op_dedup_record<'a>(
    rec: &'a crate::replication::cdc::ChangeRecord,
    fence: Option<&crate::replication::cdc::RangeAuthority>,
) -> RedDBResult<(&'a str, u64, crate::cluster::op_dedup::OpDedupRecord)> {
    let (target, rid, bytes) = rec.op_dedup_payload().ok_or_else(|| {
        RedDBError::invalid_op("invalid op-dedup replication record payload or key")
    })?;
    if let Some(f) = fence.filter(|f| f.range_id != rid) {
        return Err(RedDBError::invalid_op(format!(
            "op-dedup record range {rid} does not match range fence {}",
            f.range_id
        )));
    }
    let dec = crate::cluster::op_dedup::decode_record(bytes).map_err(|e| {
        RedDBError::invalid_op(format!("invalid op-dedup record checksum or codec: {e}"))
    })?;
    let expected = format!("{rid}/{target}/op/{}", dec.operation_id.client_op_id);
    if rec.metadata.as_ref().and_then(|v| v.as_str()) != Some(expected.as_str()) {
        return Err(RedDBError::invalid_op(
            "op-dedup replication key does not match decoded client_op_id",
        ));
    }
    Ok((target, rid, dec))
}

impl ports::OpDedupReplicationPort for ServerOpDedupReplicationPort {
    fn verify_record(
        &self,
        rec: &crate::replication::cdc::ChangeRecord,
        fence: Option<&crate::replication::cdc::RangeAuthority>,
    ) -> RedDBResult<()> {
        let _ = decode_and_verify_op_dedup_record(rec, fence)?;
        Ok(())
    }

    fn stage_record(
        &self,
        store: &UnifiedStore,
        rec: &crate::replication::cdc::ChangeRecord,
    ) -> RedDBResult<()> {
        let (target, rid, dec) = decode_and_verify_op_dedup_record(rec, None)?;
        store.stage_op_dedup_record(target, rid, &dec)?;
        Ok(())
    }
}

struct ServerReplicaBootstrapPort;

static SERVER_REPLICA_BOOTSTRAP_PORT: ServerReplicaBootstrapPort = ServerReplicaBootstrapPort;

impl ports::ReplicaBootstrapPort for ServerReplicaBootstrapPort {
    fn validate_env(&self) -> Result<Option<String>, Box<dyn std::error::Error>> {
        let auth = crate::replication::request_auth::ReplicaRequestAuth::from_env()?;
        Ok(auth.principal().map(str::to_string))
    }

    fn fetch_first_copy(
        &self,
        endpoint: &str,
        replica_id: &str,
        dest: &mut std::fs::File,
    ) -> Result<Option<ports::FetchedReplicaCopy>, Box<dyn std::error::Error>> {
        let request_auth = crate::replication::request_auth::ReplicaRequestAuth::from_env()?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let endpoint = endpoint.to_string();
        let copy = runtime.block_on(async move {
            use crate::grpc::proto::red_db_client::RedDbClient;
            let max_message_bytes = crate::transport::grpc_max_message_bytes();
            let mut client = RedDbClient::connect(endpoint)
                .await?
                .max_decoding_message_size(max_message_bytes)
                .max_encoding_message_size(max_message_bytes);
            crate::grpc::replica_snapshot::fetch_first_copy(
                &mut client,
                replica_id,
                &request_auth,
                dest,
            )
            .await
        })?;
        Ok(copy.map(|copy| ports::FetchedReplicaCopy {
            snapshot_lsn: copy.snapshot_lsn,
            metadata_binary: copy.metadata_binary,
            metadata_json: copy.metadata_json,
        }))
    }
}

fn ask_primary_refusal(status: tonic::Status, daily_cost_cap_field: &str) -> RedDBError {
    if status.code() == tonic::Code::ResourceExhausted
        && status.message().contains(daily_cost_cap_field)
    {
        return RedDBError::QuotaExceeded(status.message().to_string());
    }
    crate::err!(Query, "ask_primary_sync_unavailable: {status}")
}

fn submit_ask_side_effects_grpc(
    endpoint: String,
    payload_json: String,
    daily_cost_cap_field: &'static str,
) -> RedDBResult<()> {
    let auth = crate::replication::request_auth::ReplicaRequestAuth::from_env()
        .map_err(RedDBError::invalid_config)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(RedDBError::internal)?;
    let send = async move {
        use crate::grpc::proto::red_db_client::RedDbClient;
        use crate::grpc::proto::JsonPayloadRequest;
        let mut client = RedDbClient::connect(endpoint.clone())
            .await
            .map_err(|err| {
                crate::err!(
                    Query,
                    "ask_primary_sync_unavailable: connect {endpoint}: {err}"
                )
            })?;
        client
            .submit_ask_side_effects(auth.request(JsonPayloadRequest { payload_json }))
            .await
            .map_err(|status| ask_primary_refusal(status, daily_cost_cap_field))?;
        Ok::<(), RedDBError>(())
    };
    runtime.block_on(async move {
        tokio::time::timeout(Duration::from_secs(5), send)
            .await
            .unwrap_or_else(|_| {
                Err(RedDBError::query(
                    "ask_primary_sync_unavailable: no answer within 5 seconds",
                ))
            })
    })
}

struct LiveClusterExecHooks;

static LIVE_CLUSTER_EXEC_HOOKS: LiveClusterExecHooks = LiveClusterExecHooks;

impl ClusterExecHooks for LiveClusterExecHooks {
    #[inline]
    fn in_cluster_local_exec(&self) -> bool {
        live_coordinator::in_cluster_local_exec()
    }

    #[inline]
    fn is_scatter_read_scoped(&self, table: &str) -> bool {
        live_coordinator::is_cluster_scatter_read_scoped(table)
    }

    #[inline]
    fn reset_scatter_read_attempt(&self, table: &str) {
        live_coordinator::reset_cluster_scatter_read_attempt(table);
    }

    #[inline]
    fn scatter_read_accepts_entity(
        &self,
        table: &str,
        entity: &UnifiedEntity,
        fallback_schema: Option<&[String]>,
    ) -> bool {
        live_coordinator::cluster_scatter_read_accepts_entity(table, entity, fallback_schema)
    }

    #[inline]
    fn mark_scatter_read_enforced(&self, table: &str) {
        live_coordinator::mark_cluster_scatter_read_enforced(table);
    }

    #[inline]
    fn record_scatter_read_hash_probe(&self, table: &str) {
        live_coordinator::record_cluster_scatter_read_hash_probe(table);
    }

    #[inline]
    fn record_scatter_read_sorted_probe(&self, table: &str) {
        live_coordinator::record_cluster_scatter_read_sorted_probe(table);
    }

    #[inline]
    fn is_range_write_scoped(&self, table: &str) -> bool {
        live_coordinator::is_cluster_range_write_scoped(table)
    }

    #[inline]
    fn filter_range_write_targets(
        &self,
        store: &UnifiedStore,
        table: &str,
        ids: Vec<EntityId>,
    ) -> RedDBResult<Vec<EntityId>> {
        live_coordinator::filter_cluster_range_write_targets(store, table, ids)
    }

    #[inline]
    fn record_skipped_row(&self, query: &InsertQuery, id: EntityId) {
        live_coordinator::record_skipped_row(query, id);
    }

    #[inline]
    fn capture_insert_ids(&self, query: &InsertQuery) -> bool {
        live_coordinator::capture_insert_ids(query)
    }

    #[inline]
    fn record_insert_ids(&self, ids: &mut dyn Iterator<Item = EntityId>) {
        live_coordinator::record_insert_ids(ids);
    }

    #[inline]
    fn value_to_shard_key_bytes(&self, value: &Value) -> Vec<u8> {
        live_coordinator::value_to_shard_key_bytes(value)
    }

    fn validate_alter_placement(&self, options: &PlacementOptionsSpec) -> RedDBResult<()> {
        crate::cluster::placement_ddl::compile_table_placement_policy(options)
            .map(|_| ())
            .map_err(RedDBError::query)
    }

    fn validate_create_table_placement(
        &self,
        table_name: &str,
        placement: Option<&PlacementOptionsSpec>,
        partition_by: Option<&PartitionSpec>,
    ) -> RedDBResult<()> {
        if let Some(placement) = placement {
            crate::cluster::placement_ddl::compile_table_placement_policy(placement)
                .map_err(RedDBError::query)?;
        }
        if let Some(partition_spec) = partition_by {
            let compiled =
                crate::cluster::placement_ddl::compile_partition_definitions(partition_spec)
                    .map_err(RedDBError::query)?;
            if let Some(table_placement) =
                placement.filter(|_| !compiled.partition_layers.is_empty())
            {
                let mut check_store = crate::cluster::placement_policy::PlacementPolicyStore::new();
                let mut table_only = table_placement.clone();
                table_only.colocate_with = None;
                if !table_only.is_empty() {
                    crate::cluster::placement_ddl::apply_set_placement_to_store(
                        &mut check_store,
                        "default",
                        table_name,
                        None,
                        &table_only,
                    )
                    .map_err(RedDBError::query)?;
                }
                for def in &partition_spec.list_partitions {
                    if let Some(part_placement) = def.placement.as_ref() {
                        crate::cluster::placement_ddl::apply_set_placement_to_store(
                            &mut check_store,
                            "default",
                            table_name,
                            Some(&def.name),
                            part_placement,
                        )
                        .map_err(RedDBError::query)?;
                    }
                }
            }
        }
        Ok(())
    }

    #[inline]
    fn is_bloom_shadow_config_key(&self, key: &str) -> bool {
        key == CLUSTER_BLOOM_SHADOW_CONFIG_KEY
    }

    fn parse_bloom_shadow_config_value(
        &self,
        key: &str,
        value: &Value,
    ) -> RedDBResult<Box<dyn Any + Send>> {
        let mode =
            ClusterBloomShadowMode::parse_config_value(key, value).map_err(RedDBError::Query)?;
        Ok(Box::new(mode))
    }
}

struct LiveClusterPort(Arc<LiveClusterCoordinator>);

impl ClusterPort for LiveClusterPort {
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    fn third_replica_rows(&self, collection: &str) -> Option<DenseCheckpointRows> {
        self.0.third_replica_rows(collection)
    }

    fn intercept_query(
        &self,
        sql: &str,
        params: &[Value],
        commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        allow_internal: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        self.0
            .intercept_query(sql, params, commit_policy, incoming_hops, allow_internal)
    }

    fn intercept_query_with_expr(
        &self,
        sql: &str,
        params: &[Value],
        preparsed: Option<&QueryExpr>,
        commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        allow_internal: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        self.0.intercept_query_with_expr(
            sql,
            params,
            preparsed,
            commit_policy,
            incoming_hops,
            allow_internal,
        )
    }

    fn in_usable_transaction(&self, runtime: &RedDBRuntime) -> bool {
        self.0.in_usable_transaction(runtime)
    }

    fn has_copy_of_every_range(&self, collection: &str) -> bool {
        self.0.has_copy_of_every_range(collection)
    }

    fn local_node_owns_collection_range(&self, collection: &str, key: Option<&[u8]>) -> bool {
        self.0.local_node_owns_collection_range(collection, key)
    }

    fn local_node_owns_entity(&self, collection: &str, entity: &UnifiedEntity) -> bool {
        self.0.local_node_owns_entity(collection, entity)
    }

    fn placed_shard_column(&self, collection: &str) -> Option<String> {
        let coll_id = CollectionId::new(collection).ok()?;
        let placed = self
            .0
            .catalog_snapshot()
            .ranges_for(&coll_id)
            .next()
            .is_some();
        placed.then(|| self.0.shard_column_for(collection))
    }

    fn repair_active(&self) -> bool {
        !self.0.supervisor().has_valid_cluster_lease() || self.0.checkpoint_recovery_pending()
    }

    fn degraded_or_installing_active(&self) -> bool {
        self.0.snapshot_install_active() || self.0.catalog_has_degraded_ranges()
    }

    fn initial_delta_checkpoint_threshold(&self, base_rows: usize) -> usize {
        let peers = self.0.config().data_peers_sorted();
        let rank = peers
            .iter()
            .position(|p| p.node_id == self.0.node_id())
            .unwrap_or(0);
        base_rows / 2 + base_rows * rank / peers.len().max(1)
    }

    fn checkpoint_quiet_period(&self) -> Option<Duration> {
        self.0.checkpoint_quiet_period()
    }

    fn apply_bloom_shadow_config_value(&self, parsed: Box<dyn Any + Send>) {
        if let Ok(mode) = parsed.downcast::<ClusterBloomShadowMode>() {
            self.0.set_cluster_bloom_shadow_mode(*mode);
        }
    }
}

impl BrowserTokenPort for BrowserTokenAuthority {
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    fn revoke_all_for(&self, username: &str, tenant: Option<&str>) -> RedDBResult<()> {
        BrowserTokenAuthority::revoke_all_for(self, username, tenant).map_err(RedDBError::query)
    }

    fn require_live_opaque(
        &self,
        credential: &(dyn Any + Send + Sync),
        now_ms: u128,
    ) -> RedDBResult<()> {
        let login = credential
            .downcast_ref::<VerifiedBrowserCredential>()
            .ok_or_else(|| RedDBError::query(BrowserTokenError::Unavailable))?;
        self.require_live(login, now_ms).map_err(RedDBError::query)
    }
}

pub(crate) struct ServerEcPort {
    pub(crate) registry: Arc<EcRegistry>,
    pub(crate) worker: EcWorker,
    pub(crate) pending_sizes:
        parking_lot::Mutex<std::collections::HashMap<String, crate::ec::runtime_ext::PendingSizes>>,
}

impl ServerEcPort {
    fn new() -> Self {
        Self {
            registry: Arc::new(EcRegistry::new()),
            worker: EcWorker::new(),
            pending_sizes: parking_lot::Mutex::new(std::collections::HashMap::new()),
        }
    }
}

impl EcPort for ServerEcPort {
    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }

    fn load_from_boot_config(&self, boot_config: &BootConfigSnapshot) {
        self.registry.load_from_boot_config(boot_config);
    }

    fn try_load_from_config_store(&self, store: &UnifiedStore) -> RedDBResult<()> {
        self.registry
            .try_load_from_config_store(store)
            .map_err(RedDBError::from)
    }

    fn read_settings_opaque(&self, store: &UnifiedStore) -> RedDBResult<Box<dyn Any + Send>> {
        let settings = EcRegistry::read_settings(store).map_err(RedDBError::from)?;
        Ok(Box::new(settings))
    }

    fn replace_settings_opaque(&self, settings: Box<dyn Any + Send>) {
        if let Ok(settings) = settings.downcast::<Vec<EcFieldConfig>>() {
            self.registry.replace_settings(*settings);
        }
    }

    fn start_worker_if_needed(
        &self,
        runtime: &RedDBRuntime,
        cutover: &parking_lot::RwLockWriteGuard<'_, ()>,
    ) {
        crate::ec::runtime_ext::start_ec_worker_if_needed(runtime, cutover);
    }

    fn stop_worker(&self) {
        self.worker.stop();
    }
}

impl ReplicaLinkMetricsPort for ReplicaLinkMetrics {
    fn reconnects_total(&self) -> u64 {
        ReplicaLinkMetrics::reconnects_total(self)
    }

    fn observe_state(&self, state: &str) {
        ReplicaLinkMetrics::observe_state(self, state);
    }
}

pub trait RedDBRuntimeServerExt {
    fn attach_cluster_coordinator(&self, coordinator: Arc<LiveClusterCoordinator>);
    fn cluster_coordinator(&self) -> Option<Arc<LiveClusterCoordinator>>;
    fn set_browser_token_authority(&self, authority: Option<Arc<BrowserTokenAuthority>>);
    fn browser_token_authority(&self) -> Option<Arc<BrowserTokenAuthority>>;
}

impl RedDBRuntimeServerExt for RedDBRuntime {
    fn attach_cluster_coordinator(&self, coordinator: Arc<LiveClusterCoordinator>) {
        install_server_ports();
        self.attach_cluster_port(Arc::new(LiveClusterPort(coordinator)));
    }

    #[inline]
    fn cluster_coordinator(&self) -> Option<Arc<LiveClusterCoordinator>> {
        self.cluster_port()?
            .as_any_arc()
            .downcast::<LiveClusterPort>()
            .ok()
            .map(|port| Arc::clone(&port.0))
    }

    fn set_browser_token_authority(&self, authority: Option<Arc<BrowserTokenAuthority>>) {
        install_server_ports();
        if let (Some(authority), Some(registry)) =
            (&authority, self.persistent_credential_registry())
        {
            authority.set_registry(registry);
        }
        self.set_browser_token_port(authority.map(|a| a as Arc<dyn BrowserTokenPort>));
    }

    fn browser_token_authority(&self) -> Option<Arc<BrowserTokenAuthority>> {
        self.browser_token_port()?
            .as_any_arc()
            .downcast::<BrowserTokenAuthority>()
            .ok()
    }
}

pub(crate) trait RedDBRuntimeServerInternalExt {
    fn server_ec_port(&self) -> &ServerEcPort;
    fn ec_registry(&self) -> &Arc<EcRegistry>;
    fn ec_worker(&self) -> &EcWorker;
    fn ec_pending_sizes(
        &self,
    ) -> &parking_lot::Mutex<std::collections::HashMap<String, crate::ec::runtime_ext::PendingSizes>>;
    fn volume_observations(
        &self,
    ) -> &parking_lot::Mutex<crate::grpc::volume_topology::Observations>;
    #[cfg(test)]
    fn install_fast_lookup_sim_hook(
        &self,
        hook: Option<crate::cluster::live_coordinator::deterministic_sim::ActorHandle>,
    );
    #[cfg(test)]
    fn fast_lookup_sim_arrive(
        &self,
        point: crate::cluster::live_coordinator::deterministic_sim::Point,
    ) -> crate::cluster::live_coordinator::deterministic_sim::Decision;
}

impl RedDBRuntimeServerInternalExt for RedDBRuntime {
    fn server_ec_port(&self) -> &ServerEcPort {
        self.ec_port()
            .expect("server build initializes EcPort via install_server_ports")
            .as_any()
            .downcast_ref::<ServerEcPort>()
            .expect("server EcPort concrete type")
    }

    fn ec_registry(&self) -> &Arc<EcRegistry> {
        &self.server_ec_port().registry
    }

    fn ec_worker(&self) -> &EcWorker {
        &self.server_ec_port().worker
    }

    fn ec_pending_sizes(
        &self,
    ) -> &parking_lot::Mutex<std::collections::HashMap<String, crate::ec::runtime_ext::PendingSizes>>
    {
        &self.server_ec_port().pending_sizes
    }

    fn volume_observations(
        &self,
    ) -> &parking_lot::Mutex<crate::grpc::volume_topology::Observations> {
        self.volume_observations_slot()
            .get_or_init(|| {
                Box::new(parking_lot::Mutex::new(
                    crate::grpc::volume_topology::Observations::default(),
                ))
            })
            .downcast_ref::<parking_lot::Mutex<crate::grpc::volume_topology::Observations>>()
            .expect("volume_observations_slot concrete type")
    }

    #[cfg(test)]
    fn install_fast_lookup_sim_hook(
        &self,
        hook: Option<crate::cluster::live_coordinator::deterministic_sim::ActorHandle>,
    ) {
        install_server_ports();
        *self.fast_lookup_sim_hook_slot().lock() =
            hook.map(|actor| Box::new(actor) as Box<dyn Any + Send + Sync>);
    }

    #[cfg(test)]
    fn fast_lookup_sim_arrive(
        &self,
        point: crate::cluster::live_coordinator::deterministic_sim::Point,
    ) -> crate::cluster::live_coordinator::deterministic_sim::Decision {
        let handle = self.fast_lookup_sim_hook_slot().lock().as_ref().and_then(
            |boxed| {
                boxed
                    .downcast_ref::<crate::cluster::live_coordinator::deterministic_sim::ActorHandle>()
                    .cloned()
            },
        );
        match handle {
            Some(actor) => actor.arrive(point).unwrap_or(
                crate::cluster::live_coordinator::deterministic_sim::Decision::StopBeforeNextStage,
            ),
            None => crate::cluster::live_coordinator::deterministic_sim::Decision::Continue,
        }
    }
}

/// Maps a cluster F1 [`reddb_topology::online_schema::SchemaElementState`] to its
/// local runtime [`IndexLifecycleState`].
#[inline]
pub const fn index_lifecycle_state_from_schema_element(
    state: reddb_topology::online_schema::SchemaElementState,
) -> Option<IndexLifecycleState> {
    match state {
        reddb_topology::online_schema::SchemaElementState::Absent => None,
        reddb_topology::online_schema::SchemaElementState::DeleteOnly => {
            Some(IndexLifecycleState::DeleteOnly)
        }
        reddb_topology::online_schema::SchemaElementState::WriteOnly
        | reddb_topology::online_schema::SchemaElementState::Backfill => {
            Some(IndexLifecycleState::WriteOnly)
        }
        reddb_topology::online_schema::SchemaElementState::Public => {
            Some(IndexLifecycleState::Public)
        }
    }
}

impl IndexedWatermarkProvider for IndexStore {
    fn collection_indexed_lsn(&self, collection: &str) -> u64 {
        IndexStore::collection_indexed_lsn(self, collection)
    }

    fn collection_indexed_notify(&self, collection: &str) -> Arc<tokio::sync::Notify> {
        IndexStore::collection_indexed_notify(self, collection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};

    #[test]
    fn ask_primary_refusal_maps_daily_cost_cap_to_quota_exceeded() {
        let cap_field = "daily_cost_cap_usd";
        assert!(matches!(
            ask_primary_refusal(tonic::Status::permission_denied("no"), cap_field),
            RedDBError::Query(_)
        ));
        assert!(matches!(
            ask_primary_refusal(
                tonic::Status::resource_exhausted("execution_queue_full"),
                cap_field
            ),
            RedDBError::Query(_)
        ));
        assert!(matches!(
            ask_primary_refusal(
                tonic::Status::resource_exhausted("quota_exceeded:rate:daily_cost_cap_usd:x"),
                cap_field
            ),
            RedDBError::QuotaExceeded(_)
        ));
    }

    #[test]
    fn from_schema_element_state_maps_every_f1_phase() {
        use reddb_topology::online_schema::SchemaElementState;
        assert_eq!(
            index_lifecycle_state_from_schema_element(SchemaElementState::Absent),
            None
        );
        assert_eq!(
            index_lifecycle_state_from_schema_element(SchemaElementState::DeleteOnly),
            Some(IndexLifecycleState::DeleteOnly)
        );
        assert_eq!(
            index_lifecycle_state_from_schema_element(SchemaElementState::WriteOnly),
            Some(IndexLifecycleState::WriteOnly)
        );
        assert_eq!(
            index_lifecycle_state_from_schema_element(SchemaElementState::Backfill),
            Some(IndexLifecycleState::WriteOnly)
        );
        assert_eq!(
            index_lifecycle_state_from_schema_element(SchemaElementState::Public),
            Some(IndexLifecycleState::Public)
        );
    }

    #[test]
    fn index_store_implements_indexed_watermark_provider() {
        let store = IndexStore::new();
        store.record_collection_indexed_lsn("orders", 14);
        let provider: &dyn IndexedWatermarkProvider = &store;
        assert_eq!(provider.collection_indexed_lsn("orders"), 14);
        assert_eq!(provider.collection_indexed_lsn("users"), 0);
    }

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

    fn parse_declared_type_name(trimmed: &str) -> Option<&str> {
        let mut rest = trimmed;
        if let Some(after) = rest.strip_prefix("pub") {
            let after = after.trim_start();
            if let Some(after_paren) = after.strip_prefix('(') {
                let close = after_paren.find(')')?;
                rest = after_paren[close + 1..].trim_start();
            } else if after.is_empty() || after.starts_with(char::is_whitespace) {
                rest = after.trim_start();
            } else {
                return None;
            }
        }
        let after_kw = rest
            .strip_prefix("struct ")
            .or_else(|| rest.strip_prefix("enum "))?;
        let name = after_kw
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .next()?;
        name.starts_with(|c: char| c.is_ascii_uppercase())
            .then_some(name)
    }

    fn parse_impl_header(trimmed: &str) -> Option<(Option<&str>, &str)> {
        let after_impl = trimmed.strip_prefix("impl")?;
        let mut rest = if after_impl.starts_with('<') {
            let mut depth = 0usize;
            let mut end = None;
            for (idx, ch) in after_impl.char_indices() {
                match ch {
                    '<' => depth += 1,
                    '>' => {
                        depth -= 1;
                        if depth == 0 {
                            end = Some(idx + 1);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            after_impl[end?..].trim_start()
        } else if after_impl.starts_with(char::is_whitespace) {
            after_impl.trim_start()
        } else {
            return None;
        };
        rest = rest.split('{').next().unwrap_or(rest).trim();
        if let Some((trait_part, type_part)) = rest.split_once(" for ") {
            let trait_path = trait_part.trim().split('<').next().unwrap_or("").trim();
            let target_path = type_part
                .trim()
                .split(|c: char| c.is_whitespace() || c == '<')
                .next()
                .unwrap_or("")
                .trim();
            if target_path.is_empty() {
                return None;
            }
            Some((Some(trait_path), target_path))
        } else {
            let target_path = rest
                .split(|c: char| c.is_whitespace() || c == '<')
                .next()
                .unwrap_or("")
                .trim();
            if target_path.is_empty() {
                return None;
            }
            Some((None, target_path))
        }
    }

    fn is_external_trait(trait_path: &str) -> bool {
        const EXTERNAL_PREFIXES: &[&str] = &[
            "std::", "core::", "alloc::", "tonic::", "axum::", "hyper::", "serde::", "prost::",
            "reddb_",
        ];
        const STD_SHORT_TRAITS: &[&str] = &[
            "Display",
            "Debug",
            "Error",
            "From",
            "TryFrom",
            "Into",
            "Default",
            "Clone",
            "Drop",
            "PartialEq",
            "Eq",
            "Hash",
            "Connected",
        ];
        EXTERNAL_PREFIXES.iter().any(|p| trait_path.starts_with(p))
            || STD_SHORT_TRAITS.contains(&trait_path)
    }

    /// Ratchet guarding physical `crates/reddb-runtime` extraction against Rust's orphan rule:
    /// server-only modules must never define inherent `impl <SlimType>` blocks or implement
    /// external traits for types owned by the slim embedded core (use extension traits or free
    /// functions in the server layer instead).
    #[test]
    fn server_files_have_no_orphan_impls_on_slim_types() {
        let src_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        collect_rs_files(&src_root, &mut files);
        files.sort();

        let mut slim_types: BTreeMap<String, String> = BTreeMap::new();
        let mut server_sources: Vec<(String, String, BTreeSet<String>)> = Vec::new();
        let mut all_server_types: BTreeSet<String> = BTreeSet::new();

        for path in files {
            let rel = path
                .strip_prefix(&src_root)
                .expect("under src")
                .to_string_lossy()
                .replace('\\', "/");
            if rel == "lib.rs" {
                continue;
            }
            let content = std::fs::read_to_string(&path).expect("read source");
            if crate::runtime::ports::boundary_audit_tests::is_server_only_source(&rel) {
                let mut local_types = BTreeSet::new();
                for line in content.lines() {
                    if let Some(name) = parse_declared_type_name(line.trim()) {
                        local_types.insert(name.to_string());
                        all_server_types.insert(name.to_string());
                    }
                }
                server_sources.push((rel, content, local_types));
            } else {
                for line in content.lines() {
                    if let Some(name) = parse_declared_type_name(line.trim()) {
                        slim_types
                            .entry(name.to_string())
                            .or_insert_with(|| rel.clone());
                    }
                }
            }
        }

        const CANONICAL_SLIM_TYPES: &[&str] = &[
            "RedDBRuntime",
            "RedDB",
            "RedDBOptions",
            "UnifiedStore",
            "IndexStore",
            "IndexLifecycleState",
            "ReplicaClass",
            "RuntimeQueryResult",
            "UnifiedEntity",
            "SegmentManager",
        ];

        let mut violations = Vec::new();
        for (rel, content, local_types) in &server_sources {
            for (idx, raw_line) in content.lines().enumerate() {
                let code = raw_line.split("//").next().unwrap_or("").trim();
                let Some((trait_opt, target_path)) = parse_impl_header(code) else {
                    continue;
                };
                let base_ty = target_path.rsplit("::").next().unwrap_or(target_path);
                let Some(slim_owner) = slim_types.get(base_ty) else {
                    continue;
                };
                if local_types.contains(base_ty) {
                    continue;
                }
                let is_canonical = CANONICAL_SLIM_TYPES.contains(&base_ty);
                if !is_canonical
                    && !target_path.contains("::")
                    && all_server_types.contains(base_ty)
                {
                    continue;
                }
                match trait_opt {
                    None => violations.push(format!(
                        "{rel}:{}: inherent `impl {target_path}` on slim type owned by `{slim_owner}`",
                        idx + 1
                    )),
                    Some(trait_path) if is_external_trait(trait_path) => violations.push(format!(
                        "{rel}:{}: external trait `impl {trait_path} for {target_path}` on slim type owned by `{slim_owner}`",
                        idx + 1
                    )),
                    Some(_) => {}
                }
            }
        }

        assert!(
            violations.is_empty(),
            "server modules must not define orphan-rule-violating impls on slim types \
             (use an extension trait or free function instead):\n{}",
            violations.join("\n")
        );
    }
}
