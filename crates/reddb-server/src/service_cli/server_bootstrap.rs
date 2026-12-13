//! The single server bootstrap path (issue #2133).
//!
//! Collapses all server shapes into one shape detection, one [`TransportSet`]
//! of listener descriptors, and one [`BootedNode`] that binds and serves them.

use std::future::Future;
use std::pin::Pin;

use super::*;
use crate::server::tls::{self, HttpTlsProfile};
use crate::service_router::{serve_tcp_router, InProcessRouterConfig};
use crate::transport::{
    TransportDescriptor, TransportKind, TransportReadiness, TransportRole, TransportSet,
};
use crate::{GrpcServerOptions, RedDBGrpcServer};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerShape {
    Router,
    Dual,
    Grpc,
    Http,
    Wire,
    WireTls,
    Postgres,
}

impl ServerShape {
    fn detect(config: &ServerCommandConfig) -> Option<Self> {
        if config.router_bind_addr.is_some() {
            return Some(Self::Router);
        }
        match (
            config.grpc_bind_addr.is_some(),
            config.http_bind_addr.is_some(),
        ) {
            (true, true) => Some(Self::Dual),
            (true, false) => Some(Self::Grpc),
            (false, true) => Some(Self::Http),
            (false, false) if config.wire_bind_addr.is_some() => Some(Self::Wire),
            (false, false) if config.wire_tls_bind_addr.is_some() => Some(Self::WireTls),
            (false, false) if config.pg_bind_addr.is_some() => Some(Self::Postgres),
            (false, false) => None,
        }
    }

    const fn thread_name(self) -> &'static str {
        match self {
            Self::Router => "red-server-router",
            Self::Dual => "red-server-dual",
            Self::Grpc => "red-server-grpc",
            Self::Http => "red-server-http",
            Self::Wire => "red-server-wire",
            Self::WireTls => "red-server-wire-tls",
            Self::Postgres => "red-server-pg-wire",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BindPolicy {
    Fatal,
    ExplicitFatal,
    Degrade,
}

enum PreparedTransport {
    Plain,
    HttpTls {
        server_config: Arc<rustls::ServerConfig>,
        mtls: bool,
    },
    GrpcTls(crate::GrpcTlsOptions),
    WireTls(crate::wire::WireTlsConfig),
    Postgres(Option<crate::wire::WireTlsConfig>),
}

struct BoundTransport {
    descriptor: TransportDescriptor,
    listener: Option<TcpListener>,
    prepared: PreparedTransport,
}

struct ServeContext {
    config: ServerCommandConfig,
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    readiness: TransportReadiness,
    rt_config: RuntimeConfig,
    worker_threads: usize,
    grpc_server: Option<RedDBGrpcServer>,
}

type TransportFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

/// A fully initialized node whose HTTP / gRPC listeners are already bound.
pub struct BootedNode {
    config: ServerCommandConfig,
    http_tls_profile: HttpTlsProfile,
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    tokio_runtime: tokio::runtime::Runtime,
    front: Vec<BoundTransport>,
    deferred: Vec<TransportDescriptor>,
    readiness: TransportReadiness,
    rt_config: RuntimeConfig,
    worker_threads: usize,
    _backup_tasks: Option<BackupTasksHandle>,
    _telemetry_guard: Option<crate::telemetry::TelemetryGuard>,
}

impl BootedNode {
    fn boot(config: ServerCommandConfig) -> Result<Self, String> {
        let Some(shape) = ServerShape::detect(&config) else {
            return Err("at least one server bind address must be configured".to_string());
        };
        let transport_set = transport_set(&config);
        let http_tls_profile = HttpTlsProfile::from_env()?;
        if http_tls_profile != HttpTlsProfile::Default
            && !transport_set
                .descriptors()
                .iter()
                .any(|d| d.kind == TransportKind::Https)
        {
            return Err(
                "REDDB_HTTP_TLS_PROFILE needs an active HTTPS listener (--http-tls-bind)".into(),
            );
        }
        warn_plaintext_listeners(&config, &transport_set);

        let mut readiness = TransportReadiness::default();
        let mut front = Vec::new();
        let mut deferred = Vec::new();
        for descriptor in transport_set.descriptors() {
            if !matches!(descriptor.kind, TransportKind::Http | TransportKind::Grpc) {
                deferred.push(descriptor.clone());
                continue;
            }
            let listener = bind_listener_for_startup(
                &mut readiness,
                descriptor.kind.as_str(),
                &descriptor.bind_addr,
                descriptor.explicit,
            )?;
            front.push(BoundTransport {
                descriptor: descriptor.clone(),
                listener,
                prepared: PreparedTransport::Plain,
            });
        }
        resolve_degraded_front_binds(shape, &config, &mut front)?;

        let db_options = config.to_db_options()?;
        let rt_config = detect_runtime_config();
        let worker_threads = config.workers.unwrap_or(rt_config.suggested_workers);
        let tokio_runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(worker_threads)
            .thread_stack_size(rt_config.stack_size)
            .build()
            .map_err(|err| format!("tokio runtime: {err}"))?;
        let (runtime, auth_store, telemetry_guard) =
            build_runtime_and_auth_store(&config, db_options.clone())?;
        let backup_tasks = spawn_backup_tasks_if_configured(&db_options, &runtime);

        if matches!(
            shape,
            ServerShape::Router | ServerShape::Dual | ServerShape::Http
        ) {
            spawn_admin_metrics_listeners(&runtime, &auth_store);
        }

        Ok(Self {
            config,
            http_tls_profile,
            runtime,
            auth_store,
            tokio_runtime,
            front,
            deferred,
            readiness,
            rt_config,
            worker_threads,
            _backup_tasks: backup_tasks,
            _telemetry_guard: telemetry_guard,
        })
    }

    /// Open deferred listeners, attach every transport, and park on primary transport.
    pub fn run(mut self) -> Result<(), String> {
        let signal_runtime = self.runtime.clone();
        let http_tls_profile = self.http_tls_profile;
        let front = std::mem::take(&mut self.front);
        let deferred = std::mem::take(&mut self.deferred);
        let mut readiness = std::mem::take(&mut self.readiness);
        let mut context = ServeContext {
            config: self.config.clone(),
            runtime: self.runtime.clone(),
            auth_store: self.auth_store.clone(),
            readiness: TransportReadiness::default(),
            rt_config: self.rt_config.clone(),
            worker_threads: self.worker_threads,
            grpc_server: None,
        };

        self.tokio_runtime.block_on(async move {
            spawn_lifecycle_signal_handler(signal_runtime).await;

            let mut transports = front;
            for descriptor in deferred {
                if let Some(bound) = bind_deferred_transport(
                    &context.config,
                    &mut readiness,
                    descriptor,
                    http_tls_profile,
                )? {
                    transports.push(bound);
                }
            }

            context.readiness = readiness;
            context.grpc_server = build_shared_grpc_server(&context, &transports);
            let mut primary: Option<TransportFuture> = None;
            for bound in transports {
                let (kind, role) = (bound.descriptor.kind, bound.descriptor.role);
                let future = serve_transport(bound, &context)?;
                match role {
                    TransportRole::Primary => primary = Some(future),
                    TransportRole::Secondary => {
                        tokio::spawn(async move {
                            if let Err(err) = future.await {
                                log_listener_exit(kind, &err);
                            }
                        });
                    }
                }
            }
            primary
                .ok_or_else(|| "no server transport started".to_string())?
                .await
        })
    }
}

/// Build the canonical descriptor set for one server command.
pub fn transport_set(config: &ServerCommandConfig) -> TransportSet {
    let Some(shape) = ServerShape::detect(config) else {
        return TransportSet::default();
    };
    let mut descriptors = Vec::new();
    let push_desc = |descriptors: &mut Vec<TransportDescriptor>,
                     kind: TransportKind,
                     addr: &Option<String>,
                     explicit: bool,
                     role: TransportRole| {
        if let Some(bind_addr) = addr.clone() {
            descriptors.push(TransportDescriptor::new(kind, bind_addr, explicit, role));
        }
    };
    let add_wire_family = |descriptors: &mut Vec<TransportDescriptor>| {
        for (kind, addr, explicit) in [
            (
                TransportKind::Wire,
                &config.wire_bind_addr,
                config.wire_bind_explicit,
            ),
            (TransportKind::WireTls, &config.wire_tls_bind_addr, true),
            (TransportKind::Postgres, &config.pg_bind_addr, true),
        ] {
            push_desc(descriptors, kind, addr, explicit, TransportRole::Secondary);
        }
    };

    match shape {
        ServerShape::Router => push_desc(
            &mut descriptors,
            TransportKind::Router,
            &config.router_bind_addr,
            config.router_bind_explicit,
            TransportRole::Primary,
        ),
        ServerShape::Dual => {
            push_desc(
                &mut descriptors,
                TransportKind::Http,
                &config.http_bind_addr,
                config.http_bind_explicit,
                TransportRole::Secondary,
            );
            push_desc(
                &mut descriptors,
                TransportKind::Grpc,
                &config.grpc_bind_addr,
                config.grpc_bind_explicit,
                TransportRole::Primary,
            );
            add_wire_family(&mut descriptors);
            push_desc(
                &mut descriptors,
                TransportKind::Https,
                &config.http_tls_bind_addr,
                true,
                TransportRole::Secondary,
            );
            push_desc(
                &mut descriptors,
                TransportKind::GrpcTls,
                &config.grpc_tls_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::Grpc => {
            push_desc(
                &mut descriptors,
                TransportKind::Grpc,
                &config.grpc_bind_addr,
                config.grpc_bind_explicit,
                TransportRole::Primary,
            );
            add_wire_family(&mut descriptors);
            push_desc(
                &mut descriptors,
                TransportKind::GrpcTls,
                &config.grpc_tls_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::Http => {
            push_desc(
                &mut descriptors,
                TransportKind::Http,
                &config.http_bind_addr,
                config.http_bind_explicit,
                TransportRole::Primary,
            );
            add_wire_family(&mut descriptors);
            push_desc(
                &mut descriptors,
                TransportKind::Https,
                &config.http_tls_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::Wire => {
            push_desc(
                &mut descriptors,
                TransportKind::Wire,
                &config.wire_bind_addr,
                config.wire_bind_explicit,
                TransportRole::Primary,
            );
            push_desc(
                &mut descriptors,
                TransportKind::Postgres,
                &config.pg_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::WireTls => {
            push_desc(
                &mut descriptors,
                TransportKind::WireTls,
                &config.wire_tls_bind_addr,
                true,
                TransportRole::Primary,
            );
            push_desc(
                &mut descriptors,
                TransportKind::Postgres,
                &config.pg_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::Postgres => push_desc(
            &mut descriptors,
            TransportKind::Postgres,
            &config.pg_bind_addr,
            true,
            TransportRole::Primary,
        ),
    }
    TransportSet::new(descriptors)
}

/// Initialize one node and bind its front transports before serving.
pub fn bootstrap_server(config: ServerCommandConfig) -> Result<BootedNode, String> {
    BootedNode::boot(config)
}

/// The only process-level server run path.
pub fn run_server(config: ServerCommandConfig) -> Result<(), String> {
    if config.role == "witness" {
        return run_witness_server(config);
    }
    let Some(shape) = ServerShape::detect(&config) else {
        return Err("at least one server bind address must be configured".to_string());
    };
    let handle = thread::Builder::new()
        .name(shape.thread_name().to_string())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || bootstrap_server(config)?.run())
        .map_err(|err| format!("failed to spawn server thread: {err}"))?;
    handle
        .join()
        .unwrap_or_else(|_| Err("server thread panicked".to_string()))
}

fn resolve_degraded_front_binds(
    shape: ServerShape,
    config: &ServerCommandConfig,
    front: &mut Vec<BoundTransport>,
) -> Result<(), String> {
    let bound = |kind: TransportKind| {
        front
            .iter()
            .any(|t| t.descriptor.kind == kind && t.listener.is_some())
    };
    let (http_bound, grpc_bound) = (bound(TransportKind::Http), bound(TransportKind::Grpc));
    match shape {
        ServerShape::Http if !http_bound => {
            return Err(format!(
                "no HTTP listener started; implicit bind {} failed",
                config.http_bind_addr.as_deref().unwrap_or_default()
            ));
        }
        ServerShape::Grpc if !grpc_bound => {
            return Err(format!(
                "no gRPC listener started; implicit bind {} failed",
                config.grpc_bind_addr.as_deref().unwrap_or_default()
            ));
        }
        ServerShape::Dual if !http_bound && !grpc_bound => {
            return Err("no listener started; implicit HTTP and gRPC binds failed".to_string());
        }
        ServerShape::Dual if !grpc_bound => {
            for t in front
                .iter_mut()
                .filter(|t| t.descriptor.kind == TransportKind::Http)
            {
                t.descriptor.role = TransportRole::Primary;
            }
        }
        _ => {}
    }
    front.retain(|t| t.listener.is_some());
    Ok(())
}

const fn bind_policy(descriptor: &TransportDescriptor) -> BindPolicy {
    if matches!(descriptor.role, TransportRole::Primary) {
        return BindPolicy::Fatal;
    }
    match descriptor.kind {
        TransportKind::WireTls => BindPolicy::Fatal,
        TransportKind::Wire => BindPolicy::ExplicitFatal,
        _ => BindPolicy::Degrade,
    }
}

fn bind_deferred_transport(
    config: &ServerCommandConfig,
    readiness: &mut TransportReadiness,
    descriptor: TransportDescriptor,
    http_tls_profile: HttpTlsProfile,
) -> Result<Option<BoundTransport>, String> {
    let transport = descriptor.kind.as_str();
    let prepared = match descriptor.kind {
        TransportKind::Https => {
            let tls_config = resolve_http_tls_config(config)?;
            let server_config =
                tls::build_server_config_with_profile(&tls_config, http_tls_profile)
                    .map_err(|err| format!("HTTP TLS: {err}"))?;
            PreparedTransport::HttpTls {
                server_config,
                mtls: tls_config.client_ca_path.is_some(),
            }
        }
        TransportKind::GrpcTls => match resolve_grpc_tls_options(config) {
            Ok(options) => PreparedTransport::GrpcTls(options),
            Err(err) => {
                readiness.failed(
                    transport,
                    &descriptor.bind_addr,
                    descriptor.explicit,
                    format!("gRPC TLS config error: {err}"),
                );
                tracing::error!(target: "reddb::security", transport = "grpc", err = %err, "gRPC TLS config error; TLS listener will not start");
                return Ok(None);
            }
        },
        TransportKind::WireTls => match resolve_wire_tls_config(config) {
            Ok(tls) => PreparedTransport::WireTls(tls),
            Err(err) => {
                let reason = format!("redwire TLS config error: {err}");
                readiness.failed(
                    transport,
                    &descriptor.bind_addr,
                    descriptor.explicit,
                    reason.clone(),
                );
                tracing::error!(transport = "wire-tls", bind = %descriptor.bind_addr, error = %err, "fatal explicit redwire TLS config error");
                return Err(format!("explicit {reason}"));
            }
        },
        TransportKind::Postgres => PreparedTransport::Postgres(resolve_pg_wire_tls(config)),
        _ => PreparedTransport::Plain,
    };

    #[cfg(unix)]
    if descriptor.kind == TransportKind::Wire
        && (descriptor.bind_addr.starts_with("unix://") || descriptor.bind_addr.starts_with('/'))
    {
        readiness.active(transport, &descriptor.bind_addr, descriptor.explicit);
        return Ok(Some(BoundTransport {
            descriptor,
            listener: None,
            prepared,
        }));
    }

    let policy =
        if descriptor.kind == TransportKind::Https && http_tls_profile != HttpTlsProfile::Default {
            BindPolicy::Fatal
        } else {
            bind_policy(&descriptor)
        };
    let listener = match policy {
        BindPolicy::Fatal => Some(bind_fatal_listener(readiness, &descriptor)?),
        BindPolicy::ExplicitFatal => bind_listener_for_startup(
            readiness,
            transport,
            &descriptor.bind_addr,
            descriptor.explicit,
        )?,
        BindPolicy::Degrade => bind_degrading_listener(readiness, &descriptor),
    };
    Ok(listener.map(|listener| BoundTransport {
        descriptor,
        listener: Some(listener),
        prepared,
    }))
}

fn bind_fatal_listener(
    readiness: &mut TransportReadiness,
    descriptor: &TransportDescriptor,
) -> Result<TcpListener, String> {
    match bind_listener_for_startup(
        readiness,
        descriptor.kind.as_str(),
        &descriptor.bind_addr,
        descriptor.explicit,
    )? {
        Some(listener) => Ok(listener),
        None => Err(readiness
            .failed
            .last()
            .map(|f| f.reason.clone())
            .unwrap_or_else(|| {
                format!(
                    "{} listener bind {} failed",
                    descriptor.kind.as_str(),
                    descriptor.bind_addr
                )
            })),
    }
}

fn bind_degrading_listener(
    readiness: &mut TransportReadiness,
    descriptor: &TransportDescriptor,
) -> Option<TcpListener> {
    let transport = descriptor.kind.as_str();
    match TcpListener::bind(&descriptor.bind_addr) {
        Ok(listener) => {
            readiness.active(transport, &descriptor.bind_addr, descriptor.explicit);
            Some(listener)
        }
        Err(err) => {
            let reason = format!("{transport} listener bind {}: {err}", descriptor.bind_addr);
            readiness.failed(
                transport,
                &descriptor.bind_addr,
                descriptor.explicit,
                reason,
            );
            tracing::error!(transport, bind = %descriptor.bind_addr, error = %err, "non-fatal listener bind failure; listener degraded");
            None
        }
    }
}

fn build_shared_grpc_server(
    context: &ServeContext,
    transports: &[BoundTransport],
) -> Option<RedDBGrpcServer> {
    let find_addr = |kind: TransportKind| {
        transports
            .iter()
            .find(|b| b.descriptor.kind == kind)
            .map(|b| b.descriptor.bind_addr.clone())
    };
    let bind_addr = find_addr(TransportKind::Grpc).or_else(|| find_addr(TransportKind::GrpcTls))?;
    let grpc = RedDBGrpcServer::with_options(
        context.runtime.clone(),
        GrpcServerOptions {
            bind_addr: bind_addr.clone(),
            tls: None,
        },
        context.auth_store.clone(),
    );
    let http_addr = find_addr(TransportKind::Http)
        .map(|a| format!("http://{a}"))
        .unwrap_or_default();
    let wire_addr = find_addr(TransportKind::Wire).unwrap_or_default();
    Some(attach_env_supervisor(
        grpc,
        &context.runtime,
        &bind_addr,
        &http_addr,
        &wire_addr,
    ))
}

fn attach_env_supervisor(
    grpc: RedDBGrpcServer,
    runtime: &RedDBRuntime,
    bind_addr: &str,
    http_addr: &str,
    redwire_addr: &str,
) -> RedDBGrpcServer {
    let default_node_id = runtime.node_id();
    let default_advertise = format!("http://{bind_addr}");
    let profile = runtime.db().options().replication.failover_profile;

    match crate::cluster::ClusterConfig::from_env(
        &default_node_id,
        &default_advertise,
        http_addr,
        redwire_addr,
    ) {
        Ok(Some(cluster_cfg)) => {
            let sup_peers: Vec<_> = cluster_cfg
                .peers
                .iter()
                .map(crate::cluster::ClusterPeerInfo::to_supervisor_peer)
                .collect();
            let mut sup_cfg =
                crate::replication::supervisor::SupervisorConfig::from_failover_profile(
                    cluster_cfg.node_id.clone(),
                    cluster_cfg.grpc_advertise_addr.clone(),
                    sup_peers,
                    profile,
                )
                .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
            if let Ok(Some(env_sup)) = crate::replication::supervisor::SupervisorConfig::from_env(
                &cluster_cfg.node_id,
                &cluster_cfg.grpc_advertise_addr,
                profile,
                true,
            ) {
                sup_cfg.heartbeat_interval_ms = env_sup.heartbeat_interval_ms;
                sup_cfg.election_timeout_base_ms = env_sup.election_timeout_base_ms;
                sup_cfg.election_timeout_jitter_ms = env_sup.election_timeout_jitter_ms;
                sup_cfg.lease_window_ms = env_sup.lease_window_ms;
                sup_cfg.lease_safety_margin_ms = env_sup.lease_safety_margin_ms;
                sup_cfg.shared_secret = env_sup.shared_secret;
            }
            let supervisor =
                crate::replication::supervisor::SupervisorNode::new_data(runtime.clone(), sup_cfg);
            let coordinator =
                crate::cluster::LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
            coordinator.attach_runtime(runtime.clone(), tokio::runtime::Handle::current());
            tracing::info!(
                target: "reddb::cluster",
                node_id = %coordinator.node_id(),
                cluster_id = %coordinator.cluster_id(),
                peers = coordinator.config().peers.len(),
                rf = coordinator.config().replication_factor,
                "sharded multi-writer cluster coordinator attached"
            );
            return grpc.with_supervisor(supervisor);
        }
        Ok(None) => {}
        Err(err) => tracing::error!(
            target: "reddb::cluster",
            error = %err,
            "invalid cluster environment configuration; cluster coordinator disabled"
        ),
    }

    match crate::replication::supervisor::SupervisorConfig::from_env(
        &default_node_id,
        &default_advertise,
        profile,
        false,
    ) {
        Ok(Some(sup_cfg)) => grpc.with_supervisor(
            crate::replication::supervisor::SupervisorNode::new_data(runtime.clone(), sup_cfg),
        ),
        Ok(None) => grpc,
        Err(err) => {
            tracing::error!(
                target: "reddb::replication::supervisor",
                error = %err,
                "invalid supervisor environment configuration; supervisor disabled"
            );
            grpc
        }
    }
}

/// Boot a vote-only Witness node (`--role witness`, ADR 0030).
fn run_witness_server(config: ServerCommandConfig) -> Result<(), String> {
    let bind_addr = config
        .grpc_bind_addr
        .clone()
        .or_else(|| config.grpc_tls_bind_addr.clone())
        .or_else(|| config.router_bind_addr.clone())
        .unwrap_or_else(|| ServerTransport::Grpc.default_bind_addr().to_string());
    let state_dir = config
        .path
        .clone()
        .unwrap_or_else(|| PathBuf::from("reddb-witness-state"));
    let tls = match (&config.grpc_tls_cert, &config.grpc_tls_key) {
        (Some(cert), Some(key)) => Some(crate::GrpcTlsOptions {
            cert_pem: read_pem_file("witness TLS cert", cert)?,
            key_pem: read_pem_file("witness TLS key", key)?,
            client_ca_pem: config
                .grpc_tls_client_ca
                .as_deref()
                .map(|ca| read_pem_file("witness client CA", ca))
                .transpose()?,
        }),
        _ => None,
    };

    let default_node_id = format!("witness-{}", std::process::id());
    let default_advertise = format!(
        "{}://{bind_addr}",
        if tls.is_some() { "https" } else { "http" }
    );
    let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_env(
        &default_node_id,
        &default_advertise,
        crate::replication::FailoverProfile::BALANCED,
        true,
    )?
    .ok_or_else(|| "witness supervisor configuration unavailable".to_string())?;
    let supervisor =
        crate::replication::supervisor::SupervisorNode::new_witness(&state_dir, sup_cfg)?;
    let listener = TcpListener::bind(&bind_addr)
        .map_err(|err| format!("bind witness gRPC listener {bind_addr}: {err}"))?;
    let witness_server = crate::grpc::WitnessGrpcServer::new(
        supervisor,
        GrpcServerOptions {
            bind_addr: bind_addr.clone(),
            tls,
        },
    );
    let tokio_runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(config.workers.unwrap_or(2).clamp(1, 4))
        .build()
        .map_err(|err| format!("witness tokio runtime: {err}"))?;

    tracing::info!(
        target: "reddb::replication::witness",
        bind = %bind_addr,
        state_dir = %state_dir.display(),
        node_id = %witness_server.supervisor().node_id(),
        "witness supervisor online (no data plane)"
    );
    tokio_runtime
        .block_on(witness_server.serve_on(listener))
        .map_err(|err| format!("witness gRPC server: {err}"))
}

fn configure_http_server(
    context: &ServeContext,
    bind_addr: String,
    readiness: Option<TransportReadiness>,
    with_ui: bool,
) -> Result<RedDBServer, String> {
    let server = match readiness {
        Some(readiness) => build_http_server_with_transport_readiness(
            context.runtime.clone(),
            context.auth_store.clone(),
            bind_addr,
            readiness,
        ),
        None => build_http_server(
            context.runtime.clone(),
            context.auth_store.clone(),
            bind_addr,
        ),
    };
    let server = apply_http_limits(server, &context.config, &context.runtime);
    let server = apply_websocket_allowed_origins(server, &context.config);
    if with_ui {
        apply_ui_bundle(server, &context.config)
    } else {
        Ok(server)
    }
}

fn serve_transport(
    bound: BoundTransport,
    context: &ServeContext,
) -> Result<TransportFuture, String> {
    let bind_addr = bound.descriptor.bind_addr.clone();
    match (bound.descriptor.kind, bound.listener, bound.prepared) {
        (TransportKind::Router, Some(listener), PreparedTransport::Plain) => {
            let http_server = configure_http_server(context, bind_addr.clone(), None, true)?;
            let grpc_server = attach_env_supervisor(
                RedDBGrpcServer::with_options(
                    context.runtime.clone(),
                    GrpcServerOptions {
                        bind_addr: bind_addr.clone(),
                        tls: None,
                    },
                    context.auth_store.clone(),
                ),
                &context.runtime,
                &bind_addr,
                &format!("http://{bind_addr}"),
                &bind_addr,
            );
            let wire_runtime = Arc::new(context.runtime.clone());
            let (cpus, workers) = (context.rt_config.available_cpus, context.worker_threads);
            Ok(Box::pin(async move {
                tracing::info!(bind = %bind_addr, cpus, workers, "router bootstrapping");
                serve_tcp_router(InProcessRouterConfig {
                    listener,
                    bind_addr,
                    http_server,
                    grpc_server,
                    wire_runtime,
                })
                .await
                .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::Http, Some(listener), PreparedTransport::Plain) => {
            let server = configure_http_server(
                context,
                bind_addr.clone(),
                Some(context.readiness.clone()),
                true,
            )?;
            Ok(Box::pin(async move {
                tracing::info!(transport = "http", bind = %bind_addr, "listener online");
                join_http_thread(server.serve_in_background_on(listener)).await
            }))
        }
        (
            TransportKind::Https,
            Some(listener),
            PreparedTransport::HttpTls {
                server_config,
                mtls,
            },
        ) => {
            let server = configure_http_server(context, bind_addr.clone(), None, false)?;
            Ok(Box::pin(async move {
                tracing::info!(transport = "https", bind = %bind_addr, mtls = %mtls, "TLS listener online");
                join_http_thread(server.serve_tls_in_background_on(listener, server_config)).await
            }))
        }
        (TransportKind::Grpc, Some(listener), PreparedTransport::Plain) => {
            let server = shared_grpc_server(&context.grpc_server)?.with_listener_options(
                GrpcServerOptions {
                    bind_addr: bind_addr.clone(),
                    tls: None,
                },
            );
            let (cpus, workers) = (context.rt_config.available_cpus, context.worker_threads);
            Ok(Box::pin(async move {
                tracing::info!(transport = "grpc", bind = %bind_addr, cpus, workers, "listener online");
                server
                    .serve_on(listener)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::GrpcTls, Some(listener), PreparedTransport::GrpcTls(tls)) => {
            let server = shared_grpc_server(&context.grpc_server)?.with_listener_options(
                GrpcServerOptions {
                    bind_addr: bind_addr.clone(),
                    tls: Some(tls),
                },
            );
            Ok(Box::pin(async move {
                tracing::info!(transport = "grpc+tls", bind = %bind_addr, "listener online");
                server
                    .serve_on(listener)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::Wire, listener, PreparedTransport::Plain) => {
            let wire_runtime = Arc::new(context.runtime.clone());
            Ok(Box::pin(async move {
                #[cfg(unix)]
                if listener.is_none() {
                    return crate::wire::redwire::listener::start_redwire_unix_listener(
                        &bind_addr,
                        wire_runtime,
                    )
                    .await
                    .map_err(|err| err.to_string());
                }
                let listener = into_tokio_listener(
                    listener.expect("TCP wire descriptor carries a bound listener"),
                )?;
                crate::wire::redwire::listener::start_redwire_listener_on(listener, wire_runtime)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::WireTls, Some(listener), PreparedTransport::WireTls(tls)) => {
            let wire_runtime = Arc::new(context.runtime.clone());
            Ok(Box::pin(async move {
                let listener = into_tokio_listener(listener)?;
                tracing::info!(transport = "redwire+tls", bind = %bind_addr, "listener online");
                crate::wire::start_redwire_tls_listener_on(listener, wire_runtime, &tls)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::Postgres, Some(listener), PreparedTransport::Postgres(tls)) => {
            let pg_runtime = Arc::new(context.runtime.clone());
            Ok(Box::pin(async move {
                let listener = into_tokio_listener(listener)?;
                let scram_auth = match std::env::var("REDDB_PG_AUTH_METHOD").as_deref() {
                    Ok("password") | Err(std::env::VarError::NotPresent) => false,
                    Ok("scram-sha-256") => true,
                    _ => {
                        return Err("REDDB_PG_AUTH_METHOD must be password or scram-sha-256".into())
                    }
                };
                let pg_config = crate::wire::PgWireConfig {
                    scram_auth,
                    bind_addr,
                    tls,
                    ..Default::default()
                };
                crate::wire::start_pg_wire_listener_on(listener, pg_config, pg_runtime)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        _ => Err("transport descriptor preparation mismatch".to_string()),
    }
}

fn shared_grpc_server(server: &Option<RedDBGrpcServer>) -> Result<RedDBGrpcServer, String> {
    server
        .clone()
        .ok_or_else(|| "gRPC transport served without a bootstrapped gRPC server".to_string())
}

fn into_tokio_listener(listener: TcpListener) -> Result<tokio::net::TcpListener, String> {
    listener
        .set_nonblocking(true)
        .map_err(|err| err.to_string())?;
    tokio::net::TcpListener::from_std(listener).map_err(|err| err.to_string())
}

async fn join_http_thread(handle: thread::JoinHandle<std::io::Result<()>>) -> Result<(), String> {
    match tokio::task::spawn_blocking(move || handle.join()).await {
        Ok(Ok(Ok(()))) => Err("HTTP server exited unexpectedly".to_string()),
        Ok(Ok(Err(err))) => Err(err.to_string()),
        Ok(Err(_)) => Err("HTTP server thread panicked".to_string()),
        Err(join_err) => Err(format!("HTTP server monitor task failed: {join_err}")),
    }
}

fn log_listener_exit(kind: TransportKind, err: &str) {
    match kind {
        TransportKind::Wire => tracing::error!(err, "redwire listener error"),
        TransportKind::WireTls => tracing::error!(err, "redwire+tls listener error"),
        TransportKind::Postgres => tracing::error!(err, "pg wire listener error"),
        TransportKind::GrpcTls => {
            tracing::error!(transport = "grpc+tls", err, "gRPC TLS listener error")
        }
        _ => tracing::error!(transport = kind.as_str(), err, "listener error"),
    }
}

fn warn_plaintext_listeners(config: &ServerCommandConfig, transports: &TransportSet) {
    let postgres_tls_configured = config.wire_tls_bind_addr.is_some()
        || (config.wire_tls_cert.is_some() && config.wire_tls_key.is_some());
    for descriptor in transports.descriptors() {
        if !plaintext_listener_needs_warning(descriptor, postgres_tls_configured) {
            continue;
        }
        let message = format!(
            "⚠ {} listener on {} is plaintext and reachable beyond this host — \
             credentials and data cross the network in clear; configure TLS or \
             bind to loopback behind a TLS-terminating proxy",
            descriptor.kind.as_str(),
            descriptor.bind_addr
        );
        eprintln!("{message}");
        tracing::warn!(
            target: "reddb::security",
            transport = descriptor.kind.as_str(),
            bind = %descriptor.bind_addr,
            "{message}"
        );
    }
}

fn plaintext_listener_needs_warning(
    descriptor: &TransportDescriptor,
    postgres_tls_configured: bool,
) -> bool {
    let plaintext = match descriptor.kind {
        TransportKind::Router | TransportKind::Http | TransportKind::Grpc | TransportKind::Wire => {
            true
        }
        TransportKind::Postgres => !postgres_tls_configured,
        TransportKind::Https | TransportKind::GrpcTls | TransportKind::WireTls => false,
    };
    plaintext && !crate::transport::is_loopback_bind(&descriptor.bind_addr)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plaintext_listener_warnings_are_independent_of_parallel_tls() {
        for (kind, bind, expected) in [
            (TransportKind::Http, "0.0.0.0:5000", true),
            (TransportKind::Https, "0.0.0.0:5443", false),
            (TransportKind::Http, "127.0.0.1:5000", false),
            (TransportKind::Router, "0.0.0.0:5050", true),
            (TransportKind::Postgres, "0.0.0.0:5432", false),
        ] {
            let descriptor =
                TransportDescriptor::new(kind, bind.to_string(), true, TransportRole::Secondary);
            assert_eq!(
                plaintext_listener_needs_warning(&descriptor, true),
                expected
            );
        }
    }
}
