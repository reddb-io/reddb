use std::future::Future;
use std::pin::Pin;

use super::starting_port::StartingPort;
use super::*;
use crate::operational_bootstrap::{OperationalBootstrapPlan, OperationalTopology};
use crate::replication::supervisor::SupervisorNode;
mod coordination;
use crate::server::tls::{self, HttpTlsProfile};
use crate::startup::StartupPolicy;
use crate::transport::{
    TransportDescriptor, TransportKind, TransportReadiness, TransportRole, TransportSet,
};
use coordination::{start_coordination, Coordination};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerShape {
    Router,
    Dual,
    Grpc,
    DataTls,
    Http,
    Wire,
    WireTls,
    Postgres,
}

impl ServerShape {
    fn detect(config: &ServerCommandConfig) -> Option<Self> {
        if config.role == "data" && config.grpc_tls_bind_addr.is_some() {
            return Some(Self::DataTls);
        }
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
            Self::Grpc | Self::DataTls => "red-server-grpc",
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
    starting: Option<StartingPort>,
}

struct ServeContext {
    sensor: Option<crate::edge_sync::sensor::SensorServer>,
    config: ServerCommandConfig,
    http_limits: Option<crate::server::HttpLimitsResolved>,
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    readiness: TransportReadiness,
    rt_config: RuntimeConfig,
    worker_threads: usize,
    grpc_server: Option<RedDBGrpcServer>,
}

#[derive(Debug)]
pub struct ServerStartup {
    pub policy: StartupPolicy,
    coordination: Coordination,
}

impl ServerStartup {
    pub fn resolve(plan: &OperationalBootstrapPlan, policy: Option<&str>) -> Result<Self, String> {
        Self::resolve_inputs(
            plan.topology,
            &plan.process_role,
            &plan.config_file_path,
            policy,
        )
    }
    fn from_env(role: &str) -> Result<Self, String> {
        let topology = env_nonempty("REDDB_TOPOLOGY")
            .as_deref()
            .and_then(OperationalTopology::parse)
            .unwrap_or(if role == "data" {
                OperationalTopology::Cluster
            } else {
                OperationalTopology::Standalone
            });
        Self::resolve_inputs(
            topology,
            role,
            &crate::runtime::config_overlay::config_file_path(),
            None,
        )
    }
    fn resolve_inputs(
        topology: OperationalTopology,
        role: &str,
        path: &str,
        policy: Option<&str>,
    ) -> Result<Self, String> {
        let environment = env_nonempty("REDDB_STARTUP_POLICY");
        let policy = StartupPolicy::resolve(path, policy.or(environment.as_deref()))?;
        if role == "data" && topology != OperationalTopology::Cluster {
            return Err("data requires cluster topology".into());
        }
        let coordination = match role {
            "witness" | "router" => Coordination::Local,
            _ => Coordination::resolve(topology)?,
        };
        if role == "sensor"
            && (topology != OperationalTopology::Standalone || coordination != Coordination::Local)
        {
            return Err(
                "sensor requires standalone topology without cluster or supervisor peers".into(),
            );
        }
        Ok(Self {
            policy,
            coordination,
        })
    }
}

type TransportFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

pub struct BootedNode {
    config: ServerCommandConfig,
    coordination: Coordination,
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

fn validate_peer_transport(
    coordination: &Coordination,
    transports: &TransportSet,
) -> Result<(), String> {
    if *coordination != Coordination::Local
        && !transports
            .descriptors()
            .iter()
            .any(|t| supports_peers(t.kind))
    {
        return Err("peer coordination requires a gRPC listener or the shared port".into());
    }
    Ok(())
}

fn validate_data_node(
    config: &ServerCommandConfig,
    coordination: &Coordination,
) -> Result<(), String> {
    if config.role != "data" {
        return Ok(());
    }
    if !matches!(coordination, Coordination::Cluster { .. })
        || config.storage_profile.deploy_profile != DeployProfile::Cluster
        || config.primary_addr.is_some()
        || config.read_only
    {
        return Err("data requires writable cluster storage and cluster peers".into());
    }
    if config.grpc_bind_addr.is_some() == config.grpc_tls_bind_addr.is_some()
        || config.router_bind_addr.is_some()
        || config.http_bind_addr.is_some()
        || config.http_tls_bind_addr.is_some()
        || config.wire_bind_addr.is_some()
        || config.wire_tls_bind_addr.is_some()
        || config.pg_bind_addr.is_some()
        || config.ui
        || config.ui_dir.is_some()
    {
        return Err("data accepts one peer gRPC listener and no client listeners or UI".into());
    }
    Ok(())
}

impl BootedNode {
    fn boot(config: ServerCommandConfig, startup: ServerStartup) -> Result<Self, String> {
        validate_data_node(&config, &startup.coordination)?;
        let Some(shape) = ServerShape::detect(&config) else {
            return Err("at least one server bind address must be configured".to_string());
        };
        let transport_set = transport_set(&config);
        validate_peer_transport(&startup.coordination, &transport_set)?;
        if startup.coordination != Coordination::Local {
            startup
                .coordination
                .validate_peers(&std::env::var("REDDB_NODE_ID").unwrap_or_default())?;
        }
        let http_tls_profile = HttpTlsProfile::from_env()?;
        if http_tls_profile != HttpTlsProfile::Default
            && !transport_set
                .descriptors()
                .iter()
                .any(|descriptor| descriptor.kind == TransportKind::Https)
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
            let mut descriptor = descriptor.clone();
            if let Some(listener) = &listener {
                descriptor.bind_addr = bound_addr(&descriptor.bind_addr, listener.local_addr());
            }
            front.push(BoundTransport {
                descriptor,
                listener,
                prepared: PreparedTransport::Plain,
                starting: None,
            });
        }
        resolve_degraded_front_binds(shape, &config, &mut front)?;
        if config.role != "data" {
            for bound in &mut front {
                bound.starting = bound.listener.as_ref().and_then(StartingPort::answer);
            }
        }
        let mut db_options = config.to_db_options()?;
        if config.role == "data" && db_options.read_only {
            return Err("data requires writable cluster storage".into());
        }
        if config.role == "sensor"
            && (db_options.read_only
                || config.primary_addr.is_some()
                || db_options.storage_profile.deploy_profile != DeployProfile::Embedded
                || db_options.storage_profile.replica_count != 0
                || startup.coordination != Coordination::Local)
        {
            return Err(
                "sensor requires writable embedded storage without replication or peers".into(),
            );
        }
        db_options.startup_policy = startup.policy;
        db_options.prepare_topology = startup.coordination != Coordination::Local
            || db_options.replication.role != crate::replication::ReplicationRole::Standalone;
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
        tracing::info!(
            target: "reddb::startup",
            policy = ?startup.policy,
            coordination = startup.coordination.name(),
            workers = worker_threads,
            "server startup plan"
        );
        let backup_tasks = spawn_backup_tasks_if_configured(&db_options, &runtime);
        Ok(Self {
            config,
            coordination: startup.coordination,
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
    pub fn run(mut self) -> Result<(), String> {
        let signal_runtime = self.runtime.clone();
        let http_tls_profile = self.http_tls_profile;
        let front = std::mem::take(&mut self.front);
        let deferred = std::mem::take(&mut self.deferred);
        let mut readiness = std::mem::take(&mut self.readiness);
        let mut context = ServeContext {
            sensor: None,
            config: self.config.clone(),
            http_limits: matches!(
                ServerShape::detect(&self.config),
                Some(ServerShape::Router | ServerShape::Dual | ServerShape::Http)
            )
            .then(|| configure_http_budget(&self.config, &self.runtime)),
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
            if self.config.role == "sensor" {
                if !transports.iter().any(|bound| {
                    bound.listener.is_some()
                        && matches!(
                            bound.descriptor.kind,
                            TransportKind::Http | TransportKind::Https | TransportKind::Router
                        )
                }) {
                    return Err("sensor requires an HTTP, HTTPS or shared listener".into());
                }
                let path = self
                    .config
                    .path
                    .as_deref()
                    .ok_or("sensor requires a persistent --path")?;
                context.sensor = Some(crate::edge_sync::sensor::SensorServer::from_env(path)?);
            }
            let peer = transports
                .iter()
                .map(|bound| &bound.descriptor)
                .find(|t| supports_peers(t.kind));
            let supervisor = if self.coordination == Coordination::Local {
                None
            } else {
                let peer = peer.ok_or("no peer listener available after binding transports")?;
                let address = |kind| {
                    transports
                        .iter()
                        .map(|bound| &bound.descriptor)
                        .find(|t| t.kind == kind || t.kind == TransportKind::Router)
                        .map(|t| t.bind_addr.as_str())
                };
                let http_addr = address(TransportKind::Http)
                    .map(|a| format!("http://{a}"))
                    .unwrap_or_default();
                let redwire_addr = address(TransportKind::Wire).unwrap_or_default();
                let scheme = if peer.kind == TransportKind::GrpcTls {
                    "https"
                } else {
                    "http"
                };
                Some(start_coordination(
                    self.coordination,
                    &context.runtime,
                    &format!("{scheme}://{}", peer.bind_addr),
                    &http_addr,
                    redwire_addr,
                    context.config.role == "data",
                )?)
            };
            context.grpc_server =
                peer.map(|peer| build_shared_grpc_server(&context, peer, supervisor));
            let mut primary: Option<TransportFuture> = None;
            let mut maintenance = start_server_maintenance(&context.runtime, &context.auth_store);
            for bound in transports {
                let kind = bound.descriptor.kind;
                let role = bound.descriptor.role;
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
            let Some(primary) = primary else {
                return Err("no server transport started".to_string());
            };
            if context.http_limits.is_some() {
                spawn_admin_metrics_listeners(&context.runtime, &context.auth_store);
            }
            let result = primary.await;
            maintenance.shutdown().await;
            result
        })
    }
}

pub fn transport_set(config: &ServerCommandConfig) -> TransportSet {
    let Some(shape) = ServerShape::detect(config) else {
        return TransportSet::default();
    };
    let mut descriptors = Vec::new();
    match shape {
        ServerShape::Router => push(
            &mut descriptors,
            TransportKind::Router,
            &config.router_bind_addr,
            config.router_bind_explicit,
            TransportRole::Primary,
        ),
        ServerShape::Dual => {
            push(
                &mut descriptors,
                TransportKind::Http,
                &config.http_bind_addr,
                config.http_bind_explicit,
                TransportRole::Secondary,
            );
            push(
                &mut descriptors,
                TransportKind::Grpc,
                &config.grpc_bind_addr,
                config.grpc_bind_explicit,
                TransportRole::Primary,
            );
            push_wire_family(&mut descriptors, config);
            push(
                &mut descriptors,
                TransportKind::Https,
                &config.http_tls_bind_addr,
                true,
                TransportRole::Secondary,
            );
            push(
                &mut descriptors,
                TransportKind::GrpcTls,
                &config.grpc_tls_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::DataTls => push(
            &mut descriptors,
            TransportKind::GrpcTls,
            &config.grpc_tls_bind_addr,
            true,
            TransportRole::Primary,
        ),
        ServerShape::Grpc => {
            push(
                &mut descriptors,
                TransportKind::Grpc,
                &config.grpc_bind_addr,
                config.grpc_bind_explicit,
                TransportRole::Primary,
            );
            push_wire_family(&mut descriptors, config);
            push(
                &mut descriptors,
                TransportKind::GrpcTls,
                &config.grpc_tls_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::Http => {
            push(
                &mut descriptors,
                TransportKind::Http,
                &config.http_bind_addr,
                config.http_bind_explicit,
                TransportRole::Primary,
            );
            push_wire_family(&mut descriptors, config);
            push(
                &mut descriptors,
                TransportKind::Https,
                &config.http_tls_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::Wire => {
            push(
                &mut descriptors,
                TransportKind::Wire,
                &config.wire_bind_addr,
                config.wire_bind_explicit,
                TransportRole::Primary,
            );
            push(
                &mut descriptors,
                TransportKind::Postgres,
                &config.pg_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::WireTls => {
            push(
                &mut descriptors,
                TransportKind::WireTls,
                &config.wire_tls_bind_addr,
                true,
                TransportRole::Primary,
            );
            push(
                &mut descriptors,
                TransportKind::Postgres,
                &config.pg_bind_addr,
                true,
                TransportRole::Secondary,
            );
        }
        ServerShape::Postgres => push(
            &mut descriptors,
            TransportKind::Postgres,
            &config.pg_bind_addr,
            true,
            TransportRole::Primary,
        ),
    }
    TransportSet::new(descriptors)
}

pub fn bootstrap_server(config: ServerCommandConfig) -> Result<BootedNode, String> {
    let startup = ServerStartup::from_env(&config.role)?;
    BootedNode::boot(config, startup)
}

pub fn run_server(config: ServerCommandConfig) -> Result<(), String> {
    ServerStartup::from_env(&config.role)?.run(config)
}

impl ServerStartup {
    pub fn run(self, config: ServerCommandConfig) -> Result<(), String> {
        if config.role == "witness" {
            return run_witness_server(config);
        }
        if config.role == "router" {
            return run_stateless_router_server(config);
        }
        let Some(shape) = ServerShape::detect(&config) else {
            return Err("at least one server bind address must be configured".to_string());
        };
        let handle = thread::Builder::new()
            .name(shape.thread_name().to_string())
            .stack_size(8 * 1024 * 1024)
            .spawn(move || BootedNode::boot(config, self)?.run())
            .map_err(|err| format!("failed to spawn server thread: {err}"))?;
        match handle.join() {
            Ok(result) => result,
            Err(_) => Err("server thread panicked".to_string()),
        }
    }
}

fn push(
    descriptors: &mut Vec<TransportDescriptor>,
    kind: TransportKind,
    bind_addr: &Option<String>,
    explicit: bool,
    role: TransportRole,
) {
    if let Some(bind_addr) = bind_addr.clone() {
        descriptors.push(TransportDescriptor::new(kind, bind_addr, explicit, role));
    }
}

fn push_wire_family(descriptors: &mut Vec<TransportDescriptor>, config: &ServerCommandConfig) {
    push(
        descriptors,
        TransportKind::Wire,
        &config.wire_bind_addr,
        config.wire_bind_explicit,
        TransportRole::Secondary,
    );
    push(
        descriptors,
        TransportKind::WireTls,
        &config.wire_tls_bind_addr,
        true,
        TransportRole::Secondary,
    );
    push(
        descriptors,
        TransportKind::Postgres,
        &config.pg_bind_addr,
        true,
        TransportRole::Secondary,
    );
}

fn resolve_degraded_front_binds(
    shape: ServerShape,
    config: &ServerCommandConfig,
    front: &mut Vec<BoundTransport>,
) -> Result<(), String> {
    let bound = |kind: TransportKind| {
        front
            .iter()
            .any(|transport| transport.descriptor.kind == kind && transport.listener.is_some())
    };
    let http_bound = bound(TransportKind::Http);
    let grpc_bound = bound(TransportKind::Grpc);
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
            for transport in front.iter_mut() {
                if transport.descriptor.kind == TransportKind::Http {
                    transport.descriptor.role = TransportRole::Primary;
                }
            }
        }
        _ => {}
    }
    front.retain(|transport| transport.listener.is_some());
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
    mut descriptor: TransportDescriptor,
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
                let reason = format!("gRPC TLS config error: {err}");
                if config.role == "data" {
                    return Err(reason);
                }
                readiness.failed(
                    transport,
                    &descriptor.bind_addr,
                    descriptor.explicit,
                    reason,
                );
                tracing::error!(
                    target: "reddb::security",
                    transport = "grpc",
                    err = %err,
                    "gRPC TLS config error; TLS listener will not start"
                );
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
                tracing::error!(
                    transport = "wire-tls",
                    bind = %descriptor.bind_addr,
                    error = %err,
                    "fatal explicit redwire TLS config error"
                );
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
            starting: None,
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
    let Some(listener) = listener else {
        return Ok(None);
    };
    descriptor.bind_addr = bound_addr(&descriptor.bind_addr, listener.local_addr());
    Ok(Some(BoundTransport {
        descriptor,
        listener: Some(listener),
        prepared,
        starting: None,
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
    ) {
        Ok(Some(listener)) => Ok(listener),
        Ok(None) => Err(readiness
            .failed
            .last()
            .map(|failure| failure.reason.clone())
            .unwrap_or_else(|| {
                format!(
                    "{} listener bind {} failed",
                    descriptor.kind.as_str(),
                    descriptor.bind_addr
                )
            })),
        Err(err) => Err(err),
    }
}

fn bind_degrading_listener(
    readiness: &mut TransportReadiness,
    descriptor: &TransportDescriptor,
) -> Option<TcpListener> {
    let transport = descriptor.kind.as_str();
    match TcpListener::bind(&descriptor.bind_addr) {
        Ok(listener) => {
            let bind_addr = bound_addr(&descriptor.bind_addr, listener.local_addr());
            readiness.active(transport, &bind_addr, descriptor.explicit);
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
            tracing::error!(
                transport,
                bind = %descriptor.bind_addr,
                error = %err,
                "non-fatal listener bind failure; listener degraded"
            );
            None
        }
    }
}

fn supports_peers(kind: TransportKind) -> bool {
    matches!(
        kind,
        TransportKind::Grpc | TransportKind::GrpcTls | TransportKind::Router
    )
}

fn build_shared_grpc_server(
    context: &ServeContext,
    peer: &TransportDescriptor,
    supervisor: Option<Arc<SupervisorNode>>,
) -> RedDBGrpcServer {
    let mut grpc = RedDBGrpcServer::with_options(
        context.runtime.clone(),
        GrpcServerOptions {
            bind_addr: peer.bind_addr.clone(),
            tls: None,
        },
        context.auth_store.clone(),
    );
    if let Some(supervisor) = supervisor {
        grpc = grpc.with_supervisor(supervisor);
    }
    grpc.with_data_only(context.config.role == "data")
}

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
        (Some(cert), Some(key)) => {
            let cert_pem = std::fs::read(cert)
                .map_err(|err| format!("read witness TLS cert {}: {err}", cert.display()))?;
            let key_pem = std::fs::read(key)
                .map_err(|err| format!("read witness TLS key {}: {err}", key.display()))?;
            let client_ca_pem = config
                .grpc_tls_client_ca
                .as_ref()
                .map(|ca| {
                    std::fs::read(ca)
                        .map_err(|err| format!("read witness client CA {}: {err}", ca.display()))
                })
                .transpose()?;
            Some(crate::GrpcTlsOptions {
                cert_pem,
                key_pem,
                client_ca_pem,
            })
        }
        _ => None,
    };
    let default_node_id = format!("witness-{}", std::process::id());
    let default_advertise = format!(
        "{}://{bind_addr}",
        if tls.is_some() { "https" } else { "http" }
    );
    let (sup_cfg, inventory_id) =
        build_witness_supervisor_config(&default_node_id, &default_advertise)?;
    crate::utils::check_protecting_switches()?;
    let no_auth = config.no_auth || env_truthy("REDDB_NO_AUTH") || env_truthy("REDDB_DEV");
    let preset = config.bootstrap.resolved_preset_for_options()?;
    if !no_auth {
        check_preset(&preset)?;
    }
    let auth_enabled = !no_auth
        && (config.auth
            || config.require_auth
            || env_truthy("REDDB_AUTH")
            || env_truthy("REDDB_REQUIRE_AUTH")
            || matches!(preset.as_str(), PRESET_PRODUCTION | PRESET_CLOUD));
    require_supervisor_secret(auth_enabled, &sup_cfg)?;
    let managed = inventory_id.is_some();
    let supervisor = crate::replication::supervisor::SupervisorNode::new_witness_with_inventory(
        &state_dir,
        sup_cfg,
        inventory_id,
    )?;
    let listener = TcpListener::bind(&bind_addr)
        .map_err(|err| format!("bind witness gRPC listener {bind_addr}: {err}"))?;
    let bound_addr = bound_addr(&bind_addr, listener.local_addr());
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
        bind = %bound_addr,
        state_dir = %state_dir.display(),
        node_id = %witness_server.supervisor().node_id(),
        managed,
        "witness supervisor online (no data plane)"
    );
    tokio_runtime
        .block_on(witness_server.serve_on(listener))
        .map_err(|err| format!("witness gRPC server: {err}"))
}

fn build_witness_supervisor_config(
    default_node_id: &str,
    advertise_addr: &str,
) -> Result<
    (
        crate::replication::supervisor::SupervisorConfig,
        Option<String>,
    ),
    String,
> {
    let profile = RedDBOptions::default().replication.failover_profile;
    let managed = std::env::var("REDDB_CLUSTER_VOTERS").is_ok_and(|v| !v.trim().is_empty());
    let has_cluster_peers = crate::utils::secret_from_env("REDDB_CLUSTER_PEERS")?.is_some();
    if managed || has_cluster_peers {
        let Some(mut cluster_cfg) =
            crate::cluster::ClusterConfig::from_env(default_node_id, advertise_addr, "", "")?
        else {
            return Err("REDDB_CLUSTER_VOTERS requires REDDB_CLUSTER_PEERS".into());
        };
        normalize_witness_cluster_config(&mut cluster_cfg);
        let mut sup_cfg = build_sharded_supervisor_config(&mut cluster_cfg, profile, managed)?;
        sup_cfg.cluster_id = Some(cluster_cfg.cluster_id.clone());
        if let Some(local_fd) = cluster_cfg.failure_domains.get(&sup_cfg.node_id) {
            sup_cfg.failure_domains = local_fd.as_map().clone();
        }
        let inventory_id = if managed {
            Some(cluster_cfg.prepare_inventory(&mut sup_cfg)?)
        } else {
            None
        };
        return Ok((sup_cfg, inventory_id));
    }
    let mut sup_cfg = crate::replication::supervisor::SupervisorConfig::from_env(
        default_node_id,
        advertise_addr,
        profile,
        true,
    )?
    .ok_or_else(|| "witness supervisor configuration unavailable".to_string())?;
    if let Ok(raw_domains) = std::env::var("REDDB_CLUSTER_FAILURE_DOMAINS") {
        let trimmed = raw_domains.trim();
        if !trimmed.is_empty() {
            let domains =
                crate::cluster::failure_domain::FailureDomainMap::parse_cluster_env(trimmed)
                    .map_err(|err| format!("REDDB_CLUSTER_FAILURE_DOMAINS: {err}"))?;
            if let Some(local_fd) = domains.get(&sup_cfg.node_id) {
                sup_cfg.failure_domains = local_fd.as_map().clone();
            }
        }
    }
    Ok((sup_cfg, None))
}

fn normalize_witness_cluster_config(cluster_cfg: &mut crate::cluster::ClusterConfig) {
    cluster_cfg.http_advertise_addr.clear();
    cluster_cfg.redwire_advertise_addr.clear();
    if let Some(local_peer) = cluster_cfg
        .peers
        .iter_mut()
        .find(|peer| peer.node_id == cluster_cfg.node_id)
    {
        local_peer.is_witness = true;
        local_peer.http_addr.clear();
        local_peer.redwire_addr.clear();
        if local_peer.grpc_addr.is_empty() {
            local_peer.grpc_addr = cluster_cfg.grpc_advertise_addr.clone();
        }
    } else {
        let mut local_peer = crate::cluster::ClusterPeerInfo::witness(
            cluster_cfg.node_id.clone(),
            cluster_cfg.grpc_advertise_addr.clone(),
        );
        if let Some(local_fd) = cluster_cfg.failure_domains.get(&cluster_cfg.node_id) {
            local_peer.failure_domains = local_fd.as_map().clone();
        }
        cluster_cfg.peers.push(local_peer);
    }
    assert!(
        cluster_cfg.peers.iter().any(|peer| {
            peer.node_id == cluster_cfg.node_id
                && peer.is_witness
                && peer.http_addr.is_empty()
                && peer.redwire_addr.is_empty()
        }),
        "invariant: normalized witness cluster config marks local node as witness without data endpoints"
    );
}

fn run_stateless_router_server(config: ServerCommandConfig) -> Result<(), String> {
    let http_bind_addr = config
        .http_bind_addr
        .clone()
        .unwrap_or_else(|| ServerTransport::Http.default_bind_addr().to_string());
    let wire_bind_addr = config
        .wire_bind_addr
        .clone()
        .unwrap_or_else(|| ServerTransport::Wire.default_bind_addr().to_string());
    let default_node_id = format!("router-{}", std::process::id());
    let mut router_cfg = crate::cluster::StatelessRouterConfig::from_env(
        &default_node_id,
        http_bind_addr.clone(),
        wire_bind_addr.clone(),
    )?;
    if config.pg_bind_addr.is_some() {
        router_cfg.pg_bind_addr = config.pg_bind_addr.clone();
    }
    let pg_bind_addr = router_cfg.pg_bind_addr.clone();
    let client_grpc_addr = env_nonempty("REDDB_ROUTER_GRPC_BIND");
    let pg_tls = pg_bind_addr
        .as_ref()
        .and_then(|_| resolve_pg_wire_tls(&config));
    let router = crate::cluster::StatelessRouterNode::new(router_cfg)?;
    let tokio_runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(config.workers.unwrap_or(2).clamp(1, 8))
        .thread_stack_size(crate::storage::query::nesting::STATEMENT_STACK_BYTES)
        .build()
        .map_err(|err| format!("stateless router tokio runtime: {err}"))?;
    let result = tokio_runtime.block_on(async move {
        #[cfg(unix)]
        let shutdown = router_shutdown_signal()
            .map_err(|err| format!("install stateless router signal handlers: {err}"))?;
        #[cfg(not(unix))]
        let shutdown = tokio::signal::ctrl_c();
        let http_listener = tokio::net::TcpListener::bind(&http_bind_addr)
            .await
            .map_err(|err| format!("bind stateless router HTTP {http_bind_addr}: {err}"))?;
        let wire_listener = tokio::net::TcpListener::bind(&wire_bind_addr)
            .await
            .map_err(|err| format!("bind stateless router RedWire {wire_bind_addr}: {err}"))?;
        let grpc_listener = match client_grpc_addr {
            Some(addr) => {
                let listener = tokio::net::TcpListener::bind(&addr)
                    .await
                    .map_err(|err| format!("bind stateless router gRPC {addr}: {err}"))?;
                tracing::info!(
                    target: "reddb::cluster::stateless_router",
                    grpc = %bound_addr(&addr, listener.local_addr()),
                    "stateless cluster router client gRPC listener online"
                );
                Some(listener)
            }
            None => None,
        };
        let pg_listener = match pg_bind_addr {
            Some(ref addr) => {
                let listener = tokio::net::TcpListener::bind(addr)
                    .await
                    .map_err(|err| format!("bind stateless router PGWire {addr}: {err}"))?;
                let bound = bound_addr(addr, listener.local_addr());
                tracing::info!(
                    target: "reddb::cluster::stateless_router",
                    node_id = %router.config().node_id,
                    pg = %bound,
                    tls = pg_tls.is_some(),
                    "stateless cluster router PGWire listener online"
                );
                Some((listener, pg_tls))
            }
            None => None,
        };
        tracing::info!(
            target: "reddb::cluster::stateless_router",
            node_id = %router.config().node_id,
            http = %bound_addr(&http_bind_addr, http_listener.local_addr()),
            wire = %bound_addr(&wire_bind_addr, wire_listener.local_addr()),
            "stateless cluster router online (zero local storage)"
        );
        serve_stateless_router(
            router,
            http_listener,
            wire_listener,
            pg_listener,
            grpc_listener,
            shutdown,
        )
        .await
    });
    tokio_runtime.shutdown_timeout(Duration::from_secs(2));
    result
}

#[cfg(unix)]
fn router_shutdown_signal() -> std::io::Result<impl Future<Output = std::io::Result<()>>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            event = terminate.recv() => event,
            event = interrupt.recv() => event,
        }
        .ok_or_else(|| std::io::Error::other("router signal stream closed"))
    })
}

async fn serve_stateless_router(
    router: Arc<crate::cluster::StatelessRouterNode>,
    http_listener: tokio::net::TcpListener,
    wire_listener: tokio::net::TcpListener,
    pg_listener: Option<(tokio::net::TcpListener, Option<crate::wire::WireTlsConfig>)>,
    grpc_listener: Option<tokio::net::TcpListener>,
    shutdown: impl Future<Output = std::io::Result<()>>,
) -> Result<(), String> {
    let watcher = router.spawn_topology_watcher();
    let grpc_router = Arc::clone(&router);
    let grpc_future = async move {
        match grpc_listener {
            Some(listener) => grpc_router.serve_client_grpc(listener).await,
            None => std::future::pending().await,
        }
    };
    let pg_router = Arc::clone(&router);
    let pg_future = async move {
        match pg_listener {
            Some((listener, tls)) => pg_router.serve_pgwire(listener, tls).await,
            None => std::future::pending::<Result<(), String>>().await,
        }
    };
    let (stop_http, stopped) = tokio::sync::oneshot::channel::<()>();
    let http = Arc::clone(&router).serve_http_until(http_listener, async move {
        let _ = stopped.await;
    });
    tokio::pin!(http);
    let drain_budget = router
        .config()
        .rpc_timeout
        .saturating_mul(2)
        .saturating_add(Duration::from_secs(1));
    let result = tokio::select! {
        res = &mut http => res,
        res = router.serve_redwire(wire_listener) => res,
        res = pg_future => res,
        res = grpc_future => res,
        res = shutdown => {
            let _ = stop_http.send(());
            let drained = tokio::time::timeout(drain_budget, http).await
                .unwrap_or_else(|_| Err("router HTTP shutdown exceeded the drain timeout".into()));
            res.map_err(|err| format!("stateless router shutdown: {err}")).and(drained)
        },
    };
    watcher.abort();
    let _ = watcher.await;
    result
}

fn require_supervisor_secret(
    auth_enabled: bool,
    config: &crate::replication::supervisor::SupervisorConfig,
) -> Result<(), String> {
    if auth_enabled
        && config
            .shared_secret
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
    {
        return Err("authenticated supervisor requires REDDB_SUPERVISOR_SHARED_SECRET".into());
    }
    Ok(())
}

fn serve_transport(
    bound: BoundTransport,
    context: &ServeContext,
) -> Result<TransportFuture, String> {
    let ServeContext {
        sensor,
        config,
        http_limits,
        runtime,
        auth_store,
        readiness,
        rt_config,
        worker_threads,
        grpc_server,
    } = context;
    let http_limits = || http_limits.ok_or("HTTP listener without a configured budget");
    let bind_addr = bound.descriptor.bind_addr.clone();
    let kept = bound.starting.map(StartingPort::finish).unwrap_or_default();
    match (bound.descriptor.kind, bound.listener, bound.prepared) {
        (TransportKind::Router, Some(listener), PreparedTransport::Plain) => {
            let http_server =
                build_http_server(runtime.clone(), auth_store.clone(), bind_addr.clone());
            let http_server = http_server.with_listener_limits(http_limits()?);
            let http_server = apply_websocket_allowed_origins(http_server, config);
            let mut http_server = apply_ui_bundle(http_server, config)?;
            crate::edge_sync::sensor::configure_listener(&mut http_server, sensor.as_ref())?;
            let grpc_server = shared_grpc_server(grpc_server)?;
            let wire_runtime = Arc::new(runtime.clone());
            let cpus = rt_config.available_cpus;
            let workers = *worker_threads;
            Ok(Box::pin(async move {
                tracing::info!(
                    bind = %bind_addr,
                    cpus,
                    workers,
                    "router bootstrapping"
                );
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
            let server = build_http_server_with_transport_readiness(
                runtime.clone(),
                auth_store.clone(),
                bind_addr.clone(),
                readiness.clone(),
            );
            let server = server.with_listener_limits(http_limits()?);
            let server = apply_websocket_allowed_origins(server, config);
            let mut server = apply_ui_bundle(server, config)?;
            crate::edge_sync::sensor::configure_listener(&mut server, sensor.as_ref())?;
            Ok(Box::pin(async move {
                tracing::info!(transport = "http", bind = %bind_addr, "listener online");
                serve_kept_connections(server.clone(), kept).await;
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
            let server = build_http_server(runtime.clone(), auth_store.clone(), bind_addr.clone());
            let server = server.with_listener_limits(http_limits()?);
            let mut server = apply_websocket_allowed_origins(server, config);
            crate::edge_sync::sensor::configure_listener(&mut server, sensor.as_ref())?;
            Ok(Box::pin(async move {
                tracing::info!(
                    transport = "https",
                    bind = %bind_addr,
                    mtls = %mtls,
                    "TLS listener online"
                );
                join_http_thread(server.serve_tls_in_background_on(listener, server_config)).await
            }))
        }
        (TransportKind::Grpc, Some(listener), PreparedTransport::Plain) => {
            let server =
                shared_grpc_server(grpc_server)?.with_listener_options(GrpcServerOptions {
                    bind_addr: bind_addr.clone(),
                    tls: None,
                });
            let cpus = rt_config.available_cpus;
            let workers = *worker_threads;
            Ok(Box::pin(async move {
                tracing::info!(
                    transport = "grpc",
                    bind = %bind_addr,
                    cpus,
                    workers,
                    "listener online"
                );
                server
                    .serve_on_with(listener, kept)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::GrpcTls, Some(listener), PreparedTransport::GrpcTls(tls)) => {
            let server =
                shared_grpc_server(grpc_server)?.with_listener_options(GrpcServerOptions {
                    bind_addr: bind_addr.clone(),
                    tls: Some(tls),
                });
            Ok(Box::pin(async move {
                tracing::info!(transport = "grpc+tls", bind = %bind_addr, "listener online");
                server
                    .serve_on(listener)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::Wire, listener, PreparedTransport::Plain) => {
            let wire_runtime = Arc::new(runtime.clone());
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
                tracing::info!(transport = "redwire", bind = %bind_addr, "listener online");
                crate::wire::redwire::listener::start_redwire_listener_on(listener, wire_runtime)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::WireTls, Some(listener), PreparedTransport::WireTls(tls)) => {
            let wire_runtime = Arc::new(runtime.clone());
            Ok(Box::pin(async move {
                let listener = into_tokio_listener(listener)?;
                tracing::info!(transport = "redwire+tls", bind = %bind_addr, "listener online");
                crate::wire::start_redwire_tls_listener_on(listener, wire_runtime, &tls)
                    .await
                    .map_err(|err| err.to_string())
            }))
        }
        (TransportKind::Postgres, Some(listener), PreparedTransport::Postgres(tls)) => {
            let pg_runtime = Arc::new(runtime.clone());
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

fn build_sharded_supervisor_config(
    cluster_cfg: &mut crate::cluster::ClusterConfig,
    profile: crate::replication::FailoverProfile,
    managed: bool,
) -> Result<crate::replication::supervisor::SupervisorConfig, String> {
    let sup_peers: Vec<_> = cluster_cfg
        .peers
        .iter()
        .map(crate::cluster::ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let mut sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
        cluster_cfg.node_id.clone(),
        cluster_cfg.grpc_advertise_addr.clone(),
        sup_peers,
        profile,
    )
    .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
    let env_sup = crate::replication::supervisor::SupervisorConfig::from_env(
        &cluster_cfg.node_id,
        &cluster_cfg.grpc_advertise_addr,
        profile,
        true,
    );
    if let Some(env_sup) = if managed {
        env_sup?
    } else {
        env_sup.ok().flatten()
    } {
        sup_cfg.heartbeat_interval_ms = env_sup.heartbeat_interval_ms;
        sup_cfg.election_timeout_base_ms = env_sup.election_timeout_base_ms;
        sup_cfg.election_timeout_jitter_ms = env_sup.election_timeout_jitter_ms;
        sup_cfg.lease_window_ms = env_sup.lease_window_ms;
        sup_cfg.lease_safety_margin_ms = env_sup.lease_safety_margin_ms;
        sup_cfg.shared_secret = env_sup.shared_secret;
    }
    let is_set = |name: &str| std::env::var(name).is_ok_and(|v| !v.trim().is_empty());
    if managed {
        let explicit_failover_ms = is_set("REDDB_CLUSTER_FAILOVER_MS");
        let explicit_election_timeout_ms = is_set("REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS");
        apply_managed_cluster_default_timings(
            cluster_cfg,
            &mut sup_cfg,
            explicit_failover_ms,
            explicit_election_timeout_ms,
        );
    } else {
        if !is_set("REDDB_SUPERVISOR_LEASE_WINDOW_MS")
            && !is_set("REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS")
        {
            end_lease_with_the_election_timeout(&mut sup_cfg);
        }
        keep_owners_for_their_lease(cluster_cfg, &sup_cfg);
        validate_sharded_cluster_timings(&sup_cfg, cluster_cfg.failover_unreachable_ms)?;
    }
    Ok(sup_cfg)
}

fn validate_sharded_cluster_timings(
    sup: &crate::replication::supervisor::SupervisorConfig,
    failover_unreachable_ms: u64,
) -> Result<(), String> {
    if sup.heartbeat_interval_ms == 0
        || sup.heartbeat_interval_ms >= sup.lease_safety_margin_ms
        || sup.lease_safety_margin_ms >= sup.lease_window_ms
        || sup.lease_window_ms >= failover_unreachable_ms
        || sup.election_timeout_base_ms < sup.lease_window_ms
    {
        return Err(format!(
            "sharded cluster timing requires 0 < heartbeat ({}ms) < lease safety margin ({}ms) < \
             lease window ({}ms) < failover ({}ms) and election timeout ({}ms) >= lease window ({}ms)",
            sup.heartbeat_interval_ms,
            sup.lease_safety_margin_ms,
            sup.lease_window_ms,
            failover_unreachable_ms,
            sup.election_timeout_base_ms,
            sup.lease_window_ms,
        ));
    }
    Ok(())
}

fn apply_managed_cluster_default_timings(
    cluster_cfg: &mut crate::cluster::ClusterConfig,
    sup_cfg: &mut crate::replication::supervisor::SupervisorConfig,
    explicit_failover_ms: bool,
    explicit_election_timeout_ms: bool,
) {
    if !explicit_election_timeout_ms && sup_cfg.election_timeout_base_ms < sup_cfg.lease_window_ms {
        sup_cfg.election_timeout_base_ms = sup_cfg.lease_window_ms;
    }
    if !explicit_failover_ms && cluster_cfg.failover_unreachable_ms <= sup_cfg.lease_window_ms {
        cluster_cfg.failover_unreachable_ms = failover_after_lease_ms(sup_cfg);
    }
}

fn failover_after_lease_ms(sup_cfg: &crate::replication::supervisor::SupervisorConfig) -> u64 {
    sup_cfg
        .lease_window_ms
        .saturating_add(sup_cfg.lease_safety_margin_ms.max(1_000))
}

fn end_lease_with_the_election_timeout(
    sup_cfg: &mut crate::replication::supervisor::SupervisorConfig,
) {
    let lease_ms = sup_cfg
        .election_timeout_base_ms
        .max(sup_cfg.heartbeat_interval_ms.saturating_mul(5));
    sup_cfg.lease_window_ms = sup_cfg.lease_window_ms.min(lease_ms);
    sup_cfg.lease_safety_margin_ms = sup_cfg
        .lease_safety_margin_ms
        .min(sup_cfg.lease_window_ms / 2);
}

fn keep_owners_for_their_lease(
    cluster_cfg: &mut crate::cluster::ClusterConfig,
    sup_cfg: &crate::replication::supervisor::SupervisorConfig,
) {
    let configured_ms = cluster_cfg.failover_unreachable_ms;
    if configured_ms > sup_cfg.lease_window_ms {
        return;
    }
    cluster_cfg.repair_after_ms = Some(configured_ms);
    cluster_cfg.failover_unreachable_ms = failover_after_lease_ms(sup_cfg);
    if std::env::var("REDDB_CLUSTER_FAILOVER_MS").is_ok_and(|v| !v.trim().is_empty()) {
        tracing::warn!(
            target: "reddb::cluster",
            configured_ms,
            lease_window_ms = sup_cfg.lease_window_ms,
            used_ms = cluster_cfg.failover_unreachable_ms,
            "REDDB_CLUSTER_FAILOVER_MS must be longer than the lease; using the higher value"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn data_node_requires_exclusive_peer_transport_and_cluster() {
        let mut config = super::super::tests::no_auth_test_config(true);
        let cluster = Coordination::Cluster {
            peers: Vec::new(),
            managed: false,
        };
        config.role = "data".into();
        config.storage_profile = crate::storage::StorageDeployPreset::Cluster.selection();
        config.router_bind_addr = None;
        assert!(validate_data_node(&config, &cluster).is_err());
        config.grpc_bind_addr = Some("127.0.0.1:55055".into());
        assert!(validate_data_node(&config, &Coordination::Local).is_err());
        validate_data_node(&config, &cluster).unwrap();
        for set in [
            |c: &mut ServerCommandConfig| c.router_bind_addr = Some("127.0.0.1:5000".into()),
            |c: &mut ServerCommandConfig| c.http_bind_addr = Some("127.0.0.1:5000".into()),
            |c: &mut ServerCommandConfig| c.http_tls_bind_addr = Some("127.0.0.1:5000".into()),
            |c: &mut ServerCommandConfig| c.wire_bind_addr = Some("127.0.0.1:5000".into()),
            |c: &mut ServerCommandConfig| c.wire_tls_bind_addr = Some("127.0.0.1:5000".into()),
            |c: &mut ServerCommandConfig| c.pg_bind_addr = Some("127.0.0.1:5000".into()),
            |c: &mut ServerCommandConfig| c.primary_addr = Some("http://127.0.0.1:5000".into()),
            |c: &mut ServerCommandConfig| c.ui = true,
            |c: &mut ServerCommandConfig| c.read_only = true,
        ] {
            let mut invalid = config.clone();
            set(&mut invalid);
            assert!(validate_data_node(&invalid, &cluster).is_err());
        }
        config.grpc_tls_bind_addr = Some("127.0.0.1:55056".into());
        assert!(validate_data_node(&config, &cluster).is_err());
        config.grpc_bind_addr = None;
        validate_data_node(&config, &cluster).unwrap();
        let set = transport_set(&config);
        assert_eq!(set.descriptors().len(), 1);
        assert_eq!(set.descriptors()[0].kind, TransportKind::GrpcTls);
        assert_eq!(set.descriptors()[0].role, TransportRole::Primary);
    }
    #[test]
    fn sensor_bootstrap_rejects_primary_or_distributed_storage_from_library_callers() {
        if crate::ran_with_test_env(&[]) {
            return;
        }
        let mut config = super::super::tests::no_auth_test_config(true);
        config.role = "sensor".into();
        config.primary_addr = Some("http://127.0.0.1:1".into());
        assert!(bootstrap_server(config.clone())
            .err()
            .unwrap()
            .contains("sensor"));
        config.primary_addr = None;
        config.storage_profile = crate::storage::StorageDeployPreset::Cluster.selection();
        assert!(bootstrap_server(config).err().unwrap().contains("sensor"));
    }
    #[test]
    fn deferred_bind_failure_releases_the_bootstrapped_auth_store() {
        if crate::ran_with_test_env(&[]) {
            return;
        }
        let dir = tempfile::tempdir().expect("data directory");
        let occupied = TcpListener::bind("127.0.0.1:0").expect("reserve port");
        let mut config = super::super::tests::no_auth_test_config(true);
        config.router_bind_addr = None;
        config.wire_bind_addr = Some(occupied.local_addr().expect("reserved address").to_string());
        config.wire_bind_explicit = true;
        config.path = Some(dir.path().join("server.rdb"));
        config.workers = Some(1);
        let node = bootstrap_server(config).expect("front listeners are not needed for wire");
        let store = Arc::downgrade(&node.auth_store);
        let error = node.run().expect_err("explicit wire bind must fail");
        assert!(error.contains("bind"), "{error}");
        assert!(store.upgrade().is_none());
    }
    #[test]
    fn startup_coordination_follows_topology_and_peer_configuration() {
        if crate::ran_with_test_env(&[
            ("REDDB_NODE_ID", "n2"),
            ("REDDB_SUPERVISOR_SHARED_SECRET", "test-peer-settings"),
            ("REDDB_CLUSTER_VOTERS", ""),
            ("REDDB_CLUSTER_PEERS", ""),
            ("REDDB_CLUSTER_PEERS_FILE", ""),
            ("REDDB_SUPERVISOR_PEERS", ""),
            ("REDDB_SUPERVISOR_PEERS_FILE", ""),
        ]) {
            return;
        }
        let local = OperationalTopology::Standalone;
        assert!(Coordination::resolve(local).is_err());
        unsafe { std::env::remove_var("REDDB_CLUSTER_VOTERS") };
        for topology in [
            local,
            OperationalTopology::Serverless,
            OperationalTopology::PrimaryReplica,
        ] {
            assert_eq!(
                Coordination::resolve(topology).unwrap(),
                Coordination::Local
            );
        }
        let empty = Coordination::resolve(OperationalTopology::Cluster).unwrap();
        assert!(empty.validate_peers("n1").is_err());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peers");
        std::fs::write(&path, "n1=http://n1:55055").unwrap();
        unsafe { std::env::set_var("REDDB_SUPERVISOR_PEERS_FILE", &path) };
        let supervisor = Coordination::resolve(local).unwrap();
        assert!(matches!(supervisor, Coordination::Supervisor(_)));
        assert!(supervisor.validate_peers("n1").is_err());
        assert!(supervisor.validate_peers("n2").is_ok());
        let cluster = Coordination::resolve(OperationalTopology::Cluster).unwrap();
        assert!(cluster.validate_peers("n1").is_err());
        unsafe { std::env::set_var("REDDB_CLUSTER_PEERS_FILE", &path) };
        let inferred = Coordination::resolve(local).unwrap();
        assert!(matches!(inferred, Coordination::Cluster { .. }));
        let router = crate::cluster::StatelessRouterConfig::from_env(
            "n2",
            "127.0.0.1:5000".into(),
            "127.0.0.1:5050".into(),
        )
        .expect("router seed from file");
        assert_eq!(router.seed_peers[0].node_id, "n1");
        let (witness, _) = build_witness_supervisor_config("n2", "http://n2:55055")
            .expect("witness peer from file");
        assert!(witness.remote_peers().iter().any(|peer| peer.id == "n1"));
        std::fs::remove_file(&path).unwrap();
        assert!(inferred.validate_peers("n2").is_ok());
        assert!(Coordination::resolve(local).is_err());
    }
    #[test]
    fn startup_coordination_needs_a_remote_address() {
        let cluster = Coordination::Cluster {
            peers: crate::cluster::parse_cluster_peers("n1=http://n1:55055,n2=").unwrap(),
            managed: false,
        };
        let supervisor = Coordination::Supervisor(
            crate::replication::supervisor::parse_supervisor_peers("n2=red://n2:5050").unwrap(),
        );
        assert!(cluster.validate_peers("n1").is_err());
        assert!(supervisor.validate_peers("n1").is_err());
    }
    #[test]
    fn startup_coordination_requires_grpc_only_for_peers() {
        for (kind, supports_grpc) in [
            (TransportKind::Router, true),
            (TransportKind::Grpc, true),
            (TransportKind::GrpcTls, true),
            (TransportKind::Http, false),
            (TransportKind::Https, false),
            (TransportKind::Wire, false),
            (TransportKind::WireTls, false),
            (TransportKind::Postgres, false),
        ] {
            let transports = TransportSet::new(vec![TransportDescriptor::new(
                kind,
                "127.0.0.1:0".into(),
                true,
                TransportRole::Primary,
            )]);
            assert!(validate_peer_transport(&Coordination::Local, &transports).is_ok());
            for mode in [
                Coordination::Supervisor(Vec::new()),
                Coordination::Cluster {
                    peers: Vec::new(),
                    managed: false,
                },
            ] {
                let result = validate_peer_transport(&mode, &transports);
                assert_eq!(result.is_ok(), supports_grpc, "{mode:?} with {kind:?}");
            }
        }
    }
    #[tokio::test]
    async fn b139_router_terminates_during_stalled_topology_poll() {
        check_router_shutdown(false).await;
    }
    #[tokio::test]
    async fn b139_router_interrupts_when_seed_stops() {
        check_router_shutdown(true).await;
    }
    async fn check_router_shutdown(stop_seed: bool) {
        use crate::cluster::live_coordinator::ClusterPeerInfo;
        use crate::cluster::{StatelessRouterConfig, StatelessRouterNode};
        use tokio::net::TcpListener;
        #[cfg(unix)]
        if crate::ran_with_test_env(&[]) {
            return;
        }
        let bind = "127.0.0.1:0";
        let seed = TcpListener::bind(bind).await.expect("bind seed");
        let http = TcpListener::bind(bind).await.expect("bind HTTP");
        let wire = TcpListener::bind(bind).await.expect("bind RedWire");
        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router".into(),
            seed_peers: vec![ClusterPeerInfo::data(
                "seed",
                format!("http://{}", seed.local_addr().expect("seed address")),
                "",
                "",
            )],
            shared_secret: Some("b139-test-secret".into()),
            inventory_id: None,
            region: None,
            http_bind_addr: http.local_addr().expect("HTTP address").to_string(),
            wire_bind_addr: wire.local_addr().expect("RedWire address").to_string(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_secs(60),
            rpc_timeout: Duration::from_secs(60),
        })
        .expect("create router");
        let weak = Arc::downgrade(&router);
        #[cfg(unix)]
        let signal = router_shutdown_signal().expect("install router signal handlers");
        let mut stalled_peer = None;
        let shutdown = async {
            let (peer, _) = seed.accept().await?;
            if stop_seed {
                drop(peer);
                drop(seed);
            } else {
                stalled_peer = Some(peer);
            }
            #[cfg(unix)]
            {
                let kind = if stop_seed { "-INT" } else { "-TERM" };
                assert!(Command::new("kill")
                    .arg(kind)
                    .arg(std::process::id().to_string())
                    .status()?
                    .success());
                signal.await
            }
            #[cfg(not(unix))]
            Ok(())
        };
        tokio::time::timeout(
            Duration::from_secs(5),
            serve_stateless_router(router, http, wire, None, None, shutdown),
        )
        .await
        .expect("router waited for the seed RPC or next poll")
        .expect("shutdown should return success");
        drop(stalled_peer);
        assert!(weak.upgrade().is_none(), "topology watcher still running");
    }
    fn b97_attach_unmanaged_supervisor(auth_enabled: bool) -> Result<Arc<SupervisorNode>, String> {
        let mut options = RedDBOptions::in_memory();
        options.auth.enabled = auth_enabled;
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        start_coordination(
            ServerStartup::from_env("standalone")?.coordination,
            &runtime,
            "http://127.0.0.1:55055",
            "",
            "",
            false,
        )
    }
    #[test]
    fn b97_auth_enabled_unmanaged_supervisor_without_secret_fails_startup() {
        if crate::ran_with_test_env(&[
            ("REDDB_SUPERVISOR_PEERS", "node-b=http://127.0.0.1:55056"),
            ("REDDB_SUPERVISOR_SHARED_SECRET", ""),
            ("REDDB_TOPOLOGY", ""),
            ("REDDB_CLUSTER_PEERS", ""),
        ]) {
            return;
        }
        let error = b97_attach_unmanaged_supervisor(true)
            .err()
            .expect("authenticated supervisor must fail closed");
        assert!(error.contains("REDDB_SUPERVISOR_SHARED_SECRET"), "{error}");
    }
    #[test]
    fn b97_auth_enabled_unmanaged_supervisor_with_secret_starts() {
        if crate::ran_with_test_env(&[
            ("REDDB_SUPERVISOR_PEERS", "node-b=http://127.0.0.1:55056"),
            ("REDDB_SUPERVISOR_SHARED_SECRET", "b97-test-secret"),
            ("REDDB_TOPOLOGY", ""),
            ("REDDB_CLUSTER_PEERS", ""),
        ]) {
            return;
        }
        assert!(b97_attach_unmanaged_supervisor(true).is_ok());
    }
    #[test]
    fn b97_no_auth_unmanaged_supervisor_without_secret_starts() {
        if crate::ran_with_test_env(&[
            ("REDDB_SUPERVISOR_PEERS", "node-b=http://127.0.0.1:55056"),
            ("REDDB_SUPERVISOR_SHARED_SECRET", ""),
            ("REDDB_TOPOLOGY", ""),
            ("REDDB_CLUSTER_PEERS", ""),
        ]) {
            return;
        }
        assert!(b97_attach_unmanaged_supervisor(false).is_ok());
    }
    #[test]
    fn b97_witness_secret_guard_preserves_explicit_no_auth() {
        let config = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "witness-a",
            "http://127.0.0.1:55055",
            Vec::new(),
            crate::replication::FailoverProfile::BALANCED,
        );
        assert!(require_supervisor_secret(true, &config).is_err());
        assert!(require_supervisor_secret(false, &config).is_ok());
        assert!(
            require_supervisor_secret(true, &config.with_shared_secret("b97-test-secret")).is_ok()
        );
    }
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
    #[test]
    fn a_dead_owner_is_replaced_soon_after_the_election_timeout() {
        use crate::cluster::ClusterConfig;
        use crate::replication::supervisor::SupervisorConfig;
        use crate::replication::FailoverProfile;
        for (profile, lease_ms, failover_ms) in [
            (FailoverProfile::CONSERVATIVE, 30_000, 45_000),
            (FailoverProfile::BALANCED, 10_000, 15_000),
            (FailoverProfile::AGGRESSIVE, 5_000, 7_500),
        ] {
            let mut sup_cfg = SupervisorConfig::from_failover_profile(
                "n1",
                "127.0.0.1:6101",
                Vec::new(),
                profile,
            );
            let mut cfg = ClusterConfig::new("cluster-1", "n1", "", "", "", Vec::new());
            end_lease_with_the_election_timeout(&mut sup_cfg);
            keep_owners_for_their_lease(&mut cfg, &sup_cfg);
            assert_eq!(sup_cfg.lease_window_ms, lease_ms);
            assert_eq!(cfg.failover_unreachable_ms, failover_ms);
            assert_eq!(cfg.repair_after_ms, Some(600));
            assert!(sup_cfg.heartbeat_interval_ms * 2 <= sup_cfg.lease_safety_margin_ms);
        }
    }
    #[test]
    fn an_owner_is_replaced_only_after_its_lease() {
        use crate::cluster::ClusterConfig;
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
        use crate::replication::FailoverProfile;
        for profile in [
            FailoverProfile::CONSERVATIVE,
            FailoverProfile::BALANCED,
            FailoverProfile::AGGRESSIVE,
        ] {
            let sup_cfg = SupervisorConfig::from_failover_profile(
                "n1",
                "127.0.0.1:6101",
                Vec::new(),
                profile,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let limit = |configured: Option<u64>| {
                let mut cfg = ClusterConfig::new(
                    "cluster-1",
                    "n1",
                    "http://127.0.0.1:6101",
                    "http://127.0.0.1:5001",
                    "127.0.0.1:5002",
                    Vec::new(),
                );
                if let Some(ms) = configured {
                    cfg.failover_unreachable_ms = ms;
                }
                keep_owners_for_their_lease(&mut cfg, &sup_cfg);
                cfg.failover_unreachable_ms
            };
            let lease = sup_cfg.lease_window_ms;
            let default = limit(None);
            assert!(default >= lease + sup_cfg.heartbeat_interval_ms);
            assert_eq!(limit(Some(lease)), default);
            assert_eq!(limit(Some(lease + 1)), lease + 1);
        }
    }
    #[test]
    fn b31_managed_cluster_default_timings_satisfy_invariants_for_all_profiles() {
        use crate::cluster::ClusterConfig;
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
        use crate::replication::FailoverProfile;
        for profile in [
            FailoverProfile::CONSERVATIVE,
            FailoverProfile::BALANCED,
            FailoverProfile::AGGRESSIVE,
        ] {
            let mut cluster_cfg = ClusterConfig::new(
                "cluster-1",
                "n1",
                "http://127.0.0.1:6101",
                "http://127.0.0.1:5001",
                "127.0.0.1:5002",
                Vec::new(),
            );
            let mut sup_cfg = SupervisorConfig::from_failover_profile(
                "n1",
                "127.0.0.1:6101",
                Vec::new(),
                profile,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            apply_managed_cluster_default_timings(&mut cluster_cfg, &mut sup_cfg, false, false);
            assert!(sup_cfg.heartbeat_interval_ms < sup_cfg.lease_safety_margin_ms);
            assert!(sup_cfg.lease_safety_margin_ms < sup_cfg.lease_window_ms);
            assert!(sup_cfg.lease_window_ms < cluster_cfg.failover_unreachable_ms);
            assert!(sup_cfg.election_timeout_base_ms >= sup_cfg.lease_window_ms);
        }
        let mut cluster_cfg = ClusterConfig::new(
            "cluster-1",
            "n1",
            "http://127.0.0.1:6101",
            "http://127.0.0.1:5001",
            "127.0.0.1:5002",
            Vec::new(),
        );
        cluster_cfg.failover_unreachable_ms = 600;
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            "n1",
            "127.0.0.1:6101",
            Vec::new(),
            FailoverProfile::BALANCED,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        sup_cfg.election_timeout_base_ms = 1_000;
        apply_managed_cluster_default_timings(&mut cluster_cfg, &mut sup_cfg, true, true);
        assert_eq!(cluster_cfg.failover_unreachable_ms, 600);
        assert_eq!(sup_cfg.election_timeout_base_ms, 1_000);
    }
    #[test]
    fn wave9d_validate_sharded_cluster_timings_accepts_all_shipped_profiles_and_rejects_unsafe_overrides(
    ) {
        use crate::cluster::ClusterConfig;
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
        use crate::replication::FailoverProfile;
        for &profile in FailoverProfile::shipped() {
            let mut unmanaged_cluster = ClusterConfig::new(
                "cluster-1",
                "n1",
                "http://127.0.0.1:6101",
                "http://127.0.0.1:5001",
                "127.0.0.1:5002",
                Vec::new(),
            );
            let mut unmanaged_sup = SupervisorConfig::from_failover_profile(
                "n1",
                "http://127.0.0.1:6101",
                Vec::new(),
                profile,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            end_lease_with_the_election_timeout(&mut unmanaged_sup);
            keep_owners_for_their_lease(&mut unmanaged_cluster, &unmanaged_sup);
            validate_sharded_cluster_timings(
                &unmanaged_sup,
                unmanaged_cluster.failover_unreachable_ms,
            )
            .expect("normalized unmanaged profile timings must pass");
            let mut managed_cluster = ClusterConfig::new(
                "cluster-1",
                "n1",
                "http://127.0.0.1:6101",
                "http://127.0.0.1:5001",
                "127.0.0.1:5002",
                Vec::new(),
            );
            let mut managed_sup = SupervisorConfig::from_failover_profile(
                "n1",
                "http://127.0.0.1:6101",
                Vec::new(),
                profile,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            apply_managed_cluster_default_timings(
                &mut managed_cluster,
                &mut managed_sup,
                false,
                false,
            );
            validate_sharded_cluster_timings(&managed_sup, managed_cluster.failover_unreachable_ms)
                .expect("normalized managed profile timings must pass");
        }
        let mut base_cluster = ClusterConfig::new(
            "cluster-1",
            "n1",
            "http://127.0.0.1:6101",
            "http://127.0.0.1:5001",
            "127.0.0.1:5002",
            Vec::new(),
        );
        let mut base_sup = SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:6101",
            Vec::new(),
            FailoverProfile::BALANCED,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        end_lease_with_the_election_timeout(&mut base_sup);
        keep_owners_for_their_lease(&mut base_cluster, &base_sup);
        let base_failover = base_cluster.failover_unreachable_ms;
        let mut election_before_lease = base_sup.clone();
        election_before_lease.election_timeout_base_ms = election_before_lease.lease_window_ms - 1;
        assert!(validate_sharded_cluster_timings(&election_before_lease, base_failover).is_err());
        let mut margin_equals_lease = base_sup.clone();
        margin_equals_lease.lease_safety_margin_ms = margin_equals_lease.lease_window_ms;
        assert!(validate_sharded_cluster_timings(&margin_equals_lease, base_failover).is_err());
        let mut margin_above_lease = base_sup.clone();
        margin_above_lease.lease_safety_margin_ms = margin_above_lease.lease_window_ms + 1;
        assert!(validate_sharded_cluster_timings(&margin_above_lease, base_failover).is_err());
        assert!(validate_sharded_cluster_timings(&base_sup, base_sup.lease_window_ms).is_err());
        assert!(validate_sharded_cluster_timings(&base_sup, base_sup.lease_window_ms - 1).is_err());
        let mut heartbeat_equals_margin = base_sup.clone();
        heartbeat_equals_margin.heartbeat_interval_ms =
            heartbeat_equals_margin.lease_safety_margin_ms;
        assert!(validate_sharded_cluster_timings(&heartbeat_equals_margin, base_failover).is_err());
        let mut zero_heartbeat = base_sup;
        zero_heartbeat.heartbeat_interval_ms = 0;
        assert!(validate_sharded_cluster_timings(&zero_heartbeat, base_failover).is_err());
    }
    #[test]
    fn wave9d_witness_peer_normalization_preserves_cluster_peers_without_corrupting_data_peers() {
        use crate::cluster::ClusterConfig;
        let peers_env = "n1=grpc=http://n1:55055;http=http://n1:5000;wire=n1:5050,\
            n2=grpc=http://n2:55055;http=http://n2:5000;wire=n2:5050,\
            w1=grpc=http://w1:55055;role=witness";
        let domains_env = "n1=zone=az-a;n2=zone=az-b;w1=zone=az-c";
        if crate::ran_with_test_env(&[
            ("REDDB_TOPOLOGY", "cluster"),
            ("REDDB_CLUSTER_ID", "wave9d-test"),
            ("REDDB_CLUSTER_PEERS", peers_env),
            ("REDDB_CLUSTER_FAILURE_DOMAINS", domains_env),
            ("REDDB_NODE_ID", ""),
            ("REDDB_GRPC_ADVERTISE_ADDR", ""),
            ("REDDB_HTTP_ADVERTISE_ADDR", ""),
            ("REDDB_REDWIRE_ADVERTISE_ADDR", ""),
            ("REDDB_CLUSTER_VOTERS", ""),
        ]) {
            return;
        }
        let data_cfg =
            ClusterConfig::from_env("n1", "http://n1:55055", "http://n1:5000", "n1:5050")
                .expect("parse data cluster config")
                .expect("data cluster config present");
        let mut witness_cfg = ClusterConfig::from_env("w1", "http://w1:55055", "", "")
            .expect("parse witness cluster config")
            .expect("witness cluster config present");
        witness_cfg.http_advertise_addr = "http://polluted:5000".to_string();
        witness_cfg.redwire_advertise_addr = "polluted:5050".to_string();
        if let Some(local) = witness_cfg.peers.iter_mut().find(|p| p.node_id == "w1") {
            local.is_witness = false;
            local.http_addr = "http://polluted:5000".to_string();
            local.redwire_addr = "polluted:5050".to_string();
        }
        normalize_witness_cluster_config(&mut witness_cfg);
        assert_eq!(witness_cfg.peers, data_cfg.peers);
        assert!(witness_cfg.http_advertise_addr.is_empty());
        assert!(witness_cfg.redwire_advertise_addr.is_empty());
        assert_eq!(witness_cfg.peers.len(), 3);
        assert!(!witness_cfg.peers[0].is_witness);
        assert_eq!(witness_cfg.peers[0].http_addr, "http://n1:5000");
        assert_eq!(witness_cfg.peers[0].redwire_addr, "n1:5050");
        assert!(!witness_cfg.peers[1].is_witness);
        assert_eq!(witness_cfg.peers[1].http_addr, "http://n2:5000");
        assert_eq!(witness_cfg.peers[1].redwire_addr, "n2:5050");
        assert!(witness_cfg.peers[2].is_witness);
        assert_eq!(witness_cfg.peers[2].grpc_addr, "http://w1:55055");
        assert!(witness_cfg.peers[2].http_addr.is_empty());
        assert!(witness_cfg.peers[2].redwire_addr.is_empty());
        assert_eq!(
            witness_cfg.peers[2]
                .failure_domains
                .get("zone")
                .map(String::as_str),
            Some("az-c")
        );
        let mut missing_self_cfg = witness_cfg.clone();
        missing_self_cfg.peers.retain(|peer| peer.node_id != "w1");
        normalize_witness_cluster_config(&mut missing_self_cfg);
        assert_eq!(missing_self_cfg.peers, data_cfg.peers);
    }
    #[test]
    fn wave9d_witness_unmanaged_sharded_cluster_uses_cluster_peers() {
        use crate::replication::supervisor::SupervisorMode;
        use crate::replication::MemberKind;
        if crate::ran_with_test_env(&[
            ("REDDB_TOPOLOGY", ""),
            ("REDDB_NODE_ID", "w1"),
            ("REDDB_CLUSTER_ID", "wave9d-unmanaged"),
            (
                "REDDB_CLUSTER_PEERS",
                "n1=grpc=http://127.0.0.1:6101;http=http://127.0.0.1:5001,\
                 n2=grpc=http://127.0.0.1:6102;http=http://127.0.0.1:5002,\
                 w1=grpc=http://127.0.0.1:6103;role=witness",
            ),
            ("REDDB_CLUSTER_VOTERS", ""),
            ("REDDB_CLUSTER_FAILURE_DOMAINS", "n1=h1;n2=h2;w1=h3"),
            ("REDDB_CLUSTER_FAILOVER_MS", ""),
            ("REDDB_GRPC_ADVERTISE_ADDR", ""),
            ("REDDB_HTTP_ADVERTISE_ADDR", ""),
            ("REDDB_REDWIRE_ADVERTISE_ADDR", ""),
            ("REDDB_SUPERVISOR_PEERS", ""),
            ("REDDB_SUPERVISOR_HEARTBEAT_MS", ""),
            ("REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS", ""),
            ("REDDB_SUPERVISOR_ELECTION_JITTER_MS", ""),
            ("REDDB_SUPERVISOR_LEASE_WINDOW_MS", ""),
            ("REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS", ""),
            ("REDDB_SUPERVISOR_SHARED_SECRET", ""),
        ]) {
            return;
        }
        let (sup_cfg, inventory_id) =
            build_witness_supervisor_config("witness-default", "http://127.0.0.1:6103")
                .expect("unmanaged sharded witness config must succeed");
        assert_eq!(sup_cfg.mode, SupervisorMode::ShardedCluster);
        assert!(inventory_id.is_none());
        assert_eq!(sup_cfg.node_id, "w1");
        assert_eq!(sup_cfg.cluster_id.as_deref(), Some("wave9d-unmanaged"));
        assert_eq!(
            sup_cfg.failure_domains.get("host").map(String::as_str),
            Some("h3")
        );
        assert_eq!(sup_cfg.peers.len(), 3);
        assert_eq!(sup_cfg.peers[0].id, "n1");
        assert_eq!(sup_cfg.peers[0].kind, MemberKind::Data);
        assert_eq!(sup_cfg.peers[1].id, "n2");
        assert_eq!(sup_cfg.peers[1].kind, MemberKind::Data);
        assert_eq!(sup_cfg.peers[2].id, "w1");
        assert_eq!(sup_cfg.peers[2].kind, MemberKind::Witness);
        assert!(sup_cfg.election_timeout_base_ms >= sup_cfg.lease_window_ms);
        assert!(sup_cfg.heartbeat_interval_ms < sup_cfg.lease_safety_margin_ms);
        assert!(sup_cfg.lease_safety_margin_ms < sup_cfg.lease_window_ms);
    }
    #[test]
    fn wave9d_witness_unmanaged_sharded_cluster_rejects_election_before_lease() {
        if crate::ran_with_test_env(&[
            ("REDDB_TOPOLOGY", ""),
            ("REDDB_NODE_ID", "w1"),
            (
                "REDDB_CLUSTER_PEERS",
                "n1=http://127.0.0.1:6101,n2=http://127.0.0.1:6102,w1=http://127.0.0.1:6103|witness",
            ),
            ("REDDB_CLUSTER_VOTERS", ""),
            ("REDDB_CLUSTER_FAILURE_DOMAINS", ""),
            ("REDDB_CLUSTER_FAILOVER_MS", ""),
            ("REDDB_GRPC_ADVERTISE_ADDR", ""),
            ("REDDB_HTTP_ADVERTISE_ADDR", ""),
            ("REDDB_REDWIRE_ADVERTISE_ADDR", ""),
            ("REDDB_SUPERVISOR_PEERS", ""),
            ("REDDB_SUPERVISOR_HEARTBEAT_MS", "200"),
            ("REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS", "500"),
            ("REDDB_SUPERVISOR_ELECTION_JITTER_MS", "100"),
            ("REDDB_SUPERVISOR_LEASE_WINDOW_MS", "2000"),
            ("REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS", "1000"),
            ("REDDB_SUPERVISOR_SHARED_SECRET", ""),
        ]) {
            return;
        }
        let err = build_witness_supervisor_config("witness-default", "http://127.0.0.1:6103")
            .expect_err("election timeout shorter than lease window must fail closed");
        assert!(err.contains("election timeout"), "{err}");
    }
    #[test]
    fn wave9d_witness_managed_voters_without_cluster_peers_fails_closed() {
        if crate::ran_with_test_env(&[
            ("REDDB_TOPOLOGY", ""),
            ("REDDB_NODE_ID", "w1"),
            ("REDDB_CLUSTER_PEERS", ""),
            ("REDDB_CLUSTER_VOTERS", "n1,n2,w1"),
            ("REDDB_SUPERVISOR_PEERS", ""),
        ]) {
            return;
        }
        let err = build_witness_supervisor_config("witness-default", "http://127.0.0.1:6103")
            .expect_err("managed witness without REDDB_CLUSTER_PEERS must fail closed");
        assert!(err.contains("REDDB_CLUSTER_PEERS"), "{err}");
    }
    #[test]
    fn wave9d_witness_legacy_primary_replica_bootstrap_preserved() {
        use crate::replication::supervisor::SupervisorMode;
        if crate::ran_with_test_env(&[
            ("REDDB_TOPOLOGY", ""),
            ("REDDB_NODE_ID", "w1"),
            ("REDDB_CLUSTER_PEERS", ""),
            ("REDDB_CLUSTER_VOTERS", ""),
            ("REDDB_CLUSTER_FAILURE_DOMAINS", "w1=zone=az-c"),
            ("REDDB_SUPERVISOR_PEERS", "n1=http://127.0.0.1:6101"),
            ("REDDB_SUPERVISOR_SHARED_SECRET", "legacy-secret"),
        ]) {
            return;
        }
        let (sup_cfg, inventory_id) =
            build_witness_supervisor_config("witness-default", "http://127.0.0.1:6103")
                .expect("legacy witness config must succeed");
        assert_eq!(sup_cfg.mode, SupervisorMode::PrimaryReplica);
        assert!(inventory_id.is_none());
        assert_eq!(sup_cfg.node_id, "w1");
        assert_eq!(sup_cfg.peers.len(), 1);
        assert_eq!(sup_cfg.peers[0].id, "n1");
        assert_eq!(sup_cfg.shared_secret.as_deref(), Some("legacy-secret"));
        assert_eq!(
            sup_cfg.failure_domains.get("zone").map(String::as_str),
            Some("az-c")
        );
    }
}
