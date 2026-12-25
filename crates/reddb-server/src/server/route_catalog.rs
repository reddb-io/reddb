use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use crate::application::OperationContext;
use crate::auth::policies::{self, EvalContext, Policy, ResourceRef};

use super::{transport_surface, HttpResponse, RedDBServer};

/// The buffered HTTP request handed to a route's handler, alongside the
/// catalog match that selected it (so handlers read their path params from
/// `matched.params` instead of re-parsing the path).
pub(crate) struct RouteRequest<'a> {
    pub(crate) matched: &'a RouteMatch<'a>,
    pub(crate) method: &'a str,
    pub(crate) path: &'a str,
    pub(crate) query: &'a BTreeMap<String, String>,
    pub(crate) headers: &'a BTreeMap<String, String>,
    pub(crate) body: &'a [u8],
}

/// A route's buffered handler. Every non-streaming [`RouteEntry`] binds one
/// at declaration time, so a declared route cannot reach dispatch without a
/// handler behind it.
pub(crate) type RouteHandler =
    for<'a, 'b> fn(&'a RedDBServer, &'b RouteRequest<'b>) -> Option<HttpResponse>;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub(crate) enum RouteMethod {
    Get,
    Post,
    Put,
    Patch,
    Delete,
    Options,
    Head,
    Any,
}

impl RouteMethod {
    pub(crate) fn from_http_method(method: &str) -> Option<Self> {
        match method {
            "GET" => Some(Self::Get),
            "POST" => Some(Self::Post),
            "PUT" => Some(Self::Put),
            "PATCH" => Some(Self::Patch),
            "DELETE" => Some(Self::Delete),
            "OPTIONS" => Some(Self::Options),
            "HEAD" => Some(Self::Head),
            "*" => Some(Self::Any),
            _ => None,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
            Self::Options => "OPTIONS",
            Self::Head => "HEAD",
            Self::Any => "*",
        }
    }

    fn overlaps(self, other: Self) -> bool {
        self == Self::Any || other == Self::Any || self == other
    }
}

impl fmt::Display for RouteMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandAudience {
    Client,
    Operator,
    Infra,
    CompatibilityAdapter,
    Internal,
}

impl CommandAudience {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Operator => "operator",
            Self::Infra => "infra",
            Self::CompatibilityAdapter => "compatibility-adapter",
            Self::Internal => "internal",
        }
    }
}

pub(crate) type RouteAudience = CommandAudience;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandAuthRequirement {
    Undeclared,
    Public,
    OptionalUser,
    UserRequired,
    AdminToken,
    PlatformAdmin,
    OpsCapability(&'static str),
    StreamLease,
}

impl CommandAuthRequirement {
    fn matrix_label(self) -> String {
        match self {
            Self::Undeclared => "undeclared".to_string(),
            Self::Public => "public".to_string(),
            Self::OptionalUser => "optional-user".to_string(),
            Self::UserRequired => "user-required".to_string(),
            Self::AdminToken => "admin-token".to_string(),
            Self::PlatformAdmin => "platform-admin".to_string(),
            Self::OpsCapability(action) => format!("ops-capability:{action}"),
            Self::StreamLease => "stream-lease".to_string(),
        }
    }
}

pub(crate) type RouteAuth = CommandAuthRequirement;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ListenerSurface {
    Public,
    Admin,
    Metrics,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandStability {
    Stable,
    Compatibility,
    Deprecated,
    Internal,
}

pub(crate) type RouteStability = CommandStability;

/// Transport-neutral payload shape carried by one command declaration.
///
/// Dispatchers may translate these shapes into HTTP bodies, protobuf
/// messages, MCP values, or wire frames. `Unspecified` is accepted by the
/// Rust type so catalog construction can report a useful error instead of
/// forcing every declaration through a macro.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandShape {
    Unspecified,
    Empty,
    Structured,
    Stream,
}

impl CommandShape {
    pub(crate) const fn is_declared(self) -> bool {
        !matches!(self, Self::Unspecified)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RouteMiddleware {
    CorsPreflight,
    ListenerSurfaceGate,
    UiStaticAssetBypass,
    AuthGate,
    QuotaGate,
    QuotaBypass,
    OpsPolicy(&'static str),
    StreamingSlot,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RouteAlias {
    pub(crate) method: RouteMethod,
    pub(crate) pattern: &'static str,
    pub(crate) stability: RouteStability,
    pub(crate) note: &'static str,
}

impl RouteAlias {
    pub(crate) const fn canonical(
        method: RouteMethod,
        pattern: &'static str,
        note: &'static str,
    ) -> Self {
        Self {
            method,
            pattern,
            stability: RouteStability::Stable,
            note,
        }
    }

    pub(crate) const fn compatibility(
        method: RouteMethod,
        pattern: &'static str,
        note: &'static str,
    ) -> Self {
        Self {
            method,
            pattern,
            stability: RouteStability::Compatibility,
            note,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct CommandSpec {
    pub(crate) id: &'static str,
    pub(crate) input_shape: CommandShape,
    pub(crate) output_shape: CommandShape,
    pub(crate) method: RouteMethod,
    pub(crate) pattern: &'static str,
    pub(crate) family: &'static str,
    pub(crate) audience: CommandAudience,
    pub(crate) auth: CommandAuthRequirement,
    pub(crate) surfaces: &'static [ListenerSurface],
    pub(crate) stability: CommandStability,
    pub(crate) aliases: &'static [RouteAlias],
    pub(crate) middlewares: &'static [RouteMiddleware],
    /// `None` only for the streaming-served commands, whose responses are
    /// written by [`RedDBServer::try_route_streaming`] before buffered
    /// dispatch runs.
    pub(crate) handler: Option<RouteHandler>,
}

pub(crate) type RouteSpec = CommandSpec;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RouteGroupDefaults {
    pub(crate) family: &'static str,
    pub(crate) audience: RouteAudience,
    pub(crate) auth: RouteAuth,
    pub(crate) surfaces: &'static [ListenerSurface],
    pub(crate) stability: RouteStability,
    pub(crate) middlewares: &'static [RouteMiddleware],
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RouteEntry {
    pub(crate) id: &'static str,
    pub(crate) input_shape: CommandShape,
    pub(crate) output_shape: CommandShape,
    pub(crate) method: RouteMethod,
    pub(crate) pattern: &'static str,
    pub(crate) aliases: &'static [RouteAlias],
    pub(crate) handler: Option<RouteHandler>,
}

impl RouteEntry {
    pub(crate) const fn new(
        id: &'static str,
        method: RouteMethod,
        pattern: &'static str,
        handler: RouteHandler,
    ) -> Self {
        Self {
            id,
            input_shape: CommandShape::Structured,
            output_shape: CommandShape::Structured,
            method,
            pattern,
            aliases: &[],
            handler: Some(handler),
        }
    }

    pub(crate) const fn with_aliases(
        id: &'static str,
        method: RouteMethod,
        pattern: &'static str,
        aliases: &'static [RouteAlias],
        handler: RouteHandler,
    ) -> Self {
        Self {
            id,
            input_shape: CommandShape::Structured,
            output_shape: CommandShape::Structured,
            method,
            pattern,
            aliases,
            handler: Some(handler),
        }
    }

    /// A route whose response is written by the streaming entry
    /// ([`RedDBServer::try_route_streaming`]), which runs before buffered
    /// dispatch and never falls through to it. Declaring the absence of a
    /// buffered handler is the only way to get one.
    pub(crate) const fn streaming(
        id: &'static str,
        method: RouteMethod,
        pattern: &'static str,
        aliases: &'static [RouteAlias],
    ) -> Self {
        Self {
            id,
            input_shape: CommandShape::Structured,
            output_shape: CommandShape::Structured,
            method,
            pattern,
            aliases,
            handler: None,
        }
    }
}

#[derive(Default)]
pub(crate) struct RouteRegistry {
    specs: Vec<RouteSpec>,
}

impl RouteRegistry {
    pub(crate) fn route(&mut self, spec: RouteSpec) {
        self.specs.push(spec);
    }

    pub(crate) fn routes(&mut self, defaults: RouteGroupDefaults, entries: &[RouteEntry]) {
        for entry in entries {
            self.route(RouteSpec {
                id: entry.id,
                input_shape: entry.input_shape,
                output_shape: entry.output_shape,
                method: entry.method,
                pattern: entry.pattern,
                family: defaults.family,
                audience: defaults.audience,
                auth: defaults.auth,
                surfaces: defaults.surfaces,
                stability: defaults.stability,
                aliases: entry.aliases,
                middlewares: defaults.middlewares,
                handler: entry.handler,
            });
        }
    }

    pub(crate) fn into_specs(self) -> Vec<RouteSpec> {
        self.specs
    }
}

#[derive(Debug)]
pub(crate) struct CommandCatalog {
    routes: Vec<CompiledRoute>,
    command_index: BTreeMap<&'static str, usize>,
    exact_index: BTreeMap<(RouteMethod, &'static str), usize>,
    dynamic_indices: Vec<usize>,
    aliases: Vec<CompiledAlias>,
}

impl CommandCatalog {
    pub(crate) fn build(specs: Vec<RouteSpec>) -> Result<Self, RouteCatalogError> {
        let mut seen_ids = BTreeSet::new();
        let mut routes = Vec::with_capacity(specs.len());

        for spec in specs {
            if !seen_ids.insert(spec.id) {
                return Err(RouteCatalogError::DuplicateRouteId { id: spec.id });
            }
            if spec.auth == CommandAuthRequirement::Undeclared {
                return Err(RouteCatalogError::UndeclaredCommandAuth { id: spec.id });
            }
            if !spec.input_shape.is_declared() || !spec.output_shape.is_declared() {
                return Err(RouteCatalogError::UndeclaredCommandShape { id: spec.id });
            }

            let pattern = RoutePattern::parse(spec.pattern).map_err(|reason| {
                RouteCatalogError::InvalidPattern {
                    route_id: spec.id,
                    pattern: spec.pattern,
                    reason,
                }
            })?;
            let mut aliases = Vec::with_capacity(spec.aliases.len());
            for alias in spec.aliases {
                let pattern = RoutePattern::parse(alias.pattern).map_err(|reason| {
                    RouteCatalogError::InvalidPattern {
                        route_id: spec.id,
                        pattern: alias.pattern,
                        reason,
                    }
                })?;
                aliases.push(CompiledRouteAlias {
                    alias: *alias,
                    pattern,
                });
            }
            routes.push(CompiledRoute {
                spec,
                pattern,
                aliases,
            });
        }

        for left in 0..routes.len() {
            for right in (left + 1)..routes.len() {
                let a = &routes[left];
                let b = &routes[right];
                if !a.spec.method.overlaps(b.spec.method) {
                    continue;
                }

                if a.pattern.raw == b.pattern.raw {
                    return Err(RouteCatalogError::DuplicateRoute {
                        method: a.spec.method,
                        pattern: a.pattern.raw,
                        first_id: a.spec.id,
                        second_id: b.spec.id,
                    });
                }

                if !a.pattern.is_exact() && !b.pattern.is_exact() && a.pattern.overlaps(&b.pattern)
                {
                    return Err(RouteCatalogError::AmbiguousDynamicRoutes {
                        method: a.spec.method,
                        first_id: a.spec.id,
                        first_pattern: a.pattern.raw,
                        second_id: b.spec.id,
                        second_pattern: b.pattern.raw,
                    });
                }
            }
        }

        let mut exact_index = BTreeMap::new();
        let mut command_index = BTreeMap::new();
        let mut dynamic_indices = Vec::new();
        let mut aliases = Vec::new();
        for (index, route) in routes.iter().enumerate() {
            command_index.insert(route.spec.id, index);
            if route.pattern.is_exact() {
                exact_index.insert((route.spec.method, route.pattern.raw), index);
            } else {
                dynamic_indices.push(index);
            }
            for alias in &route.aliases {
                aliases.push(CompiledAlias {
                    route_index: index,
                    alias: alias.alias,
                    pattern: alias.pattern.clone(),
                });
            }
        }

        Ok(Self {
            routes,
            command_index,
            exact_index,
            dynamic_indices,
            aliases,
        })
    }

    pub(crate) fn routes(&self) -> impl Iterator<Item = &RouteSpec> {
        self.routes.iter().map(|route| &route.spec)
    }

    pub(crate) fn commands(&self) -> impl ExactSizeIterator<Item = &CommandSpec> {
        self.routes.iter().map(|route| &route.spec)
    }

    pub(crate) fn command(&self, id: &str) -> Option<&CommandSpec> {
        self.command_index
            .get(id)
            .map(|index| &self.routes[*index].spec)
    }

    pub(crate) fn find(&self, method: RouteMethod, path: &str) -> Option<RouteMatch<'_>> {
        if let Some(index) = self.exact_index.get(&(method, path)) {
            return Some(RouteMatch {
                spec: &self.routes[*index].spec,
                params: BTreeMap::new(),
            });
        }

        if let Some(index) = self.exact_index.get(&(RouteMethod::Any, path)) {
            return Some(RouteMatch {
                spec: &self.routes[*index].spec,
                params: BTreeMap::new(),
            });
        }

        if self
            .exact_index
            .keys()
            .any(|(_, exact_path)| *exact_path == path)
        {
            return None;
        }

        for index in &self.dynamic_indices {
            let route = &self.routes[*index];
            if !route.spec.method.overlaps(method) {
                continue;
            }
            if let Some(params) = route.pattern.matches(path) {
                return Some(RouteMatch {
                    spec: &route.spec,
                    params,
                });
            }
        }

        None
    }

    pub(crate) fn path_exists(&self, path: &str) -> bool {
        if self
            .exact_index
            .keys()
            .any(|(_, exact_path)| *exact_path == path)
        {
            return true;
        }

        self.dynamic_indices
            .iter()
            .any(|index| self.routes[*index].pattern.matches(path).is_some())
            || self
                .aliases
                .iter()
                .any(|alias| alias.pattern.matches(path).is_some())
    }

    pub(crate) fn resolve_alias(&self, method: RouteMethod, path: &str) -> Option<String> {
        for alias in &self.aliases {
            if !alias.alias.method.overlaps(method) {
                continue;
            }
            let Some(params) = alias.pattern.matches(path) else {
                continue;
            };
            let route = &self.routes[alias.route_index];
            return route.pattern.render(&params);
        }

        None
    }
}

/// Render the canonical command-by-transport review artifact.
///
/// Regenerate with
/// `cargo run --locked -p reddb-io-server --bin command-coverage > command-coverage.md`.
///
/// HTTP owns the declarations that seed this catalog, so every catalogued
/// command is served there. Every other column is joined on command id against
/// that transport's own binding table (see [`transport_surface`]), so a
/// dispatcher change moves this artifact. `undeclared` is a coverage gap, not
/// an explicit unsupported decision.
pub(crate) fn render_command_coverage_matrix(catalog: &CommandCatalog) -> String {
    let grpc_ids = transport_surface::grpc_command_ids();
    let mcp_ids = transport_surface::mcp_command_ids();
    let redwire_ids = transport_surface::redwire_command_ids();

    let mut commands: Vec<_> = catalog.commands().collect();
    commands.sort_by_key(|command| command.id);

    let mut matrix = String::from(
        "# Command coverage matrix\n\n\
         `undeclared` is a coverage gap, not an explicit unsupported decision.\n\n",
    );
    matrix.push_str(&render_column_sources());
    matrix.push_str(
        "\n| command | auth requirement | HTTP | gRPC | MCP | stdio | RedWire |\n\
         | --- | --- | --- | --- | --- | --- | --- |\n",
    );
    for command in commands {
        matrix.push_str(&format!(
            "| {} | {} | served | {} | {} | {} | {} |\n",
            command.id,
            command.auth.matrix_label(),
            coverage(&grpc_ids, command.id),
            coverage(&mcp_ids, command.id),
            stdio_coverage(command.id),
            coverage(&redwire_ids, command.id),
        ));
    }
    matrix
}

fn coverage(served: &BTreeSet<&'static str>, id: &str) -> &'static str {
    if served.contains(id) {
        "served"
    } else {
        "undeclared"
    }
}

fn stdio_coverage(command_id: &str) -> String {
    let dispositions: Vec<String> = crate::rpc_stdio::stdio_method_catalog()
        .iter()
        .filter(|entry| entry.command_id == command_id)
        .map(|entry| match entry.remote {
            crate::rpc_stdio::StdioRemoteDisposition::Served => {
                format!("{}: local+remote", entry.method)
            }
            crate::rpc_stdio::StdioRemoteDisposition::Unsupported { error_code } => {
                format!("{}: local; remote unsupported ({error_code})", entry.method)
            }
        })
        .collect();
    if dispositions.is_empty() {
        "undeclared".to_string()
    } else {
        dispositions.join("<br>")
    }
}

/// The provenance note above the table. stdio names both implemented and
/// explicitly unsupported remote dispositions so neither reads as a gap.
fn render_column_sources() -> String {
    let stdio_local = transport_surface::stdio_local_methods();
    let stdio_remote = transport_surface::stdio_remote_methods();
    let stdio_remote_served = transport_surface::stdio_remote_served_methods();
    let stdio_remote_unsupported = transport_surface::stdio_remote_unsupported_methods();

    format!(
        "Each column is read from that transport's own source of truth:\n\n\
         - HTTP: the command catalog discovered from route declarations.\n\
         - gRPC: the rpc-to-command bindings in `crates/reddb-server/src/grpc/catalog_dispatch.rs`.\n\
         - MCP: the tool registry in `crates/reddb-server/src/mcp/tools.rs`.\n\
         - stdio: the catalog-backed method table in \
         `crates/reddb-server/src/rpc_stdio.rs` declares {} local methods and all {} remote \
         dispositions: {} served and {} explicitly unsupported.\n\
         - RedWire: the `redwire_command_id` frame binding in \
         `crates/reddb-server/src/wire/redwire/session.rs`.\n",
        stdio_local.len(),
        stdio_remote.len(),
        stdio_remote_served.len(),
        stdio_remote_unsupported.len(),
    )
}

pub(crate) type RouteCatalog = CommandCatalog;

/// Changes the graph projections, the analytics jobs or the stored files of the
/// server. HTTP and gRPC ask the same right for these: `write` on the command.
/// A checkpoint stays open to every writer, because schedulers send it. Work on
/// the indexes or vectors of a collection checks the rights on the collection.
pub(crate) fn needs_right_on_command(command: &CommandSpec) -> bool {
    command.method != RouteMethod::Get
        && (command.id.starts_with("graph.jobs.")
            || command.id.starts_with("graph.projections.")
            || matches!(
                command.id,
                "physical.export.create"
                    | "physical.snapshot.create"
                    | "physical.retention.apply"
                    | "physical.maintenance"
                    | "physical.metadata.rebuild"
                    | "physical.native_header.repair"
                    | "physical.native_state.repair"
            ))
}

/// Whether the command `id`, which changes something, works on the whole
/// server: its files, its graph projections or its analytics jobs. No access
/// policy gives that to a user with a tenant, over HTTP or gRPC.
pub(crate) fn reaches_beyond_a_tenant(id: &str) -> bool {
    ["physical.", "graph.jobs.", "graph.projections."]
        .iter()
        .any(|group| id.starts_with(group))
        || matches!(
            id,
            "ops.backup.trigger" | "serverless.reclaim" | "serverless.tick" | "serverless.warmup"
        )
}

/// Whether the command `id` needs a login also where requests may come without
/// one. These work on the files of the server, with the rows of every tenant.
pub(crate) fn needs_a_login(id: &str) -> bool {
    reaches_beyond_a_tenant(id) && !id.starts_with("graph.")
}

/// Boundary to the ADR 0021 policy engine. Dispatchers supply a context and
/// command id to [`CommandAuthorizer`]; this is the only seam that receives
/// the command's authentication requirement and audience.
pub(crate) trait CommandPolicyEngine {
    fn allows(&self, ctx: &OperationContext, command: &CommandSpec) -> bool;
}

/// Adapter from command declarations to the ADR 0021 IAM evaluator.
pub(crate) struct IamCommandPolicyEngine<'a> {
    policies: &'a [Arc<Policy>],
}

impl<'a> IamCommandPolicyEngine<'a> {
    pub(crate) fn new(policies: &'a [Arc<Policy>]) -> Self {
        Self { policies }
    }
}

impl CommandPolicyEngine for IamCommandPolicyEngine<'_> {
    fn allows(&self, ctx: &OperationContext, command: &CommandSpec) -> bool {
        let policy = command_policy(command);
        if !policy.default_allow && !ctx.authenticated {
            return false;
        }

        let resource_name = format!("{}:{}", command.audience.as_str(), command.id);
        let mut resource = ResourceRef::new("command", resource_name);
        if let Some(tenant) = &ctx.tenant {
            resource = resource.with_tenant(tenant);
        }
        let eval_context = EvalContext {
            principal_tenant: ctx.tenant.clone(),
            current_tenant: ctx.tenant.clone(),
            now_ms: crate::auth::now_ms(),
            // OperationContext carries the request's tenant override, not the
            // principal's scope; an absent override must never satisfy
            // `platform_scoped` policy conditions meant for platform operators.
            principal_is_platform_scoped: false,
            ..EvalContext::default()
        };
        let policies: Vec<&Policy> = self.policies.iter().map(Arc::as_ref).collect();

        match policies::evaluate(&policies, policy.action, &resource, &eval_context) {
            policies::Decision::Deny { .. } => false,
            policies::Decision::Allow { .. } => true,
            // AdminBypass is documented dead ("treat admin as an ordinary
            // principal") and must never become an automatic allow.
            policies::Decision::DefaultDeny | policies::Decision::AdminBypass => {
                policy.default_allow
            }
        }
    }
}

struct CommandPolicy {
    action: &'static str,
    /// Commands whose auth requirement is `Public`/`OptionalUser` need no
    /// matching Allow policy — but explicit Deny guardrails still apply,
    /// so the evaluator is always consulted.
    default_allow: bool,
}

fn command_policy(command: &CommandSpec) -> CommandPolicy {
    let method_action = match command.method {
        RouteMethod::Get | RouteMethod::Options | RouteMethod::Head => "select",
        RouteMethod::Post
        | RouteMethod::Put
        | RouteMethod::Patch
        | RouteMethod::Delete
        | RouteMethod::Any => "write",
    };
    match command.auth {
        RouteAuth::Undeclared => {
            unreachable!("command catalog rejects undeclared authorization requirements")
        }
        RouteAuth::Public | RouteAuth::OptionalUser => CommandPolicy {
            action: method_action,
            default_allow: true,
        },
        RouteAuth::UserRequired => CommandPolicy {
            action: method_action,
            default_allow: false,
        },
        RouteAuth::AdminToken | RouteAuth::PlatformAdmin => CommandPolicy {
            action: "admin:*",
            default_allow: false,
        },
        RouteAuth::OpsCapability(action) => CommandPolicy {
            action,
            default_allow: false,
        },
        RouteAuth::StreamLease => CommandPolicy {
            action: "stream",
            default_allow: false,
        },
    }
}

pub(crate) struct CommandAuthorizer<'a, P: ?Sized> {
    catalog: &'a CommandCatalog,
    policy_engine: &'a P,
}

impl<'a, P: CommandPolicyEngine + ?Sized> CommandAuthorizer<'a, P> {
    pub(crate) fn new(catalog: &'a CommandCatalog, policy_engine: &'a P) -> Self {
        Self {
            catalog,
            policy_engine,
        }
    }

    pub(crate) fn authorize(
        &self,
        ctx: &OperationContext,
        command_id: &str,
    ) -> Result<(), CommandAuthorizationError> {
        let command = self
            .catalog
            .command(command_id)
            .ok_or_else(|| CommandAuthorizationError::UnknownCommand(command_id.to_string()))?;
        if self.policy_engine.allows(ctx, command) {
            Ok(())
        } else {
            Err(CommandAuthorizationError::Denied {
                command_id: command.id,
            })
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CommandAuthorizationError {
    UnknownCommand(String),
    Denied { command_id: &'static str },
}

impl fmt::Display for CommandAuthorizationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownCommand(id) => write!(f, "unknown command {id}"),
            Self::Denied { command_id } => write!(f, "command {command_id} denied by policy"),
        }
    }
}

impl std::error::Error for CommandAuthorizationError {}

pub(crate) struct RouteMatch<'a> {
    pub(crate) spec: &'a RouteSpec,
    pub(crate) params: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum RouteCatalogError {
    UndeclaredCommandAuth {
        id: &'static str,
    },
    UndeclaredCommandShape {
        id: &'static str,
    },
    InvalidPattern {
        route_id: &'static str,
        pattern: &'static str,
        reason: String,
    },
    DuplicateRouteId {
        id: &'static str,
    },
    DuplicateRoute {
        method: RouteMethod,
        pattern: &'static str,
        first_id: &'static str,
        second_id: &'static str,
    },
    AmbiguousDynamicRoutes {
        method: RouteMethod,
        first_id: &'static str,
        first_pattern: &'static str,
        second_id: &'static str,
        second_pattern: &'static str,
    },
}

impl fmt::Display for RouteCatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UndeclaredCommandAuth { id } => {
                write!(f, "command {id} has no authorization decision")
            }
            Self::UndeclaredCommandShape { id } => {
                write!(f, "command {id} has an undeclared input or output shape")
            }
            Self::InvalidPattern {
                route_id,
                pattern,
                reason,
            } => write!(f, "route {route_id} has invalid pattern {pattern}: {reason}"),
            Self::DuplicateRouteId { id } => write!(f, "duplicate route id {id}"),
            Self::DuplicateRoute {
                method,
                pattern,
                first_id,
                second_id,
            } => write!(
                f,
                "duplicate route {method} {pattern}: {first_id} conflicts with {second_id}"
            ),
            Self::AmbiguousDynamicRoutes {
                method,
                first_id,
                first_pattern,
                second_id,
                second_pattern,
            } => write!(
                f,
                "ambiguous dynamic route for {method}: {first_id} {first_pattern} overlaps {second_id} {second_pattern}"
            ),
        }
    }
}

impl std::error::Error for RouteCatalogError {}

#[derive(Clone, Debug)]
struct CompiledRoute {
    spec: RouteSpec,
    pattern: RoutePattern,
    aliases: Vec<CompiledRouteAlias>,
}

#[derive(Clone, Debug)]
struct CompiledRouteAlias {
    alias: RouteAlias,
    pattern: RoutePattern,
}

#[derive(Clone, Debug)]
struct CompiledAlias {
    route_index: usize,
    alias: RouteAlias,
    pattern: RoutePattern,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RoutePattern {
    raw: &'static str,
    segments: Vec<RouteSegment>,
}

impl RoutePattern {
    fn parse(raw: &'static str) -> Result<Self, String> {
        if !raw.starts_with('/') && raw != "*" {
            return Err("patterns must start with '/' or be '*'".to_string());
        }
        if raw == "*" {
            return Ok(Self {
                raw,
                segments: vec![RouteSegment::Wildcard],
            });
        }
        if raw == "/" {
            return Ok(Self {
                raw,
                segments: Vec::new(),
            });
        }

        let parts: Vec<&str> = raw[1..].split('/').collect();
        let mut segments = Vec::with_capacity(parts.len());
        for (index, part) in parts.iter().enumerate() {
            if part.is_empty() && index + 1 != parts.len() {
                return Err("empty interior path segments are not supported".to_string());
            }
            if let Some(name) = part.strip_prefix(':') {
                if name.is_empty() {
                    return Err("path parameter name cannot be empty".to_string());
                }
                if name.ends_with('?') {
                    return Err(
                        "optional path parameters are intentionally unsupported; register both explicit routes"
                            .to_string(),
                    );
                }
                segments.push(RouteSegment::Param(name.to_string()));
            } else if *part == "*" {
                if index + 1 != parts.len() {
                    return Err("wildcards must be terminal path segments".to_string());
                }
                segments.push(RouteSegment::Wildcard);
            } else {
                segments.push(RouteSegment::Static((*part).to_string()));
            }
        }

        Ok(Self { raw, segments })
    }

    fn is_exact(&self) -> bool {
        self.segments
            .iter()
            .all(|segment| matches!(segment, RouteSegment::Static(_)))
    }

    fn matches(&self, path: &str) -> Option<BTreeMap<String, String>> {
        if !path.starts_with('/') {
            return None;
        }
        if self.raw == "*" {
            let mut params = BTreeMap::new();
            if path != "/" {
                params.insert("*".to_string(), path.trim_start_matches('/').to_string());
            }
            return Some(params);
        }

        // A request can probe many patterns. Borrow the unmatched suffix so
        // a static mismatch needs neither a segment vector nor a full scan.
        // None means exhausted. Some("") preserves a trailing slash.
        let mut rest = (path != "/").then_some(&path[1..]);
        let mut params = BTreeMap::new();

        for segment in &self.segments {
            match segment {
                RouteSegment::Static(expected) => {
                    let tail = rest?.strip_prefix(expected.as_str())?;
                    rest = if tail.is_empty() {
                        None
                    } else {
                        Some(tail.strip_prefix('/')?)
                    };
                }
                RouteSegment::Param(name) => {
                    let part = rest?;
                    let (value, tail) = match part.split_once('/') {
                        Some((value, tail)) => (value, Some(tail)),
                        None => (part, None),
                    };
                    if value.is_empty() {
                        return None;
                    }
                    params.insert(name.clone(), value.to_string());
                    rest = tail;
                }
                RouteSegment::Wildcard => {
                    if let Some(tail) = rest {
                        params.insert("*".to_string(), tail.to_string());
                    }
                    return Some(params);
                }
            }
        }

        rest.is_none().then_some(params)
    }

    fn overlaps(&self, other: &Self) -> bool {
        let mut index = 0;
        loop {
            let left = self.segments.get(index);
            let right = other.segments.get(index);
            match (left, right) {
                (None, None) => return true,
                (Some(RouteSegment::Wildcard), _) | (_, Some(RouteSegment::Wildcard)) => {
                    return true;
                }
                (None, Some(_)) | (Some(_), None) => return false,
                (
                    Some(RouteSegment::Static(left_static)),
                    Some(RouteSegment::Static(right_static)),
                ) if left_static != right_static => return false,
                _ => index += 1,
            }
        }
    }

    fn render(&self, params: &BTreeMap<String, String>) -> Option<String> {
        if self.raw == "*" {
            return Some(
                params
                    .get("*")
                    .map(|value| format!("/{value}"))
                    .unwrap_or_else(|| "/".to_string()),
            );
        }
        if self.segments.is_empty() {
            return Some("/".to_string());
        }

        let mut rendered = String::new();
        for segment in &self.segments {
            rendered.push('/');
            match segment {
                RouteSegment::Static(value) => rendered.push_str(value),
                RouteSegment::Param(name) => rendered.push_str(params.get(name)?),
                RouteSegment::Wildcard => {
                    if let Some(value) = params.get("*") {
                        rendered.push_str(value);
                    }
                }
            }
        }
        Some(rendered)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum RouteSegment {
    Static(String),
    Param(String),
    Wildcard,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::OperationContext;
    use crate::auth::policies::Policy;
    use std::sync::Arc;

    const NO_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];
    const NO_MIDDLEWARE: &[RouteMiddleware] = &[];

    fn spec(id: &'static str, method: RouteMethod, pattern: &'static str) -> RouteSpec {
        RouteSpec {
            id,
            input_shape: CommandShape::Structured,
            output_shape: CommandShape::Structured,
            method,
            pattern,
            family: "test",
            audience: RouteAudience::Client,
            auth: RouteAuth::UserRequired,
            surfaces: NO_SURFACES,
            stability: RouteStability::Stable,
            aliases: &[],
            middlewares: NO_MIDDLEWARE,
            handler: None,
        }
    }

    fn spec_with_alias(
        id: &'static str,
        method: RouteMethod,
        pattern: &'static str,
        aliases: &'static [RouteAlias],
    ) -> RouteSpec {
        RouteSpec {
            aliases,
            ..spec(id, method, pattern)
        }
    }

    #[test]
    fn exact_routes_match_before_dynamic_routes() {
        let catalog = RouteCatalog::build(vec![
            spec("collection.by_name", RouteMethod::Get, "/collections/:name"),
            spec("collection.new", RouteMethod::Get, "/collections/new"),
        ])
        .unwrap();

        let matched = catalog.find(RouteMethod::Get, "/collections/new").unwrap();

        assert_eq!(matched.spec.id, "collection.new");
        assert!(matched.params.is_empty());
    }

    #[test]
    fn dynamic_routes_capture_named_params() {
        let catalog = RouteCatalog::build(vec![spec(
            "collection.by_name",
            RouteMethod::Get,
            "/collections/:name",
        )])
        .unwrap();

        let matched = catalog
            .find(RouteMethod::Get, "/collections/users")
            .unwrap();

        assert_eq!(matched.spec.id, "collection.by_name");
        assert_eq!(
            matched.params.get("name").map(String::as_str),
            Some("users")
        );
    }

    #[test]
    fn dynamic_params_do_not_match_empty_segments() {
        let catalog = RouteCatalog::build(vec![spec(
            "collection.by_name",
            RouteMethod::Get,
            "/collections/:name",
        )])
        .unwrap();

        assert!(catalog.find(RouteMethod::Get, "/collections/").is_none());
    }

    #[test]
    fn matching_preserves_segment_boundaries_and_raw_parameters() {
        let pattern = RoutePattern::parse("/cache/ns/:namespace/:key").unwrap();
        for path in [
            "cache/ns/a/b",
            "/caches/ns/a/b",
            "/cache/nsx/a/b",
            "/cache/ns/a/",
            "/cache/ns//b",
            "/cache/ns/a/b/",
            "/cache/ns/a/b/c",
        ] {
            assert!(pattern.matches(path).is_none(), "{path}");
        }
        let params = pattern.matches("/cache/ns/café/a%2Fb").unwrap();
        assert_eq!(params["namespace"], "café");
        assert_eq!(params["key"], "a%2Fb");
        let trailing = RoutePattern::parse("/foo/").unwrap();
        assert!(trailing.matches("/foo/").is_some());
        assert!(trailing.matches("/foo").is_none());
        assert!(trailing.matches("/foo//").is_none());
        let root = RoutePattern::parse("/").unwrap();
        assert!(root.matches("/").is_some());
        assert!(root.matches("//").is_none());
    }

    #[test]
    fn terminal_wildcard_preserves_empty_and_repeated_separators() {
        let route = RoutePattern::parse("/files/:id/*").unwrap();
        for (path, expected) in [
            ("/files/x", None),
            ("/files/x/", Some("")),
            ("/files/x//", Some("/")),
            ("/files/x/y//z/", Some("y//z/")),
            ("/files/x/ç/%2F", Some("ç/%2F")),
        ] {
            let params = route.matches(path).unwrap();
            assert_eq!(params.get("*").map(String::as_str), expected, "{path}");
        }
        assert!(route.matches("/files//y").is_none());
        let wildcard = RoutePattern::parse("*").unwrap();
        assert!(wildcard.matches("/").unwrap().is_empty());
        assert_eq!(wildcard.matches("///abc").unwrap()["*"], "abc");
    }

    #[test]
    fn exact_path_in_other_method_blocks_dynamic_match() {
        let catalog = RouteCatalog::build(vec![
            spec("policy.lint", RouteMethod::Post, "/admin/policies/lint"),
            spec("policy.get", RouteMethod::Get, "/admin/policies/:id"),
        ])
        .unwrap();

        assert!(catalog
            .find(RouteMethod::Get, "/admin/policies/lint")
            .is_none());
        assert!(catalog.path_exists("/admin/policies/lint"));
    }

    #[test]
    fn path_exists_matches_dynamic_routes() {
        let catalog = RouteCatalog::build(vec![spec(
            "policy.get",
            RouteMethod::Get,
            "/admin/policies/:id",
        )])
        .unwrap();

        assert!(catalog.path_exists("/admin/policies/p1"));
        assert!(!catalog.path_exists("/admin/policies/p1/extra"));
    }

    #[test]
    fn path_exists_matches_alias_routes() {
        const ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
            RouteMethod::Post,
            "/v1/admin/policies/lint",
            "canonical policy lint path",
        )];
        let catalog = RouteCatalog::build(vec![spec_with_alias(
            "policy.lint",
            RouteMethod::Post,
            "/admin/policies/lint",
            ALIASES,
        )])
        .unwrap();

        assert!(catalog.path_exists("/v1/admin/policies/lint"));
    }

    #[test]
    fn duplicate_exact_routes_are_rejected() {
        let err = RouteCatalog::build(vec![
            spec("first", RouteMethod::Get, "/health/live"),
            spec("second", RouteMethod::Get, "/health/live"),
        ])
        .unwrap_err();

        assert!(matches!(err, RouteCatalogError::DuplicateRoute { .. }));
    }

    #[test]
    fn overlapping_dynamic_routes_are_rejected() {
        let err = RouteCatalog::build(vec![
            spec("generic", RouteMethod::Get, "/:family/:id"),
            spec("collections", RouteMethod::Get, "/collections/:name"),
        ])
        .unwrap_err();

        assert!(matches!(
            err,
            RouteCatalogError::AmbiguousDynamicRoutes { .. }
        ));
    }

    #[test]
    fn catalog_rejects_commands_without_an_authorization_decision() {
        let err = CommandCatalog::build(vec![RouteSpec {
            auth: RouteAuth::Undeclared,
            ..spec("missing.auth", RouteMethod::Get, "/missing-auth")
        }])
        .unwrap_err();

        assert_eq!(
            err,
            RouteCatalogError::UndeclaredCommandAuth { id: "missing.auth" }
        );
    }

    /// Two commands with deliberately opposite non-HTTP coverage, so the join
    /// is pinned in both directions rather than only where it says `served`.
    fn two_command_matrix() -> String {
        let catalog = CommandCatalog::build(vec![
            RouteSpec {
                auth: RouteAuth::Public,
                ..spec("health.live", RouteMethod::Get, "/health/live")
            },
            RouteSpec {
                auth: RouteAuth::Public,
                ..spec("ops.health.aggregate", RouteMethod::Get, "/health")
            },
        ])
        .unwrap();
        render_command_coverage_matrix(&catalog)
    }

    #[test]
    fn coverage_matrix_joins_each_transport_onto_the_command_row() {
        let matrix = two_command_matrix();

        assert!(
            matrix.contains("| command | auth requirement | HTTP | gRPC | MCP | stdio | RedWire |")
        );
        // `health.live` is an MCP tool, two stdio methods and the RedWire
        // Ping/Bye binding, but no gRPC rpc carries it.
        assert!(matrix.contains(
            "| health.live | public | served | undeclared | served | version: local+remote<br>close: local+remote | served |\n"
        ));
        // `ops.health.aggregate` is the gRPC and stdio health operation.
        assert!(matrix.contains(
            "| ops.health.aggregate | public | served | served | undeclared | health: local+remote | undeclared |\n"
        ));
    }

    #[test]
    fn coverage_matrix_names_each_column_source_and_stdio_dispositions() {
        let matrix = two_command_matrix();

        assert!(matrix.contains("`crates/reddb-server/src/grpc/catalog_dispatch.rs`"));
        assert!(matrix.contains("`crates/reddb-server/src/mcp/tools.rs`"));
        assert!(matrix.contains("`crates/reddb-server/src/wire/redwire/session.rs`"));
        assert!(matrix.contains(&format!(
            "declares {} local methods and all {} remote dispositions: {} served and {} \
             explicitly unsupported.",
            transport_surface::stdio_local_methods().len(),
            transport_surface::stdio_remote_methods().len(),
            transport_surface::stdio_remote_served_methods().len(),
            transport_surface::stdio_remote_unsupported_methods().len(),
        )));
    }

    #[test]
    fn optional_params_are_rejected() {
        let err = RouteCatalog::build(vec![spec("optional", RouteMethod::Get, "/users/:id?")])
            .unwrap_err();

        assert!(matches!(err, RouteCatalogError::InvalidPattern { .. }));
        assert!(err.to_string().contains("optional path parameters"));
    }

    #[test]
    fn exact_aliases_resolve_to_live_route_path() {
        const ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
            RouteMethod::Post,
            "/v1/auth/login",
            "canonical auth path",
        )];
        let catalog = RouteCatalog::build(vec![spec_with_alias(
            "auth.login",
            RouteMethod::Post,
            "/auth/login",
            ALIASES,
        )])
        .unwrap();

        assert_eq!(
            catalog.resolve_alias(RouteMethod::Post, "/v1/auth/login"),
            Some("/auth/login".to_string())
        );
    }

    #[test]
    fn dynamic_aliases_resolve_to_live_route_path_with_params() {
        const ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
            RouteMethod::Get,
            "/v1/ai/models/:name",
            "canonical AI model path",
        )];
        let catalog = RouteCatalog::build(vec![spec_with_alias(
            "ai.models.get",
            RouteMethod::Get,
            "/ai/models/:name",
            ALIASES,
        )])
        .unwrap();

        assert_eq!(
            catalog.resolve_alias(RouteMethod::Get, "/v1/ai/models/embedding-small"),
            Some("/ai/models/embedding-small".to_string())
        );
    }

    struct MatrixPolicyEngine {
        allowed_auth: RouteAuth,
        allowed_audience: RouteAudience,
    }

    impl CommandPolicyEngine for MatrixPolicyEngine {
        fn allows(&self, _ctx: &OperationContext, command: &CommandSpec) -> bool {
            command.auth == self.allowed_auth && command.audience == self.allowed_audience
        }
    }

    #[test]
    fn authorize_allows_and_denies_every_auth_requirement() {
        for auth in [
            RouteAuth::Public,
            RouteAuth::OptionalUser,
            RouteAuth::UserRequired,
            RouteAuth::AdminToken,
            RouteAuth::PlatformAdmin,
            RouteAuth::OpsCapability("ops:read:cluster"),
            RouteAuth::StreamLease,
        ] {
            let catalog = CommandCatalog::build(vec![RouteSpec {
                auth,
                ..spec("test.command", RouteMethod::Post, "/test")
            }])
            .expect("command catalog");
            let ctx = OperationContext::read_only("request-1");

            let allow = MatrixPolicyEngine {
                allowed_auth: auth,
                allowed_audience: RouteAudience::Client,
            };
            assert!(CommandAuthorizer::new(&catalog, &allow)
                .authorize(&ctx, "test.command")
                .is_ok());

            let deny = MatrixPolicyEngine {
                allowed_auth: if auth == RouteAuth::Public {
                    RouteAuth::UserRequired
                } else {
                    RouteAuth::Public
                },
                allowed_audience: RouteAudience::Client,
            };
            assert!(matches!(
                CommandAuthorizer::new(&catalog, &deny).authorize(&ctx, "test.command"),
                Err(CommandAuthorizationError::Denied { .. })
            ));
        }
    }

    #[test]
    fn authorize_allows_and_denies_every_command_audience() {
        for audience in [
            RouteAudience::Client,
            RouteAudience::Operator,
            RouteAudience::Infra,
            RouteAudience::CompatibilityAdapter,
            RouteAudience::Internal,
        ] {
            let catalog = CommandCatalog::build(vec![RouteSpec {
                audience,
                ..spec("test.command", RouteMethod::Post, "/test")
            }])
            .expect("command catalog");
            let ctx = OperationContext::read_only("request-1");

            let allow = MatrixPolicyEngine {
                allowed_auth: RouteAuth::UserRequired,
                allowed_audience: audience,
            };
            assert!(CommandAuthorizer::new(&catalog, &allow)
                .authorize(&ctx, "test.command")
                .is_ok());

            let deny = MatrixPolicyEngine {
                allowed_auth: RouteAuth::UserRequired,
                allowed_audience: RouteAudience::Internal,
            };
            if audience != RouteAudience::Internal {
                assert!(matches!(
                    CommandAuthorizer::new(&catalog, &deny).authorize(&ctx, "test.command"),
                    Err(CommandAuthorizationError::Denied { .. })
                ));
            }
        }
    }

    #[test]
    fn iam_policy_engine_applies_explicit_deny_and_audience_resource() {
        let allow = Arc::new(
            Policy::from_json_str(
                r#"{"id":"allow-operator","version":1,"statements":[
                    {"effect":"allow","actions":["write"],
                     "resources":["command:operator:test.command"]}
                ]}"#,
            )
            .expect("allow policy"),
        );
        let deny = Arc::new(
            Policy::from_json_str(
                r#"{"id":"deny-command","version":1,"statements":[
                    {"effect":"deny","actions":["write"],
                     "resources":["command:operator:test.command"]}
                ]}"#,
            )
            .expect("deny policy"),
        );
        let catalog = CommandCatalog::build(vec![RouteSpec {
            audience: RouteAudience::Operator,
            ..spec("test.command", RouteMethod::Post, "/test")
        }])
        .expect("command catalog");
        let ctx = OperationContext::read_only("request-1").with_principal("operator");

        let allow_policies = vec![allow.clone()];
        let allow_engine = IamCommandPolicyEngine::new(&allow_policies);
        assert!(CommandAuthorizer::new(&catalog, &allow_engine)
            .authorize(&ctx, "test.command")
            .is_ok());

        let deny_policies = vec![allow, deny];
        let deny_engine = IamCommandPolicyEngine::new(&deny_policies);
        assert!(matches!(
            CommandAuthorizer::new(&catalog, &deny_engine).authorize(&ctx, "test.command"),
            Err(CommandAuthorizationError::Denied { .. })
        ));
    }

    #[test]
    fn iam_policy_engine_deny_guardrail_blocks_public_command() {
        let deny = Arc::new(
            Policy::from_json_str(
                r#"{"id":"guardrail","version":1,"statements":[
                    {"effect":"deny","actions":["select"],
                     "resources":["command:client:health.get"]}
                ]}"#,
            )
            .expect("deny policy"),
        );
        let catalog = CommandCatalog::build(vec![RouteSpec {
            auth: RouteAuth::Public,
            audience: RouteAudience::Client,
            ..spec("health.get", RouteMethod::Get, "/health")
        }])
        .expect("command catalog");

        // Without the guardrail a Public command is allowed by default,
        // even anonymously.
        let no_policies: Vec<Arc<Policy>> = vec![];
        let open_engine = IamCommandPolicyEngine::new(&no_policies);
        let anon = OperationContext::read_only("request-1");
        assert!(CommandAuthorizer::new(&catalog, &open_engine)
            .authorize(&anon, "health.get")
            .is_ok());

        // An explicit Deny wins for anonymous and authenticated callers alike.
        let deny_policies = vec![deny];
        let deny_engine = IamCommandPolicyEngine::new(&deny_policies);
        assert!(matches!(
            CommandAuthorizer::new(&catalog, &deny_engine).authorize(&anon, "health.get"),
            Err(CommandAuthorizationError::Denied { .. })
        ));
        let user = OperationContext::read_only("request-2").with_principal("operator");
        assert!(matches!(
            CommandAuthorizer::new(&catalog, &deny_engine).authorize(&user, "health.get"),
            Err(CommandAuthorizationError::Denied { .. })
        ));
    }

    #[test]
    fn iam_policy_engine_never_grants_platform_scoped_conditions() {
        // The allow policy is restricted to platform-scoped principals.
        // OperationContext carries no principal scope, so a request without
        // a tenant override must NOT satisfy the condition.
        let allow = Arc::new(
            Policy::from_json_str(
                r#"{"id":"platform-only","version":1,"statements":[
                    {"effect":"allow","actions":["write"],
                     "resources":["command:operator:test.command"],
                     "condition":{"platform_scoped":true}}
                ]}"#,
            )
            .expect("allow policy"),
        );
        let catalog = CommandCatalog::build(vec![RouteSpec {
            audience: RouteAudience::Operator,
            ..spec("test.command", RouteMethod::Post, "/test")
        }])
        .expect("command catalog");
        let ctx = OperationContext::read_only("request-1").with_principal("tenant-user");
        assert_eq!(ctx.tenant, None);

        let policies = vec![allow];
        let engine = IamCommandPolicyEngine::new(&policies);
        assert!(matches!(
            CommandAuthorizer::new(&catalog, &engine).authorize(&ctx, "test.command"),
            Err(CommandAuthorizationError::Denied { .. })
        ));
    }
}
