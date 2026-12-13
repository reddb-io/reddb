//! Action catalog — the single source of truth for policy action names.
//!
//! Historically two hand-rolled slices duplicated the list of recognised
//! policy actions: `ACTION_ALLOWLIST` in [`crate::auth::policies`] (used to
//! validate policy documents) and `ACTIONS` in
//! [`crate::runtime::red_schema`] (used to populate the
//! `red.control_capabilities` virtual table). Drift between the two was a
//! latent bug — a typo in one but not the other meant either an action
//! advertised through the catalog could not be put into a policy, or a
//! policy could grant an action that the catalog never advertised.
//!
//! This module consolidates the list into a single static slice. Both
//! consumers now read from [`ACTIONS`]. Each entry carries:
//!
//! * `name` — the action verb (e.g. `policy:put`, `*`, `admin:*`).
//! * `category` — coarse grouping ([`ActionCategory`]).
//! * `lifecycle_state` — [`LifecycleState::Active`],
//!   [`LifecycleState::Deprecated`] (with a `replacement` and
//!   `since_version`), or [`LifecycleState::Removed`].
//! * `gates_description` — short human-readable note about what the action
//!   gates. Used by the (forthcoming) `red.policy.actions` virtual table.
//!
//! Lifecycle semantics:
//! * `Active` and `Deprecated` entries are both accepted by policy
//!   validation. Deprecated entries will (in the linter slice) produce a
//!   diagnostic with the `replacement` hint, but they still validate.
//! * `Removed` entries are rejected by validation. Keeping them in the
//!   catalog (rather than just deleting them) lets the linter produce a
//!   "this action was removed in version X, use Y instead" diagnostic
//!   rather than a generic "unknown action" error.

/// Coarse category for an action verb. Used by the (forthcoming) admin
/// virtual table; the policy evaluator does not consult it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionCategory {
    /// Data-manipulation verbs (`select`, `insert`, `update`, ...).
    Dml,
    /// Data-definition verbs (`create`, `drop`, `alter`).
    Ddl,
    /// Schema-level grants (`references`, `usage`).
    Schema,
    /// Stored function execution.
    Function,
    /// Privilege-management verbs (`grant`, `revoke`).
    Mgmt,
    /// Policy lifecycle verbs (`policy:put`, ...).
    Policy,
    /// User lifecycle verbs (`user:create`, `user:delete`, ...).
    User,
    /// Admin verbs (`admin:bootstrap`, ...).
    Admin,
    /// Runtime config verbs (`config:read`, ...).
    Config,
    /// Vault verbs (`vault:read`, ...).
    Vault,
    /// Wildcard / namespace-wildcard entries (`*`, `admin:*`).
    Wildcard,
    /// AI / analytics-facing actions (none today; reserved).
    Ai,
    /// Ephemeral notification verbs (`notify`, `notify:cross-tenant`).
    /// Gates the pub/sub primitive defined in `crate::notifications`.
    Notification,
    /// Durable stream verbs (`stream`, `stream:cross-tenant`). Gates
    /// the append-only event-log primitive defined in
    /// `crate::streams`.
    Stream,
    /// Queue verbs (`queue:enqueue`, `queue:read`, ...). Gates the
    /// producer / consumer / ack-lifecycle / DLQ / destructive-admin
    /// surface so Red UI can grant toolbar actions independently.
    Queue,
    /// Graph verbs (`graph:read`, `graph:traverse`,
    /// `graph:algorithm:run`). Gates the graph explorer's read /
    /// traversal / analytics surface so Red UI can grant the algorithm
    /// runner independently of plain metadata reads or pattern matching.
    Graph,
    /// Operational read verbs (`ops:read:self`, `ops:read:tenant`,
    /// `ops:read:cluster`, `ops:admin`). Scoped read levels for the
    /// admin / metrics / cluster / security HTTP surfaces so Red UI
    /// can expose tenant-aggregate observability without leaking
    /// cluster topology, collection names, or per-tenant load to
    /// principals that should not see them. See `crate::server::
    /// handlers_ops_policy`.
    Ops,
    /// Vector verbs (`vector:read`, `vector:search`,
    /// `vector:artifact:read`, ...). Gates vector metadata reads,
    /// similarity / text / hybrid search, operational artifact
    /// introspection, and rebuild / admin operations so Red UI can
    /// grant toolbar actions independently.
    Vector,
    /// Catch-all for actions that don't fit a tighter category yet
    /// (`evidence:export`, `red.registry:register`, `kv:invalidate`).
    Other,
}

impl ActionCategory {
    /// Stable lowercase identifier used by the SQL virtual table and
    /// the `GET /admin/policies/actions` HTTP surface. Operators read
    /// these strings, so they are part of the public contract.
    pub fn as_str(&self) -> &'static str {
        match self {
            ActionCategory::Dml => "dml",
            ActionCategory::Ddl => "ddl",
            ActionCategory::Schema => "schema",
            ActionCategory::Function => "function",
            ActionCategory::Mgmt => "mgmt",
            ActionCategory::Policy => "policy",
            ActionCategory::User => "user",
            ActionCategory::Admin => "admin",
            ActionCategory::Config => "config",
            ActionCategory::Vault => "vault",
            ActionCategory::Wildcard => "wildcard",
            ActionCategory::Ai => "ai",
            ActionCategory::Notification => "notification",
            ActionCategory::Stream => "stream",
            ActionCategory::Queue => "queue",
            ActionCategory::Graph => "graph",
            ActionCategory::Ops => "ops",
            ActionCategory::Vector => "vector",
            ActionCategory::Other => "other",
        }
    }
}

/// Lifecycle state for a catalog entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LifecycleState {
    /// Currently the canonical name for this capability.
    Active,
    /// Still accepted by validation, but a newer name is preferred.
    Deprecated {
        /// Recommended replacement action verb, if one exists.
        replacement: Option<&'static str>,
        /// Version at which the action was deprecated.
        since_version: &'static str,
    },
    /// No longer accepted. Kept in the catalog so the linter can produce
    /// a targeted "removed in version X" diagnostic instead of a generic
    /// "unknown action" error.
    Removed,
}

/// One entry in the action catalog.
#[derive(Debug, Clone)]
pub struct ActionEntry {
    pub name: &'static str,
    pub category: ActionCategory,
    pub lifecycle_state: LifecycleState,
    pub gates_description: &'static str,
}

macro_rules! act {
    ($name:literal, $cat:ident, $desc:literal) => {
        ActionEntry {
            name: $name,
            category: ActionCategory::$cat,
            lifecycle_state: LifecycleState::Active,
            gates_description: $desc,
        }
    };
}

/// Canonical action catalog. Order matters: the control-capabilities
/// virtual table emits rows in this order, so tests that assert
/// row-order parity with the prior hand-rolled slice depend on it.
///
/// To add a new action: append (or insert) an entry here. To deprecate
/// one: change its `lifecycle_state` to `Deprecated { … }` — do not
/// delete the row. To remove one: change it to `Removed` (and only
/// delete after a release cycle).
pub const ACTIONS: &[ActionEntry] = &[
    act!(
        "cache:read",
        Other,
        "read or probe a native Blob Cache namespace"
    ),
    act!(
        "cache:write",
        Other,
        "write values to a native Blob Cache namespace"
    ),
    act!(
        "cache:invalidate",
        Other,
        "invalidate or flush a native Blob Cache namespace"
    ),
    // -- DML / DDL / privilege management --------------------------------
    act!("select", Dml, "read rows from a collection"),
    act!("write", Dml, "any mutating DML (insert/update/delete)"),
    act!("insert", Dml, "insert rows into a collection"),
    act!("update", Dml, "update rows in a collection"),
    act!("delete", Dml, "delete rows from a collection"),
    act!("truncate", Dml, "truncate a collection"),
    act!(
        "references",
        Schema,
        "declare a foreign key referencing a table"
    ),
    act!("execute", Function, "execute a stored function"),
    act!("usage", Schema, "use a schema namespace"),
    act!("grant", Mgmt, "grant privileges to another principal"),
    act!("revoke", Mgmt, "revoke privileges from another principal"),
    act!("create", Ddl, "create a database object"),
    act!("drop", Ddl, "drop a database object"),
    act!("alter", Ddl, "alter a database object"),
    // Hybrid DDL fallback verbs (#753).
    act!(
        "schema:write",
        Schema,
        "grouped DDL on the current schema namespace (foreign table, migration)"
    ),
    act!(
        "schema:admin",
        Admin,
        "namespace-level DDL (CREATE SCHEMA, CREATE SERVER)"
    ),
    // -- Policy lifecycle ------------------------------------------------
    act!(
        "policy:put",
        Policy,
        "create or update a managed policy document"
    ),
    act!("policy:drop", Policy, "delete a managed policy document"),
    act!("policy:attach", Policy, "attach a policy to a principal"),
    act!("policy:detach", Policy, "detach a policy from a principal"),
    act!("policy:simulate", Policy, "run the policy simulator"),
    // -- User lifecycle --------------------------------------------------
    act!("user:create", User, "create an auth user"),
    act!("user:update", User, "update non-credential user metadata"),
    act!("user:disable", User, "disable an auth user"),
    act!(
        "user:delete",
        User,
        "delete an auth user and revoke their sessions/API keys"
    ),
    act!(
        "user:password:change",
        User,
        "change an auth user's password"
    ),
    act!("user:role:update", User, "change an auth user's role"),
    act!("user:*", Wildcard, "any user lifecycle verb"),
    act!(
        "tenant:assume",
        Admin,
        "assume or clear a tenant routing scope"
    ),
    act!(
        "identity:assume",
        Admin,
        "project another user or role into statement scope"
    ),
    act!(
        "metrics:cross-tenant",
        Admin,
        "read or write Prometheus data for another tenant"
    ),
    // -- KV --------------------------------------------------------------
    act!("kv:invalidate", Other, "invalidate cached KV entries"),
    act!(
        "kv:read",
        Other,
        "read user-managed plain KV entries via $kv.*"
    ),
    act!(
        "kv:write",
        Other,
        "write or delete user-managed plain KV entries"
    ),
    // -- Admin -----------------------------------------------------------
    act!("admin:bootstrap", Admin, "execute the bootstrap workflow"),
    act!("admin:audit-read", Admin, "read the platform audit log"),
    act!("admin:reload", Admin, "reload runtime configuration"),
    act!(
        "admin:lease-promote",
        Admin,
        "promote a standby instance via lease handoff"
    ),
    // -- Runtime config --------------------------------------------------
    act!("config:read", Config, "read runtime configuration values"),
    act!(
        "config:write",
        Config,
        "mutate runtime configuration values"
    ),
    act!("config:*", Wildcard, "any runtime configuration verb"),
    // -- Vault -----------------------------------------------------------
    act!(
        "vault:read_metadata",
        Vault,
        "read vault entry metadata (no plaintext)"
    ),
    act!(
        "vault:use",
        Vault,
        "use a secret inside query evaluation without revealing its value"
    ),
    act!(
        "vault:reveal",
        Vault,
        "explicitly reveal vault entry plaintext"
    ),
    act!(
        "vault:reveal_history",
        Vault,
        "explicitly reveal historical vault entry plaintext"
    ),
    act!("vault:read", Vault, "compatibility alias for vault:reveal"),
    act!("vault:write", Vault, "write or rotate vault entries"),
    act!(
        "secret:read",
        Vault,
        "compatibility alias for vault:use on default-vault SQL secrets"
    ),
    act!(
        "secret:write",
        Vault,
        "compatibility alias for vault:write on default-vault SQL secrets"
    ),
    act!(
        "secret:*",
        Wildcard,
        "any user-managed SQL vault secret verb"
    ),
    act!(
        "vault:unseal",
        Vault,
        "unseal the vault master key for this session"
    ),
    // Previous historical reveal capability, retained for existing policies.
    ActionEntry {
        name: "vault:unseal_history",
        category: ActionCategory::Vault,
        lifecycle_state: LifecycleState::Deprecated {
            replacement: Some("vault:reveal_history"),
            since_version: "0.5.0",
        },
        gates_description: "compatibility alias for vault:reveal_history",
    },
    act!(
        "vault:purge",
        Vault,
        "purge (destructively remove) vault entries"
    ),
    // -- Evidence --------------------------------------------------------
    act!("evidence:export", Other, "export evidence bundles"),
    act!("evidence:*", Wildcard, "any evidence-pipeline verb"),
    // -- Registry --------------------------------------------------------
    act!(
        "red.registry:register",
        Other,
        "register a new managed-config schema"
    ),
    act!(
        "red.registry:supersede",
        Other,
        "supersede an existing managed-config schema"
    ),
    act!("red.registry:*", Wildcard, "any registry verb"),
    // -- AI provider gate (S3 / #711) ------------------------------------
    act!(
        "ai:provider:openai",
        Ai,
        "use the OpenAI provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:anthropic",
        Ai,
        "use the Anthropic provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:groq",
        Ai,
        "use the Groq provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:openrouter",
        Ai,
        "use the OpenRouter provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:together",
        Ai,
        "use the Together provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:venice",
        Ai,
        "use the Venice provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:ollama",
        Ai,
        "use the Ollama provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:deepseek",
        Ai,
        "use the DeepSeek provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:huggingface",
        Ai,
        "use the HuggingFace provider for ASK / AUTO EMBED / SEARCH SIMILAR"
    ),
    act!(
        "ai:provider:local",
        Ai,
        "use the local (in-process) embedding provider"
    ),
    act!(
        "ai:provider:*",
        Wildcard,
        "use any AI provider (provider-gate wildcard)"
    ),
    act!("ai:*", Wildcard, "any AI-namespace verb"),
    // -- Ephemeral notifications (#720 / PRD #718) -----------------------
    act!(
        "notify",
        Notification,
        "publish to / subscribe to ephemeral notification channels in the principal's own tenant"
    ),
    act!(
        "notify:cross-tenant",
        Notification,
        "address ephemeral notification channels in another tenant or the global namespace"
    ),
    act!("notify:*", Wildcard, "any ephemeral notification verb"),
    // -- Durable streams (#721 / PRD #718) -------------------------------
    act!(
        "stream",
        Stream,
        "append, read, and offset-save on durable streams in the principal's own tenant"
    ),
    act!(
        "stream:cross-tenant",
        Stream,
        "address durable streams in another tenant or the global namespace"
    ),
    act!("stream:*", Wildcard, "any durable stream verb"),
    // -- Queue operations (#755 / PRD #735) ------------------------------
    act!(
        "queue:enqueue",
        Queue,
        "push / produce a message onto a queue"
    ),
    act!(
        "queue:read",
        Queue,
        "destructive read: pop, group-read, claim"
    ),
    act!(
        "queue:peek",
        Queue,
        "non-destructive read: peek, len, pending, select"
    ),
    act!("queue:ack", Queue, "acknowledge a delivered queue message"),
    act!(
        "queue:nack",
        Queue,
        "negative-acknowledge / requeue a delivered queue message"
    ),
    act!(
        "queue:retry",
        Queue,
        "override retry policy (e.g. per-failure NACK delay)"
    ),
    act!(
        "queue:dlq:move",
        Queue,
        "move / replay messages between a queue and its DLQ"
    ),
    act!(
        "queue:purge",
        Queue,
        "destructively purge all messages from a queue"
    ),
    act!(
        "queue:presence:read",
        Queue,
        "read consumer presence / heartbeat snapshots"
    ),
    act!("queue:*", Wildcard, "any queue verb"),
    // -- Graph operations (#757 / PRD #735) ------------------------------
    act!(
        "graph:read",
        Graph,
        "read graph node/edge metadata and graph-wide properties"
    ),
    act!(
        "graph:traverse",
        Graph,
        "execute pattern match / neighborhood / path traversal queries"
    ),
    act!(
        "graph:algorithm:run",
        Graph,
        "run a graph analytics algorithm (centrality, community, components, ...)"
    ),
    act!("graph:*", Wildcard, "any graph verb"),
    // -- Operational reads (#758 / PRD #735) -----------------------------
    act!(
        "ops:read:self",
        Ops,
        "read single-instance health / lifecycle state"
    ),
    act!(
        "ops:read:tenant",
        Ops,
        "read tenant-scoped operational metrics / aggregates"
    ),
    act!(
        "ops:read:cluster",
        Ops,
        "read cluster topology / replication / backup / full metrics exposition"
    ),
    act!(
        "ops:admin",
        Ops,
        "read security-sensitive operational state (audit log, vault posture)"
    ),
    act!("ops:*", Wildcard, "any operational read verb"),
    // -- Replication control (#820 / PRD #819) ---------------------------
    act!(
        "cluster:replication:stream",
        Other,
        "stream primary WAL records and replication snapshots to a replica"
    ),
    act!(
        "cluster:replication:ack",
        Other,
        "acknowledge replica LSN progress to the primary"
    ),
    act!("cluster:*", Wildcard, "any cluster-scoped capability"),
    // -- Vector operations (#756 / PRD #735) -----------------------------
    act!(
        "vector:read",
        Vector,
        "read vector metadata / data (non-search reads on a vector collection)"
    ),
    act!(
        "vector:search",
        Vector,
        "similarity / text / hybrid search against a vector collection"
    ),
    act!(
        "vector:artifact:read",
        Vector,
        "introspect operational vector index artifacts (pages, status)"
    ),
    act!(
        "vector:artifact:rebuild",
        Vector,
        "rebuild / warmup vector index artifacts"
    ),
    act!(
        "vector:admin",
        Vector,
        "admin operations on a vector collection (clustering, maintenance)"
    ),
    act!("vector:*", Wildcard, "any vector verb"),
    // -- Wildcards (kept last for legacy ordering) -----------------------
    act!(
        "*",
        Wildcard,
        "any action (escape hatch — audit usage carefully)"
    ),
    act!("admin:*", Wildcard, "any admin verb"),
    act!("vault:*", Wildcard, "any vault verb"),
    act!("kv:*", Wildcard, "any KV verb"),
    act!("policy:*", Wildcard, "any policy lifecycle verb"),
];

/// Returns `true` if `name` is recognised by the catalog and is not in
/// the `Removed` lifecycle state. `Active` and `Deprecated` entries both
/// validate.
pub fn is_valid_action(name: &str) -> bool {
    ACTIONS
        .iter()
        .any(|e| e.name == name && !matches!(e.lifecycle_state, LifecycleState::Removed))
}

/// Lookup an entry by exact name. Returns `None` for unknown names.
pub fn lookup(name: &str) -> Option<&'static ActionEntry> {
    ACTIONS.iter().find(|e| e.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    /// The pre-catalog allowlist that lived in `auth::policies`. The
    /// catalog must accept every one of these (modulo any explicit
    /// `Removed` entries) so existing policies that used to validate
    /// continue to validate.
    const HISTORICAL_ALLOWLIST: &[&str] = &[
        "select",
        "write",
        "insert",
        "update",
        "delete",
        "truncate",
        "references",
        "execute",
        "usage",
        "grant",
        "revoke",
        "create",
        "drop",
        "alter",
        "policy:put",
        "policy:drop",
        "policy:attach",
        "policy:detach",
        "policy:simulate",
        "kv:invalidate",
        "kv:read",
        "kv:write",
        "admin:bootstrap",
        "admin:audit-read",
        "admin:reload",
        "admin:lease-promote",
        "config:read",
        "config:write",
        "config:*",
        "vault:read_metadata",
        "vault:read",
        "vault:write",
        "secret:read",
        "secret:write",
        "secret:*",
        "vault:unseal",
        "vault:unseal_history",
        "vault:purge",
        "evidence:export",
        "evidence:*",
        "red.registry:register",
        "red.registry:supersede",
        "red.registry:*",
        "*",
        "admin:*",
        "vault:*",
        "kv:*",
        "policy:*",
    ];

    #[test]
    fn no_duplicate_names() {
        let mut seen = HashSet::new();
        for entry in ACTIONS {
            assert!(
                seen.insert(entry.name),
                "duplicate action name in catalog: {}",
                entry.name
            );
        }
    }

    #[test]
    fn covers_historical_allowlist() {
        let names: HashSet<&'static str> = ACTIONS.iter().map(|e| e.name).collect();
        for action in HISTORICAL_ALLOWLIST {
            assert!(
                names.contains(action),
                "catalog missing historically-accepted action: {action}",
            );
        }
    }

    #[test]
    fn historical_allowlist_still_validates() {
        for action in HISTORICAL_ALLOWLIST {
            assert!(
                is_valid_action(action),
                "action {action} was accepted before the catalog and must still validate",
            );
        }
    }

    #[test]
    fn has_at_least_one_deprecated_entry() {
        let count = ACTIONS
            .iter()
            .filter(|e| matches!(e.lifecycle_state, LifecycleState::Deprecated { .. }))
            .count();
        assert!(
            count >= 1,
            "catalog must demonstrate the Deprecated lifecycle state with at least one entry",
        );
    }

    #[test]
    fn removed_entries_are_rejected() {
        // No `Removed` entries today, but the predicate must enforce the
        // rule if/when one is added.
        for entry in ACTIONS {
            if matches!(entry.lifecycle_state, LifecycleState::Removed) {
                assert!(
                    !is_valid_action(entry.name),
                    "Removed entry {} must not validate",
                    entry.name,
                );
            }
        }
    }

    #[test]
    fn lookup_finds_known_entries() {
        assert!(lookup("policy:put").is_some());
        assert!(lookup("definitely-not-an-action").is_none());
    }
}
