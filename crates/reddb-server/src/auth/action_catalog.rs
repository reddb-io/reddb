#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionCategory {
    Dml,
    Ddl,
    Schema,
    Function,
    Mgmt,
    Policy,
    User,
    Admin,
    Config,
    Vault,
    Wildcard,
    Ai,
    Notification,
    Stream,
    Queue,
    Graph,
    Ops,
    Vector,
    Other,
}

impl ActionCategory {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LifecycleState {
    Active,
    Deprecated {
        replacement: Option<&'static str>,
        since_version: &'static str,
    },
    Removed,
}

#[derive(Debug, Clone)]
pub struct ActionEntry {
    pub name: &'static str,
    pub category: ActionCategory,
    pub lifecycle_state: LifecycleState,
    pub gates_description: &'static str,
}

const fn active(
    name: &'static str,
    category: ActionCategory,
    gates_description: &'static str,
) -> ActionEntry {
    ActionEntry {
        name,
        category,
        lifecycle_state: LifecycleState::Active,
        gates_description,
    }
}

pub const ACTIONS: &[ActionEntry] = &[
    active(
        "cache:read",
        ActionCategory::Other,
        "read or probe a native Blob Cache namespace",
    ),
    active(
        "cache:write",
        ActionCategory::Other,
        "write values to a native Blob Cache namespace",
    ),
    active(
        "cache:invalidate",
        ActionCategory::Other,
        "invalidate or flush a native Blob Cache namespace",
    ),
    active("select", ActionCategory::Dml, "read rows from a collection"),
    active(
        "write",
        ActionCategory::Dml,
        "any mutating DML (insert/update/delete)",
    ),
    active(
        "insert",
        ActionCategory::Dml,
        "insert rows into a collection",
    ),
    active("update", ActionCategory::Dml, "update rows in a collection"),
    active(
        "delete",
        ActionCategory::Dml,
        "delete rows from a collection",
    ),
    active("truncate", ActionCategory::Dml, "truncate a collection"),
    active(
        "references",
        ActionCategory::Schema,
        "declare a foreign key referencing a table",
    ),
    active(
        "execute",
        ActionCategory::Function,
        "execute a stored function",
    ),
    active("usage", ActionCategory::Schema, "use a schema namespace"),
    active(
        "grant",
        ActionCategory::Mgmt,
        "grant privileges to another principal",
    ),
    active(
        "revoke",
        ActionCategory::Mgmt,
        "revoke privileges from another principal",
    ),
    active("create", ActionCategory::Ddl, "create a database object"),
    active("drop", ActionCategory::Ddl, "drop a database object"),
    active("alter", ActionCategory::Ddl, "alter a database object"),
    active(
        "schema:write",
        ActionCategory::Schema,
        "grouped DDL on the current schema namespace (foreign table, migration)",
    ),
    active(
        "schema:admin",
        ActionCategory::Admin,
        "namespace-level DDL (CREATE SCHEMA, CREATE SERVER)",
    ),
    active(
        "policy:put",
        ActionCategory::Policy,
        "create or update a managed policy document",
    ),
    active(
        "policy:drop",
        ActionCategory::Policy,
        "delete a managed policy document",
    ),
    active(
        "policy:attach",
        ActionCategory::Policy,
        "attach a policy to a principal",
    ),
    active(
        "policy:detach",
        ActionCategory::Policy,
        "detach a policy from a principal",
    ),
    active(
        "policy:simulate",
        ActionCategory::Policy,
        "run the policy simulator",
    ),
    active("user:create", ActionCategory::User, "create an auth user"),
    active(
        "user:update",
        ActionCategory::User,
        "update non-credential user metadata",
    ),
    active("user:disable", ActionCategory::User, "disable an auth user"),
    active(
        "user:delete",
        ActionCategory::User,
        "delete an auth user and revoke their sessions/API keys",
    ),
    active(
        "user:password:change",
        ActionCategory::User,
        "change an auth user's password",
    ),
    active(
        "user:role:update",
        ActionCategory::User,
        "change an auth user's role",
    ),
    active(
        "user:*",
        ActionCategory::Wildcard,
        "any user lifecycle verb",
    ),
    active(
        "tenant:assume",
        ActionCategory::Admin,
        "assume or clear a tenant routing scope",
    ),
    active(
        "identity:assume",
        ActionCategory::Admin,
        "project another user or role into statement scope",
    ),
    active(
        "metrics:cross-tenant",
        ActionCategory::Admin,
        "read or write Prometheus data for another tenant",
    ),
    active(
        "kv:invalidate",
        ActionCategory::Other,
        "invalidate cached KV entries",
    ),
    active(
        "kv:read",
        ActionCategory::Other,
        "read user-managed plain KV entries via $kv.*",
    ),
    active(
        "kv:write",
        ActionCategory::Other,
        "write or delete user-managed plain KV entries",
    ),
    active(
        "admin:bootstrap",
        ActionCategory::Admin,
        "execute the bootstrap workflow",
    ),
    active(
        "admin:audit-read",
        ActionCategory::Admin,
        "read the platform audit log",
    ),
    active(
        "admin:reload",
        ActionCategory::Admin,
        "reload runtime configuration",
    ),
    active(
        "admin:lease-promote",
        ActionCategory::Admin,
        "promote a standby instance via lease handoff",
    ),
    active(
        "config:read",
        ActionCategory::Config,
        "read runtime configuration values",
    ),
    active(
        "config:write",
        ActionCategory::Config,
        "mutate runtime configuration values",
    ),
    active(
        "config:*",
        ActionCategory::Wildcard,
        "any runtime configuration verb",
    ),
    active(
        "vault:read_metadata",
        ActionCategory::Vault,
        "read vault entry metadata (no plaintext)",
    ),
    active(
        "vault:use",
        ActionCategory::Vault,
        "use a secret inside query evaluation without revealing its value",
    ),
    active(
        "vault:reveal",
        ActionCategory::Vault,
        "explicitly reveal vault entry plaintext",
    ),
    active(
        "vault:reveal_history",
        ActionCategory::Vault,
        "explicitly reveal historical vault entry plaintext",
    ),
    active(
        "vault:read",
        ActionCategory::Vault,
        "compatibility alias for vault:reveal",
    ),
    active(
        "vault:write",
        ActionCategory::Vault,
        "write or rotate vault entries",
    ),
    active(
        "secret:read",
        ActionCategory::Vault,
        "compatibility alias for vault:use on default-vault SQL secrets",
    ),
    active(
        "secret:write",
        ActionCategory::Vault,
        "compatibility alias for vault:write on default-vault SQL secrets",
    ),
    active(
        "secret:*",
        ActionCategory::Wildcard,
        "any user-managed SQL vault secret verb",
    ),
    active(
        "vault:unseal",
        ActionCategory::Vault,
        "unseal the vault master key for this session",
    ),
    ActionEntry {
        name: "vault:unseal_history",
        category: ActionCategory::Vault,
        lifecycle_state: LifecycleState::Deprecated {
            replacement: Some("vault:reveal_history"),
            since_version: "0.5.0",
        },
        gates_description: "compatibility alias for vault:reveal_history",
    },
    active(
        "vault:purge",
        ActionCategory::Vault,
        "purge (destructively remove) vault entries",
    ),
    active(
        "evidence:export",
        ActionCategory::Other,
        "export evidence bundles",
    ),
    active(
        "evidence:*",
        ActionCategory::Wildcard,
        "any evidence-pipeline verb",
    ),
    active(
        "red.registry:register",
        ActionCategory::Other,
        "register a new managed-config schema",
    ),
    active(
        "red.registry:supersede",
        ActionCategory::Other,
        "supersede an existing managed-config schema",
    ),
    active(
        "red.registry:*",
        ActionCategory::Wildcard,
        "any registry verb",
    ),
    active(
        "ai:provider:openai",
        ActionCategory::Ai,
        "use the OpenAI provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:anthropic",
        ActionCategory::Ai,
        "use the Anthropic provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:groq",
        ActionCategory::Ai,
        "use the Groq provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:openrouter",
        ActionCategory::Ai,
        "use the OpenRouter provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:together",
        ActionCategory::Ai,
        "use the Together provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:venice",
        ActionCategory::Ai,
        "use the Venice provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:ollama",
        ActionCategory::Ai,
        "use the Ollama provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:deepseek",
        ActionCategory::Ai,
        "use the DeepSeek provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:huggingface",
        ActionCategory::Ai,
        "use the HuggingFace provider for ASK / AUTO EMBED / SEARCH SIMILAR",
    ),
    active(
        "ai:provider:local",
        ActionCategory::Ai,
        "use the local (in-process) embedding provider",
    ),
    active(
        "ai:provider:*",
        ActionCategory::Wildcard,
        "use any AI provider (provider-gate wildcard)",
    ),
    active("ai:*", ActionCategory::Wildcard, "any AI-namespace verb"),
    active(
        "notify",
        ActionCategory::Notification,
        "publish to / subscribe to ephemeral notification channels in the principal's own tenant",
    ),
    active(
        "notify:cross-tenant",
        ActionCategory::Notification,
        "address ephemeral notification channels in another tenant or the global namespace",
    ),
    active(
        "notify:*",
        ActionCategory::Wildcard,
        "any ephemeral notification verb",
    ),
    active(
        "stream",
        ActionCategory::Stream,
        "append, read, and offset-save on durable streams in the principal's own tenant",
    ),
    active(
        "stream:cross-tenant",
        ActionCategory::Stream,
        "address durable streams in another tenant or the global namespace",
    ),
    active(
        "stream:*",
        ActionCategory::Wildcard,
        "any durable stream verb",
    ),
    active(
        "queue:enqueue",
        ActionCategory::Queue,
        "push / produce a message onto a queue",
    ),
    active(
        "queue:read",
        ActionCategory::Queue,
        "destructive read: pop, group-read, claim",
    ),
    active(
        "queue:peek",
        ActionCategory::Queue,
        "non-destructive read: peek, len, pending, select",
    ),
    active(
        "queue:ack",
        ActionCategory::Queue,
        "acknowledge a delivered queue message",
    ),
    active(
        "queue:nack",
        ActionCategory::Queue,
        "negative-acknowledge / requeue a delivered queue message",
    ),
    active(
        "queue:retry",
        ActionCategory::Queue,
        "override retry policy (e.g. per-failure NACK delay)",
    ),
    active(
        "queue:dlq:move",
        ActionCategory::Queue,
        "move / replay messages out of a queue; the target queue needs `queue:enqueue`",
    ),
    active(
        "queue:purge",
        ActionCategory::Queue,
        "destructively purge all messages from a queue",
    ),
    active(
        "queue:presence:read",
        ActionCategory::Queue,
        "read consumer presence / heartbeat snapshots",
    ),
    active("queue:*", ActionCategory::Wildcard, "any queue verb"),
    active(
        "graph:read",
        ActionCategory::Graph,
        "read graph node/edge metadata and graph-wide properties",
    ),
    active(
        "graph:traverse",
        ActionCategory::Graph,
        "execute pattern match / neighborhood / path traversal queries",
    ),
    active(
        "graph:algorithm:run",
        ActionCategory::Graph,
        "run a graph analytics algorithm (centrality, community, components, ...)",
    ),
    active("graph:*", ActionCategory::Wildcard, "any graph verb"),
    active(
        "ops:read:self",
        ActionCategory::Ops,
        "read single-instance health / lifecycle state",
    ),
    active(
        "ops:read:tenant",
        ActionCategory::Ops,
        "read tenant-scoped operational metrics / aggregates",
    ),
    active(
        "ops:read:cluster",
        ActionCategory::Ops,
        "read cluster topology / replication / backup / full metrics exposition",
    ),
    active(
        "ops:admin",
        ActionCategory::Ops,
        "read security-sensitive operational state (audit log, vault posture)",
    ),
    active(
        "ops:*",
        ActionCategory::Wildcard,
        "any operational read verb",
    ),
    active(
        "cluster:replication:stream",
        ActionCategory::Other,
        "stream primary WAL records and replication snapshots to a replica",
    ),
    active(
        "cluster:replication:ack",
        ActionCategory::Other,
        "acknowledge replica LSN progress to the primary",
    ),
    active(
        "cluster:*",
        ActionCategory::Wildcard,
        "any cluster-scoped capability",
    ),
    active(
        "vector:read",
        ActionCategory::Vector,
        "read vector metadata / data (non-search reads on a vector collection)",
    ),
    active(
        "vector:search",
        ActionCategory::Vector,
        "similarity / text / hybrid search against a vector collection",
    ),
    active(
        "vector:artifact:read",
        ActionCategory::Vector,
        "introspect operational vector index artifacts (pages, status)",
    ),
    active(
        "vector:artifact:rebuild",
        ActionCategory::Vector,
        "rebuild / warmup vector index artifacts",
    ),
    active(
        "vector:admin",
        ActionCategory::Vector,
        "admin operations on a vector collection (clustering, maintenance)",
    ),
    active("vector:*", ActionCategory::Wildcard, "any vector verb"),
    active(
        "*",
        ActionCategory::Wildcard,
        "any action (escape hatch — audit usage carefully)",
    ),
    active("admin:*", ActionCategory::Wildcard, "any admin verb"),
    active("vault:*", ActionCategory::Wildcard, "any vault verb"),
    active("kv:*", ActionCategory::Wildcard, "any KV verb"),
    active(
        "policy:*",
        ActionCategory::Wildcard,
        "any policy lifecycle verb",
    ),
];

pub fn is_valid_action(name: &str) -> bool {
    ACTIONS
        .iter()
        .any(|e| e.name == name && !matches!(e.lifecycle_state, LifecycleState::Removed))
}

pub fn lookup(name: &str) -> Option<&'static ActionEntry> {
    ACTIONS.iter().find(|e| e.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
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
            assert!(seen.insert(entry.name));
        }
    }

    #[test]
    fn covers_historical_allowlist() {
        let names: HashSet<&'static str> = ACTIONS.iter().map(|e| e.name).collect();
        for action in HISTORICAL_ALLOWLIST {
            assert!(names.contains(action));
        }
    }

    #[test]
    fn historical_allowlist_still_validates() {
        for action in HISTORICAL_ALLOWLIST {
            assert!(is_valid_action(action));
        }
    }

    #[test]
    fn has_at_least_one_deprecated_entry() {
        let count = ACTIONS
            .iter()
            .filter(|e| matches!(e.lifecycle_state, LifecycleState::Deprecated { .. }))
            .count();
        assert!(count >= 1);
    }

    #[test]
    fn removed_entries_are_rejected() {
        for entry in ACTIONS {
            if matches!(entry.lifecycle_state, LifecycleState::Removed) {
                assert!(!is_valid_action(entry.name));
            }
        }
    }

    #[test]
    fn lookup_finds_known_entries() {
        assert!(lookup("policy:put").is_some());
        assert!(lookup("definitely-not-an-action").is_none());
    }
}
