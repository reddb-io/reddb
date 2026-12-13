//! MCP tool definitions for RedDB.
//!
//! Each tool exposes a specific RedDB capability to AI agents with a
//! typed JSON Schema input specification.

use crate::application::{OperationContextFactory, OperationContextInput};
use crate::json::{Map, Value as JsonValue};
use crate::server::route_catalog::{
    CommandAuthorizer, CommandPolicyEngine, CommandSpec, RouteAuth,
};

/// Canonical command behind the `reddb.ask` tool. That tool is built from the
/// AI runtime's descriptor rather than from [`all_tools`], so its command id
/// lives here instead of on a [`ToolDef`].
pub const ASK_TOOL_COMMAND_ID: &str = "ai.ask";

/// Definition of an MCP tool exposed by the RedDB server.
pub struct ToolDef {
    pub name: &'static str,
    pub description: &'static str,
    pub command_id: &'static str,
    pub input_schema: JsonValue,
}

impl ToolDef {
    pub fn descriptor_description(&self) -> String {
        descriptor_description(self.name, self.description, self.command_id)
    }
}

pub fn ask_descriptor() -> JsonValue {
    let mut descriptor = crate::runtime::ai::mcp_ask_tool::descriptor();
    let description = descriptor
        .get("description")
        .and_then(JsonValue::as_str)
        .expect("reddb.ask descriptor has a description");
    let decorated = descriptor_description(
        crate::runtime::ai::mcp_ask_tool::TOOL_NAME,
        description,
        ASK_TOOL_COMMAND_ID,
    );
    let JsonValue::Object(object) = &mut descriptor else {
        panic!("reddb.ask descriptor is an object");
    };
    object.insert("description".to_string(), JsonValue::String(decorated));
    object.insert(
        "annotations".to_string(),
        tool_annotations(
            crate::runtime::ai::mcp_ask_tool::TOOL_NAME,
            crate::mcp::capability::McpCapability::ReadOnly,
        ),
    );
    descriptor
}

/// Build standard MCP tool annotations (`readOnlyHint`, `destructiveHint`,
/// `idempotentHint`, `openWorldHint`) so AI clients can safely auto-approve
/// read-only introspection tools and gate destructive mutations.
pub fn tool_annotations(
    tool_name: &str,
    session_capability: crate::mcp::capability::McpCapability,
) -> JsonValue {
    use crate::mcp::capability::{tool_capability, McpCapability};

    let (read_only, destructive, idempotent, open_world) = match tool_name {
        "reddb_query" => {
            if session_capability == McpCapability::ReadOnly {
                (true, false, true, false)
            } else {
                (false, true, false, false)
            }
        }
        "reddb.ask" => (true, false, false, true),
        "reddb_drop_collection" | "reddb_delete" | "reddb_update" | "reddb_kv_invalidate_tags" => {
            (false, true, false, false)
        }
        "reddb_kv_set" | "reddb_config_put" => (false, false, true, false),
        "reddb_insert_row"
        | "reddb_insert_node"
        | "reddb_insert_edge"
        | "reddb_insert_vector"
        | "reddb_insert_document"
        | "reddb_create_collection"
        | "reddb_vcs_branch_create"
        | "reddb_vcs_checkpoint"
        | "reddb_vcs_merge" => (false, false, false, false),
        "reddb_vcs_checkout" => (false, false, true, false),
        "reddb_config_resolve"
        | "reddb_vault_get"
        | "reddb_vault_reveal"
        | "reddb_vault_unseal"
        | "reddb_auth_list_users" => (true, false, true, false),
        "reddb_vault_put"
        | "reddb_auth_bootstrap"
        | "reddb_auth_create_user"
        | "reddb_auth_login"
        | "reddb_auth_create_api_key" => (false, false, false, false),
        _ => match tool_capability(tool_name) {
            McpCapability::ReadOnly => (true, false, true, false),
            McpCapability::Write | McpCapability::Admin => (false, true, false, false),
        },
    };

    crate::json!({
        "readOnlyHint": read_only,
        "destructiveHint": destructive,
        "idempotentHint": idempotent,
        "openWorldHint": open_world,
    })
}

fn descriptor_description(tool_name: &str, description: &str, command_id: &str) -> String {
    let command = crate::server::command_catalog()
        .command(command_id)
        .unwrap_or_else(|| panic!("MCP tool {tool_name} maps to unknown command {command_id}"));
    format!(
        "{description}\n\nAuth: Embedded/local mode runs as implicit admin. Remote mode requires credentials for `{}` ({}).",
        command.id,
        command_auth_label(command.auth),
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum McpIdentityPosture {
    EmbeddedImplicitAdmin,
    RemoteCredentialsPresented,
    RemoteCredentialsMissing,
}

struct McpCommandPolicyEngine {
    posture: McpIdentityPosture,
}

impl CommandPolicyEngine for McpCommandPolicyEngine {
    fn allows(
        &self,
        _operation_context: &crate::application::OperationContext,
        _command: &CommandSpec,
    ) -> bool {
        // Remote MCP is a client-side proxy: only the remote endpoint can
        // verify the presented credential and evaluate its IAM policies.
        // This local catalog gate establishes the mandatory-credential
        // posture before connector work; the forwarded transport request
        // remains the authoritative policy decision.
        !matches!(self.posture, McpIdentityPosture::RemoteCredentialsMissing)
    }
}

pub fn authorize_tool(
    tool_name: &str,
    posture: McpIdentityPosture,
) -> Result<&'static str, String> {
    let command_id = if tool_name == crate::runtime::ai::mcp_ask_tool::TOOL_NAME {
        ASK_TOOL_COMMAND_ID
    } else {
        all_tools()
            .into_iter()
            .find(|tool| tool.name == tool_name)
            .map(|tool| tool.command_id)
            .ok_or_else(|| format!("unknown tool: {tool_name}"))?
    };
    let principal = match posture {
        McpIdentityPosture::EmbeddedImplicitAdmin => Some("mcp:embedded-admin".to_string()),
        McpIdentityPosture::RemoteCredentialsPresented => {
            Some("mcp:remote-credentials-presented".to_string())
        }
        McpIdentityPosture::RemoteCredentialsMissing => None,
    };
    let operation_context = OperationContextFactory::build(OperationContextInput {
        principal,
        ..OperationContextInput::default()
    });
    let engine = McpCommandPolicyEngine { posture };
    CommandAuthorizer::new(crate::server::command_catalog(), &engine)
        .authorize(&operation_context, command_id)
        .map_err(|error| match posture {
            McpIdentityPosture::RemoteCredentialsMissing => {
                format!("remote MCP requires credentials: {error}")
            }
            _ => error.to_string(),
        })?;
    Ok(command_id)
}

fn command_auth_label(auth: RouteAuth) -> &'static str {
    match auth {
        RouteAuth::Undeclared => "undeclared",
        RouteAuth::Public => "public",
        RouteAuth::OptionalUser => "optional user",
        RouteAuth::UserRequired => "user required",
        RouteAuth::AdminToken => "admin token",
        RouteAuth::OpsCapability(_) => "operations capability",
        RouteAuth::StreamLease => "stream lease",
    }
}

/// Definition of a read-only MCP knowledge resource (ADR 0061).
///
/// The body is produced lazily by `body()` from the engine's own authorities
/// (e.g. `reddb_rql::knowledge` reads the lexer keyword set and the
/// `reddb-io-types` function catalog), so the served text cannot drift from the
/// engine and the resource carries no mutable state.
pub struct ResourceDef {
    pub uri: &'static str,
    pub title: &'static str,
    pub description: &'static str,
    pub mime_type: &'static str,
    pub body: fn() -> String,
}

/// The static set of knowledge resources `red mcp` serves. Each domain is
/// generated from the engine's own authorities (ADR 0061): the RQL reference
/// from `reddb-io-rql`, and the value-type catalog + multi-model map from
/// `reddb-io-types`, and the connection model from `reddb-io-wire`.
pub fn knowledge_resources() -> Vec<ResourceDef> {
    vec![
        ResourceDef {
            uri: reddb_rql::knowledge::RESOURCE_URI,
            title: reddb_rql::knowledge::RESOURCE_TITLE,
            description: reddb_rql::knowledge::RESOURCE_DESCRIPTION,
            mime_type: "text/markdown",
            body: reddb_rql::knowledge::rql_reference_markdown,
        },
        ResourceDef {
            uri: reddb_types::knowledge::RESOURCE_URI,
            title: reddb_types::knowledge::RESOURCE_TITLE,
            description: reddb_types::knowledge::RESOURCE_DESCRIPTION,
            mime_type: "text/markdown",
            body: reddb_types::knowledge::type_reference_markdown,
        },
        ResourceDef {
            uri: reddb_wire::knowledge::RESOURCE_URI,
            title: reddb_wire::knowledge::RESOURCE_TITLE,
            description: reddb_wire::knowledge::RESOURCE_DESCRIPTION,
            mime_type: "text/markdown",
            body: reddb_wire::knowledge::connection_reference_markdown,
        },
    ]
}

fn typed_field(field_type: &str, description: &str) -> JsonValue {
    let mut f = Map::new();
    f.insert(
        "type".to_string(),
        JsonValue::String(field_type.to_string()),
    );
    if !description.is_empty() {
        f.insert(
            "description".to_string(),
            JsonValue::String(description.to_string()),
        );
    }
    JsonValue::Object(f)
}

fn array_field(item_type: &str, description: &str) -> JsonValue {
    crate::json!({
        "type": "array",
        "items": crate::json!({ "type": item_type }),
        "description": description,
    })
}

fn s(desc: &str) -> JsonValue {
    typed_field("string", desc)
}
fn n(desc: &str) -> JsonValue {
    typed_field("number", desc)
}
fn i(desc: &str) -> JsonValue {
    typed_field("integer", desc)
}
fn b(desc: &str) -> JsonValue {
    typed_field("boolean", desc)
}
fn o(desc: &str) -> JsonValue {
    typed_field("object", desc)
}
fn num_arr(desc: &str) -> JsonValue {
    array_field("number", desc)
}
fn str_arr(desc: &str) -> JsonValue {
    array_field("string", desc)
}
fn any_val(desc: &str) -> JsonValue {
    crate::json!({ "description": desc })
}

fn tool<const N: usize>(
    name: &'static str,
    command_id: &'static str,
    description: &'static str,
    properties: [(&str, JsonValue); N],
    required: &[&str],
) -> ToolDef {
    let props: Map<String, JsonValue> = properties
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
    let req: Vec<JsonValue> = required
        .iter()
        .map(|r| JsonValue::String((*r).to_string()))
        .collect();
    let input_schema = JsonValue::Object(Map::from([
        ("type".to_string(), JsonValue::String("object".to_string())),
        ("properties".to_string(), JsonValue::Object(props)),
        ("required".to_string(), JsonValue::Array(req)),
        ("additionalProperties".to_string(), JsonValue::Bool(false)),
    ]));
    ToolDef {
        name,
        description,
        command_id,
        input_schema,
    }
}

/// Return all tool definitions exposed by the RedDB MCP server.
pub fn all_tools() -> Vec<ToolDef> {
    let mut tools =
        crate::runtime::agent_tools::definitions(crate::runtime::agent_tools::ToolSurface::Mcp)
            .into_iter()
            .map(|d| ToolDef {
                name: d.name,
                description: d.description,
                command_id: d.command_id,
                input_schema: d.input_schema,
            })
            .collect::<Vec<_>>();
    let any_of_json = JsonValue::Object(Map::from([
        (
            "description".to_string(),
            JsonValue::String(
                "A literal JSON value (null, boolean, number, string, array, or object) whose canonical type to look up. Used only when `type` is omitted.".to_string(),
            ),
        ),
        (
            "anyOf".to_string(),
            JsonValue::Array(
                ["null", "boolean", "number", "string", "array", "object"]
                    .into_iter()
                    .map(|ty| typed_field(ty, ""))
                    .collect(),
            ),
        ),
    ]));
    // Keep names, command IDs and required keys alongside their schemas.
    macro_rules! tool_specs {
        ($($name:literal => $command:literal required [$($required:ident),*]
            $description:literal $($field:ident: $value:expr,)*)*) => {
            tools.extend([$(tool(
                $name,
                $command,
                $description,
                [$( (stringify!($field), $value) ),*],
                &[$(stringify!($required)),*],
            )),*]);
        };
    }

    tool_specs! {
        "reddb_collections" => "collections.list" required []
            "List the names of collections visible to the connected identity."
        "reddb_insert_row" => "collections.rows.create" required [collection, data]
            "Insert a table row into a collection."
            collection: s("Target collection name"),
            data: o("Object with field name/value pairs to insert"),
            metadata: o("Optional metadata key/value pairs"),
        "reddb_insert_node" => "collections.nodes.create" required [collection, label]
            "Insert a graph node into a collection."
            collection: s("Target collection name"),
            label: s("Node label (identifier)"),
            node_type: s("Optional node type classification"),
            properties: o("Optional node properties as key/value pairs"),
            metadata: o("Optional metadata key/value pairs"),
        "reddb_insert_edge" => "collections.edges.create" required [collection, label, from, to]
            "Insert a graph edge between two nodes."
            collection: s("Target collection name"),
            label: s("Edge label (relationship type)"),
            from: i("Source node entity ID"),
            to: i("Target node entity ID"),
            weight: n("Optional edge weight (default 1.0)"),
            properties: o("Optional edge properties"),
            metadata: o("Optional metadata key/value pairs"),
        "reddb_insert_vector" => "collections.vectors.create" required [collection, dense]
            "Insert a vector embedding into a collection."
            collection: s("Target collection name"),
            dense: num_arr("Dense vector (array of floats)"),
            content: s("Optional text content associated with the vector"),
            metadata: o("Optional metadata key/value pairs"),
        "reddb_insert_document" => "collections.documents.create" required [collection, body]
            "Insert a JSON document into a collection."
            collection: s("Target collection name"),
            body: o("JSON document body"),
            metadata: o("Optional metadata key/value pairs"),
        "reddb_kv_get" => "keyed.v1.kv" required [collection, key]
            "Get a value by key from a key-value collection."
            collection: s("Collection name"),
            key: s("Key to retrieve"),
        "reddb_kv_set" => "keyed.v1.kv" required [collection, key, value]
            "Set a key-value pair in a collection."
            collection: s("Collection name"),
            key: s("Key to set"),
            value: any_val("Value to store (string, number, boolean, or null)"),
            tags: str_arr("Optional KV invalidation tags"),
            metadata: o("Optional metadata key/value pairs"),
        "reddb_kv_invalidate_tags" => "keyed.v1.kv" required [collection, tags]
            "Delete every KV entry in a collection tagged with any listed tag."
            collection: s("Collection name"),
            tags: str_arr("Tags to invalidate"),
        "reddb_config_get" => "keyed.v1.config" required [collection, key]
            "Get a Config value without resolving SecretRef targets."
            collection: s("Config collection name"),
            key: s("Config key to retrieve"),
        "reddb_config_put" => "keyed.v1.config" required [collection, key]
            "Set a Config value. TTL and counter operations are not supported for Config."
            collection: s("Config collection name"),
            key: s("Config key to set"),
            value: any_val("Value to store, or an object when paired with secret_ref"),
            secret_ref: o("Optional { collection, key } Vault SecretRef"),
            tags: str_arr("Optional Config tags"),
        "reddb_config_resolve" => "keyed.v1.config" required [collection, key]
            "Explicitly resolve a Config SecretRef. Requires the corresponding Vault unseal permission."
            collection: s("Config collection name"),
            key: s("Config key to resolve"),
        "reddb_vault_get" => "keyed.v1.vault" required [collection, key]
            "Get Vault metadata for a secret. Does not return plaintext."
            collection: s("Vault collection name"),
            key: s("Vault key to retrieve metadata for"),
        "reddb_vault_put" => "keyed.v1.vault" required [collection, key, value]
            "Store a sealed Vault secret. TTL and counter operations are not supported for Vault."
            collection: s("Vault collection name"),
            key: s("Vault key to set"),
            value: any_val("Secret value to seal"),
            tags: str_arr("Optional Vault tags"),
        "reddb_vault_reveal" => "keyed.v1.vault" required [collection, key]
            "Explicitly reveal a Vault secret to a caller with vault:reveal permission."
            collection: s("Vault collection name"),
            key: s("Vault key to reveal"),
        "reddb_vault_unseal" => "keyed.v1.vault" required [collection, key]
            "Explicitly unseal a Vault secret and return plaintext to an authorized caller."
            collection: s("Vault collection name"),
            key: s("Vault key to unseal"),
        "reddb_delete" => "collections.entities.delete" required [collection, id]
            "Delete an entity by ID from a collection."
            collection: s("Collection name"),
            id: i("Entity ID to delete"),
        "reddb_search_vector" => "collections.similar" required [collection, vector]
            "Search for similar vectors using cosine similarity."
            collection: s("Collection to search in"),
            vector: num_arr("Query vector (array of floats)"),
            k: i("Number of results to return (default 10)"),
            min_score: n("Minimum similarity score threshold (default 0.0)"),
        "reddb_search_text" => "query.text_search" required [query]
            "Full-text search across collections."
            query: s("Search query string"),
            collections: str_arr("Optional list of collections to search"),
            limit: i("Maximum number of results (default 10)"),
            fuzzy: b("Enable fuzzy matching (default false)"),
        "reddb_health" => "health.live" required []
            "Check database health and return runtime statistics."
        "reddb_graph_traverse" => "graph.traverse" required [source]
            "Traverse the graph from a source node using BFS or DFS."
            source: s("Source node label to start traversal from"),
            direction: s("Traversal direction: 'outgoing', 'incoming', or 'both' (default 'outgoing')"),
            max_depth: i("Maximum traversal depth (default 3)"),
            strategy: s("Traversal strategy: 'bfs' or 'dfs' (default 'bfs')"),
        "reddb_graph_shortest_path" => "graph.shortest_path" required [source, target]
            "Find the shortest path between two graph nodes."
            source: s("Source node label or ID"),
            target: s("Target node label or ID"),
            direction: s("Edge direction: 'outgoing', 'incoming', or 'both' (default 'outgoing')"),
            algorithm: s("Path algorithm: 'bfs', 'bidirectional_bfs', 'dijkstra', 'astar', or 'bellman_ford' (default 'bfs')"),
        // Auth tools
        "reddb_auth_bootstrap" => "auth.bootstrap" required [username, password]
            "Bootstrap the first admin user. Only works when no users exist yet. Returns the admin user and an API key."
            username: s("Admin username"),
            password: s("Admin password"),
        "reddb_auth_create_user" => "auth.users.create" required [username, password, role]
            "Create a new database user with a role (admin, write, or read)."
            username: s("Username for the new user"),
            password: s("Password for the new user"),
            role: s("Role: 'admin', 'write', or 'read'"),
        "reddb_auth_login" => "auth.login" required [username, password]
            "Login with username and password. Returns a session token."
            username: s("Username"),
            password: s("Password"),
        "reddb_auth_create_api_key" => "auth.api_keys.create" required [username, name, role]
            "Create a persistent API key for a user."
            username: s("Username to create the key for"),
            name: s("Human-readable label for the key"),
            role: s("Role for this key: 'admin', 'write', or 'read'"),
        "reddb_auth_list_users" => "auth.users.list" required []
            "List all database users and their roles."
        // Update / Scan tools
        "reddb_update" => "collections.entities.patch" required [collection, set]
            "Update entities in a collection matching a filter."
            collection: s("Collection name"),
            set: o("Key-value pairs to update"),
            where_filter: s("SQL WHERE clause (e.g., \"age > 21\"). Required unless allow_all is true."),
            allow_all: b("Set true to intentionally update every entity in the collection when where_filter is omitted."),
        "reddb_scan" => "collections.scan" required [collection]
            "Scan entities from a collection with pagination."
            collection: s("Collection to scan"),
            limit: i("Maximum number of results (default 10)"),
            offset: i("Number of records to skip (default 0)"),
        // Graph analytics tools
        "reddb_graph_centrality" => "graph.analytics.centrality" required [algorithm]
            "Compute centrality scores for graph nodes. Algorithms: degree, closeness, betweenness, eigenvector, pagerank."
            algorithm: s("Centrality algorithm: 'degree', 'closeness', 'betweenness', 'eigenvector', 'pagerank'"),
        "reddb_graph_community" => "graph.analytics.community" required [algorithm]
            "Detect communities in the graph. Algorithms: label_propagation, louvain."
            algorithm: s("Community detection algorithm: 'label_propagation' or 'louvain'"),
            max_iterations: i("Maximum iterations (default 100)"),
        "reddb_graph_components" => "graph.analytics.components" required []
            "Find connected components in the graph."
            mode: s("Component mode: 'weakly_connected' or 'strongly_connected' (default 'weakly_connected')"),
        "reddb_graph_cycles" => "graph.analytics.cycles" required []
            "Detect cycles in the graph."
            max_length: i("Maximum cycle length (default 10)"),
            max_cycles: i("Maximum number of cycles to return (default 100)"),
        "reddb_graph_clustering" => "graph.analytics.clustering" required []
            "Compute clustering coefficient for the graph."
        // DDL tools
        "reddb_create_collection" => "collections.create" required [name]
            "Create a new collection (table) in the database."
            name: s("Collection name to create"),
        "reddb_drop_collection" => "collections.drop" required [name]
            "Drop (delete) a collection from the database."
            name: s("Collection name to drop"),
        // Knowledge tools (ADR 0061)
        "reddb_rql_validate" => "query.contract" required [rql]
            "Validate an RQL (RedDB Query Language) string by parsing it with the real reddb-io-rql parser. Returns `{ valid: true, statement }` with the statement kind on success, or `{ valid: false, error }` with a structured diagnostic (message, line, column, offset, kind, expected) on failure. Submit a query to learn the dialect instead of guessing."
            rql: s("RQL query string to validate"),
        "reddb_rql_explain" => "query.explain" required [rql]
            "Explain an RQL (RedDB Query Language) string: parse it with the real reddb-io-rql parser and, when valid, also return its AST and the optimizer plan (`ast`, `optimized_ast`, `applied_passes`). Invalid input returns the same structured diagnostic as reddb_rql_validate with no AST/plan."
            rql: s("RQL query string to parse and explain"),
        "reddb_type_of" => "catalog.snapshot" required []
            "Look up a RedDB value type from the generated `reddb-io-types` catalog. Given either a type name (`type`, e.g. \"INTEGER\" or the SQL alias \"int\") or a literal JSON value (`value`, e.g. 42 or true), returns the canonical type, its coercion category, the casts available out of it, and the operator overloads that accept it. Provide exactly one of `type` or `value`; `type` wins if both are given.\n\nThe answer is read live from the engine's function/operator/cast catalogs — it never drifts from the type system."
            type: s("Type name to look up: a canonical RedDB type (e.g. \"INTEGER\", \"TEXT\") or a common SQL alias (e.g. \"int\", \"string\"), case-insensitive."),
            value: any_of_json,
        "reddb_explain_connection" => "ops.capabilities" required [uri]
            "Decode a RedDB connection URI with the canonical `reddb-io-wire` parser and return its scheme, transport, mode (`embedded` or `remote`), topology, and normalized target details. Use this to learn the scheme dispatch: `memory://` is embedded ephemeral, `file://` is embedded persisted, `red://` / `reds://` are remote RedWire, and `grpc://` / `http(s)://` are remote non-RedWire transports."
            uri: s("Connection URI to explain, e.g. memory://, file:///data.rdb, reds://host, grpc://host, or https://host"),
        // VCS sandbox tools
        "reddb_vcs_status" => "query.execute" required []
            "Inspect the current VCS working-set status (HEAD ref, commit hash, detached flag, staged/working change counts, and unresolved merge conflicts)."
        "reddb_vcs_branches" => "query.execute" required []
            "List all VCS branches (`refs/heads/*`) with their target commit hashes and protection status."
        "reddb_vcs_branch_create" => "query.execute" required [name]
            "Create a new VCS branch to isolate agent experiments or migrations before merging."
            name: s("Branch name to create (e.g. 'agent-experiment')"),
            from: s("Optional base ref or commit hash (defaults to current HEAD)"),
        "reddb_vcs_checkout" => "query.execute" required [target]
            "Switch the current working set to a branch, tag, or commit hash."
            target: s("Branch name, `refs/tags/<tag>`, or commit hash to check out"),
            force: b("Force checkout even with uncommitted working-set changes (default false)"),
        "reddb_vcs_checkpoint" => "query.execute" required [message]
            "Create a VCS checkpoint commit recording the current working set."
            message: s("Commit / checkpoint message"),
            author: s("Optional author name (default 'reddb-mcp')"),
            allow_empty: b("Allow creating a checkpoint when no changes are staged (default false)"),
        "reddb_vcs_merge" => "query.execute" required [branch]
            "Merge a source branch or commit into the current HEAD. Defaults to `abort_on_conflict: true` so conflicting merges fail cleanly without leaving partial state."
            branch: s("Source branch name or commit hash to merge into HEAD"),
            message: s("Optional custom merge commit message"),
            abort_on_conflict: b("Abort cleanly on merge conflict instead of leaving conflict shadow docs (default true)"),
    }
    tools
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_tool_schema(
        name: &str,
        expected_props: &[&str],
        required: &[&str],
        optional: &[&str],
    ) -> Map<String, JsonValue> {
        let tools = all_tools();
        let tool = tools
            .into_iter()
            .find(|t| t.name == name)
            .unwrap_or_else(|| panic!("{name} registered"));
        let props = tool
            .input_schema
            .get("properties")
            .and_then(|v| v.as_object())
            .unwrap()
            .clone();
        for prop in expected_props {
            assert!(props.contains_key(*prop), "{name} missing property {prop}");
        }
        let req_strs: Vec<&str> = tool
            .input_schema
            .get("required")
            .and_then(|v| v.as_array())
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        for req in required {
            assert!(req_strs.contains(req), "{name} missing required {req}");
        }
        assert_eq!(
            req_strs.len(),
            required.len(),
            "{name} required count mismatch"
        );
        for opt in optional {
            assert!(!req_strs.contains(opt), "{name} should not require {opt}");
        }
        if required.is_empty() && optional.is_empty() && expected_props.is_empty() {
            assert!(props.is_empty(), "{name} should have no properties");
        }
        props
    }

    #[test]
    fn embedded_identity_authorizes_the_full_tool_catalog() {
        for tool in all_tools() {
            authorize_tool(tool.name, McpIdentityPosture::EmbeddedImplicitAdmin)
                .unwrap_or_else(|err| panic!("embedded tool {} was denied: {err}", tool.name));
        }
        authorize_tool(
            crate::runtime::ai::mcp_ask_tool::TOOL_NAME,
            McpIdentityPosture::EmbeddedImplicitAdmin,
        )
        .expect("embedded reddb.ask is authorized");
    }

    #[test]
    fn tool_descriptors_document_catalog_authorization_posture() {
        for tool in all_tools() {
            let description = tool.descriptor_description();
            assert!(
                description.contains("Embedded/local mode runs as implicit admin"),
                "embedded posture missing from {}: {}",
                tool.name,
                description
            );
            assert!(
                description.contains("Remote mode requires credentials"),
                "remote posture missing from {}: {}",
                tool.name,
                description
            );
            assert!(
                description.contains(tool.command_id),
                "canonical command id {} missing from {} descriptor",
                tool.command_id,
                tool.name
            );
        }
        let ask = ask_descriptor();
        let ask_description = ask
            .get("description")
            .and_then(JsonValue::as_str)
            .expect("reddb.ask description");
        assert!(ask_description.contains("Embedded/local mode runs as implicit admin"));
        assert!(ask_description.contains("Remote mode requires credentials"));
        assert!(ask_description.contains("ai.ask"));
    }

    #[test]
    fn test_all_tools_defined() {
        let tools = all_tools();
        assert!(tools.len() >= 24);
        let names: Vec<&str> = tools.iter().map(|t| t.name).collect();
        for expected in [
            "reddb_query",
            "reddb_collections",
            "reddb_insert_row",
            "reddb_insert_node",
            "reddb_insert_edge",
            "reddb_insert_vector",
            "reddb_insert_document",
            "reddb_kv_get",
            "reddb_kv_set",
            "reddb_config_get",
            "reddb_config_put",
            "reddb_config_resolve",
            "reddb_vault_get",
            "reddb_vault_put",
            "reddb_vault_reveal",
            "reddb_vault_unseal",
            "reddb_delete",
            "reddb_search_vector",
            "reddb_search_text",
            "reddb_health",
            "reddb_graph_traverse",
            "reddb_graph_shortest_path",
            "reddb_update",
            "reddb_scan",
            "reddb_graph_centrality",
            "reddb_graph_community",
            "reddb_graph_components",
            "reddb_graph_cycles",
            "reddb_graph_clustering",
            "reddb_create_collection",
            "reddb_drop_collection",
            "reddb_rql_validate",
            "reddb_rql_explain",
            "reddb_type_of",
            "reddb_explain_connection",
        ] {
            assert!(names.contains(&expected), "missing tool {expected}");
        }
    }

    #[test]
    fn test_rql_validate_tool_schema() {
        assert_tool_schema("reddb_rql_validate", &["rql"], &["rql"], &[]);
    }

    #[test]
    fn test_rql_explain_tool_schema() {
        assert_tool_schema("reddb_rql_explain", &["rql"], &["rql"], &[]);
    }

    #[test]
    fn test_tool_schemas_have_type() {
        for tool in all_tools() {
            assert_eq!(
                tool.input_schema.get("type").and_then(|v| v.as_str()),
                Some("object"),
                "tool '{}' schema must have type=object",
                tool.name,
            );
        }
    }

    #[test]
    fn test_query_tool_schema_exposes_optional_params_array() {
        let props = assert_tool_schema("reddb_query", &["sql", "params"], &["sql"], &["params"]);
        let params = props.get("params").and_then(|v| v.as_object()).unwrap();
        assert_eq!(params.get("type").and_then(|v| v.as_str()), Some("array"));
        let accepted = params
            .get("items")
            .and_then(|v| v.get("anyOf"))
            .and_then(|v| v.as_array())
            .expect("query params enumerate the supported JSON value types");
        assert_eq!(accepted.len(), 6);
    }

    #[test]
    fn test_update_tool_schema() {
        assert_tool_schema(
            "reddb_update",
            &["collection", "set", "where_filter"],
            &["collection", "set"],
            &["where_filter"],
        );
    }

    #[test]
    fn test_scan_tool_schema() {
        assert_tool_schema(
            "reddb_scan",
            &["collection", "limit", "offset"],
            &["collection"],
            &["limit", "offset"],
        );
    }

    #[test]
    fn test_graph_centrality_tool_schema() {
        assert_tool_schema(
            "reddb_graph_centrality",
            &["algorithm"],
            &["algorithm"],
            &[],
        );
    }

    #[test]
    fn test_graph_community_tool_schema() {
        assert_tool_schema(
            "reddb_graph_community",
            &["algorithm", "max_iterations"],
            &["algorithm"],
            &["max_iterations"],
        );
    }

    #[test]
    fn test_graph_components_tool_schema() {
        assert_tool_schema("reddb_graph_components", &["mode"], &[], &["mode"]);
    }

    #[test]
    fn test_graph_cycles_tool_schema() {
        assert_tool_schema(
            "reddb_graph_cycles",
            &["max_length", "max_cycles"],
            &[],
            &["max_length", "max_cycles"],
        );
    }

    #[test]
    fn test_graph_clustering_tool_schema() {
        assert_tool_schema("reddb_graph_clustering", &[], &[], &[]);
    }

    #[test]
    fn test_create_collection_tool_schema() {
        let props = assert_tool_schema("reddb_create_collection", &["name"], &["name"], &[]);
        assert_eq!(
            props
                .get("name")
                .and_then(|v| v.get("type"))
                .and_then(|v| v.as_str()),
            Some("string")
        );
    }

    #[test]
    fn test_drop_collection_tool_schema() {
        assert_tool_schema("reddb_drop_collection", &["name"], &["name"], &[]);
    }

    #[test]
    fn test_type_of_tool_schema() {
        assert_tool_schema("reddb_type_of", &["type", "value"], &[], &["type", "value"]);
    }
}
