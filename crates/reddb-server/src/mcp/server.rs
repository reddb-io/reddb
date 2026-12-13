//! MCP Server for RedDB.
//!
//! Runs an embedded RedDB runtime and exposes it to AI agents via the
//! Model Context Protocol JSON-RPC transport over stdio.

use crate::application::{
    CreateDocumentInput, CreateEdgeInput, CreateNodeInput, CreateRowInput, CreateVectorInput,
    DeleteEntityInput, EntityUseCases, GraphCentralityInput, GraphClusteringInput,
    GraphCommunitiesInput, GraphComponentsInput, GraphCyclesInput, GraphShortestPathInput,
    GraphTraversalInput, GraphUseCases, ScanCollectionInput, SearchSimilarInput, SearchTextInput,
};
use crate::auth::store::AuthStore;
use crate::auth::{AuthConfig, Role};
use crate::json::{
    from_str as json_from_str, to_string as json_to_string, Map, Value as JsonValue,
};
use crate::mcp::capability::McpCapability;
use crate::mcp::{protocol, tools};
use crate::presentation::entity_json::{created_entity_output_json, storage_value_to_json};
use crate::presentation::query_result_json::{runtime_query_json, runtime_stats_json};
use crate::runtime::agent_tools::{self, RedToolExecutor, ToolExecutionProfile, ToolParseMode};
use crate::runtime::{
    RedDBRuntime, RuntimeGraphCentralityAlgorithm, RuntimeGraphCommunityAlgorithm,
    RuntimeGraphComponentsMode, RuntimeGraphDirection, RuntimeGraphPathAlgorithm,
    RuntimeGraphTraversalStrategy,
};
use crate::storage::EntityId;

use std::io;
use std::sync::Arc;

/// MCP server wrapping an embedded RedDB runtime.
pub struct McpServer {
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    initialized: bool,
    /// What this session may do. Read-only unless the operator opted in —
    /// see [`crate::mcp::capability`] for why the tool list, not the
    /// transport, is the boundary that matters here.
    capability: McpCapability,
}

impl McpServer {
    /// Create a new MCP server with the given runtime.
    pub fn new(runtime: RedDBRuntime) -> Self {
        let auth_store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            ..Default::default()
        }));
        auth_store.bootstrap_from_env();
        runtime.set_auth_store(Arc::clone(&auth_store));
        Self {
            runtime,
            auth_store,
            initialized: false,
            capability: McpCapability::default(),
        }
    }

    /// Create an MCP server bound to an already-configured runtime and auth
    /// store (used by Streamable HTTP `/mcp` so it inherits the HTTP server's
    /// live auth/RBAC state without mutating `runtime.set_auth_store`).
    pub(crate) fn from_shared(
        runtime: RedDBRuntime,
        auth_store: Arc<AuthStore>,
        capability: McpCapability,
    ) -> Self {
        Self {
            runtime,
            auth_store,
            initialized: false,
            capability,
        }
    }

    /// Dispatch one decoded JSON-RPC 2.0 request object and return the compact
    /// JSON response string (or `None` for notifications).
    pub fn handle_json_rpc(&mut self, msg: &JsonValue) -> Option<String> {
        self.handle_message(msg)
    }

    /// Set the session's capability level. The default is read-only; the
    /// CLI raises it from `--allow-write` / `--allow-admin`.
    pub fn with_capability(mut self, capability: McpCapability) -> Self {
        self.capability = capability;
        self
    }

    /// The session's capability level.
    pub fn capability(&self) -> McpCapability {
        self.capability
    }

    /// Refuse `tool_name` when the session is below the level it needs.
    fn check_tool_capability(&self, tool_name: &str) -> Result<(), String> {
        let required = crate::mcp::capability::tool_capability(tool_name);
        if self.capability.permits(required) {
            Ok(())
        } else {
            Err(crate::mcp::capability::refusal(
                &format!("tool `{tool_name}`"),
                self.capability,
                required,
            ))
        }
    }

    /// Run the MCP server reading from stdin and writing to stdout.
    ///
    /// This blocks until stdin is closed (EOF). Diagnostic messages are
    /// written to stderr so they do not interfere with the protocol.
    pub fn run_stdio(&mut self) {
        let stdin = io::stdin();
        let stdout = io::stdout();
        let mut reader = io::BufReader::new(stdin.lock());
        let mut writer = io::BufWriter::new(stdout.lock());

        tracing::info!(target: "reddb::mcp", "server started, waiting for messages on stdin");

        loop {
            let (payload, framing) = match protocol::read_payload_auto(&mut reader) {
                Ok(Some(pair)) => pair,
                Ok(None) => {
                    tracing::info!(target: "reddb::mcp", "stdin closed, shutting down");
                    break;
                }
                Err(e) => {
                    tracing::error!(target: "reddb::mcp", err = %e, "read error");
                    continue;
                }
            };

            let request: JsonValue = match json_from_str(&payload) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(target: "reddb::mcp", err = %e, "invalid JSON");
                    let msg = protocol::build_error_message(None, -32700, "parse error");
                    let _ = protocol::write_message_with_framing(&mut writer, &msg, framing);
                    continue;
                }
            };

            let response = self.handle_message(&request);
            if let Some(resp) = response {
                if let Err(e) = protocol::write_message_with_framing(&mut writer, &resp, framing) {
                    tracing::error!(target: "reddb::mcp", err = %e, "write error");
                    break;
                }
            }
        }
    }

    /// Route a JSON-RPC message to the appropriate handler.
    fn handle_message(&mut self, msg: &JsonValue) -> Option<String> {
        let method = msg.get("method").and_then(|v| v.as_str())?;
        let id = msg.get("id");

        match method {
            "initialize" => Some(self.handle_initialize(id, msg.get("params"))),
            "initialized" | "notifications/initialized" => {
                // Notification -- no response required.
                None
            }
            "tools/list" => Some(self.handle_tools_list(id)),
            "tools/call" => Some(self.handle_tools_call(id, msg.get("params"))),
            "resources/list" => Some(self.handle_resources_list(id)),
            "resources/read" => Some(self.handle_resources_read(id, msg.get("params"))),
            "ping" => Some(protocol::build_result_message(
                id,
                crate::json!({ "status": "ok" }),
            )),
            _ => Some(protocol::build_error_message(
                id,
                -32601,
                &format!("unknown method: {}", method),
            )),
        }
    }

    // ------------------------------------------------------------------
    // MCP lifecycle
    // ------------------------------------------------------------------

    fn handle_initialize(&mut self, id: Option<&JsonValue>, params: Option<&JsonValue>) -> String {
        self.initialized = true;

        let negotiated_version = match params
            .and_then(|p| p.get("protocolVersion"))
            .and_then(JsonValue::as_str)
        {
            Some("2025-03-26") => "2025-03-26",
            _ => "2024-11-05",
        };

        let result = crate::json!({
            "protocolVersion": negotiated_version,
            "capabilities": crate::json!({
                "tools": crate::json!({ "listChanged": false }),
                "resources": crate::json!({ "subscribe": false, "listChanged": false }),
            }),
            "serverInfo": crate::json!({
                "name": "reddb-mcp",
                "version": env!("CARGO_PKG_VERSION"),
            }),
        });
        protocol::build_result_message(id, result)
    }

    // ------------------------------------------------------------------
    // tools/list
    // ------------------------------------------------------------------

    fn handle_tools_list(&self, id: Option<&JsonValue>) -> String {
        let mut tools_json: Vec<JsonValue> = tools::all_tools()
            .into_iter()
            .filter(|def| {
                self.capability
                    .permits(super::capability::tool_capability(def.name))
            })
            .map(|def| {
                let desc = def.descriptor_description();
                json_obj([
                    ("name", JsonValue::String(def.name.to_string())),
                    ("description", JsonValue::String(desc)),
                    ("inputSchema", def.input_schema),
                    (
                        "annotations",
                        tools::tool_annotations(def.name, self.capability),
                    ),
                ])
            })
            .collect();
        if self.capability.permits(super::capability::tool_capability(
            crate::runtime::ai::mcp_ask_tool::TOOL_NAME,
        )) {
            tools_json.push(tools::ask_descriptor());
        }

        protocol::build_result_message(id, json_obj([("tools", JsonValue::Array(tools_json))]))
    }

    // ------------------------------------------------------------------
    // resources/list + resources/read (knowledge surface, ADR 0061)
    // ------------------------------------------------------------------

    fn handle_resources_list(&self, id: Option<&JsonValue>) -> String {
        let resources: Vec<JsonValue> = tools::knowledge_resources()
            .iter()
            .map(|res| {
                crate::json!({
                    "uri": res.uri,
                    "name": res.title,
                    "description": res.description,
                    "mimeType": res.mime_type,
                })
            })
            .collect();
        protocol::build_result_message(id, json_obj([("resources", JsonValue::Array(resources))]))
    }

    fn handle_resources_read(&self, id: Option<&JsonValue>, params: Option<&JsonValue>) -> String {
        let Some(uri) = params.and_then(|p| p.get("uri")).and_then(|v| v.as_str()) else {
            return protocol::build_error_message(id, -32602, "missing resource uri");
        };
        let resources = tools::knowledge_resources();
        let Some(resource) = resources.iter().find(|res| res.uri == uri) else {
            return protocol::build_error_message(id, -32602, &format!("unknown resource: {uri}"));
        };
        let contents = json_obj([
            ("uri", JsonValue::String(resource.uri.to_string())),
            (
                "mimeType",
                JsonValue::String(resource.mime_type.to_string()),
            ),
            ("text", JsonValue::String((resource.body)())),
        ]);
        protocol::build_result_message(
            id,
            json_obj([("contents", JsonValue::Array(vec![contents]))]),
        )
    }

    // ------------------------------------------------------------------
    // tools/call dispatcher
    // ------------------------------------------------------------------

    fn handle_tools_call(&self, id: Option<&JsonValue>, params: Option<&JsonValue>) -> String {
        let name = params.and_then(|p| p.get("name")).and_then(|v| v.as_str());
        let name = match name {
            Some(n) => n,
            None => {
                return protocol::build_error_message(id, -32602, "missing tool name");
            }
        };

        let empty = JsonValue::Object(Map::new());
        let args = params.and_then(|p| p.get("arguments")).unwrap_or(&empty);

        let result = tools::authorize_tool(name, tools::McpIdentityPosture::EmbeddedImplicitAdmin)
            .and_then(|_| self.check_tool_capability(name))
            .and_then(|_| match name {
                agent_tools::QUERY_TOOL => self.tool_query(args),
                "reddb_collections" => self.tool_collections(),
                agent_tools::CATALOG_TOOL => self.tool_catalog(),
                agent_tools::DESCRIBE_COLLECTION_TOOL => self.tool_describe_collection(args),
                agent_tools::FIND_FIELD_TOOL => self.tool_find_field(args),
                "reddb_insert_row" => self.tool_insert_row(args),
                "reddb_insert_node" => self.tool_insert_node(args),
                "reddb_insert_edge" => self.tool_insert_edge(args),
                "reddb_insert_vector" => self.tool_insert_vector(args),
                "reddb_insert_document" => self.tool_insert_document(args),
                "reddb_kv_get" => self.tool_kv_get(args),
                "reddb_kv_set" => self.tool_kv_set(args),
                "reddb_kv_invalidate_tags" => self.tool_kv_invalidate_tags(args),
                "reddb_config_get" => self.tool_config_get(args),
                "reddb_config_put" => self.tool_config_put(args),
                "reddb_config_resolve" => self.tool_config_resolve(args),
                "reddb_vault_get" => self.tool_vault_get(args),
                "reddb_vault_put" => self.tool_vault_put(args),
                "reddb_vault_reveal" | "reddb_vault_unseal" => self.tool_vault_unseal(args),
                "reddb_delete" => self.tool_delete(args),
                "reddb_search_vector" => self.tool_search_vector(args),
                "reddb_search_text" => self.tool_search_text(args),
                "reddb_health" => self.tool_health(),
                "reddb_graph_traverse" => self.tool_graph_traverse(args),
                "reddb_graph_shortest_path" => self.tool_graph_shortest_path(args),
                "reddb_update" => self.tool_update(args),
                "reddb_scan" => self.tool_scan(args),
                "reddb_graph_centrality" => self.tool_graph_centrality(args),
                "reddb_graph_community" => self.tool_graph_community(args),
                "reddb_graph_components" => self.tool_graph_components(args),
                "reddb_graph_cycles" => self.tool_graph_cycles(args),
                "reddb_graph_clustering" => self.tool_graph_clustering(args),
                "reddb_create_collection" => self.tool_create_collection(args),
                "reddb_drop_collection" => self.tool_drop_collection(args),
                "reddb_rql_validate" => self.tool_rql_validate(args),
                "reddb_rql_explain" => self.tool_rql_explain(args),
                "reddb_type_of" => self.tool_type_of(args),
                "reddb_explain_connection" => self.tool_explain_connection(args),
                "reddb_vcs_status" => self.tool_vcs_status(),
                "reddb_vcs_branches" => self.tool_vcs_branches(),
                "reddb_vcs_branch_create" => self.tool_vcs_branch_create(args),
                "reddb_vcs_checkout" => self.tool_vcs_checkout(args),
                "reddb_vcs_checkpoint" => self.tool_vcs_checkpoint(args),
                "reddb_vcs_merge" => self.tool_vcs_merge(args),
                "reddb_auth_bootstrap" => self.tool_auth_bootstrap(args),
                "reddb_auth_create_user" => self.tool_auth_create_user(args),
                "reddb_auth_login" => self.tool_auth_login(args),
                "reddb_auth_create_api_key" => self.tool_auth_create_api_key(args),
                "reddb_auth_list_users" => self.tool_auth_list_users(),
                crate::runtime::ai::mcp_ask_tool::TOOL_NAME => self.tool_ask(args),
                _ => Err(format!("unknown tool: {name}")),
            });

        let (text, is_error) = match result {
            Ok(text) => (text, false),
            Err(err) => (err, true),
        };
        let content = json_obj([
            ("type", JsonValue::String("text".to_string())),
            ("text", JsonValue::String(text)),
        ]);
        let mut result_obj = Map::from([("content".to_string(), JsonValue::Array(vec![content]))]);
        if is_error {
            result_obj.insert("isError".to_string(), JsonValue::Bool(true));
        }
        protocol::build_result_message(id, JsonValue::Object(result_obj))
    }

    // ------------------------------------------------------------------
    // Tool implementations
    // ------------------------------------------------------------------

    fn tool_query(&self, args: &JsonValue) -> Result<String, String> {
        let sql = req_str(args, "sql")?;
        let required = crate::mcp::capability::statement_capability(sql);
        if !self.capability.permits(required) {
            return Err(crate::mcp::capability::refusal(
                "this statement",
                self.capability,
                required,
            ));
        }
        self.execute_common_tool(agent_tools::QUERY_TOOL, args)
    }

    fn tool_ask(&self, args: &JsonValue) -> Result<String, String> {
        let invocation =
            crate::runtime::ai::mcp_ask_tool::parse(args).map_err(format_mcp_ask_parse_error)?;
        let ask = reddb_rql::ast::AskQuery {
            explain: false,
            question: invocation.question,
            question_param: None,
            thread: None,
            provider: invocation.using,
            model: invocation.model,
            depth: invocation.depth.map(|v| v as usize),
            limit: invocation.limit.map(|v| v as usize),
            min_score: invocation.min_score.map(|v| v as f32),
            collection: None,
            temperature: invocation.temperature.map(|v| v as f32),
            seed: invocation.seed,
            strict: invocation.strict.unwrap_or(true),
            stream: false,
            cache: if matches!(invocation.nocache, Some(true)) {
                reddb_rql::ast::AskCacheClause::NoCache
            } else if let Some(ttl) = invocation.cache_ttl {
                reddb_rql::ast::AskCacheClause::CacheTtl(ttl)
            } else {
                reddb_rql::ast::AskCacheClause::Default
            },
            plan_only: false,
            steps: None,
        };
        let result = self
            .runtime
            .execute_ask("ASK <mcp>", &ask)
            .map_err(|e| e.to_string())?;
        encode_json(&crate::presentation::query_result::tagged_summary(&result))
    }

    fn tool_collections(&self) -> Result<String, String> {
        let collections = self.runtime.db().collections();
        encode_json(&JsonValue::Array(
            collections.into_iter().map(JsonValue::String).collect(),
        ))
    }

    fn tool_catalog(&self) -> Result<String, String> {
        self.execute_common_tool(agent_tools::CATALOG_TOOL, &JsonValue::Object(Map::new()))
    }

    fn tool_describe_collection(&self, args: &JsonValue) -> Result<String, String> {
        self.execute_common_tool(agent_tools::DESCRIBE_COLLECTION_TOOL, args)
    }

    fn tool_find_field(&self, args: &JsonValue) -> Result<String, String> {
        self.execute_common_tool(agent_tools::FIND_FIELD_TOOL, args)
    }

    fn execute_common_tool(&self, name: &str, args: &JsonValue) -> Result<String, String> {
        let call = agent_tools::parse_call(name, args, ToolParseMode::Direct)
            .map_err(|error| error.to_string())?;
        let scope = self.runtime.ai_scope();
        let result = RedToolExecutor::new(&self.runtime, &scope, ToolExecutionProfile::Direct)
            .execute(&call)
            .map_err(|error| error.to_string())?;
        encode_json(&runtime_query_json(&result, &None, &None))
    }

    fn tool_insert_row(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let data = args
            .get("data")
            .and_then(|v| v.as_object())
            .ok_or("missing required field 'data' (must be an object)")?;
        let output = EntityUseCases::new(&self.runtime)
            .create_row(CreateRowInput {
                collection: collection.to_string(),
                fields: parse_storage_fields(data)?,
                metadata: parse_metadata_arg(args)?,
                node_links: vec![],
                vector_links: vec![],
            })
            .map_err(|e| e.to_string())?;
        encode_json(&created_entity_output_json(&output))
    }

    fn tool_insert_node(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let label = req_str(args, "label")?;
        let node_type = args
            .get("node_type")
            .and_then(|v| v.as_str())
            .map(String::from);
        let output = EntityUseCases::new(&self.runtime)
            .create_node(CreateNodeInput {
                collection: collection.to_string(),
                label: label.to_string(),
                node_type,
                properties: parse_optional_storage_fields(args, "properties")?,
                metadata: parse_metadata_arg(args)?,
                embeddings: vec![],
                table_links: vec![],
                node_links: vec![],
            })
            .map_err(|e| e.to_string())?;
        encode_json(&created_entity_output_json(&output))
    }

    fn tool_insert_edge(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let label = req_str(args, "label")?;
        let from_id = args
            .get("from")
            .and_then(|v| v.as_u64())
            .ok_or("missing required field 'from' (integer)")?;
        let to_id = args
            .get("to")
            .and_then(|v| v.as_u64())
            .ok_or("missing required field 'to' (integer)")?;
        let weight = args
            .get("weight")
            .and_then(|v| v.as_f64())
            .map(|w| w as f32);
        let output = EntityUseCases::new(&self.runtime)
            .create_edge(CreateEdgeInput {
                collection: collection.to_string(),
                label: label.to_string(),
                from: EntityId::new(from_id),
                to: EntityId::new(to_id),
                weight,
                properties: parse_optional_storage_fields(args, "properties")?,
                metadata: parse_metadata_arg(args)?,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&created_entity_output_json(&output))
    }

    fn tool_insert_vector(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let dense = parse_f32_array(args, "dense")?;
        if dense.is_empty() {
            return Err("'dense' vector cannot be empty".to_string());
        }
        let content = args
            .get("content")
            .and_then(|v| v.as_str())
            .map(String::from);
        let output = EntityUseCases::new(&self.runtime)
            .create_vector(CreateVectorInput {
                collection: collection.to_string(),
                dense,
                content,
                metadata: parse_metadata_arg(args)?,
                link_row: None,
                link_node: None,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&created_entity_output_json(&output))
    }

    fn tool_insert_document(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let body = args.get("body").ok_or("missing required field 'body'")?;
        let output = EntityUseCases::new(&self.runtime)
            .create_document(CreateDocumentInput {
                collection: collection.to_string(),
                body: body.clone(),
                metadata: parse_metadata_arg(args)?,
                node_links: vec![],
                vector_links: vec![],
            })
            .map_err(|e| e.to_string())?;
        encode_json(&created_entity_output_json(&output))
    }

    fn tool_kv_get(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let key = req_str(args, "key")?;
        let payload = match EntityUseCases::new(&self.runtime)
            .get_kv(collection, key)
            .map_err(|e| e.to_string())?
        {
            Some((value, entity_id)) => json_obj([
                ("found", JsonValue::Bool(true)),
                ("key", JsonValue::String(key.to_string())),
                ("value", storage_value_to_json(&value)),
                ("rid", JsonValue::Number(entity_id.raw() as f64)),
                ("kind", JsonValue::String("kv".to_string())),
            ]),
            None => crate::json!({ "found": false, "key": key }),
        };
        encode_json(&payload)
    }

    fn tool_kv_set(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let key = req_str(args, "key")?;
        let value_arg = args.get("value").ok_or("missing required field 'value'")?;
        let sv = crate::application::entity::json_to_storage_value(value_arg)
            .map_err(|e| e.to_string())?;
        let metadata = parse_metadata_arg(args)?;
        let tags = parse_string_array_arg(args, "tags")?;
        let (_, id) = crate::runtime::impl_kv::KvAtomicOps::new(&self.runtime)
            .set_with_tags_and_metadata(collection, key, sv, None, &tags, false, metadata)
            .map_err(|e| e.to_string())?;
        encode_json(&json_obj([
            ("ok", JsonValue::Bool(true)),
            ("rid", JsonValue::Number(id.raw() as f64)),
            ("kind", JsonValue::String("kv".to_string())),
            (
                "tags",
                JsonValue::Array(tags.into_iter().map(JsonValue::String).collect()),
            ),
        ]))
    }

    fn tool_kv_invalidate_tags(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let tags = parse_string_array_arg(args, "tags")?;
        if tags.is_empty() {
            return Err("missing required field 'tags'".to_string());
        }
        let count = crate::runtime::impl_kv::KvAtomicOps::new(&self.runtime)
            .invalidate_tags(collection, &tags)
            .map_err(|e| e.to_string())?;
        encode_json(&json_obj([
            ("ok", JsonValue::Bool(true)),
            ("invalidated", JsonValue::Number(count as f64)),
            (
                "tags",
                JsonValue::Array(tags.into_iter().map(JsonValue::String).collect()),
            ),
        ]))
    }

    fn tool_config_get(&self, args: &JsonValue) -> Result<String, String> {
        let (collection, key) = keyed_ident_pair(args)?;
        self.tool_keyed_query(format!("GET CONFIG {collection} {key}"))
    }

    fn tool_config_put(&self, args: &JsonValue) -> Result<String, String> {
        reject_mcp_volatile_options(args, "CONFIG")?;
        let (collection, key) = keyed_ident_pair(args)?;
        let tags = parse_string_array_arg(args, "tags")?;
        let literal = if let Some(secret_ref) = args.get("secret_ref") {
            let object = secret_ref
                .as_object()
                .ok_or("field 'secret_ref' must be an object")?;
            let ref_collection = object
                .get("collection")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "secret_ref.collection is required".to_string())
                .and_then(mcp_keyed_ident)?;
            let ref_key = object
                .get("key")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "secret_ref.key is required".to_string())
                .and_then(mcp_keyed_ident)?;
            format!("SECRET_REF(vault, {ref_collection}.{ref_key})")
        } else {
            mcp_value_literal(args.get("value").ok_or("missing required field 'value'")?)?
        };
        let mut sql = format!("PUT CONFIG {collection} {key} = {literal}");
        append_mcp_tags_clause(&mut sql, &tags);
        self.tool_keyed_query(sql)
    }

    fn tool_config_resolve(&self, args: &JsonValue) -> Result<String, String> {
        let (collection, key) = keyed_ident_pair(args)?;
        self.tool_keyed_query(format!("RESOLVE CONFIG {collection} {key}"))
    }

    fn tool_vault_get(&self, args: &JsonValue) -> Result<String, String> {
        let (collection, key) = keyed_ident_pair(args)?;
        self.tool_keyed_query(format!("VAULT GET {collection}.{key}"))
    }

    fn tool_vault_put(&self, args: &JsonValue) -> Result<String, String> {
        reject_mcp_volatile_options(args, "VAULT")?;
        let (collection, key) = keyed_ident_pair(args)?;
        let value = mcp_value_literal(args.get("value").ok_or("missing required field 'value'")?)?;
        let tags = parse_string_array_arg(args, "tags")?;
        let mut sql = format!("VAULT PUT {collection}.{key} = {value}");
        append_mcp_tags_clause(&mut sql, &tags);
        self.tool_keyed_query(sql)
    }

    fn tool_vault_unseal(&self, args: &JsonValue) -> Result<String, String> {
        let (collection, key) = keyed_ident_pair(args)?;
        self.tool_keyed_query(format!("VAULT REVEAL {collection}.{key}"))
    }

    fn tool_keyed_query(&self, sql: String) -> Result<String, String> {
        let result = self
            .runtime
            .execute_query(&sql)
            .map_err(|e| e.to_string())?;
        encode_json(&runtime_query_json(&result, &None, &None))
    }

    fn tool_delete(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let id = args
            .get("id")
            .and_then(|v| v.as_u64())
            .ok_or("missing required field 'id' (integer)")?;
        let output = EntityUseCases::new(&self.runtime)
            .delete(DeleteEntityInput {
                collection: collection.to_string(),
                id: EntityId::new(id),
            })
            .map_err(|e| e.to_string())?;
        encode_json(&crate::json!({ "deleted": output.deleted, "id": output.id.raw() }))
    }

    fn tool_search_vector(&self, args: &JsonValue) -> Result<String, String> {
        let collection = req_str(args, "collection")?;
        let vector = parse_f32_array(args, "vector")?;
        let k = args
            .get("k")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(10);
        let min_score = args
            .get("min_score")
            .and_then(|v| v.as_f64())
            .map(|v| v as f32)
            .unwrap_or(0.0);
        let results = self
            .runtime
            .search_similar_input(SearchSimilarInput {
                collection: collection.to_string(),
                vector,
                k,
                min_score,
                text: None,
                provider: None,
            })
            .map_err(|e| e.to_string())?;
        let items: Vec<JsonValue> = results
            .iter()
            .map(|r| {
                crate::json!({
                    "rid": r.entity_id.raw(),
                    "kind": "vector",
                    "score": r.score,
                    "distance": r.distance,
                })
            })
            .collect();
        encode_json(&json_obj([
            ("count", JsonValue::Number(items.len() as f64)),
            ("results", JsonValue::Array(items)),
        ]))
    }

    fn tool_search_text(&self, args: &JsonValue) -> Result<String, String> {
        let query = req_str(args, "query")?;
        let collections = args
            .get("collections")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect::<Vec<_>>()
            });
        let limit = args
            .get("limit")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize);
        let fuzzy = args.get("fuzzy").and_then(|v| v.as_bool()).unwrap_or(false);
        let result = self
            .runtime
            .search_text_input(SearchTextInput {
                query: query.to_string(),
                collections,
                entity_types: None,
                capabilities: None,
                fields: None,
                limit,
                fuzzy,
            })
            .map_err(|e| e.to_string())?;
        let items: Vec<JsonValue> = result
            .matches
            .iter()
            .map(|m| {
                crate::json!({
                    "rid": m.entity.id.raw(),
                    "kind": m.entity.kind.storage_type(),
                    "score": m.score,
                })
            })
            .collect();
        encode_json(&json_obj([
            ("count", JsonValue::Number(items.len() as f64)),
            ("results", JsonValue::Array(items)),
        ]))
    }

    fn tool_health(&self) -> Result<String, String> {
        encode_json(&runtime_stats_json(&self.runtime.stats()))
    }

    fn tool_graph_traverse(&self, args: &JsonValue) -> Result<String, String> {
        let source = req_str(args, "source")?;
        let direction = parse_direction(args.get("direction").and_then(|v| v.as_str()));
        let max_depth = args
            .get("max_depth")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(3);
        let strategy = match args.get("strategy").and_then(|v| v.as_str()) {
            Some("dfs") => RuntimeGraphTraversalStrategy::Dfs,
            _ => RuntimeGraphTraversalStrategy::Bfs,
        };
        let result = GraphUseCases::new(&self.runtime)
            .traverse(GraphTraversalInput {
                source: source.to_string(),
                direction,
                max_depth,
                strategy,
                edge_labels: None,
                projection: None,
            })
            .map_err(|e| e.to_string())?;
        let visits: Vec<JsonValue> = result
            .visits
            .iter()
            .map(|v| {
                crate::json!({
                    "depth": v.depth,
                    "node_id": v.node.id.as_str(),
                    "label": v.node.label.as_str(),
                    "node_type": v.node.node_type.as_str(),
                })
            })
            .collect();
        let edges: Vec<JsonValue> = result
            .edges
            .iter()
            .map(|e| {
                crate::json!({
                    "source": e.source.as_str(),
                    "target": e.target.as_str(),
                    "edge_type": e.edge_type.as_str(),
                    "weight": e.weight,
                })
            })
            .collect();
        encode_json(&json_obj([
            ("source", JsonValue::String(result.source)),
            ("visit_count", JsonValue::Number(visits.len() as f64)),
            ("visits", JsonValue::Array(visits)),
            ("edges", JsonValue::Array(edges)),
        ]))
    }

    fn tool_graph_shortest_path(&self, args: &JsonValue) -> Result<String, String> {
        let source = req_str(args, "source")?;
        let target = req_str(args, "target")?;
        let direction = parse_direction(args.get("direction").and_then(|v| v.as_str()));
        let requested_algorithm = args.get("algorithm").and_then(|v| v.as_str());
        let algorithm = match requested_algorithm {
            Some("astar") | Some("a*") => RuntimeGraphPathAlgorithm::AStar,
            Some("bellman_ford") | Some("bellmanford") => RuntimeGraphPathAlgorithm::BellmanFord,
            Some("dijkstra") => RuntimeGraphPathAlgorithm::Dijkstra,
            _ => RuntimeGraphPathAlgorithm::Bfs,
        };
        let result = GraphUseCases::new(&self.runtime)
            .shortest_path_for_transport(
                GraphShortestPathInput {
                    source: source.to_string(),
                    target: target.to_string(),
                    direction,
                    algorithm,
                    edge_labels: None,
                    projection: None,
                },
                requested_algorithm == Some("bidirectional_bfs"),
            )
            .map_err(|e| e.to_string())?;
        let mut obj = Map::from([
            ("source".to_string(), JsonValue::String(result.source)),
            ("target".to_string(), JsonValue::String(result.target)),
            (
                "nodes_visited".to_string(),
                JsonValue::Number(result.nodes_visited as f64),
            ),
        ]);
        match &result.path {
            Some(path) => {
                obj.insert("found".to_string(), JsonValue::Bool(true));
                obj.insert(
                    "hop_count".to_string(),
                    JsonValue::Number(path.hop_count as f64),
                );
                obj.insert(
                    "total_weight".to_string(),
                    JsonValue::Number(path.total_weight),
                );
                let nodes_json = path
                    .nodes
                    .iter()
                    .map(|n| crate::json!({ "id": n.id.as_str(), "label": n.label.as_str() }))
                    .collect();
                obj.insert("nodes".to_string(), JsonValue::Array(nodes_json));
            }
            None => {
                obj.insert("found".to_string(), JsonValue::Bool(false));
            }
        }
        encode_json(&JsonValue::Object(obj))
    }

    fn tool_update(&self, args: &JsonValue) -> Result<String, String> {
        let collection = get_str_field(args, "collection")?;
        let set_obj = args.get("set").ok_or("missing 'set'")?;
        let where_clause = args
            .get("where_filter")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        use crate::server::handlers_query::is_safe_sql_identifier;
        if !is_safe_sql_identifier(collection) {
            return Err(format!(
                "invalid collection name '{collection}': expected [A-Za-z_][A-Za-z0-9_]*"
            ));
        }
        let Some(obj) = set_obj.as_object() else {
            return Err("'set' must be a JSON object".to_string());
        };
        let assignments: Vec<String> = obj
            .iter()
            .map(|(k, v)| {
                if !is_safe_sql_identifier(k) {
                    return Err(format!(
                        "invalid column name '{k}': expected [A-Za-z_][A-Za-z0-9_]*"
                    ));
                }
                Ok(format!(
                    "{k} = {}",
                    crate::rpc_stdio::value_to_sql_literal(v)
                ))
            })
            .collect::<Result<_, String>>()?;
        let mut sql = format!("UPDATE {collection} SET {}", assignments.join(", "));
        let where_trimmed = where_clause.trim();
        let allow_all = args
            .get("allow_all")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if where_trimmed.is_empty() && !allow_all {
            return Err(
                "refusing full-collection update without 'where_filter'; provide 'where_filter' or set 'allow_all': true"
                    .to_string(),
            );
        }
        if !where_trimmed.is_empty() {
            sql.push_str(&format!(" WHERE {where_trimmed}"));
        }
        let result = self
            .runtime
            .execute_query(&sql)
            .map_err(|e| e.to_string())?;
        encode_json(&crate::json!({ "ok": true, "affected_rows": result.affected_rows }))
    }

    fn tool_scan(&self, args: &JsonValue) -> Result<String, String> {
        let collection = get_str_field(args, "collection")?;
        let limit = args
            .get("limit")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(10);
        let offset = args
            .get("offset")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(0);
        let page = self
            .runtime
            .scan(ScanCollectionInput {
                collection: collection.to_string(),
                offset,
                limit,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&crate::presentation::entity_json::scan_page_json(&page))
    }

    fn tool_graph_centrality(&self, args: &JsonValue) -> Result<String, String> {
        let algorithm_str = get_str_field(args, "algorithm")?;
        let algorithm = match algorithm_str {
            "degree" => RuntimeGraphCentralityAlgorithm::Degree,
            "closeness" => RuntimeGraphCentralityAlgorithm::Closeness,
            "betweenness" => RuntimeGraphCentralityAlgorithm::Betweenness,
            "eigenvector" => RuntimeGraphCentralityAlgorithm::Eigenvector,
            "pagerank" => RuntimeGraphCentralityAlgorithm::PageRank,
            _ => return Err(format!("unknown algorithm: {algorithm_str}")),
        };
        let result = GraphUseCases::new(&self.runtime)
            .centrality(GraphCentralityInput {
                algorithm,
                top_k: 100,
                normalize: true,
                max_iterations: None,
                epsilon: None,
                alpha: None,
                projection: None,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&crate::presentation::graph_json::graph_centrality_json(
            &result,
        ))
    }

    fn tool_graph_community(&self, args: &JsonValue) -> Result<String, String> {
        let algorithm_str = get_str_field(args, "algorithm")?;
        let algorithm = match algorithm_str {
            "label_propagation" => RuntimeGraphCommunityAlgorithm::LabelPropagation,
            "louvain" => RuntimeGraphCommunityAlgorithm::Louvain,
            _ => return Err(format!("unknown algorithm: {algorithm_str}")),
        };
        let max_iterations = args
            .get("max_iterations")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize);
        let result = GraphUseCases::new(&self.runtime)
            .communities(GraphCommunitiesInput {
                algorithm,
                min_size: 1,
                max_iterations,
                resolution: None,
                projection: None,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&crate::presentation::graph_json::graph_community_json(
            &result,
        ))
    }

    fn tool_graph_components(&self, args: &JsonValue) -> Result<String, String> {
        let mode = match args.get("mode").and_then(|v| v.as_str()) {
            Some("strongly_connected") => RuntimeGraphComponentsMode::Strong,
            _ => RuntimeGraphComponentsMode::Weak,
        };
        let result = GraphUseCases::new(&self.runtime)
            .components(GraphComponentsInput {
                mode,
                min_size: 1,
                projection: None,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&crate::presentation::graph_json::graph_components_json(
            &result,
        ))
    }

    fn tool_graph_cycles(&self, args: &JsonValue) -> Result<String, String> {
        let max_length = args
            .get("max_length")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(10);
        let max_cycles = args
            .get("max_cycles")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(100);
        let result = GraphUseCases::new(&self.runtime)
            .cycles(GraphCyclesInput {
                max_length,
                max_cycles,
                projection: None,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&crate::presentation::graph_json::graph_cycles_json(&result))
    }

    fn tool_graph_clustering(&self, _args: &JsonValue) -> Result<String, String> {
        let result = GraphUseCases::new(&self.runtime)
            .clustering(GraphClusteringInput {
                top_k: 100,
                include_triangles: true,
                projection: None,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&crate::presentation::graph_json::graph_clustering_json(
            &result,
        ))
    }

    fn tool_create_collection(&self, args: &JsonValue) -> Result<String, String> {
        let name = get_str_field(args, "name")?;
        self.runtime
            .db()
            .store()
            .create_collection(name)
            .map_err(|e| format!("{e:?}"))?;
        encode_json(&crate::json!({ "ok": true, "collection": name }))
    }

    fn tool_drop_collection(&self, args: &JsonValue) -> Result<String, String> {
        let name = get_str_field(args, "name")?;
        self.runtime
            .db()
            .store()
            .drop_collection(name)
            .map_err(|e| format!("{e:?}"))?;
        encode_json(&crate::json!({ "ok": true, "dropped": name }))
    }

    fn tool_rql_validate(&self, args: &JsonValue) -> Result<String, String> {
        let rql = get_str_field(args, "rql")?;
        encode_json(&rql_validation_json(&reddb_rql::knowledge::validate_rql(
            rql,
        )))
    }

    fn tool_rql_explain(&self, args: &JsonValue) -> Result<String, String> {
        let rql = get_str_field(args, "rql")?;
        let explanation = reddb_rql::knowledge::explain_rql(rql);
        let mut obj = Map::from([
            (
                "validation".to_string(),
                rql_validation_json(&explanation.validation),
            ),
            (
                "applied_passes".to_string(),
                JsonValue::Array(
                    explanation
                        .applied_passes
                        .into_iter()
                        .map(JsonValue::String)
                        .collect(),
                ),
            ),
        ]);
        if let Some(ast) = explanation.ast {
            obj.insert("ast".to_string(), JsonValue::String(ast));
        }
        if let Some(optimized) = explanation.optimized_ast {
            obj.insert("optimized_ast".to_string(), JsonValue::String(optimized));
        }
        encode_json(&JsonValue::Object(obj))
    }

    /// `reddb_type_of`: resolve a type name or a literal value to its canonical
    /// type plus applicable casts/operators from `reddb-io-types` (ADR 0061).
    fn tool_type_of(&self, args: &JsonValue) -> Result<String, String> {
        let type_name = args.get("type").and_then(|v| v.as_str());
        let value = args.get("value");
        if type_name.is_none() && value.is_none() {
            return Err(
                "provide one of 'type' (a type name) or 'value' (a JSON literal)".to_string(),
            );
        }
        let facts =
            reddb_types::knowledge::type_of_json(type_name, value).ok_or_else(
                || match type_name {
                    Some(name) => format!("unknown type name '{name}'"),
                    None => "could not resolve a type from the request".to_string(),
                },
            )?;
        encode_json(&facts)
    }

    fn tool_explain_connection(&self, args: &JsonValue) -> Result<String, String> {
        let uri = get_str_field(args, "uri")?;
        let target = reddb_wire::parse(uri).map_err(|err| err.to_string())?;
        encode_json(&connection_explanation_json(uri, &target))
    }
}

// ------------------------------------------------------------------
// Helpers
// ------------------------------------------------------------------

fn json_obj<const N: usize>(entries: [(&str, JsonValue); N]) -> JsonValue {
    JsonValue::Object(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )
}

fn encode_json(value: &JsonValue) -> Result<String, String> {
    json_to_string(value).map_err(|e| format!("serialization error: {e}"))
}

fn req_str<'a>(args: &'a JsonValue, field: &str) -> Result<&'a str, String> {
    args.get(field)
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("missing required field '{field}'"))
}

fn parse_storage_fields(
    obj: &Map<String, JsonValue>,
) -> Result<Vec<(String, reddb_types::Value)>, String> {
    obj.iter()
        .map(|(k, v)| {
            crate::application::entity::json_to_storage_value(v)
                .map(|sv| (k.clone(), sv))
                .map_err(|e| e.to_string())
        })
        .collect()
}

fn parse_optional_storage_fields(
    args: &JsonValue,
    field: &str,
) -> Result<Vec<(String, reddb_types::Value)>, String> {
    match args.get(field).and_then(|v| v.as_object()) {
        Some(obj) => parse_storage_fields(obj),
        None => Ok(Vec::new()),
    }
}

fn parse_f32_array(args: &JsonValue, field: &str) -> Result<Vec<f32>, String> {
    let arr = args
        .get(field)
        .and_then(|v| v.as_array())
        .ok_or_else(|| format!("missing required field '{field}' (array of numbers)"))?;
    arr.iter()
        .map(|v| {
            v.as_f64()
                .map(|n| n as f32)
                .ok_or_else(|| format!("'{field}' array must contain only numbers"))
        })
        .collect()
}

fn keyed_ident_pair(args: &JsonValue) -> Result<(String, String), String> {
    Ok((
        mcp_keyed_ident(get_str_field(args, "collection")?)?,
        mcp_keyed_ident(get_str_field(args, "key")?)?,
    ))
}

fn format_mcp_ask_parse_error(err: crate::runtime::ai::mcp_ask_tool::ParseError) -> String {
    use crate::runtime::ai::mcp_ask_tool::ParseError;

    match err {
        ParseError::NotAnObject => "arguments must be an object".to_string(),
        ParseError::MissingQuestion => "missing required field 'question'".to_string(),
        ParseError::QuestionWrongType => "field 'question' must be a string".to_string(),
        ParseError::WrongType { path, expected } => format!("{path} must be {expected}"),
        ParseError::OutOfRange { path, detail } => format!("{path} out of range: {detail}"),
        ParseError::CacheAndNocache => {
            "options.cache and options.nocache are mutually exclusive".to_string()
        }
        ParseError::UnknownOption { path } => format!("unknown option {path}"),
    }
}

fn connection_explanation_json(uri: &str, target: &reddb_wire::ConnectionTarget) -> JsonValue {
    let scheme = connection_uri_scheme(uri);
    let (mode, transport, topology, target_val) = match target {
        reddb_wire::ConnectionTarget::Memory => (
            "embedded",
            "memory",
            "ephemeral",
            crate::json!({ "kind": "memory" }),
        ),
        reddb_wire::ConnectionTarget::Temporary => (
            "embedded",
            "filesystem",
            "ephemeral",
            crate::json!({ "kind": "temporary" }),
        ),
        reddb_wire::ConnectionTarget::File { path } => {
            let path_str = path.display().to_string();
            (
                "embedded",
                "filesystem",
                "persisted",
                crate::json!({ "kind": "file", "path": path_str }),
            )
        }
        reddb_wire::ConnectionTarget::Grpc { endpoint } => (
            "remote",
            if scheme == "grpcs" {
                "grpc_tls"
            } else {
                "grpc"
            },
            "single",
            crate::json!({ "kind": "grpc", "endpoint": endpoint.as_str() }),
        ),
        reddb_wire::ConnectionTarget::GrpcCluster {
            primary,
            replicas,
            force_primary,
        } => (
            "remote",
            cluster_transport_label(&scheme),
            "primary_replica",
            json_obj([
                ("kind", JsonValue::String("primary_replica".to_string())),
                ("primary", JsonValue::String(primary.clone())),
                (
                    "replicas",
                    JsonValue::Array(replicas.iter().cloned().map(JsonValue::String).collect()),
                ),
                ("force_primary", JsonValue::Bool(*force_primary)),
            ]),
        ),
        reddb_wire::ConnectionTarget::Http { base_url } => (
            "remote",
            if scheme == "https" { "https" } else { "http" },
            "single",
            crate::json!({ "kind": "http", "base_url": base_url.as_str() }),
        ),
        reddb_wire::ConnectionTarget::RedWire { host, port, tls } => (
            "remote",
            if *tls { "redwire_tls" } else { "redwire" },
            "single",
            crate::json!({ "kind": "redwire", "host": host.as_str(), "port": *port, "tls": *tls }),
        ),
        reddb_wire::ConnectionTarget::WsNative { host, port, tls } => (
            "remote",
            if *tls { "redwire_wss" } else { "redwire_ws" },
            "single",
            crate::json!({ "kind": "redwire_websocket", "host": host.as_str(), "port": *port, "tls": *tls }),
        ),
    };
    json_obj([
        ("uri", JsonValue::String(uri.to_string())),
        ("scheme", JsonValue::String(scheme)),
        ("mode", JsonValue::String(mode.to_string())),
        ("transport", JsonValue::String(transport.to_string())),
        ("topology", JsonValue::String(topology.to_string())),
        ("target", target_val),
    ])
}

fn connection_uri_scheme(uri: &str) -> String {
    uri.split_once(':')
        .map(|(scheme, _)| scheme.to_ascii_lowercase())
        .unwrap_or_default()
}

fn cluster_transport_label(scheme: &str) -> &'static str {
    match scheme {
        "red" => "redwire",
        "reds" => "redwire_tls",
        "grpcs" => "grpc_tls",
        _ => "grpc",
    }
}

/// Render an RQL parse verdict (ADR 0061, #1317) as the JSON the
/// `reddb_rql_validate` / `reddb_rql_explain` tools return.
fn rql_validation_json(verdict: &reddb_rql::knowledge::RqlValidation) -> JsonValue {
    let mut obj = Map::from([
        ("valid".to_string(), JsonValue::Bool(verdict.valid)),
        (
            "has_with_clause".to_string(),
            JsonValue::Bool(verdict.has_with_clause),
        ),
    ]);
    if let Some(statement) = &verdict.statement {
        obj.insert(
            "statement".to_string(),
            JsonValue::String(statement.clone()),
        );
    }
    if let Some(error) = &verdict.error {
        obj.insert("error".to_string(), rql_diagnostic_json(error));
    }
    JsonValue::Object(obj)
}

/// Render a structured RQL parse diagnostic as JSON.
fn rql_diagnostic_json(diag: &reddb_rql::knowledge::RqlDiagnostic) -> JsonValue {
    json_obj([
        ("message", JsonValue::String(diag.message.clone())),
        ("line", JsonValue::Number(diag.line as f64)),
        ("column", JsonValue::Number(diag.column as f64)),
        ("offset", JsonValue::Number(diag.offset as f64)),
        ("kind", JsonValue::String(diag.kind.clone())),
        (
            "expected",
            JsonValue::Array(
                diag.expected
                    .iter()
                    .cloned()
                    .map(JsonValue::String)
                    .collect(),
            ),
        ),
    ])
}

fn parse_direction(s: Option<&str>) -> RuntimeGraphDirection {
    match s {
        Some("incoming") => RuntimeGraphDirection::Incoming,
        Some("both") => RuntimeGraphDirection::Both,
        _ => RuntimeGraphDirection::Outgoing,
    }
}

/// Parse optional metadata from an `args` JSON object.
fn parse_metadata_arg(
    args: &JsonValue,
) -> Result<Vec<(String, crate::storage::unified::MetadataValue)>, String> {
    match args.get("metadata").and_then(|v| v.as_object()) {
        Some(obj) => {
            let mut out = Vec::with_capacity(obj.len());
            for (key, value) in obj {
                let mv = crate::application::entity::json_to_metadata_value(value)
                    .map_err(|e| format!("{}", e))?;
                out.push((key.clone(), mv));
            }
            Ok(out)
        }
        None => Ok(vec![]),
    }
}

fn parse_string_array_arg(args: &JsonValue, field: &str) -> Result<Vec<String>, String> {
    match args.get(field) {
        None | Some(JsonValue::Null) => Ok(Vec::new()),
        Some(JsonValue::Array(values)) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(ToOwned::to_owned)
                    .ok_or_else(|| format!("field '{field}' must be an array of strings"))
            })
            .collect(),
        _ => Err(format!("field '{field}' must be an array of strings")),
    }
}

fn mcp_keyed_ident(value: &str) -> Result<String, String> {
    if !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
    {
        Ok(value.to_string())
    } else {
        Err(
            "keyed collection and key names must use letters, numbers, underscores, or dots"
                .to_string(),
        )
    }
}

fn mcp_value_literal(value: &JsonValue) -> Result<String, String> {
    match value {
        JsonValue::String(value) => Ok(format!("'{}'", value.replace('\'', "''"))),
        JsonValue::Integer(value) => Ok(value.to_string()),
        JsonValue::Number(value) => Ok(value.to_string()),
        JsonValue::Decimal(value) => Ok(value.clone()),
        JsonValue::Bool(value) => Ok(value.to_string()),
        JsonValue::Null => Ok("NULL".to_string()),
        JsonValue::Array(_) | JsonValue::Object(_) => {
            json_to_string(value).map_err(|err| format!("serialization error: {err}"))
        }
    }
}

fn append_mcp_tags_clause(sql: &mut String, tags: &[String]) {
    if tags.is_empty() {
        return;
    }
    sql.push_str(" TAGS [");
    for (index, tag) in tags.iter().enumerate() {
        if index > 0 {
            sql.push_str(", ");
        }
        sql.push('\'');
        sql.push_str(&tag.replace('\'', "''"));
        sql.push('\'');
    }
    sql.push(']');
}

fn reject_mcp_volatile_options(args: &JsonValue, domain: &str) -> Result<(), String> {
    for field in ["ttl", "ttl_ms", "expire", "expire_ms", "expires_at"] {
        if args.get(field).is_some() {
            return Err(format!(
                "{domain} does not support TTL or expiration options"
            ));
        }
    }
    Ok(())
}

// Convert a storage Value to JSON (local helper to avoid visibility issues).
fn get_str_field<'a>(args: &'a JsonValue, field: &str) -> Result<&'a str, String> {
    args.get(field)
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("missing '{field}'"))
}

// Auth and VCS tool implementations
impl McpServer {
    fn tool_auth_bootstrap(&self, args: &JsonValue) -> Result<String, String> {
        let username = get_str_field(args, "username")?;
        let password = get_str_field(args, "password")?;
        let br = self
            .auth_store
            .bootstrap(username, password)
            .map_err(|e| e.to_string())?;
        let mut result = Map::from([
            ("ok".to_string(), JsonValue::Bool(true)),
            ("username".to_string(), JsonValue::String(br.user.username)),
            (
                "role".to_string(),
                JsonValue::String(br.user.role.as_str().into()),
            ),
            ("api_key".to_string(), JsonValue::String(br.api_key.key)),
            (
                "api_key_name".to_string(),
                JsonValue::String(br.api_key.name),
            ),
        ]);
        let msg = if let Some(cert) = br.certificate {
            result.insert("certificate".into(), JsonValue::String(cert));
            "Save this certificate — it is the ONLY way to unseal the vault after restart."
        } else {
            "First admin user created. Save the API key — it won't be shown again."
        };
        result.insert("message".into(), JsonValue::String(msg.into()));
        json_to_string(&JsonValue::Object(result))
    }

    fn tool_auth_create_user(&self, args: &JsonValue) -> Result<String, String> {
        let username = get_str_field(args, "username")?;
        let password = get_str_field(args, "password")?;
        let role_str = get_str_field(args, "role")?;
        let role = Role::from_str(role_str).ok_or_else(|| format!("invalid role: {role_str}"))?;
        self.auth_store
            .create_user(username, password, role)
            .map_err(|e| e.to_string())?;
        json_to_string(&crate::json!({ "ok": true, "username": username, "role": role.as_str() }))
    }

    fn tool_auth_login(&self, args: &JsonValue) -> Result<String, String> {
        let username = get_str_field(args, "username")?;
        let password = get_str_field(args, "password")?;
        let store = &self.auth_store;
        let session = store
            .guarded_password_login(None, username, None, || {
                store.authenticate_active(None, username, password)
            })
            .map_err(|e| e.to_string())?;
        json_to_string(&json_obj([
            ("ok", JsonValue::Bool(true)),
            ("token", JsonValue::String(session.token)),
            ("username", JsonValue::String(session.username)),
            ("role", JsonValue::String(session.role.as_str().into())),
            ("expires_at", JsonValue::Number(session.expires_at as f64)),
        ]))
    }

    fn tool_auth_create_api_key(&self, args: &JsonValue) -> Result<String, String> {
        let username = get_str_field(args, "username")?;
        let name = get_str_field(args, "name")?;
        let role_str = get_str_field(args, "role")?;
        let role = Role::from_str(role_str).ok_or_else(|| format!("invalid role: {role_str}"))?;
        let key = self
            .auth_store
            .create_api_key(username, name, role)
            .map_err(|e| e.to_string())?;
        json_to_string(&json_obj([
            ("ok", JsonValue::Bool(true)),
            ("key", JsonValue::String(key.key)),
            ("name", JsonValue::String(key.name)),
            ("role", JsonValue::String(key.role.as_str().into())),
        ]))
    }

    fn tool_auth_list_users(&self) -> Result<String, String> {
        let arr: Vec<JsonValue> = self
            .auth_store
            .list_users()
            .into_iter()
            .map(|u| {
                json_obj([
                    ("username", JsonValue::String(u.username)),
                    ("role", JsonValue::String(u.role.as_str().into())),
                    ("enabled", JsonValue::Bool(u.enabled)),
                    ("api_key_count", JsonValue::Number(u.api_keys.len() as f64)),
                ])
            })
            .collect();
        json_to_string(&JsonValue::Array(arr))
    }

    // ------------------------------------------------------------------
    // VCS sandbox tools (branching, checkpoints, checkout, merge)
    // ------------------------------------------------------------------

    fn tool_vcs_status(&self) -> Result<String, String> {
        let status = self
            .runtime
            .vcs_status(crate::application::vcs::StatusInput {
                connection_id: crate::runtime::impl_core::current_connection_id(),
            })
            .map_err(|e| e.to_string())?;
        encode_json(&json_obj([
            (
                "head_ref",
                status.head_ref.map_or(JsonValue::Null, JsonValue::String),
            ),
            (
                "head_commit",
                status
                    .head_commit
                    .map_or(JsonValue::Null, JsonValue::String),
            ),
            ("detached", JsonValue::Bool(status.detached)),
            (
                "staged_changes",
                JsonValue::Number(status.staged_changes as f64),
            ),
            (
                "working_changes",
                JsonValue::Number(status.working_changes as f64),
            ),
            (
                "unresolved_conflicts",
                JsonValue::Number(status.unresolved_conflicts as f64),
            ),
            (
                "merge_state_id",
                status
                    .merge_state_id
                    .map_or(JsonValue::Null, JsonValue::String),
            ),
        ]))
    }

    fn tool_vcs_branches(&self) -> Result<String, String> {
        let refs = self
            .runtime
            .vcs_list_refs(Some("refs/heads/"))
            .map_err(|e| e.to_string())?;
        let arr: Vec<JsonValue> = refs
            .into_iter()
            .map(|r| {
                json_obj([
                    ("name", JsonValue::String(r.name)),
                    ("target", JsonValue::String(r.target)),
                    ("protected", JsonValue::Bool(r.protected)),
                ])
            })
            .collect();
        encode_json(&JsonValue::Array(arr))
    }

    fn tool_vcs_branch_create(&self, args: &JsonValue) -> Result<String, String> {
        let name = get_str_field(args, "name")?;
        let from = args
            .get("from")
            .and_then(JsonValue::as_str)
            .map(str::to_string);
        let created = self
            .runtime
            .vcs_branch_create(crate::application::vcs::CreateBranchInput {
                name: name.to_string(),
                from,
                connection_id: crate::runtime::impl_core::current_connection_id(),
            })
            .map_err(|e| e.to_string())?;
        encode_json(&json_obj([
            ("ok", JsonValue::Bool(true)),
            ("name", JsonValue::String(created.name)),
            ("target", JsonValue::String(created.target)),
        ]))
    }

    fn tool_vcs_checkout(&self, args: &JsonValue) -> Result<String, String> {
        use crate::application::vcs::{CheckoutInput, CheckoutTarget};
        let target_str = get_str_field(args, "target")?;
        let force = args
            .get("force")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let target = if target_str.starts_with("refs/tags/") {
            CheckoutTarget::Tag(target_str.to_string())
        } else if target_str.len() == 64 && target_str.bytes().all(|b| b.is_ascii_hexdigit()) {
            CheckoutTarget::Commit(target_str.to_string())
        } else {
            CheckoutTarget::Branch(target_str.to_string())
        };
        let checked_out = self
            .runtime
            .vcs_checkout(CheckoutInput {
                connection_id: crate::runtime::impl_core::current_connection_id(),
                target,
                force,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&json_obj([
            ("ok", JsonValue::Bool(true)),
            ("head_ref", JsonValue::String(checked_out.name)),
            ("target", JsonValue::String(checked_out.target)),
        ]))
    }

    fn tool_vcs_checkpoint(&self, args: &JsonValue) -> Result<String, String> {
        use crate::application::vcs::{Author, CreateCommitInput};
        let message = get_str_field(args, "message")?;
        let author_name = args
            .get("author")
            .and_then(JsonValue::as_str)
            .unwrap_or("reddb-mcp");
        let allow_empty = args
            .get("allow_empty")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let commit = self
            .runtime
            .vcs_commit(CreateCommitInput {
                connection_id: crate::runtime::impl_core::current_connection_id(),
                message: message.to_string(),
                author: Author {
                    name: author_name.to_string(),
                    email: format!("{author_name}@reddb.local"),
                },
                committer: None,
                amend: false,
                allow_empty,
            })
            .map_err(|e| e.to_string())?;
        encode_json(&json_obj([
            ("ok", JsonValue::Bool(true)),
            ("hash", JsonValue::String(commit.hash)),
            ("height", JsonValue::Number(commit.height as f64)),
            ("message", JsonValue::String(commit.message)),
        ]))
    }

    fn tool_vcs_merge(&self, args: &JsonValue) -> Result<String, String> {
        use crate::application::vcs::{Author, MergeInput, MergeOpts};
        let branch = get_str_field(args, "branch")?;
        let message = args
            .get("message")
            .and_then(JsonValue::as_str)
            .map(str::to_string);
        let abort_on_conflict = args
            .get("abort_on_conflict")
            .and_then(JsonValue::as_bool)
            .unwrap_or(true);
        let outcome = self
            .runtime
            .vcs_merge(MergeInput {
                connection_id: crate::runtime::impl_core::current_connection_id(),
                from: branch.to_string(),
                opts: MergeOpts {
                    message,
                    abort_on_conflict,
                    ..MergeOpts::default()
                },
                author: Author {
                    name: "reddb-mcp".to_string(),
                    email: "reddb-mcp@reddb.local".to_string(),
                },
            })
            .map_err(|e| e.to_string())?;
        encode_json(&json_obj([
            ("ok", JsonValue::Bool(outcome.is_clean())),
            ("fast_forward", JsonValue::Bool(outcome.fast_forward)),
            (
                "merge_commit",
                outcome
                    .merge_commit
                    .map_or(JsonValue::Null, |c| JsonValue::String(c.hash)),
            ),
            (
                "conflicts",
                JsonValue::Number(outcome.conflicts.len() as f64),
            ),
        ]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    static ASK_ENV_LOCK: Mutex<()> = Mutex::new(());

    fn make_server() -> McpServer {
        McpServer::new(RedDBRuntime::in_memory().expect("in-memory runtime"))
            .with_capability(McpCapability::Admin)
    }

    fn make_read_only_server() -> McpServer {
        McpServer::new(RedDBRuntime::in_memory().expect("in-memory runtime"))
    }

    fn parse_json(s: &str) -> JsonValue {
        json_from_str(s).expect("valid json")
    }

    fn run_sql(srv: &McpServer, sql: &str) -> Result<String, String> {
        srv.tool_query(&crate::json!({ "sql": sql }))
    }

    fn list_tools(srv: &McpServer) -> Vec<JsonValue> {
        parse_json(&srv.handle_tools_list(Some(&JsonValue::Number(1.0))))["result"]["tools"]
            .as_array()
            .expect("tools array")
            .to_vec()
    }

    fn list_tool_names(srv: &McpServer) -> Vec<String> {
        list_tools(srv)
            .into_iter()
            .filter_map(|t| t.get("name").and_then(JsonValue::as_str).map(String::from))
            .collect()
    }

    fn tool_result_text(parsed: &JsonValue) -> String {
        parsed["result"]["content"]
            .as_array()
            .and_then(|c| c.first())
            .and_then(|item| item.get("text"))
            .and_then(JsonValue::as_str)
            .expect("tool text")
            .to_string()
    }

    fn call_tool_args(srv: &McpServer, name: &str, arguments: JsonValue) -> JsonValue {
        let params = json_obj([
            ("name", JsonValue::String(name.to_string())),
            ("arguments", arguments),
        ]);
        parse_json(&srv.handle_tools_call(Some(&JsonValue::Number(1.0)), Some(&params)))
    }

    fn read_resource(srv: &mut McpServer, uri: &str) -> JsonValue {
        let req = crate::json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "resources/read",
            "params": crate::json!({ "uri": uri }),
        });
        parse_json(&srv.handle_message(&req).expect("response"))
    }

    fn read_resource_text(srv: &mut McpServer, uri: &str) -> String {
        read_resource(srv, uri)["result"]["contents"]
            .as_array()
            .and_then(|c| c.first())
            .and_then(|item| item.get("text"))
            .and_then(JsonValue::as_str)
            .expect("resource text")
            .to_string()
    }

    #[test]
    fn update_tool_renders_values_as_literals_and_refuses_crafted_identifiers() {
        let srv = make_server();
        run_sql(&srv, "CREATE TABLE mcp_upd (id INTEGER, name TEXT)").expect("create");
        run_sql(&srv, "INSERT INTO mcp_upd (id, name) VALUES (1, 'a')").expect("seed");
        srv.tool_update(&parse_json(
            r#"{"collection":"mcp_upd","set":{"name":"o'brien"},"where_filter":"id = 1"}"#,
        ))
        .expect("escaped value");
        let rows = run_sql(&srv, "SELECT name FROM mcp_upd WHERE id = 1").expect("read back");
        assert!(rows.contains("o'brien"), "{rows}");

        for args in [
            r#"{"collection":"mcp_upd; DROP TABLE mcp_upd","set":{"name":"x"}}"#,
            r#"{"collection":"mcp_upd","set":{"name = 'x' WHERE 1=1 --":"x"}}"#,
        ] {
            let err = srv
                .tool_update(&parse_json(args))
                .expect_err("crafted identifier must be refused");
            assert!(err.contains("invalid"), "{err}");
        }
        let err = srv
            .tool_update(&parse_json(
                r#"{"collection":"mcp_upd","set":{"name":"oops"}}"#,
            ))
            .expect_err("unfiltered update without allow_all must be refused");
        assert!(err.contains("allow_all"), "{err}");
        srv.tool_update(&parse_json(
            r#"{"collection":"mcp_upd","set":{"name":"all_updated"},"allow_all":true}"#,
        ))
        .expect("explicit allow_all update succeeds");
    }

    #[test]
    fn read_only_tools_list_filters_mutating_tools_and_exposes_annotations() {
        let srv = make_read_only_server();
        let tools = list_tools(&srv);
        let names: Vec<&str> = tools
            .iter()
            .filter_map(|t| t.get("name").and_then(JsonValue::as_str))
            .collect();
        for present in ["reddb_query", "reddb_collections", "reddb.ask"] {
            assert!(names.contains(&present));
        }
        for absent in [
            "reddb_drop_collection",
            "reddb_vault_unseal",
            "reddb_config_resolve",
        ] {
            assert!(!names.contains(&absent));
        }
        for tool in &tools {
            let ann = tool
                .get("annotations")
                .and_then(JsonValue::as_object)
                .expect("every advertised tool carries MCP annotations");
            assert_eq!(
                ann.get("readOnlyHint").and_then(JsonValue::as_bool),
                Some(true),
                "read-only session tool must advertise readOnlyHint=true: {tool:?}"
            );
        }
    }

    #[test]
    fn vcs_sandbox_tools_lifecycle_checkpoint_branch_checkout_and_status() {
        let srv = make_server();
        assert!(parse_json(&srv.tool_vcs_status().expect("vcs status"))
            .get("detached")
            .is_some());
        let cp = parse_json(
            &srv.tool_vcs_checkpoint(&parse_json(
                r#"{"message":"initial snapshot","allow_empty":true}"#,
            ))
            .expect("checkpoint"),
        );
        assert_eq!(cp.get("ok").and_then(JsonValue::as_bool), Some(true));
        assert!(cp.get("hash").and_then(JsonValue::as_str).is_some());
        let created = parse_json(
            &srv.tool_vcs_branch_create(&parse_json(r#"{"name":"agent-sandbox"}"#))
                .expect("create branch"),
        );
        assert_eq!(created.get("ok").and_then(JsonValue::as_bool), Some(true));
        let branches = parse_json(&srv.tool_vcs_branches().expect("list branches"));
        assert!(
            branches
                .as_array()
                .expect("branches array")
                .iter()
                .any(|b| b
                    .get("name")
                    .and_then(JsonValue::as_str)
                    .is_some_and(|n| n.ends_with("agent-sandbox"))),
            "agent-sandbox missing from {branches:?}"
        );
        let checked = parse_json(
            &srv.tool_vcs_checkout(&parse_json(r#"{"target":"agent-sandbox"}"#))
                .expect("checkout"),
        );
        assert_eq!(checked.get("ok").and_then(JsonValue::as_bool), Some(true));
    }

    #[test]
    fn read_only_session_refuses_mutating_tools() {
        let srv = make_read_only_server();
        assert_eq!(srv.capability(), McpCapability::ReadOnly);
        for tool in [
            "reddb_drop_collection",
            "reddb_delete",
            "reddb_insert_row",
            "reddb_vault_unseal",
            "reddb_auth_create_api_key",
        ] {
            let err = srv
                .check_tool_capability(tool)
                .expect_err("mutating tool must be refused by default");
            assert!(err.contains("read-only"), "{tool}: {err}");
        }
        for tool in [
            "reddb_query",
            "reddb_collections",
            "reddb_catalog",
            "reddb_describe_collection",
            "reddb_find_field",
            crate::runtime::ai::mcp_ask_tool::TOOL_NAME,
        ] {
            srv.check_tool_capability(tool)
                .unwrap_or_else(|e| panic!("{tool} stays available: {e}"));
        }
    }

    #[test]
    fn metadata_tools_use_parameterized_catalog_queries() {
        let srv = make_server();
        run_sql(
            &srv,
            "CREATE TABLE people (id INTEGER PRIMARY KEY, passport_number TEXT)",
        )
        .expect("create people table");
        run_sql(
            &srv,
            "CREATE TABLE visits (id INTEGER PRIMARY KEY, arrived_at TIMESTAMP)",
        )
        .expect("create visits table");

        let collections = srv.tool_collections().expect("list collection names");
        assert!(
            collections.contains("people") && !collections.contains("table"),
            "{collections}"
        );
        let catalog = srv.tool_catalog().expect("list collection metadata");
        assert!(
            catalog.contains("people") && catalog.contains("table"),
            "{catalog}"
        );
        let description = srv
            .tool_describe_collection(&parse_json(r#"{"collection":"people"}"#))
            .expect("describe people");
        assert!(
            description.contains("passport_number") && description.contains("is_primary_key"),
            "{description}"
        );
        let matches = srv
            .tool_find_field(&parse_json(r#"{"field":"passport_number"}"#))
            .expect("find passport field");
        assert!(
            matches.contains("people") && !matches.contains("visits"),
            "{matches}"
        );
        let injected = srv
            .tool_describe_collection(&parse_json(
                r#"{"collection":"people' OR collection = 'visits"}"#,
            ))
            .expect("crafted collection remains a bind value");
        assert!(
            !injected.contains("passport_number") && !injected.contains("arrived_at"),
            "{injected}"
        );
    }

    #[test]
    fn read_only_session_refuses_mutating_sql_through_the_query_tool() {
        let srv = make_read_only_server();
        assert!(run_sql(&srv, "DROP TABLE users")
            .expect_err("DDL must be refused")
            .contains("write"));
        assert!(run_sql(&srv, "SHOW SECRETS")
            .expect_err("secret reads require admin")
            .contains("admin"));
        run_sql(&srv, "SELECT 1 AS one").expect("plain reads still work");
    }

    #[test]
    fn allow_write_does_not_unlock_vault_or_auth_tools() {
        let srv = McpServer::new(RedDBRuntime::in_memory().expect("in-memory runtime"))
            .with_capability(McpCapability::Write);
        srv.check_tool_capability("reddb_insert_row")
            .expect("writes are enabled");
        assert!(srv
            .check_tool_capability("reddb_vault_get")
            .expect_err("vault stays behind --allow-admin")
            .contains("admin"));
    }

    #[test]
    fn initialize_advertises_resources_capability() {
        let mut srv = make_server();
        let parsed = parse_json(&srv.handle_initialize(Some(&JsonValue::Number(1.0)), None));
        assert_eq!(
            parsed["result"]["capabilities"]["resources"]["subscribe"].as_bool(),
            Some(false)
        );
    }

    fn assert_resource_listed(uri: &str) {
        let mut srv = make_server();
        let req = parse_json(r#"{"jsonrpc":"2.0","id":7,"method":"resources/list"}"#);
        let parsed = parse_json(&srv.handle_message(&req).expect("response"));
        let resources = parsed["result"]["resources"]
            .as_array()
            .expect("resources array");
        let found = resources
            .iter()
            .find(|r| r.get("uri").and_then(JsonValue::as_str) == Some(uri))
            .expect("resource listed");
        assert_eq!(
            found.get("mimeType").and_then(JsonValue::as_str),
            Some("text/markdown")
        );
        assert!(found.get("name").and_then(JsonValue::as_str).is_some());
    }

    #[test]
    fn resources_list_includes_rql_knowledge() {
        assert_resource_listed("reddb://knowledge/rql");
    }

    #[test]
    fn resources_list_includes_connection_knowledge() {
        assert_resource_listed(reddb_wire::knowledge::RESOURCE_URI);
    }

    #[test]
    fn resources_read_returns_generated_rql_reference() {
        let mut srv = make_server();
        let text = read_resource_text(&mut srv, "reddb://knowledge/rql");
        assert_eq!(text, reddb_rql::knowledge::rql_reference_markdown());
        assert!(text.contains("`SELECT`") && text.contains("`COUNT`"));
    }

    #[test]
    fn resources_read_returns_generated_type_reference() {
        let mut srv = make_server();
        let text = read_resource_text(&mut srv, "reddb://knowledge/types");
        assert_eq!(text, reddb_types::knowledge::type_reference_markdown());
        assert!(text.contains("`INTEGER`") && text.contains("Multi-model map"));
    }

    #[test]
    fn resources_read_returns_generated_connection_reference() {
        let mut srv = make_server();
        let text = read_resource_text(&mut srv, "reddb://knowledge/connections");
        assert_eq!(text, reddb_wire::knowledge::connection_reference_markdown());
        for needle in [
            "`red://`",
            "`reds://`",
            "principal transport",
            "Embedded / standalone",
            "Serverless",
            "Primary-replica",
            "Cluster",
        ] {
            assert!(text.contains(needle), "missing {needle}");
        }
    }

    #[test]
    fn resources_read_unknown_uri_errors() {
        let mut srv = make_server();
        let parsed = read_resource(&mut srv, "reddb://knowledge/nope");
        assert!(
            parsed.get("error").is_some(),
            "unknown resource must error: {parsed}"
        );
    }

    #[test]
    fn tools_list_registers_reddb_ask_descriptor() {
        let srv = make_server();
        let tools = list_tools(&srv);
        let ask = tools
            .iter()
            .find(|t| t.get("name").and_then(JsonValue::as_str) == Some("reddb.ask"))
            .expect("reddb.ask registered");
        let desc = ask
            .get("description")
            .and_then(JsonValue::as_str)
            .expect("description");
        assert!(
            desc.contains("citations") && desc.contains("sources_flat") && desc.contains("URN"),
            "description: {desc}"
        );
        let options = ask["inputSchema"]["properties"]["options"]["properties"]
            .as_object()
            .expect("options properties");
        for key in [
            "strict",
            "using",
            "model",
            "limit",
            "min_score",
            "depth",
            "temperature",
            "seed",
            "cache",
            "nocache",
        ] {
            assert!(
                options.contains_key(key),
                "missing option {key} in {options:?}"
            );
        }
    }

    #[test]
    fn embedded_dispatch_reaches_every_advertised_tool() {
        let server = make_server();
        let mut tool_names: Vec<&str> = tools::all_tools().into_iter().map(|t| t.name).collect();
        tool_names.push(crate::runtime::ai::mcp_ask_tool::TOOL_NAME);
        for tool_name in tool_names {
            let parsed = call_tool_args(&server, tool_name, JsonValue::Object(Map::new()));
            let text = tool_result_text(&parsed);
            assert!(
                !text.contains("unknown tool") && !text.contains("denied by policy"),
                "embedded tool {tool_name} did not reach its dispatch arm: {text}"
            );
        }
    }

    #[test]
    fn tools_call_reddb_ask_uses_typed_argument_parser() {
        let srv = make_server();
        let parsed = call_tool_args(
            &srv,
            "reddb.ask",
            parse_json(r#"{"question":"what cites this?","options":{"tempurature":0.2}}"#),
        );
        assert_eq!(parsed["result"]["isError"].as_bool(), Some(true));
        let text = tool_result_text(&parsed);
        assert!(text.contains("options.tempurature"), "text: {text}");
    }

    fn call_type_of(srv: &mut McpServer, arguments: &str) -> JsonValue {
        let request = parse_json(&format!(
            r#"{{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{{"name":"reddb_type_of","arguments":{arguments}}}}}"#
        ));
        parse_json(&srv.handle_message(&request).expect("response"))["result"].clone()
    }

    fn type_of_result_json(result: &JsonValue) -> JsonValue {
        assert_ne!(
            result.get("isError").and_then(JsonValue::as_bool),
            Some(true),
            "tool returned an error: {result:?}"
        );
        let text = result["content"]
            .as_array()
            .and_then(|c| c.first())
            .and_then(|i| i.get("text"))
            .and_then(JsonValue::as_str)
            .expect("result text");
        parse_json(text)
    }

    #[test]
    fn tools_list_includes_reddb_type_of() {
        assert!(list_tool_names(&make_server())
            .iter()
            .any(|n| n == "reddb_type_of"));
    }

    #[test]
    fn tools_call_type_of_resolves_type_name_from_catalog() {
        let mut srv = make_server();
        let facts = type_of_result_json(&call_type_of(&mut srv, r#"{"type":"int"}"#));
        assert_eq!(
            facts.get("canonical_type").and_then(JsonValue::as_str),
            Some("INTEGER")
        );
        assert_eq!(
            facts.get("category").and_then(JsonValue::as_str),
            Some("Numeric")
        );
        let casts = facts["casts"].as_array().unwrap();
        assert!(casts.iter().any(
            |c| c.get("target").and_then(JsonValue::as_str) == Some("FLOAT")
                && c.get("context").and_then(JsonValue::as_str) == Some("implicit")
        ));
        let operators = facts["operators"].as_array().unwrap();
        assert!(operators
            .iter()
            .any(|o| o.get("symbol").and_then(JsonValue::as_str) == Some("+")));
    }

    #[test]
    fn tools_call_type_of_infers_type_from_literal_value() {
        let mut srv = make_server();
        let facts = type_of_result_json(&call_type_of(&mut srv, r#"{"value":true}"#));
        assert_eq!(
            facts.get("canonical_type").and_then(JsonValue::as_str),
            Some("BOOLEAN")
        );
    }

    #[test]
    fn tools_call_type_of_unknown_name_is_error() {
        let mut srv = make_server();
        let result = call_type_of(&mut srv, r#"{"type":"frobnicate"}"#);
        assert_eq!(
            result.get("isError").and_then(JsonValue::as_bool),
            Some(true)
        );
        let text = result["content"].as_array().unwrap()[0]["text"]
            .as_str()
            .expect("error text");
        assert!(text.contains("frobnicate"), "text: {text}");
    }

    #[test]
    fn tools_call_type_of_requires_an_argument() {
        let mut srv = make_server();
        let result = call_type_of(&mut srv, r#"{}"#);
        assert_eq!(
            result.get("isError").and_then(JsonValue::as_bool),
            Some(true)
        );
    }

    #[test]
    fn tools_call_reddb_ask_returns_canonical_citation_envelope() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = AskStub::start();
        let _api_base = EnvVarGuard::set(
            "REDDB_OLLAMA_API_BASE",
            &format!("http://{}/v1", stub.addr()),
        );
        let srv = make_server();
        run_sql(
            &srv,
            "CREATE TABLE travel (id INTEGER, passport TEXT, notes TEXT)",
        )
        .expect("ddl ok");
        run_sql(&srv, "INSERT INTO travel (id, passport, notes) VALUES (1, 'PT-002', 'incident FDD-12313 escalated')").expect("insert ok");

        let parsed = call_tool_args(
            &srv,
            "reddb.ask",
            parse_json(
                r#"{"question":"passport FDD-12313","options":{"strict":false,"using":"ollama","model":"mock-ask","limit":1,"min_score":0,"depth":0,"temperature":0,"seed":0,"cache":{"ttl":"5m"}}}"#,
            ),
        );
        assert_ne!(
            parsed["result"]["isError"].as_bool(),
            Some(true),
            "response: {parsed}"
        );
        let text = tool_result_text(&parsed);
        let envelope = parse_json(&text);
        assert_eq!(
            envelope.get("answer").and_then(JsonValue::as_str),
            Some("FDD-12313 escalated [^1].")
        );
        assert_eq!(
            envelope.get("provider").and_then(JsonValue::as_str),
            Some("ollama")
        );
        assert_eq!(
            envelope.get("model").and_then(JsonValue::as_str),
            Some("mock-ask")
        );
        assert_eq!(
            envelope.get("cache_hit").and_then(JsonValue::as_bool),
            Some(false)
        );
        let source = parse_json(
            envelope["sources_flat"].as_array().unwrap()[0]["payload"]
                .as_str()
                .unwrap(),
        );
        assert_eq!(
            source["payload"]["notes"].as_str(),
            Some("incident FDD-12313 escalated")
        );
        assert!(envelope
            .get("citations")
            .and_then(JsonValue::as_array)
            .is_some());
        assert!(envelope
            .get("validation")
            .and_then(JsonValue::as_object)
            .is_some());
        assert!(
            envelope.get("rows").is_none(),
            "ASK must not be row-wrapped: {text}"
        );
    }

    #[test]
    fn tool_query_without_params_keeps_legacy_path() {
        let out = run_sql(&make_server(), "SELECT 1 AS one").expect("query ok");
        assert!(out.contains("\"one\""), "expected 'one' column in {out}");
    }

    #[test]
    fn tool_query_binds_int_and_text_params() {
        let srv = make_server();
        run_sql(&srv, "CREATE TABLE mcpp (id INTEGER, name TEXT)").expect("ddl ok");
        run_sql(&srv, "INSERT INTO mcpp (id, name) VALUES (1, 'Alice')").expect("insert 1");
        run_sql(&srv, "INSERT INTO mcpp (id, name) VALUES (2, 'Bob')").expect("insert 2");
        let out = srv
            .tool_query(&parse_json(
                r#"{"sql":"SELECT * FROM mcpp WHERE id = $1 AND name = $2","params":[1,"Alice"]}"#,
            ))
            .expect("query with params ok");
        assert!(out.contains("Alice") && !out.contains("Bob"), "{out}");
    }

    #[test]
    fn tool_query_params_must_be_array() {
        let err = make_server()
            .tool_query(&parse_json(
                r#"{"sql":"SELECT 1","params":{"not":"array"}}"#,
            ))
            .expect_err("must reject non-array params");
        assert!(err.contains("array"), "got {err}");
    }

    #[test]
    fn tool_query_param_arity_mismatch_surfaces_error() {
        let srv = make_server();
        run_sql(&srv, "CREATE TABLE mcpa (id INTEGER)").expect("ddl ok");
        let err = srv
            .tool_query(&parse_json(
                r#"{"sql":"SELECT * FROM mcpa WHERE id = $1","params":[1,2]}"#,
            ))
            .expect_err("arity mismatch");
        assert!(
            err.contains("number of parameters") || err.contains("expects"),
            "got {err}"
        );
    }

    #[test]
    fn tool_query_vector_param_binds_into_search_similar() {
        let out = make_server().tool_query(&parse_json(
            r#"{"sql":"SEARCH SIMILAR $1 COLLECTION mcpv LIMIT 5","params":[[0.1,0.2,0.3]]}"#,
        ));
        if let Err(e) = out {
            assert!(
                !e.contains("placeholder") && !e.contains("Parameter"),
                "param did not bind: {e}"
            );
        }
    }

    #[test]
    fn tools_list_registers_rql_validate_and_explain() {
        let names = list_tool_names(&make_server());
        assert!(names.iter().any(|n| n == "reddb_rql_validate"), "{names:?}");
        assert!(names.iter().any(|n| n == "reddb_rql_explain"), "{names:?}");
    }

    #[test]
    fn tools_call_rql_validate_accepts_valid_query() {
        let parsed = call_tool_args(
            &make_server(),
            "reddb_rql_validate",
            crate::json!({ "rql": "SELECT * FROM users" }),
        );
        assert_ne!(parsed["result"]["isError"].as_bool(), Some(true));
        let envelope = parse_json(&tool_result_text(&parsed));
        assert_eq!(
            envelope.get("valid").and_then(JsonValue::as_bool),
            Some(true)
        );
        assert_eq!(
            envelope.get("statement").and_then(JsonValue::as_str),
            Some("Table")
        );
    }

    #[test]
    fn tools_call_rql_validate_reports_structured_error() {
        let parsed = call_tool_args(
            &make_server(),
            "reddb_rql_validate",
            crate::json!({ "rql": "SELECT * FROM" }),
        );
        let envelope = parse_json(&tool_result_text(&parsed));
        assert_eq!(
            envelope.get("valid").and_then(JsonValue::as_bool),
            Some(false)
        );
        let error = envelope.get("error").expect("structured error");
        assert!(error
            .get("message")
            .and_then(JsonValue::as_str)
            .is_some_and(|m| !m.is_empty()));
        assert!(error.get("line").and_then(JsonValue::as_f64).is_some());
        assert!(error
            .get("kind")
            .and_then(JsonValue::as_str)
            .is_some_and(|k| !k.is_empty()));
    }

    #[test]
    fn tools_call_rql_explain_returns_ast_and_plan() {
        let parsed = call_tool_args(
            &make_server(),
            "reddb_rql_explain",
            crate::json!({ "rql": "SELECT * FROM users WHERE id = 1" }),
        );
        let envelope = parse_json(&tool_result_text(&parsed));
        assert_eq!(envelope["validation"]["valid"].as_bool(), Some(true));
        assert!(envelope.get("ast").and_then(JsonValue::as_str).is_some());
        assert!(envelope
            .get("optimized_ast")
            .and_then(JsonValue::as_str)
            .is_some());
        assert!(envelope
            .get("applied_passes")
            .and_then(JsonValue::as_array)
            .is_some());
    }

    #[test]
    fn tools_call_rql_validate_missing_field_errors() {
        let parsed = call_tool_args(
            &make_server(),
            "reddb_rql_validate",
            JsonValue::Object(Map::new()),
        );
        assert_eq!(parsed["result"]["isError"].as_bool(), Some(true));
    }

    fn call_explain_connection(srv: &mut McpServer, uri: &str) -> JsonValue {
        let request = crate::json!({
            "jsonrpc": "2.0",
            "id": 31,
            "method": "tools/call",
            "params": crate::json!({
                "name": "reddb_explain_connection",
                "arguments": crate::json!({ "uri": uri }),
            }),
        });
        let parsed = parse_json(&srv.handle_message(&request).expect("response"));
        assert_ne!(
            parsed["result"]["isError"].as_bool(),
            Some(true),
            "tool returned error: {parsed:?}"
        );
        parse_json(&tool_result_text(&parsed))
    }

    #[test]
    fn tools_call_explain_connection_maps_supported_schemes() {
        let mut srv = make_server();
        for (uri, mode, transport, topology) in [
            ("memory://", "embedded", "memory", "ephemeral"),
            (
                "file:///tmp/reddb/data.rdb",
                "embedded",
                "filesystem",
                "persisted",
            ),
            ("red://db.example:5050", "remote", "redwire", "single"),
            ("reds://db.example", "remote", "redwire_tls", "single"),
            ("grpc://db.example", "remote", "grpc", "single"),
            ("http://db.example", "remote", "http", "single"),
            ("https://db.example", "remote", "https", "single"),
        ] {
            let envelope = call_explain_connection(&mut srv, uri);
            assert_eq!(envelope.get("uri").and_then(JsonValue::as_str), Some(uri));
            assert_eq!(
                envelope.get("mode").and_then(JsonValue::as_str),
                Some(mode),
                "{uri}: {envelope:?}"
            );
            assert_eq!(
                envelope.get("transport").and_then(JsonValue::as_str),
                Some(transport),
                "{uri}: {envelope:?}"
            );
            assert_eq!(
                envelope.get("topology").and_then(JsonValue::as_str),
                Some(topology),
                "{uri}: {envelope:?}"
            );
        }
        let cluster = call_explain_connection(&mut srv, "grpc://primary,replica?route=primary");
        assert_eq!(
            cluster.get("topology").and_then(JsonValue::as_str),
            Some("primary_replica")
        );
        assert_eq!(
            cluster.get("transport").and_then(JsonValue::as_str),
            Some("grpc")
        );
        assert_eq!(cluster["target"]["force_primary"].as_bool(), Some(true));
    }

    struct EnvVarGuard {
        name: &'static str,
        previous: Option<String>,
    }

    impl EnvVarGuard {
        fn set(name: &'static str, value: &str) -> Self {
            let previous = std::env::var(name).ok();
            std::env::set_var(name, value);
            Self { name, previous }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            if let Some(value) = self.previous.take() {
                std::env::set_var(self.name, value);
            } else {
                std::env::remove_var(self.name);
            }
        }
    }

    struct AskStub {
        addr: SocketAddr,
        _runtime: tokio::runtime::Runtime,
    }

    impl AskStub {
        fn start() -> Self {
            use axum::{body::Bytes, extract::State, http::Uri, routing::post, Router};

            async fn reply(
                State(planned): State<Arc<AtomicBool>>,
                uri: Uri,
                _body: Bytes,
            ) -> ([(&'static str, &'static str); 1], &'static str) {
                let body = if uri.path().ends_with("/embeddings") {
                    r#"{"model":"mock-embedding","data":[{"index":0,"embedding":[1,0,0]}],"usage":{"prompt_tokens":3,"total_tokens":3}}"#
                } else if !planned.swap(true, Ordering::Relaxed) {
                    r#"{"model":"mock-ask","choices":[{"message":{"role":"assistant","content":"{\"intent\":\"factual\",\"query\":\"SELECT notes FROM travel WHERE id = 1\"}"},"finish_reason":"stop"}]}"#
                } else {
                    r#"{"model":"mock-ask","choices":[{"message":{"role":"assistant","content":"FDD-12313 escalated [^1]."},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}"#
                };
                ([("content-type", "application/json")], body)
            }

            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let listener = runtime
                .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let app = Router::new()
                .fallback(post(reply))
                .with_state(Arc::new(AtomicBool::new(false)));
            runtime.spawn(async move { axum::serve(listener, app).await.unwrap() });
            Self {
                addr,
                _runtime: runtime,
            }
        }

        fn addr(&self) -> SocketAddr {
            self.addr
        }
    }
}
