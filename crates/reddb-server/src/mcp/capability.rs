use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum McpCapability {
    #[default]
    ReadOnly,
    Write,
    Admin,
}

impl McpCapability {
    pub fn from_flags(allow_write: bool, allow_admin: bool) -> Self {
        if allow_admin {
            Self::Admin
        } else if allow_write {
            Self::Write
        } else {
            Self::ReadOnly
        }
    }

    pub fn permits(self, required: McpCapability) -> bool {
        self >= required
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read-only",
            Self::Write => "write",
            Self::Admin => "admin",
        }
    }

    fn enabling_flag(self) -> &'static str {
        match self {
            Self::ReadOnly => "(no flag needed)",
            Self::Write => "--allow-write",
            Self::Admin => "--allow-admin",
        }
    }
}

impl fmt::Display for McpCapability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub fn tool_capability(tool_name: &str) -> McpCapability {
    match tool_name {
        "reddb_query"
        | "reddb.ask"
        | "reddb_collections"
        | "reddb_catalog"
        | "reddb_describe_collection"
        | "reddb_find_field"
        | "reddb_kv_get"
        | "reddb_config_get"
        | "reddb_search_vector"
        | "reddb_search_text"
        | "reddb_health"
        | "reddb_graph_traverse"
        | "reddb_graph_shortest_path"
        | "reddb_graph_centrality"
        | "reddb_graph_community"
        | "reddb_graph_components"
        | "reddb_graph_cycles"
        | "reddb_graph_clustering"
        | "reddb_scan"
        | "reddb_rql_validate"
        | "reddb_rql_explain"
        | "reddb_type_of"
        | "reddb_explain_connection"
        | "reddb_vcs_status"
        | "reddb_vcs_branches" => McpCapability::ReadOnly,

        "reddb_insert_row"
        | "reddb_insert_node"
        | "reddb_insert_edge"
        | "reddb_insert_vector"
        | "reddb_insert_document"
        | "reddb_kv_set"
        | "reddb_kv_invalidate_tags"
        | "reddb_config_put"
        | "reddb_delete"
        | "reddb_update"
        | "reddb_create_collection"
        | "reddb_drop_collection"
        | "reddb_vcs_branch_create"
        | "reddb_vcs_checkout"
        | "reddb_vcs_checkpoint"
        | "reddb_vcs_merge" => McpCapability::Write,

        "reddb_config_resolve"
        | "reddb_vault_get"
        | "reddb_vault_put"
        | "reddb_vault_reveal"
        | "reddb_vault_unseal"
        | "reddb_auth_bootstrap"
        | "reddb_auth_create_user"
        | "reddb_auth_login"
        | "reddb_auth_create_api_key"
        | "reddb_auth_list_users" => McpCapability::Admin,

        _ => McpCapability::Admin,
    }
}

pub fn statement_capability(sql: &str) -> McpCapability {
    let trimmed = strip_leading_noise(sql);
    if trimmed.is_empty() {
        return McpCapability::Write;
    }

    let upper: String = trimmed
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || c.is_whitespace())
        .collect::<String>()
        .to_ascii_uppercase();
    let mut words = upper.split_whitespace();
    let first = words.next().unwrap_or("");
    let second = words.next().unwrap_or("");

    if matches!(first, "VAULT" | "GRANT" | "REVOKE")
        || matches!(second, "VAULT" | "SECRET" | "SECRETS" | "USER" | "POLICY")
        || (first == "SHOW" && matches!(second, "SECRET" | "SECRETS" | "POLICIES" | "USERS"))
        || (first == "CONFIG" && second == "RESOLVE")
        || (first == "RESOLVE" && second == "CONFIG")
    {
        return McpCapability::Admin;
    }

    let single_stmt = trimmed
        .trim_end()
        .strip_suffix(';')
        .unwrap_or(trimmed)
        .trim_end();
    if let Ok(parsed) = reddb_rql::parser::parse(single_stmt) {
        return query_expr_capability(&parsed.query);
    }

    match reddb_rql::modes::detect_mode(single_stmt) {
        reddb_rql::modes::QueryMode::Gremlin
            if reddb_rql::modes::GremlinParser::parse(single_stmt).is_ok() =>
        {
            return McpCapability::ReadOnly;
        }
        reddb_rql::modes::QueryMode::Sparql
            if reddb_rql::modes::SparqlParser::parse(single_stmt).is_ok() =>
        {
            return McpCapability::ReadOnly;
        }
        _ => {}
    }

    if !single_stmt.contains(';') {
        match first {
            "SHOW" | "DESCRIBE" | "DESC" | "LIST" | "GET" | "HISTORY" => {
                return McpCapability::ReadOnly;
            }
            "KV" if matches!(second, "GET" | "LIST") => {
                return McpCapability::ReadOnly;
            }
            _ => {}
        }
    }

    McpCapability::Write
}

fn query_expr_capability(expr: &reddb_rql::ast::QueryExpr) -> McpCapability {
    use reddb_rql::ast::{
        ConfigCommand, KvCommand, ProbabilisticCommand, QueryExpr, QueueCommand, TreeCommand,
    };
    use reddb_rql::stored_function::FunctionCommand;
    use reddb_types::catalog::CollectionModel;

    match expr {
        QueryExpr::Table(_)
        | QueryExpr::Graph(_)
        | QueryExpr::Join(_)
        | QueryExpr::Path(_)
        | QueryExpr::Vector(_)
        | QueryExpr::Hybrid(_)
        | QueryExpr::GraphCommand(_)
        | QueryExpr::SearchCommand(_)
        | QueryExpr::Ask(_)
        | QueryExpr::QueueSelect(_)
        | QueryExpr::ShowConfig { .. }
        | QueryExpr::ShowTenant
        | QueryExpr::ExplainAlter(_)
        | QueryExpr::ExplainMigration(_)
        | QueryExpr::EventsBackfillStatus { .. }
        | QueryExpr::RankOf(_)
        | QueryExpr::ApproxRankOf(_)
        | QueryExpr::RankRange(_) => McpCapability::ReadOnly,

        QueryExpr::Explain(explain) => {
            if query_expr_capability(&explain.inner) == McpCapability::Admin {
                McpCapability::Admin
            } else {
                McpCapability::ReadOnly
            }
        }

        QueryExpr::Function(cmd) => match cmd.as_ref() {
            FunctionCommand::Show { .. } => McpCapability::ReadOnly,
            FunctionCommand::Create { .. }
            | FunctionCommand::Drop { .. }
            | FunctionCommand::Call { .. } => McpCapability::Write,
        },

        QueryExpr::ProbabilisticCommand(cmd) => match cmd {
            ProbabilisticCommand::HllCount { .. }
            | ProbabilisticCommand::HllInfo { .. }
            | ProbabilisticCommand::SketchCount { .. }
            | ProbabilisticCommand::SketchInfo { .. }
            | ProbabilisticCommand::FilterCheck { .. }
            | ProbabilisticCommand::FilterCount { .. }
            | ProbabilisticCommand::FilterInfo { .. } => McpCapability::ReadOnly,
            ProbabilisticCommand::CreateHll { .. }
            | ProbabilisticCommand::HllAdd { .. }
            | ProbabilisticCommand::HllMerge { .. }
            | ProbabilisticCommand::DropHll { .. }
            | ProbabilisticCommand::CreateSketch { .. }
            | ProbabilisticCommand::SketchAdd { .. }
            | ProbabilisticCommand::SketchMerge { .. }
            | ProbabilisticCommand::DropSketch { .. }
            | ProbabilisticCommand::CreateFilter { .. }
            | ProbabilisticCommand::FilterAdd { .. }
            | ProbabilisticCommand::FilterDelete { .. }
            | ProbabilisticCommand::DropFilter { .. } => McpCapability::Write,
        },

        QueryExpr::QueueCommand(cmd) => match cmd {
            QueueCommand::Peek { .. } | QueueCommand::Len { .. } | QueueCommand::Pending { .. } => {
                McpCapability::ReadOnly
            }
            QueueCommand::Push { .. }
            | QueueCommand::PushBatch { .. }
            | QueueCommand::Pop { .. }
            | QueueCommand::Purge { .. }
            | QueueCommand::GroupCreate { .. }
            | QueueCommand::GroupSeek { .. }
            | QueueCommand::GroupRead { .. }
            | QueueCommand::Claim { .. }
            | QueueCommand::Ack { .. }
            | QueueCommand::AckBatch { .. }
            | QueueCommand::Extend { .. }
            | QueueCommand::Nack { .. }
            | QueueCommand::Move { .. } => McpCapability::Write,
        },

        QueryExpr::KvCommand(cmd) => match cmd {
            KvCommand::Reveal { .. } => McpCapability::Admin,
            KvCommand::Get { model, .. }
            | KvCommand::List { model, .. }
            | KvCommand::Watch { model, .. } => {
                if *model == CollectionModel::VAULT {
                    McpCapability::Admin
                } else {
                    McpCapability::ReadOnly
                }
            }
            KvCommand::History { .. } => McpCapability::ReadOnly,
            KvCommand::Put { model, .. }
            | KvCommand::Delete { model, .. }
            | KvCommand::Incr { model, .. }
            | KvCommand::Cas { model, .. } => {
                if *model == CollectionModel::VAULT {
                    McpCapability::Admin
                } else {
                    McpCapability::Write
                }
            }
            KvCommand::Rotate { .. }
            | KvCommand::Purge { .. }
            | KvCommand::InvalidateTags { .. } => McpCapability::Write,
        },

        QueryExpr::ConfigCommand(cmd) => match cmd {
            ConfigCommand::Resolve { .. } => McpCapability::Admin,
            ConfigCommand::Get { .. }
            | ConfigCommand::History { .. }
            | ConfigCommand::List { .. }
            | ConfigCommand::Watch { .. } => McpCapability::ReadOnly,
            ConfigCommand::Put { .. }
            | ConfigCommand::Rotate { .. }
            | ConfigCommand::Delete { .. }
            | ConfigCommand::InvalidVolatileOperation { .. } => McpCapability::Write,
        },

        QueryExpr::TreeCommand(cmd) => match cmd {
            TreeCommand::Validate { .. } | TreeCommand::Rebalance { dry_run: true, .. } => {
                McpCapability::ReadOnly
            }
            TreeCommand::Insert { .. }
            | TreeCommand::Move { .. }
            | TreeCommand::Delete { .. }
            | TreeCommand::Rebalance { dry_run: false, .. } => McpCapability::Write,
        },

        QueryExpr::SetSecret { .. }
        | QueryExpr::DeleteSecret { .. }
        | QueryExpr::ShowSecrets { .. }
        | QueryExpr::CreatePolicy(_)
        | QueryExpr::DropPolicy(_)
        | QueryExpr::Grant(_)
        | QueryExpr::Revoke(_)
        | QueryExpr::AlterUser(_)
        | QueryExpr::CreateUser(_)
        | QueryExpr::CreateIamPolicy { .. }
        | QueryExpr::DropIamPolicy { .. }
        | QueryExpr::AttachPolicy { .. }
        | QueryExpr::DetachPolicy { .. }
        | QueryExpr::ShowPolicies { .. }
        | QueryExpr::ShowEffectivePermissions { .. }
        | QueryExpr::SimulatePolicy { .. }
        | QueryExpr::LintPolicy { .. }
        | QueryExpr::MigratePolicyMode { .. } => McpCapability::Admin,

        QueryExpr::Insert(_)
        | QueryExpr::Update(_)
        | QueryExpr::Delete(_)
        | QueryExpr::CreateTable(_)
        | QueryExpr::CreateCollection(_)
        | QueryExpr::CreateVector(_)
        | QueryExpr::DropTable(_)
        | QueryExpr::DropGraph(_)
        | QueryExpr::DropVector(_)
        | QueryExpr::DropDocument(_)
        | QueryExpr::DropKv(_)
        | QueryExpr::DropCollection(_)
        | QueryExpr::Truncate(_)
        | QueryExpr::AlterTable(_)
        | QueryExpr::CreateVcsRef(_)
        | QueryExpr::DropVcsRef(_)
        | QueryExpr::ForkStore(_)
        | QueryExpr::PromoteFork(_)
        | QueryExpr::DropFork(_)
        | QueryExpr::CreateIndex(_)
        | QueryExpr::DropIndex(_)
        | QueryExpr::CreateTimeSeries(_)
        | QueryExpr::CreateMetric(_)
        | QueryExpr::AlterMetric(_)
        | QueryExpr::CreateSlo(_)
        | QueryExpr::DropTimeSeries(_)
        | QueryExpr::CreateQueue(_)
        | QueryExpr::AlterQueue(_)
        | QueryExpr::DropQueue(_)
        | QueryExpr::CreateTree(_)
        | QueryExpr::DropTree(_)
        | QueryExpr::SetConfig { .. }
        | QueryExpr::Scrub { .. }
        | QueryExpr::SetKv { .. }
        | QueryExpr::DeleteKv { .. }
        | QueryExpr::SetTenant(_)
        | QueryExpr::CreateMigration(_)
        | QueryExpr::ApplyMigration(_)
        | QueryExpr::RollbackMigration(_)
        | QueryExpr::EventsBackfill(_)
        | QueryExpr::TransactionControl(_)
        | QueryExpr::MaintenanceCommand(_)
        | QueryExpr::VcsCommand(_)
        | QueryExpr::CreateSchema(_)
        | QueryExpr::DropSchema(_)
        | QueryExpr::CreateSequence(_)
        | QueryExpr::DropSequence(_)
        | QueryExpr::CopyFrom(_)
        | QueryExpr::CreateView(_)
        | QueryExpr::DropView(_)
        | QueryExpr::RefreshMaterializedView(_)
        | QueryExpr::CreateServer(_)
        | QueryExpr::DropServer(_)
        | QueryExpr::CreateForeignTable(_)
        | QueryExpr::DropForeignTable(_) => McpCapability::Write,
    }
}

fn strip_leading_noise(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    loop {
        if let Some(after) = rest.strip_prefix("--") {
            rest = after
                .split_once('\n')
                .map(|(_, tail)| tail)
                .unwrap_or("")
                .trim_start();
            continue;
        }
        if let Some(after) = rest.strip_prefix("/*") {
            rest = match after.find("*/") {
                Some(end) => after[end + 2..].trim_start(),
                None => return "",
            };
            continue;
        }
        break;
    }
    rest
}

pub fn refusal(subject: &str, granted: McpCapability, required: McpCapability) -> String {
    format!(
        "{subject} requires the `{required}` capability but this MCP session is `{granted}`. \
         Restart the server with `{}` to enable it.",
        required.enabling_flag()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_session_is_read_only() {
        assert_eq!(McpCapability::default(), McpCapability::ReadOnly);
        assert_eq!(
            McpCapability::from_flags(false, false),
            McpCapability::ReadOnly
        );
        assert_eq!(McpCapability::from_flags(true, false), McpCapability::Write);
        assert_eq!(McpCapability::from_flags(false, true), McpCapability::Admin);
        assert_eq!(McpCapability::from_flags(true, true), McpCapability::Admin);
    }

    #[test]
    fn levels_are_ordered_and_inclusive() {
        assert!(McpCapability::Admin.permits(McpCapability::Write));
        assert!(McpCapability::Write.permits(McpCapability::ReadOnly));
        assert!(!McpCapability::ReadOnly.permits(McpCapability::Write));
        assert!(!McpCapability::Write.permits(McpCapability::Admin));
    }

    #[test]
    fn destructive_and_credential_tools_are_not_read_only() {
        for tool in [
            "reddb_drop_collection",
            "reddb_delete",
            "reddb_update",
            "reddb_create_collection",
        ] {
            assert_eq!(tool_capability(tool), McpCapability::Write, "{tool}");
        }
        for tool in [
            "reddb_vault_reveal",
            "reddb_vault_unseal",
            "reddb_vault_get",
            "reddb_auth_bootstrap",
            "reddb_auth_create_api_key",
        ] {
            assert_eq!(tool_capability(tool), McpCapability::Admin, "{tool}");
        }
    }

    #[test]
    fn both_reveal_forms_require_the_admin_surface() {
        for sql in [
            "VAULT REVEAL app.token",
            "REVEAL VAULT app.token",
            "UNSEAL VAULT app.token",
            "VAULT UNSEAL app.token",
        ] {
            assert_eq!(statement_capability(sql), McpCapability::Admin, "{sql}");
        }
    }

    #[test]
    fn unknown_tools_default_to_admin() {
        assert_eq!(tool_capability("reddb_future_tool"), McpCapability::Admin);
    }

    #[test]
    fn statement_classification_follows_the_statement_not_the_tool() {
        assert_eq!(
            statement_capability("SELECT * FROM users"),
            McpCapability::ReadOnly
        );
        assert_eq!(
            statement_capability("  \n  select 1"),
            McpCapability::ReadOnly
        );
        for sql in [
            "DROP TABLE users",
            "DELETE FROM users",
            "INSERT INTO users VALUES (1)",
            "UPDATE users SET a = 1",
        ] {
            assert_eq!(statement_capability(sql), McpCapability::Write, "{sql}");
        }
        for sql in [
            "SET SECRET red.secret.ai.openai = 'x'",
            "CREATE USER bob PASSWORD 'x'",
            "GRANT SELECT ON t TO bob",
            "SHOW SECRETS",
        ] {
            assert_eq!(statement_capability(sql), McpCapability::Admin, "{sql}");
        }
    }

    #[test]
    fn leading_comments_do_not_hide_the_verb() {
        assert_eq!(
            statement_capability("-- SELECT harmless\nDROP TABLE t"),
            McpCapability::Write
        );
    }

    #[test]
    fn kv_reads_and_writes_are_separated() {
        assert_eq!(statement_capability("KV GET c.k"), McpCapability::ReadOnly);
        assert_eq!(
            statement_capability("KV PUT c.k = 'v'"),
            McpCapability::Write
        );
    }

    #[test]
    fn config_resolve_requires_admin_capability() {
        assert_eq!(
            tool_capability("reddb_config_resolve"),
            McpCapability::Admin
        );
        assert_eq!(
            statement_capability("CONFIG RESOLVE app.token"),
            McpCapability::Admin
        );
        assert_eq!(
            statement_capability("RESOLVE CONFIG app.token"),
            McpCapability::Admin
        );
    }

    #[test]
    fn block_comments_and_stacked_statements_cannot_bypass_read_only() {
        assert_eq!(
            statement_capability("/* SELECT 1 */ DROP TABLE t"),
            McpCapability::Write
        );
        assert_eq!(
            statement_capability("/* a */ -- SELECT\n/* b */ DELETE FROM t"),
            McpCapability::Write
        );
        assert_eq!(
            statement_capability("/* unclosed SELECT 1"),
            McpCapability::Write
        );
        assert_eq!(
            statement_capability("SELECT 1; DROP TABLE users"),
            McpCapability::Write
        );
        assert_eq!(statement_capability("SELECT 1;"), McpCapability::ReadOnly);
    }

    #[test]
    fn multi_model_read_queries_are_allowed_in_read_only() {
        for sql in [
            "MATCH (n:Person) RETURN n",
            "SEARCH SIMILAR [0.1, 0.2, 0.3] COLLECTION docs LIMIT 5",
            "ASK 'who owns this?'",
            "PATH FROM host('192.168.1.1') TO host('10.0.0.1') VIA [:AUTH_ACCESS]",
            "GRAPH SHORTEST_PATH FROM 'alice' TO 'charlie' ALGORITHM dijkstra",
            "g.V().has('name', 'alice').out('knows')",
        ] {
            assert_eq!(statement_capability(sql), McpCapability::ReadOnly, "{sql}");
        }
    }
}
