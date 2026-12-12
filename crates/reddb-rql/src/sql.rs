use crate::ast::{
    AlterMetricQuery, AlterQueueQuery, AlterTableQuery, AlterUserStmt, ApplyMigrationQuery,
    AskQuery, BinOp, CompareOp, ConfigCommand, CopyFormat, CopyFromQuery, CreateCollectionQuery,
    CreateForeignTableQuery, CreateIndexQuery, CreateMetricQuery, CreateMigrationQuery,
    CreatePolicyQuery, CreateQueueQuery, CreateSchemaQuery, CreateSequenceQuery, CreateServerQuery,
    CreateSloQuery, CreateTableQuery, CreateTimeSeriesQuery, CreateTreeQuery, CreateUserStmt,
    CreateVcsRefQuery, CreateVectorQuery, CreateViewQuery, DeleteQuery, DropCollectionQuery,
    DropDocumentQuery, DropForeignTableQuery, DropForkQuery, DropGraphQuery, DropIndexQuery,
    DropKvQuery, DropPolicyQuery, DropQueueQuery, DropSchemaQuery, DropSequenceQuery,
    DropServerQuery, DropTableQuery, DropTimeSeriesQuery, DropTreeQuery, DropVcsRefQuery,
    DropVectorQuery, DropViewQuery, EventsBackfillQuery, ExplainAlterQuery, ExplainMigrationQuery,
    ExplainQuery, Expr, FieldRef, Filter, ForeignColumnDef, ForkStoreQuery, GrantStmt,
    GraphCommand, GraphQuery, HybridQuery, InsertQuery, IsolationLevel, JoinQuery, KvCommand,
    MaintenanceCommand, PathQuery, PolicyAction, ProbabilisticCommand, PromoteForkQuery, QueryExpr,
    QueueCommand, QueueSelectQuery, RankOfQuery, RankRangeQuery, RefreshMaterializedViewQuery,
    RevokeStmt, RollbackMigrationQuery, SearchCommand, TableQuery, TreeCommand, TruncateQuery,
    TxnControl, UpdateQuery, VcsCommand, VcsConflictResolution, VcsRefKind, VcsResetMode,
    VectorQuery,
};
use crate::lexer::Token;
use crate::parser::{ParseError, Parser};
use crate::sql_lowering::filter_to_expr;
use reddb_types::catalog::CollectionModel;
use reddb_types::types::Value;

/// Canonical SQL frontend command surface.
///
/// This is the single entrypoint for SQL/RQL-style commands before they are
/// lowered into the broader multi-backend `QueryExpr` space.
#[derive(Debug, Clone)]
pub enum SqlStatement {
    Query(SqlQuery),
    Mutation(SqlMutation),
    Schema(SqlSchemaCommand),
    Admin(SqlAdminCommand),
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum FrontendStatement {
    Function(crate::stored_function::FunctionCommand),
    Sql(SqlStatement),
    Graph(GraphQuery),
    GraphCommand(GraphCommand),
    Path(PathQuery),
    Vector(VectorQuery),
    Hybrid(HybridQuery),
    Search(SearchCommand),
    Ask(AskQuery),
    QueueSelect(QueueSelectQuery),
    QueueCommand(QueueCommand),
    EventsBackfill(EventsBackfillQuery),
    EventsBackfillStatus { collection: String },
    TreeCommand(TreeCommand),
    ProbabilisticCommand(ProbabilisticCommand),
    KvCommand(KvCommand),
    ConfigCommand(ConfigCommand),
    Ranking(QueryExpr),
    Explain(ExplainQuery),
}

#[derive(Debug, Clone)]
pub enum SqlCommand {
    Select(TableQuery),
    Join(JoinQuery),
    Insert(InsertQuery),
    Update(UpdateQuery),
    Delete(DeleteQuery),
    ExplainAlter(ExplainAlterQuery),
    CreateTable(CreateTableQuery),
    CreateCollection(CreateCollectionQuery),
    CreateVector(CreateVectorQuery),
    DropTable(DropTableQuery),
    DropGraph(DropGraphQuery),
    DropVector(DropVectorQuery),
    DropDocument(DropDocumentQuery),
    DropKv(DropKvQuery),
    DropCollection(DropCollectionQuery),
    Truncate(TruncateQuery),
    AlterTable(AlterTableQuery),
    CreateVcsRef(CreateVcsRefQuery),
    DropVcsRef(DropVcsRefQuery),
    CreateIndex(CreateIndexQuery),
    DropIndex(DropIndexQuery),
    CreateTimeSeries(CreateTimeSeriesQuery),
    CreateMetric(CreateMetricQuery),
    AlterMetric(AlterMetricQuery),
    CreateSlo(CreateSloQuery),
    DropTimeSeries(DropTimeSeriesQuery),
    CreateQueue(CreateQueueQuery),
    AlterQueue(AlterQueueQuery),
    DropQueue(DropQueueQuery),
    CreateTree(CreateTreeQuery),
    DropTree(DropTreeQuery),
    Probabilistic(ProbabilisticCommand),
    SetConfig {
        key: String,
        value: Value,
    },
    ShowConfig {
        prefix: Option<String>,
        as_json: bool,
    },
    Scrub {
        background: bool,
        budget: Option<u64>,
    },
    SetSecret {
        key: String,
        value: Value,
    },
    DeleteSecret {
        key: String,
    },
    ShowSecrets {
        prefix: Option<String>,
    },
    SetKv {
        key: String,
        value: Value,
    },
    DeleteKv {
        key: String,
    },
    SetTenant(Option<String>),
    ShowTenant,
    TransactionControl(TxnControl),
    Maintenance(MaintenanceCommand),
    Vcs(VcsCommand),
    ForkStore(ForkStoreQuery),
    PromoteFork(PromoteForkQuery),
    DropFork(DropForkQuery),
    CreateSchema(CreateSchemaQuery),
    DropSchema(DropSchemaQuery),
    CreateSequence(CreateSequenceQuery),
    DropSequence(DropSequenceQuery),
    CopyFrom(CopyFromQuery),
    CreateView(CreateViewQuery),
    DropView(DropViewQuery),
    RefreshMaterializedView(RefreshMaterializedViewQuery),
    CreatePolicy(CreatePolicyQuery),
    DropPolicy(DropPolicyQuery),
    CreateServer(CreateServerQuery),
    DropServer(DropServerQuery),
    CreateForeignTable(CreateForeignTableQuery),
    DropForeignTable(DropForeignTableQuery),
    /// `GRANT … ON … TO …`
    Grant(GrantStmt),
    /// `REVOKE … ON … FROM …`
    Revoke(RevokeStmt),
    /// `ALTER USER name <attrs>`
    AlterUser(AlterUserStmt),
    /// `CREATE USER name PASSWORD '...' [ROLE read|write|admin]`
    CreateUser(CreateUserStmt),
    /// IAM policy DDL (CREATE POLICY '...' AS '...', DROP POLICY '...',
    /// ATTACH/DETACH POLICY, SHOW POLICIES, SIMULATE, SHOW EFFECTIVE
    /// PERMISSIONS). Stored as a pre-built QueryExpr so the dispatcher
    /// can route the multitude of shapes through a single arm.
    IamPolicy(QueryExpr),
    CreateMigration(CreateMigrationQuery),
    ApplyMigration(ApplyMigrationQuery),
    RollbackMigration(RollbackMigrationQuery),
    ExplainMigration(ExplainMigrationQuery),
}

/// Issue #789 — Analytics v0 non-goal map for `CREATE …` forms.
///
/// PRD #782 ringfences Analytics v0 around a metric-centric catalog and
/// explicitly excludes generic analytics objects, a separate event
/// storage model, cohorts, funnels, SLA contracts, and adapter surfaces.
/// When the parser sees one of these idents in the `CREATE` head, return
/// a stable v0-scoped rejection message; otherwise return `None` and let
/// the regular CREATE fallback handle the token.
fn analytics_v0_non_goal_create(token: &Token) -> Option<String> {
    let ident = match token {
        Token::Ident(s) => s,
        _ => return None,
    };
    let upper = ident.to_ascii_uppercase();
    let message = match upper.as_str() {
        "ANALYTICS" => {
            "CREATE ANALYTICS is not supported in Analytics v0 — \
             use CREATE METRIC <dotted.path> for the metric-centric \
             catalog (PRD #782 non-goal)"
        }
        "EVENT" => {
            "CREATE EVENT is not supported in Analytics v0 — \
             event-shaped data lives in ordinary TABLE/DOCUMENT \
             collections, not a new storage model (PRD #782 non-goal)"
        }
        "COHORT" => {
            "CREATE COHORT is not supported in Analytics v0 — \
             cohort surfaces are deferred (PRD #782 non-goal)"
        }
        "FUNNEL" => {
            "CREATE FUNNEL is not supported in Analytics v0 — \
             funnel surfaces are deferred (PRD #782 non-goal)"
        }
        "SLA" => {
            "CREATE SLA is not supported in Analytics v0 — \
             SLA/legal/commercial contract modeling is post-MVP \
             (PRD #782 non-goal)"
        }
        "ADAPTER" => {
            "CREATE ADAPTER is not supported in Analytics v0 — \
             Prometheus/Grafana/Snowplow/Google Analytics adapters \
             are deferred (PRD #782 non-goal)"
        }
        _ => return None,
    };
    Some(message.to_string())
}

fn collection_model_filter(model: &str) -> Filter {
    Filter::Compare {
        field: FieldRef::column("", "model"),
        op: CompareOp::Eq,
        value: Value::Text(model.to_string().into()),
    }
}

fn add_table_filter(query: &mut TableQuery, filter: Filter) {
    let combined = match query.filter.take() {
        Some(existing) => existing.and(filter),
        None => filter,
    };
    query.where_expr = Some(filter_to_expr(&combined));
    query.filter = Some(combined);
}

fn append_table_filter_and_expr(query: &mut TableQuery, filter: Filter) {
    let expr = filter_to_expr(&filter);
    query.where_expr = Some(match query.where_expr.take() {
        Some(existing) => Expr::binop(BinOp::And, existing, expr),
        None => expr,
    });
    query.filter = Some(match query.filter.take() {
        Some(existing) => existing.and(filter),
        None => filter,
    });
}

fn filtered_catalog_table(table: &str, column: &str, value: String) -> TableQuery {
    let mut query = TableQuery::new(table);
    query.filter = Some(Filter::compare(
        FieldRef::column("", column),
        CompareOp::Eq,
        Value::text(value),
    ));
    query
}

fn parse_show_collections_by_model(
    parser: &mut Parser<'_>,
    model: &str,
) -> Result<TableQuery, ParseError> {
    let mut query = TableQuery::new("red.collections");
    parser.parse_table_clauses(&mut query)?;
    add_table_filter(&mut query, collection_model_filter(model));
    Ok(query)
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum SqlQuery {
    Select(TableQuery),
    Join(JoinQuery),
}

#[derive(Debug, Clone)]
pub enum SqlMutation {
    Insert(InsertQuery),
    Update(UpdateQuery),
    Delete(DeleteQuery),
}

#[derive(Debug, Clone)]
pub enum SqlSchemaCommand {
    ExplainAlter(ExplainAlterQuery),
    CreateTable(CreateTableQuery),
    CreateCollection(CreateCollectionQuery),
    CreateVector(CreateVectorQuery),
    DropTable(DropTableQuery),
    DropGraph(DropGraphQuery),
    DropVector(DropVectorQuery),
    DropDocument(DropDocumentQuery),
    DropKv(DropKvQuery),
    DropCollection(DropCollectionQuery),
    Truncate(TruncateQuery),
    AlterTable(AlterTableQuery),
    CreateVcsRef(CreateVcsRefQuery),
    DropVcsRef(DropVcsRefQuery),
    CreateIndex(CreateIndexQuery),
    DropIndex(DropIndexQuery),
    CreateTimeSeries(CreateTimeSeriesQuery),
    CreateMetric(CreateMetricQuery),
    AlterMetric(AlterMetricQuery),
    CreateSlo(CreateSloQuery),
    DropTimeSeries(DropTimeSeriesQuery),
    CreateQueue(CreateQueueQuery),
    AlterQueue(AlterQueueQuery),
    DropQueue(DropQueueQuery),
    CreateTree(CreateTreeQuery),
    DropTree(DropTreeQuery),
    Probabilistic(ProbabilisticCommand),
    CreateSchema(CreateSchemaQuery),
    DropSchema(DropSchemaQuery),
    CreateSequence(CreateSequenceQuery),
    DropSequence(DropSequenceQuery),
    CopyFrom(CopyFromQuery),
    CreateView(CreateViewQuery),
    DropView(DropViewQuery),
    RefreshMaterializedView(RefreshMaterializedViewQuery),
    CreatePolicy(CreatePolicyQuery),
    DropPolicy(DropPolicyQuery),
    CreateServer(CreateServerQuery),
    DropServer(DropServerQuery),
    CreateForeignTable(CreateForeignTableQuery),
    DropForeignTable(DropForeignTableQuery),
    CreateMigration(CreateMigrationQuery),
    ApplyMigration(ApplyMigrationQuery),
    RollbackMigration(RollbackMigrationQuery),
    ExplainMigration(ExplainMigrationQuery),
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum SqlAdminCommand {
    SetConfig {
        key: String,
        value: Value,
    },
    ShowConfig {
        prefix: Option<String>,
        as_json: bool,
    },
    Scrub {
        background: bool,
        budget: Option<u64>,
    },
    SetSecret {
        key: String,
        value: Value,
    },
    DeleteSecret {
        key: String,
    },
    ShowSecrets {
        prefix: Option<String>,
    },
    SetKv {
        key: String,
        value: Value,
    },
    DeleteKv {
        key: String,
    },
    SetTenant(Option<String>),
    ShowTenant,
    TransactionControl(TxnControl),
    Maintenance(MaintenanceCommand),
    Vcs(VcsCommand),
    Grant(GrantStmt),
    Revoke(RevokeStmt),
    AlterUser(AlterUserStmt),
    CreateUser(CreateUserStmt),
    IamPolicy(QueryExpr),
    ForkStore(ForkStoreQuery),
    PromoteFork(PromoteForkQuery),
    DropFork(DropForkQuery),
}

macro_rules! impl_sql_command_conversions {
    (
        tuple {
            $( $outer:ident :: $inner:ident :: $var:ident => $qvar:ident ),* $(,)?
        }
        struct_admin {
            $( $svar:ident { $( $field:ident ),* } ),* $(,)?
        }
    ) => {
        impl SqlStatement {
            pub fn into_command(self) -> SqlCommand {
                match self {
                    $( SqlStatement::$outer($inner::$var(v)) => SqlCommand::$var(v), )*
                    $( SqlStatement::Admin(SqlAdminCommand::$svar { $( $field ),* }) => SqlCommand::$svar { $( $field ),* }, )*
                    SqlStatement::Admin(SqlAdminCommand::ShowTenant) => SqlCommand::ShowTenant,
                    SqlStatement::Admin(SqlAdminCommand::IamPolicy(e)) => SqlCommand::IamPolicy(e),
                }
            }

            pub fn into_query_expr(self) -> QueryExpr {
                self.into_command().into_query_expr()
            }
        }

        impl SqlCommand {
            pub fn into_query_expr(self) -> QueryExpr {
                match self {
                    $( SqlCommand::$var(v) => QueryExpr::$qvar(v), )*
                    $( SqlCommand::$svar { $( $field ),* } => QueryExpr::$svar { $( $field ),* }, )*
                    SqlCommand::ShowTenant => QueryExpr::ShowTenant,
                    SqlCommand::IamPolicy(e) => e,
                }
            }

            pub fn into_statement(self) -> SqlStatement {
                match self {
                    $( SqlCommand::$var(v) => SqlStatement::$outer($inner::$var(v)), )*
                    $( SqlCommand::$svar { $( $field ),* } => SqlStatement::Admin(SqlAdminCommand::$svar { $( $field ),* }), )*
                    SqlCommand::ShowTenant => SqlStatement::Admin(SqlAdminCommand::ShowTenant),
                    SqlCommand::IamPolicy(e) => SqlStatement::Admin(SqlAdminCommand::IamPolicy(e)),
                }
            }
        }
    };
}

impl_sql_command_conversions! {
    tuple {
        Query::SqlQuery::Select => Table,
        Query::SqlQuery::Join => Join,
        Mutation::SqlMutation::Insert => Insert,
        Mutation::SqlMutation::Update => Update,
        Mutation::SqlMutation::Delete => Delete,
        Schema::SqlSchemaCommand::ExplainAlter => ExplainAlter,
        Schema::SqlSchemaCommand::CreateTable => CreateTable,
        Schema::SqlSchemaCommand::CreateCollection => CreateCollection,
        Schema::SqlSchemaCommand::CreateVector => CreateVector,
        Schema::SqlSchemaCommand::DropTable => DropTable,
        Schema::SqlSchemaCommand::DropGraph => DropGraph,
        Schema::SqlSchemaCommand::DropVector => DropVector,
        Schema::SqlSchemaCommand::DropDocument => DropDocument,
        Schema::SqlSchemaCommand::DropKv => DropKv,
        Schema::SqlSchemaCommand::DropCollection => DropCollection,
        Schema::SqlSchemaCommand::Truncate => Truncate,
        Schema::SqlSchemaCommand::AlterTable => AlterTable,
        Schema::SqlSchemaCommand::CreateVcsRef => CreateVcsRef,
        Schema::SqlSchemaCommand::DropVcsRef => DropVcsRef,
        Schema::SqlSchemaCommand::CreateIndex => CreateIndex,
        Schema::SqlSchemaCommand::DropIndex => DropIndex,
        Schema::SqlSchemaCommand::CreateTimeSeries => CreateTimeSeries,
        Schema::SqlSchemaCommand::CreateMetric => CreateMetric,
        Schema::SqlSchemaCommand::AlterMetric => AlterMetric,
        Schema::SqlSchemaCommand::CreateSlo => CreateSlo,
        Schema::SqlSchemaCommand::DropTimeSeries => DropTimeSeries,
        Schema::SqlSchemaCommand::CreateQueue => CreateQueue,
        Schema::SqlSchemaCommand::AlterQueue => AlterQueue,
        Schema::SqlSchemaCommand::DropQueue => DropQueue,
        Schema::SqlSchemaCommand::CreateTree => CreateTree,
        Schema::SqlSchemaCommand::DropTree => DropTree,
        Schema::SqlSchemaCommand::Probabilistic => ProbabilisticCommand,
        Schema::SqlSchemaCommand::CreateSchema => CreateSchema,
        Schema::SqlSchemaCommand::DropSchema => DropSchema,
        Schema::SqlSchemaCommand::CreateSequence => CreateSequence,
        Schema::SqlSchemaCommand::DropSequence => DropSequence,
        Schema::SqlSchemaCommand::CopyFrom => CopyFrom,
        Schema::SqlSchemaCommand::CreateView => CreateView,
        Schema::SqlSchemaCommand::DropView => DropView,
        Schema::SqlSchemaCommand::RefreshMaterializedView => RefreshMaterializedView,
        Schema::SqlSchemaCommand::CreatePolicy => CreatePolicy,
        Schema::SqlSchemaCommand::DropPolicy => DropPolicy,
        Schema::SqlSchemaCommand::CreateServer => CreateServer,
        Schema::SqlSchemaCommand::DropServer => DropServer,
        Schema::SqlSchemaCommand::CreateForeignTable => CreateForeignTable,
        Schema::SqlSchemaCommand::DropForeignTable => DropForeignTable,
        Schema::SqlSchemaCommand::CreateMigration => CreateMigration,
        Schema::SqlSchemaCommand::ApplyMigration => ApplyMigration,
        Schema::SqlSchemaCommand::RollbackMigration => RollbackMigration,
        Schema::SqlSchemaCommand::ExplainMigration => ExplainMigration,
        Admin::SqlAdminCommand::SetTenant => SetTenant,
        Admin::SqlAdminCommand::TransactionControl => TransactionControl,
        Admin::SqlAdminCommand::Maintenance => MaintenanceCommand,
        Admin::SqlAdminCommand::Vcs => VcsCommand,
        Admin::SqlAdminCommand::ForkStore => ForkStore,
        Admin::SqlAdminCommand::PromoteFork => PromoteFork,
        Admin::SqlAdminCommand::DropFork => DropFork,
        Admin::SqlAdminCommand::Grant => Grant,
        Admin::SqlAdminCommand::Revoke => Revoke,
        Admin::SqlAdminCommand::AlterUser => AlterUser,
        Admin::SqlAdminCommand::CreateUser => CreateUser,
    }
    struct_admin {
        SetConfig { key, value },
        ShowConfig { prefix, as_json },
        Scrub { background, budget },
        SetSecret { key, value },
        DeleteSecret { key },
        ShowSecrets { prefix },
        SetKv { key, value },
        DeleteKv { key },
    }
}

impl FrontendStatement {
    pub fn into_query_expr(self) -> QueryExpr {
        match self {
            FrontendStatement::Sql(statement) => statement.into_query_expr(),
            FrontendStatement::Graph(query) => QueryExpr::Graph(query),
            FrontendStatement::GraphCommand(command) => QueryExpr::GraphCommand(command),
            FrontendStatement::Path(query) => QueryExpr::Path(query),
            FrontendStatement::Vector(query) => QueryExpr::Vector(query),
            FrontendStatement::Hybrid(query) => QueryExpr::Hybrid(query),
            FrontendStatement::Search(command) => QueryExpr::SearchCommand(command),
            FrontendStatement::Ask(query) => QueryExpr::Ask(query),
            FrontendStatement::QueueSelect(query) => QueryExpr::QueueSelect(query),
            FrontendStatement::QueueCommand(command) => QueryExpr::QueueCommand(command),
            FrontendStatement::EventsBackfill(query) => QueryExpr::EventsBackfill(query),
            FrontendStatement::EventsBackfillStatus { collection } => {
                QueryExpr::EventsBackfillStatus { collection }
            }
            FrontendStatement::TreeCommand(command) => QueryExpr::TreeCommand(command),
            FrontendStatement::ProbabilisticCommand(command) => {
                QueryExpr::ProbabilisticCommand(command)
            }
            FrontendStatement::KvCommand(command) => QueryExpr::KvCommand(command),
            FrontendStatement::ConfigCommand(command) => QueryExpr::ConfigCommand(command),
            FrontendStatement::Ranking(expr) => expr,
            FrontendStatement::Function(command) => QueryExpr::Function(Box::new(command)),
            FrontendStatement::Explain(query) => QueryExpr::Explain(query),
        }
    }
}

pub fn parse_frontend(input: &str) -> Result<FrontendStatement, ParseError> {
    let mut parser = Parser::new(input)?;
    let statement = parser.parse_frontend_statement()?;
    if !parser.check(&Token::Eof) {
        return Err(ParseError::new(
            // F-05: `Token::Ident` / `Token::String` / `Token::JsonLiteral`
            // Display arms emit raw user bytes. Render via `{:?}` so
            // embedded CR/LF/NUL/quotes are escaped before the message
            // reaches downstream JSON / audit / log / gRPC sinks.
            format!("Unexpected token after query: {:?}", parser.current.token),
            parser.position(),
        ));
    }
    Ok(statement)
}

fn is_vcs_command_head(name: &str) -> bool {
    name.eq_ignore_ascii_case("CHECKPOINT")
        || name.eq_ignore_ascii_case("CHECKOUT")
        || name.eq_ignore_ascii_case("MERGE")
        || name.eq_ignore_ascii_case("CHERRY")
        || name.eq_ignore_ascii_case("REVERT")
    // NOTE: RESOLVE is intentionally excluded here — it is shared with the
    // config surface (`RESOLVE CONFIG …`). The VCS `RESOLVE CONFLICT` shape is
    // dispatched by a dedicated arm that peeks for the CONFLICT keyword.
}

fn is_sql_frontend_ident(name: &str) -> bool {
    is_vcs_command_head(name)
        || [
            "SHOW", "SCRUB", "RESET", "FORK", "PROMOTE", "DESCRIBE", "DESC", "GRANT", "REVOKE",
            "SIMULATE", "LINT", "MIGRATE", "APPLY",
        ]
        .iter()
        .any(|kw| name.eq_ignore_ascii_case(kw))
}

macro_rules! expect_query {
    ($self:expr, $call:expr, $label:expr, $( $pat:pat => $out:expr ),+ $(,)?) => {
        match $call? {
            $( $pat => Ok($out), )+
            other => Err($self.unexpected_kind($label, &other)),
        }
    };
}

impl<'a> Parser<'a> {
    #[cold]
    #[inline(never)]
    fn unexpected_kind(&self, label: &str, other: &QueryExpr) -> ParseError {
        self.syntax_error(format!("internal: {label} {other:?}"))
    }

    fn expect_kw_ci(&mut self, kw: &'static str) -> Result<(), ParseError> {
        if self.consume_ident_ci(kw)? {
            Ok(())
        } else {
            Err(self.expected(vec![kw]))
        }
    }

    fn optional_ident_or_string(&mut self) -> Result<Option<String>, ParseError> {
        match self.peek().clone() {
            Token::Ident(name) | Token::String(name) => {
                self.advance()?;
                Ok(Some(name))
            }
            _ => Ok(None),
        }
    }

    fn parse_including_internal(&mut self) -> Result<bool, ParseError> {
        if self.consume_ident_ci("INCLUDING")? {
            self.expect_kw_ci("INTERNAL")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn parse_events_status_table(&mut self) -> Result<TableQuery, ParseError> {
        let mut query = TableQuery::new("red.subscriptions");
        let collection = self.optional_ident_or_string()?;
        self.parse_table_clauses(&mut query)?;
        if let Some(collection) = collection {
            append_table_filter_and_expr(
                &mut query,
                Filter::compare(
                    FieldRef::column("red.subscriptions", "collection"),
                    CompareOp::Eq,
                    Value::text(collection),
                ),
            );
        }
        Ok(query)
    }

    fn parse_list_frontend_command(&mut self) -> Result<FrontendStatement, ParseError> {
        self.advance()?;
        if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("CONFIG")) {
            expect_query!(self, self.parse_config_list_after_list(), "LIST CONFIG produced unexpected query kind", QueryExpr::ConfigCommand(c) => FrontendStatement::ConfigCommand(c))
        } else if matches!(self.peek(), Token::Kv) {
            expect_query!(self, self.parse_kv_list_after_list(), "LIST KV produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
        } else if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("VAULT")) {
            expect_query!(self, self.parse_vault_list_after_list(), "LIST VAULT produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
        } else {
            Err(self.expected(vec!["CONFIG", "KV", "VAULT"]))
        }
    }

    fn parse_describe_command(&mut self) -> Result<SqlCommand, ParseError> {
        self.advance()?;
        let collection = self.parse_dotted_admin_path(false)?;
        Ok(SqlCommand::Select(filtered_catalog_table(
            "red.describe",
            "collection",
            collection,
        )))
    }

    fn parse_begin_isolation_level(&mut self) -> Result<IsolationLevel, ParseError> {
        if self.consume_ident_ci("READ")? {
            if self.consume_ident_ci("UNCOMMITTED")? {
                return Ok(IsolationLevel::ReadUncommitted);
            }
            if self.consume_ident_ci("COMMITTED")? {
                return Ok(IsolationLevel::ReadCommitted);
            }
            return Err(self.expected(vec!["UNCOMMITTED", "COMMITTED"]));
        }
        if self.consume_ident_ci("REPEATABLE")? {
            self.expect_kw_ci("READ")?;
            return Ok(IsolationLevel::SnapshotIsolation);
        }
        if self.consume_ident_ci("SNAPSHOT")? {
            return Ok(IsolationLevel::SnapshotIsolation);
        }
        if self.consume_ident_ci("SERIALIZABLE")? {
            return Ok(IsolationLevel::Serializable);
        }
        Err(self.expected(vec!["READ", "REPEATABLE", "SNAPSHOT", "SERIALIZABLE"]))
    }

    fn parse_events_command(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect_ident()?; // EVENTS
        if self.consume_ident_ci("STATUS")? {
            return self.parse_events_status_table().map(QueryExpr::Table);
        }

        if !self.consume_ident_ci("BACKFILL")? {
            return Err(self.expected(vec!["BACKFILL", "STATUS"]));
        }

        if self.consume_ident_ci("STATUS")? {
            let collection = self.parse_collection_name()?;
            return Ok(QueryExpr::EventsBackfillStatus { collection });
        }

        let collection = self.parse_collection_name()?;
        let where_filter = if self.consume(&Token::Where)? {
            let mut parts = Vec::new();
            while !self.check(&Token::Eof) && !self.check(&Token::To) {
                parts.push(self.peek().to_string());
                self.advance()?;
            }
            if parts.is_empty() {
                return Err(self.expected(vec!["predicate"]));
            }
            Some(parts.join(" "))
        } else {
            None
        };

        self.expect(Token::To)?;
        let target_queue = self.parse_collection_name()?;
        let limit = if self.consume(&Token::Limit)? {
            Some(self.parse_positive_integer("LIMIT")? as u64)
        } else {
            None
        };

        Ok(QueryExpr::EventsBackfill(EventsBackfillQuery {
            collection,
            where_filter,
            target_queue,
            limit,
        }))
    }

    /// Parse an optional `OPTIONS (key 'value', key2 'value2', ...)` clause
    /// used by Phase 3.2 FDW DDL statements. Returns an empty vec when the
    /// clause is absent. Values are always single-quoted string literals —
    /// consistent with PG's generic-options model.
    pub(crate) fn parse_fdw_options_clause(&mut self) -> Result<Vec<(String, String)>, ParseError> {
        if !self.consume(&Token::Options)? {
            return Ok(Vec::new());
        }
        self.expect(Token::LParen)?;
        let mut out: Vec<(String, String)> = Vec::new();
        loop {
            // Option keys frequently collide with reserved words
            // (`path`, `format`, `delimiter`, `header`, …) — accept
            // the keyword form and lowercase it so downstream
            // option-name matching stays case-insensitive.
            let was_ident = matches!(self.peek(), Token::Ident(_));
            let raw = self.expect_ident_or_keyword()?;
            let key = if was_ident {
                raw
            } else {
                raw.to_ascii_lowercase()
            };
            // Value is a single-quoted string literal.
            let value = self.parse_string()?;
            out.push((key, value));
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        Ok(out)
    }

    /// Parse any top-level frontend statement through a single shared surface.
    pub fn parse_frontend_statement(&mut self) -> Result<FrontendStatement, ParseError> {
        self.enter_depth()?;
        let result = self.parse_frontend_statement_inner();
        self.exit_depth();
        result
    }

    fn parse_frontend_statement_inner(&mut self) -> Result<FrontendStatement, ParseError> {
        if self.starts_function_command()? {
            return self
                .parse_function_command()
                .map(FrontendStatement::Function);
        }
        match self.peek() {
            Token::Select => expect_query!(
                self,
                self.parse_select_query(),
                "SELECT produced unexpected query kind",
                QueryExpr::Table(q) => FrontendStatement::Sql(SqlStatement::Query(SqlQuery::Select(q))),
                QueryExpr::Join(q) => FrontendStatement::Sql(SqlStatement::Query(SqlQuery::Join(q))),
                QueryExpr::QueueSelect(q) => FrontendStatement::QueueSelect(q),
            ),
            Token::From
            | Token::Insert
            | Token::Update
            | Token::Truncate
            | Token::Create
            | Token::Drop
            | Token::Alter
            | Token::Set
            | Token::Begin
            | Token::Commit
            | Token::Rollback
            | Token::Savepoint
            | Token::Release
            | Token::Start
            | Token::Vacuum
            | Token::Analyze
            | Token::Copy
            | Token::Refresh
            | Token::Desc
            | Token::Attach
            | Token::Detach => self.parse_sql_statement().map(FrontendStatement::Sql),
            Token::Explain => {
                if matches!(self.peek_next()?, Token::Ident(name) if name.eq_ignore_ascii_case("ASK"))
                {
                    expect_query!(self, self.parse_explain_ask_query(), "EXPLAIN ASK produced unexpected query kind", QueryExpr::Ask(q) => FrontendStatement::Ask(q))
                } else if matches!(self.peek_next()?, Token::Alter)
                    || matches!(self.peek_next()?, Token::Ident(name) if name.eq_ignore_ascii_case("MIGRATION"))
                {
                    self.parse_sql_statement().map(FrontendStatement::Sql)
                } else {
                    self.advance()?; // EXPLAIN
                    let inner = self.parse_sql_statement()?.into_query_expr();
                    Ok(FrontendStatement::Explain(ExplainQuery {
                        inner: Box::new(inner),
                    }))
                }
            }
            Token::Ident(name) if is_sql_frontend_ident(name) => {
                self.parse_sql_statement().map(FrontendStatement::Sql)
            }
            Token::Ident(name)
                if name.eq_ignore_ascii_case("RANK")
                    || name.eq_ignore_ascii_case("APPROX")
                    || name.eq_ignore_ascii_case("APPROXIMATE")
                    || name.eq_ignore_ascii_case("ZRANK")
                    || name.eq_ignore_ascii_case("ZRANGE") =>
            {
                self.parse_ranking_read().map(FrontendStatement::Ranking)
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("WATCH") => {
                self.advance()?;
                if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("CONFIG"))
                {
                    expect_query!(self, self.parse_config_watch_after_watch(), "WATCH CONFIG produced unexpected query kind", QueryExpr::ConfigCommand(c) => FrontendStatement::ConfigCommand(c))
                } else if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("VAULT"))
                {
                    expect_query!(self, self.parse_vault_watch_after_watch(), "WATCH VAULT produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
                } else {
                    expect_query!(self, self.parse_kv_watch(CollectionModel::Kv), "WATCH produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
                }
            }
            Token::List => self.parse_list_frontend_command(),
            Token::Ident(name) if name.eq_ignore_ascii_case("LIST") => {
                self.parse_list_frontend_command()
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("INVALIDATE") => {
                if matches!(self.peek_next()?, Token::Ident(next) if next.eq_ignore_ascii_case("CONFIG"))
                {
                    expect_query!(self, self.parse_config_command(), "CONFIG produced unexpected query kind", QueryExpr::ConfigCommand(c) => FrontendStatement::ConfigCommand(c))
                } else {
                    self.advance()?;
                    expect_query!(self, self.parse_kv_invalidate_tags_after_invalidate(), "INVALIDATE produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
                }
            }
            Token::Match => {
                expect_query!(self, self.parse_match_query(), "MATCH produced unexpected query kind", QueryExpr::Graph(q) => FrontendStatement::Graph(q))
            }
            Token::Path => {
                expect_query!(self, self.parse_path_query(), "PATH produced unexpected query kind", QueryExpr::Path(q) => FrontendStatement::Path(q))
            }
            Token::Vector => {
                expect_query!(self, self.parse_vector_query(), "VECTOR produced unexpected query kind", QueryExpr::Vector(q) => FrontendStatement::Vector(q))
            }
            Token::Hybrid => {
                expect_query!(self, self.parse_hybrid_query(), "HYBRID produced unexpected query kind", QueryExpr::Hybrid(q) => FrontendStatement::Hybrid(q))
            }
            Token::Graph => {
                expect_query!(self, self.parse_graph_command(), "GRAPH produced unexpected query kind", QueryExpr::GraphCommand(c) => FrontendStatement::GraphCommand(c))
            }
            Token::Search => {
                expect_query!(self, self.parse_search_command(), "SEARCH produced unexpected query kind", QueryExpr::SearchCommand(c) => FrontendStatement::Search(c))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("ASK") => {
                expect_query!(self, self.parse_ask_query(), "ASK produced unexpected query kind", QueryExpr::Ask(q) => FrontendStatement::Ask(q))
            }
            Token::Ident(name)
                if name.eq_ignore_ascii_case("REVEAL") || name.eq_ignore_ascii_case("UNSEAL") =>
            {
                expect_query!(self, self.parse_unseal_vault_command(), "UNSEAL VAULT produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
            }
            Token::Queue => {
                expect_query!(self, self.parse_queue_command(), "QUEUE produced unexpected query kind", QueryExpr::QueueCommand(c) => FrontendStatement::QueueCommand(c))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("EVENTS") => expect_query!(
                self,
                self.parse_events_command(),
                "EVENTS produced unexpected query kind",
                QueryExpr::Table(q) => FrontendStatement::Sql(SqlStatement::Query(SqlQuery::Select(q))),
                QueryExpr::EventsBackfill(q) => FrontendStatement::EventsBackfill(q),
                QueryExpr::EventsBackfillStatus { collection } => FrontendStatement::EventsBackfillStatus { collection },
            ),
            Token::Kv => {
                expect_query!(self, self.parse_kv_command(), "KV produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
            }
            Token::Delete => {
                if matches!(self.peek_next()?, Token::Ident(name) if name.eq_ignore_ascii_case("CONFIG"))
                {
                    expect_query!(self, self.parse_config_command(), "CONFIG produced unexpected query kind", QueryExpr::ConfigCommand(c) => FrontendStatement::ConfigCommand(c))
                } else if matches!(self.peek_next()?, Token::Ident(name) if name.eq_ignore_ascii_case("VAULT"))
                {
                    expect_query!(self, self.parse_vault_lifecycle_command(), "VAULT produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
                } else {
                    self.parse_sql_statement().map(FrontendStatement::Sql)
                }
            }
            Token::Add => {
                expect_query!(self, self.parse_config_command(), "CONFIG produced unexpected query kind", QueryExpr::ConfigCommand(c) => FrontendStatement::ConfigCommand(c))
            }
            Token::Purge => {
                expect_query!(self, self.parse_vault_lifecycle_command(), "VAULT produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
            }
            Token::Ident(name)
                if name.eq_ignore_ascii_case("PUT")
                    || name.eq_ignore_ascii_case("GET")
                    || name.eq_ignore_ascii_case("RESOLVE")
                    || name.eq_ignore_ascii_case("ROTATE")
                    || name.eq_ignore_ascii_case("HISTORY")
                    || name.eq_ignore_ascii_case("PURGE")
                    || name.eq_ignore_ascii_case("INCR")
                    || name.eq_ignore_ascii_case("DECR") =>
            {
                // `RESOLVE CONFLICT …` is the VCS working-set verb, not config
                // resolution — route it to the SQL/VCS command surface.
                if name.eq_ignore_ascii_case("RESOLVE")
                    && matches!(self.peek_next()?, Token::Ident(next) if next.eq_ignore_ascii_case("CONFLICT"))
                {
                    self.parse_sql_statement().map(FrontendStatement::Sql)
                } else if matches!(self.peek_next()?, Token::Ident(next) if next.eq_ignore_ascii_case("VAULT"))
                {
                    expect_query!(self, self.parse_vault_lifecycle_command(), "VAULT produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
                } else {
                    expect_query!(self, self.parse_config_command(), "CONFIG produced unexpected query kind", QueryExpr::ConfigCommand(c) => FrontendStatement::ConfigCommand(c))
                }
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("VAULT") => {
                expect_query!(self, self.parse_vault_command(), "VAULT produced unexpected query kind", QueryExpr::KvCommand(c) => FrontendStatement::KvCommand(c))
            }
            Token::Tree => {
                expect_query!(self, self.parse_tree_command(), "TREE produced unexpected query kind", QueryExpr::TreeCommand(c) => FrontendStatement::TreeCommand(c))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("HLL") => {
                expect_query!(self, self.parse_hll_command(), "HLL produced unexpected query kind", QueryExpr::ProbabilisticCommand(c) => FrontendStatement::ProbabilisticCommand(c))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("SKETCH") => {
                expect_query!(self, self.parse_sketch_command(), "SKETCH produced unexpected query kind", QueryExpr::ProbabilisticCommand(c) => FrontendStatement::ProbabilisticCommand(c))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("FILTER") => {
                expect_query!(self, self.parse_filter_command(), "FILTER produced unexpected query kind", QueryExpr::ProbabilisticCommand(c) => FrontendStatement::ProbabilisticCommand(c))
            }
            other => Err(ParseError::expected(
                vec![
                    "SELECT",
                    "MATCH",
                    "PATH",
                    "FROM",
                    "VECTOR",
                    "HYBRID",
                    "INSERT",
                    "UPDATE",
                    "DELETE",
                    "TRUNCATE",
                    "CREATE",
                    "DROP",
                    "ALTER",
                    "GRAPH",
                    "SEARCH",
                    "ASK",
                    "QUEUE",
                    "EVENTS",
                    "KV",
                    "HLL",
                    "TREE",
                    "SKETCH",
                    "FILTER",
                    "SET",
                    "SHOW",
                    "SCRUB",
                    "RESET",
                    "CHECKPOINT",
                    "CHECKOUT",
                    "MERGE",
                    "CHERRY",
                    "REVERT",
                    "RESOLVE",
                    "DESCRIBE",
                    "DESC",
                    "RANK",
                    "ZRANK",
                    "ZRANGE",
                ],
                other,
                self.position(),
            )),
        }
    }

    fn parse_ranking_read(&mut self) -> Result<QueryExpr, ParseError> {
        let head = self.expect_ident()?;
        if head.eq_ignore_ascii_case("RANK") {
            return self.parse_rank_after_rank(false);
        }
        if head.eq_ignore_ascii_case("APPROX") || head.eq_ignore_ascii_case("APPROXIMATE") {
            self.expect_kw_ci("RANK")?;
            return self.parse_rank_after_rank(true);
        }
        if head.eq_ignore_ascii_case("ZRANK") {
            return self.parse_zrank();
        }
        if head.eq_ignore_ascii_case("ZRANGE") {
            return self.parse_zrange();
        }
        Err(self.expected(vec!["RANK", "APPROX RANK", "ZRANK", "ZRANGE"]))
    }

    fn parse_rank_after_rank(&mut self, approximate: bool) -> Result<QueryExpr, ParseError> {
        if self.consume(&Token::Of)? {
            let entity_id = self.parse_u64_slot("rank entity id")?;
            self.expect(Token::In)?;
            let ranking = self.expect_ident()?;
            let query = RankOfQuery { ranking, entity_id };
            return Ok(if approximate {
                QueryExpr::ApproxRankOf(query)
            } else {
                QueryExpr::RankOf(query)
            });
        }

        if !approximate && self.consume(&Token::Range)? {
            let lo = self.parse_positive_u64_slot("rank range lower bound")?;
            self.expect(Token::To)?;
            let hi = self.parse_positive_u64_slot("rank range upper bound")?;
            if hi < lo {
                return Err(ParseError::value_out_of_range(
                    "rank range upper bound",
                    "must be greater than or equal to the lower bound",
                    self.position(),
                ));
            }
            self.expect(Token::In)?;
            let ranking = self.expect_ident()?;
            return Ok(QueryExpr::RankRange(RankRangeQuery { ranking, lo, hi }));
        }

        Err(self.expected(if approximate {
            vec!["OF"]
        } else {
            vec!["OF", "RANGE"]
        }))
    }

    fn parse_zrank(&mut self) -> Result<QueryExpr, ParseError> {
        let ranking = self.expect_ident()?;
        let entity_id = self.parse_u64_slot("ZRANK entity id")?;
        Ok(QueryExpr::RankOf(RankOfQuery { ranking, entity_id }))
    }

    fn parse_zrange(&mut self) -> Result<QueryExpr, ParseError> {
        let ranking = self.expect_ident()?;
        let start = self.parse_u64_slot("ZRANGE start")?;
        let stop = self.parse_u64_slot("ZRANGE stop")?;
        if stop < start {
            return Err(ParseError::value_out_of_range(
                "ZRANGE stop",
                "must be greater than or equal to start",
                self.position(),
            ));
        }
        let _with_scores = self.consume_ident_ci("WITHSCORES")?;
        Ok(QueryExpr::RankRange(RankRangeQuery {
            ranking,
            lo: start + 1,
            hi: stop + 1,
        }))
    }

    fn parse_positive_u64_slot(&mut self, field: &'static str) -> Result<u64, ParseError> {
        let value = self.parse_u64_slot(field)?;
        if value == 0 {
            return Err(ParseError::value_out_of_range(
                field,
                "must be a positive integer",
                self.position(),
            ));
        }
        Ok(value)
    }

    fn parse_u64_slot(&mut self, field: &'static str) -> Result<u64, ParseError> {
        let pos = self.position();
        if matches!(self.peek(), Token::Minus | Token::Dash) {
            return Err(ParseError::value_out_of_range(
                field,
                "must be an unsigned integer",
                pos,
            ));
        }
        let raw = self.parse_integer()?;
        u64::try_from(raw)
            .map_err(|_| ParseError::value_out_of_range(field, "must be an unsigned integer", pos))
    }

    #[inline(never)]
    fn parse_vcs_atom(&mut self, field: &'static str) -> Result<String, ParseError> {
        match self.peek().clone() {
            Token::Ident(value) | Token::String(value) => {
                self.advance()?;
                Ok(value)
            }
            Token::Integer(value) => {
                self.advance()?;
                Ok(value.to_string())
            }
            other => Err(ParseError::expected(vec![field], &other, self.position())),
        }
    }

    #[inline(never)]
    fn parse_vcs_command(&mut self) -> Result<VcsCommand, ParseError> {
        let head = self.expect_ident()?;
        if head.eq_ignore_ascii_case("CHECKPOINT") {
            let message = self.parse_string()?;
            let author = if self.consume_ident_ci("AUTHOR")? {
                Some(self.parse_string()?)
            } else {
                None
            };
            return Ok(VcsCommand::Checkpoint { message, author });
        }
        if head.eq_ignore_ascii_case("CHECKOUT") {
            return Ok(VcsCommand::Checkout {
                target: self.parse_vcs_atom("commitish")?,
            });
        }
        if head.eq_ignore_ascii_case("RESET") {
            let mode = if self.consume_ident_ci("HARD")? {
                VcsResetMode::Hard
            } else if self.consume_ident_ci("SOFT")? {
                VcsResetMode::Soft
            } else {
                // MIXED is the default; consume the optional explicit keyword.
                let _ = self.consume_ident_ci("MIXED")?;
                VcsResetMode::Mixed
            };
            self.expect(Token::To)?;
            return Ok(VcsCommand::Reset {
                mode,
                target: self.parse_vcs_atom("commitish")?,
            });
        }
        if head.eq_ignore_ascii_case("MERGE") {
            return Ok(VcsCommand::Merge {
                branch: self.parse_vcs_atom("branch")?,
            });
        }
        if head.eq_ignore_ascii_case("CHERRY") {
            self.expect_kw_ci("PICK")?;
            return Ok(VcsCommand::CherryPick {
                commit: self.parse_vcs_atom("commit")?,
            });
        }
        if head.eq_ignore_ascii_case("REVERT") {
            return Ok(VcsCommand::Revert {
                commit: self.parse_vcs_atom("commit")?,
            });
        }
        if head.eq_ignore_ascii_case("RESOLVE") {
            self.expect_kw_ci("CONFLICT")?;
            let key = self.parse_string()?;
            if !self.consume(&Token::Using)? {
                return Err(self.expected(vec!["USING"]));
            }
            let resolution = if self.consume_ident_ci("OURS")? {
                VcsConflictResolution::Ours
            } else if self.consume_ident_ci("THEIRS")? {
                VcsConflictResolution::Theirs
            } else {
                return Err(self.expected(vec!["OURS", "THEIRS"]));
            };
            return Ok(VcsCommand::ResolveConflict { key, resolution });
        }
        Err(self.expected(vec![
            "CHECKPOINT",
            "CHECKOUT",
            "RESET",
            "MERGE",
            "CHERRY",
            "REVERT",
            "RESOLVE",
        ]))
    }

    /// Parse any SQL/RQL-style command into the canonical SQL frontend IR.
    pub fn parse_sql_statement(&mut self) -> Result<SqlStatement, ParseError> {
        self.parse_sql_command().map(SqlCommand::into_statement)
    }

    fn parse_fork_store_command(&mut self) -> Result<SqlCommand, ParseError> {
        self.advance()?; // FORK
        self.expect_kw_ci("STORE")?;
        self.expect(Token::As)?;
        let name = self.expect_ident()?;
        let at_lsn = if self.consume_ident_ci("AT")? {
            self.expect_kw_ci("LSN")?;
            Some(self.parse_u64_slot("fork LSN")?)
        } else {
            None
        };
        Ok(SqlCommand::ForkStore(ForkStoreQuery { name, at_lsn }))
    }

    fn parse_promote_fork_command(&mut self) -> Result<SqlCommand, ParseError> {
        self.advance()?; // PROMOTE
        self.expect_kw_ci("FORK")?;
        let name = self.expect_ident()?;
        Ok(SqlCommand::PromoteFork(PromoteForkQuery { name }))
    }

    fn parse_dotted_admin_path(&mut self, lowercase: bool) -> Result<String, ParseError> {
        // Config/secret/KV paths are open dotted namespaces rather than SQL
        // identifiers. A valid first segment can therefore also be a lexer
        // keyword (`queue.*`, `kv.*`, `server.*`, ...), just like every
        // segment after the first dot.
        let head = self.collection_name_segment(true)?;
        let path = self.finish_collection_name(head, false)?;
        Ok(if lowercase {
            path.to_ascii_lowercase()
        } else {
            path
        })
    }

    fn normalize_secret_admin_path(path: String) -> String {
        if let Some(rest) = path.strip_prefix("red.secrets.") {
            format!("red.secret.{rest}")
        } else if path == "red.secrets" {
            "red.secret".to_string()
        } else {
            path
        }
    }

    /// Parse any SQL/RQL-style command through a single frontend module.
    /// Parse a `CREATE ...` statement. Split out of
    /// [`parse_sql_command`] so its very large per-arm locals
    /// (every CREATE variant's query struct) live in their own
    /// stack frame instead of inflating the dispatcher's frame.
    /// `parse_sql_command` recurses (CREATE VIEW ... AS <stmt>,
    /// nested subqueries), so a fat dispatcher frame stacked on
    /// itself overflowed small (2 MiB) worker-thread stacks (#635).
    #[inline(never)]
    fn parse_create_command(&mut self) -> Result<SqlCommand, ParseError> {
        let pos = self.position();
        self.advance()?;

        // CREATE [OR REPLACE] [MATERIALIZED] VIEW [IF NOT EXISTS] name AS <select>
        // Detect the VIEW path early so OR REPLACE / MATERIALIZED modifiers
        // don't collide with other CREATE variants (TABLE, INDEX, etc.).
        let mut or_replace = false;
        if self.consume(&Token::Or)? || self.consume_ident_ci("OR")? {
            let _ = self.consume_ident_ci("REPLACE")?;
            or_replace = true;
        }
        let materialized = self.consume(&Token::Materialized)?;
        if self.check(&Token::View) {
            self.advance()?;
            let if_not_exists = self.match_if_not_exists()?;
            let name = self.expect_ident()?;
            // Issue #584 slice 12 — `WITH RETENTION <duration>`
            // on CREATE MATERIALIZED VIEW. Parsed before `AS`
            // so the SELECT body parser cannot consume the
            // trailing `WITH` for its own (TTL / METADATA /
            // …) clauses. Persisted on the view definition;
            // the physical sweep against view-backing rows
            // activates with the slice-9 row-storage follow-up.
            let mut retention_duration_ms: Option<u64> = None;
            if self.check(&Token::With) {
                self.advance()?;
                if !self.consume(&Token::Retention)? && !self.consume_ident_ci("RETENTION")? {
                    return Err(self.expected(vec!["RETENTION"]));
                }
                if !materialized {
                    return Err(self.syntax_error(
                        "WITH RETENTION is only valid on \
                                 CREATE MATERIALIZED VIEW"
                            .to_string(),
                    ));
                }
                let value = self.parse_float()?;
                let unit_mult = self.parse_duration_unit()?;
                retention_duration_ms = Some((value * unit_mult).round() as u64);
            }
            // Accept `AS` — the lexer promotes it to `Token::As`
            // (keyword) but some paths still see it as an ident.
            if !self.consume(&Token::As)? && !self.consume_ident_ci("AS")? {
                return Err(self.expected(vec!["AS"]));
            }
            // Recursive parse of the body. Any QueryExpr that the
            // rest of the grammar accepts is valid (Select, Join, etc.).
            let body = self.parse_sql_command()?.into_query_expr();
            // Optional `REFRESH EVERY <duration>` clause on
            // materialized views (issue #583 slice 10). The
            // background scheduler reads this off the view
            // descriptor and ticks the view on its cadence.
            let mut refresh_every_ms: Option<u64> = None;
            if self.check(&Token::Refresh) {
                if !materialized {
                    return Err(self.syntax_error(
                        "REFRESH EVERY is only valid on \
                                 CREATE MATERIALIZED VIEW"
                            .to_string(),
                    ));
                }
                self.advance()?;
                if !self.consume_ident_ci("EVERY")? {
                    return Err(self.expected(vec!["EVERY"]));
                }
                let value = self.parse_float()?;
                let unit_mult = self.parse_duration_unit()?;
                refresh_every_ms = Some((value * unit_mult).round() as u64);
            }
            return Ok(SqlCommand::CreateView(CreateViewQuery {
                name,
                query: Box::new(body),
                materialized,
                if_not_exists,
                or_replace,
                refresh_every_ms,
                retention_duration_ms,
            }));
        }
        // If OR REPLACE / MATERIALIZED was consumed but VIEW was not,
        // bail out — no other CREATE form accepts those modifiers.
        if or_replace || materialized {
            return Err(self.expected(vec!["VIEW"]));
        }

        if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("USER")) {
            let stmt = self.parse_create_user_statement()?;
            Ok(SqlCommand::CreateUser(stmt))
        } else if self.consume_ident_ci("BRANCH")? {
            self.parse_create_vcs_ref(VcsRefKind::Branch)
        } else if self.consume_ident_ci("TAG")? {
            self.parse_create_vcs_ref(VcsRefKind::Tag)
        } else if self.check(&Token::Index) || self.check(&Token::Unique) {
            expect_query!(self, self.parse_create_index_query(), "CREATE INDEX produced unexpected kind", QueryExpr::CreateIndex(q) => SqlCommand::CreateIndex(q))
        } else if self.check(&Token::Table) {
            self.expect(Token::Table)?;
            expect_query!(self, self.parse_create_table_body(), "CREATE TABLE produced unexpected kind", QueryExpr::CreateTable(q) => SqlCommand::CreateTable(q))
        } else if self.check(&Token::Graph) {
            self.advance()?;
            expect_query!(self, self.parse_create_collection_model_body(CollectionModel::Graph), "CREATE GRAPH produced unexpected kind", QueryExpr::CreateTable(q) => SqlCommand::CreateTable(q))
        } else if self.check(&Token::Document) {
            self.advance()?;
            expect_query!(self, self.parse_create_collection_model_body(CollectionModel::Document), "CREATE DOCUMENT produced unexpected kind", QueryExpr::CreateTable(q) => SqlCommand::CreateTable(q))
        } else if self.check(&Token::Vector) {
            self.advance()?;
            expect_query!(self, self.parse_create_vector_body(), "CREATE VECTOR produced unexpected kind", QueryExpr::CreateVector(q) => SqlCommand::CreateVector(q))
        } else if self.check(&Token::Collection) {
            self.advance()?;
            expect_query!(self, self.parse_create_collection_body(), "CREATE COLLECTION produced unexpected kind", QueryExpr::CreateCollection(q) => SqlCommand::CreateCollection(q))
        } else if self.check(&Token::Kv) {
            self.advance()?;
            expect_query!(self, self.parse_create_keyed_body(CollectionModel::Kv), "CREATE KV produced unexpected kind", QueryExpr::CreateTable(q) => SqlCommand::CreateTable(q))
        } else if self.consume_ident_ci("CONFIG")? {
            expect_query!(self, self.parse_create_keyed_body(CollectionModel::Config), "CREATE CONFIG produced unexpected kind", QueryExpr::CreateTable(q) => SqlCommand::CreateTable(q))
        } else if self.consume_ident_ci("VAULT")? {
            expect_query!(self, self.parse_create_keyed_body(CollectionModel::Vault), "CREATE VAULT produced unexpected kind", QueryExpr::CreateTable(q) => SqlCommand::CreateTable(q))
        } else if self.check(&Token::Timeseries) {
            self.advance()?;
            expect_query!(self, self.parse_create_timeseries_body(), "CREATE TIMESERIES produced unexpected kind", QueryExpr::CreateTimeSeries(q) => SqlCommand::CreateTimeSeries(q))
        } else if self.check(&Token::Metric) {
            self.advance()?;
            expect_query!(self, self.parse_create_metric_body(), "CREATE METRIC produced unexpected kind", QueryExpr::CreateMetric(q) => SqlCommand::CreateMetric(q))
        } else if self.consume_ident_ci("METRICS")? {
            expect_query!(self, self.parse_create_metrics_body(), "CREATE METRICS produced unexpected kind", QueryExpr::CreateTable(q) => SqlCommand::CreateTable(q))
        } else if self.consume_ident_ci("SLO")? {
            expect_query!(self, self.parse_create_slo_body(), "CREATE SLO produced unexpected kind", QueryExpr::CreateSlo(q) => SqlCommand::CreateSlo(q))
        } else if matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("HYPERTABLE")) {
            self.advance()?;
            expect_query!(self, self.parse_create_hypertable_body(), "CREATE HYPERTABLE produced unexpected kind", QueryExpr::CreateTimeSeries(q) => SqlCommand::CreateTimeSeries(q))
        } else if self.check(&Token::Queue) {
            self.advance()?;
            expect_query!(self, self.parse_create_queue_body(), "CREATE QUEUE produced unexpected kind", QueryExpr::CreateQueue(q) => SqlCommand::CreateQueue(q))
        } else if self.check(&Token::Tree) {
            self.advance()?;
            expect_query!(self, self.parse_create_tree_body(), "CREATE TREE produced unexpected kind", QueryExpr::CreateTree(q) => SqlCommand::CreateTree(q))
        } else if matches!(self.peek(), Token::Ident(n) if
                    n.eq_ignore_ascii_case("HLL") ||
                    n.eq_ignore_ascii_case("SKETCH") ||
                    n.eq_ignore_ascii_case("FILTER"))
        {
            expect_query!(self, self.parse_create_probabilistic(), "CREATE probabilistic produced unexpected kind", QueryExpr::ProbabilisticCommand(c) => SqlCommand::Probabilistic(c))
        } else if self.check(&Token::Schema) {
            // CREATE SCHEMA [IF NOT EXISTS] name
            self.advance()?;
            let if_not_exists = self.match_if_not_exists()?;
            let name = self.expect_ident()?;
            Ok(SqlCommand::CreateSchema(CreateSchemaQuery {
                name,
                if_not_exists,
            }))
        } else if self.check(&Token::Policy) {
            // Two forms share the leading `CREATE POLICY` tokens:
            //   * IAM:   CREATE POLICY '<id>' AS '<json>'          (string literal id)
            //   * RLS:   CREATE POLICY <name> ON <target> ...      (bare ident name)
            // Disambiguate by peeking the token after POLICY.
            self.advance()?;
            if matches!(self.peek(), Token::String(_)) {
                // IAM form — short-circuit out of the SQL command stack.
                let expr = self.parse_create_iam_policy_after_keywords()?;
                // Inline command-wrapping: produce a synthetic SqlCommand by
                // routing through a generic IAM admin holder. We don't
                // have a dedicated SqlCommand variant for IAM yet, so we
                // bounce through the existing Grant-shaped Admin slot
                // which expects no further tokens.
                return Ok(SqlCommand::IamPolicy(expr));
            }
            let name = self.expect_ident()?;
            self.expect(Token::On)?;

            let (target_kind, table) = {
                use crate::ast::PolicyTargetKind;
                let kw = match self.peek() {
                    Token::Ident(s) => Some(s.to_ascii_uppercase()),
                    Token::Vectors => Some("VECTORS".to_string()),
                    _ => None,
                };
                let kind = kw.as_deref().and_then(|k| match k {
                    "NODES" => Some(PolicyTargetKind::Nodes),
                    "EDGES" => Some(PolicyTargetKind::Edges),
                    "VECTORS" => Some(PolicyTargetKind::Vectors),
                    "MESSAGES" => Some(PolicyTargetKind::Messages),
                    "POINTS" => Some(PolicyTargetKind::Points),
                    "DOCUMENTS" => Some(PolicyTargetKind::Documents),
                    _ => None,
                });
                if let Some(k) = kind {
                    self.advance()?;
                    self.expect(Token::Of)?;
                    let coll = self.parse_collection_name()?;
                    (k, coll)
                } else {
                    let coll = self.parse_collection_name()?;
                    (PolicyTargetKind::Table, coll)
                }
            };

            let action = if self.consume(&Token::For)? {
                let a = match self.peek() {
                    Token::Select => {
                        self.advance()?;
                        Some(PolicyAction::Select)
                    }
                    Token::Insert => {
                        self.advance()?;
                        Some(PolicyAction::Insert)
                    }
                    Token::Update => {
                        self.advance()?;
                        Some(PolicyAction::Update)
                    }
                    Token::Delete => {
                        self.advance()?;
                        Some(PolicyAction::Delete)
                    }
                    Token::All => {
                        self.advance()?;
                        None
                    }
                    _ => None,
                };
                a
            } else {
                None
            };

            let role = if self.consume(&Token::To)? {
                Some(self.expect_ident()?)
            } else {
                None
            };

            self.expect(Token::Using)?;
            self.expect(Token::LParen)?;
            let filter = self.parse_filter()?;
            let source_sql = Some(self.source_through_current_token().into());
            self.expect(Token::RParen)?;

            Ok(SqlCommand::CreatePolicy(CreatePolicyQuery {
                source_sql,
                name,
                table,
                action,
                role,
                using: Box::new(filter),
                target_kind,
            }))
        } else if self.check(&Token::Server) {
            // CREATE SERVER [IF NOT EXISTS] name
            //   FOREIGN DATA WRAPPER kind
            //   [OPTIONS (key 'value', ...)]
            self.advance()?;
            let if_not_exists = self.match_if_not_exists()?;
            let name = self.expect_ident()?;
            self.expect(Token::Foreign)?;
            self.expect(Token::Data)?;
            self.expect(Token::Wrapper)?;
            let wrapper = self.expect_ident()?;
            let options = self.parse_fdw_options_clause()?;
            Ok(SqlCommand::CreateServer(CreateServerQuery {
                name,
                wrapper,
                options,
                if_not_exists,
            }))
        } else if self.check(&Token::Foreign) {
            // CREATE FOREIGN TABLE [IF NOT EXISTS] name (cols)
            //   SERVER server_name
            //   [OPTIONS (key 'value', ...)]
            self.advance()?;
            self.expect(Token::Table)?;
            let if_not_exists = self.match_if_not_exists()?;
            let name = self.expect_ident()?;
            self.expect(Token::LParen)?;
            let mut columns = Vec::new();
            loop {
                let col_name = self.expect_ident()?;
                let data_type = self.expect_ident_or_keyword()?;
                // Inline NOT NULL check — the CREATE TABLE path's helper is
                // private and coupling to it just for FDW columns isn't worth it.
                let mut not_null = false;
                if matches!(self.peek(), Token::Ident(n) if n.eq_ignore_ascii_case("NOT")) {
                    self.advance()?;
                    if matches!(self.peek(), Token::Ident(n) if n.eq_ignore_ascii_case("NULL")) {
                        self.advance()?;
                        not_null = true;
                    }
                }
                columns.push(ForeignColumnDef {
                    name: col_name,
                    data_type,
                    not_null,
                });
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            self.expect(Token::RParen)?;
            self.expect(Token::Server)?;
            let server = self.expect_ident()?;
            let options = self.parse_fdw_options_clause()?;
            Ok(SqlCommand::CreateForeignTable(CreateForeignTableQuery {
                name,
                server,
                columns,
                options,
                if_not_exists,
            }))
        } else if self.check(&Token::Sequence) {
            // CREATE SEQUENCE [IF NOT EXISTS] name
            //   [START [WITH] n] [INCREMENT [BY] n]
            self.advance()?;
            let if_not_exists = self.match_if_not_exists()?;
            let name = self.expect_ident()?;
            let mut start: i64 = 1;
            let mut increment: i64 = 1;
            // Loop over optional clauses in any order.
            loop {
                if self.consume(&Token::Start)? {
                    // Accept `START 100` or `START WITH 100`.
                    let _ = self.consume(&Token::With)? || self.consume_ident_ci("WITH")?;
                    start = self.parse_integer()?;
                } else if self.consume(&Token::Increment)? {
                    // Accept `INCREMENT 5` or `INCREMENT BY 5`.
                    let _ = self.consume(&Token::By)? || self.consume_ident_ci("BY")?;
                    increment = self.parse_integer()?;
                } else {
                    break;
                }
            }
            Ok(SqlCommand::CreateSequence(CreateSequenceQuery {
                name,
                if_not_exists,
                start,
                increment,
            }))
        } else if matches!(self.peek(), Token::Ident(n) if n.eq_ignore_ascii_case("MIGRATION")) {
            self.advance()?; // consume MIGRATION
            expect_query!(self, self.parse_create_migration_body(), "CREATE MIGRATION produced unexpected kind", QueryExpr::CreateMigration(q) => SqlCommand::CreateMigration(q))
        } else if let Some(reason) = analytics_v0_non_goal_create(self.peek()) {
            // Issue #789 — enforce Analytics v0 non-goals at the parser
            // surface. The parent PRD (#782) explicitly excludes generic
            // analytics objects, a new event storage model, cohorts,
            // funnels, SLA contracts, and adapters from v0. Reject these
            // CREATE forms here with a stable, non-goal-specific message
            // so accidental use surfaces an obvious "out of scope for v0"
            // error rather than the generic CREATE fallback.
            Err(self.syntax_error(reason))
        } else if let Some(err) =
            ParseError::unsupported_recognized_token(self.peek(), self.position())
        {
            Err(err)
        } else {
            Err(ParseError::expected(
                vec![
                    "TABLE",
                    "GRAPH",
                    "VECTOR",
                    "DOCUMENT",
                    "KV",
                    "COLLECTION",
                    "INDEX",
                    "UNIQUE",
                    "METRIC",
                    "TIMESERIES",
                    "QUEUE",
                    "TREE",
                    "HLL",
                    "SKETCH",
                    "FILTER",
                    "SCHEMA",
                    "SEQUENCE",
                    "USER",
                    "BRANCH",
                    "TAG",
                    "MIGRATION",
                ],
                self.peek(),
                pos,
            ))
        }
    }

    pub fn parse_sql_command(&mut self) -> Result<SqlCommand, ParseError> {
        self.enter_depth()?;
        let result = self.parse_sql_command_inner();
        self.exit_depth();
        result
    }

    /// Desugar a `SHOW BRANCHES` / `SHOW TAGS` statement into a scan of the
    /// matching VCS virtual table. Kept out of `parse_sql_command_inner` and
    /// marked `#[inline(never)]` so its `TableQuery` locals do not inflate
    /// that already-huge match frame, which is paid twice on the nested
    /// `CREATE MATERIALIZED VIEW ... AS SELECT` parse path (issue #1569).
    #[inline(never)]
    fn parse_show_vcs_ref_table(&mut self, table: &str) -> Result<SqlCommand, ParseError> {
        let mut query = TableQuery::new(table);
        self.parse_table_clauses(&mut query)?;
        Ok(SqlCommand::Select(query))
    }

    /// Parse the body of a `CREATE BRANCH` / `CREATE TAG` statement.
    /// Kept out of `parse_create_command`/`parse_sql_command_inner` and marked
    /// `#[inline(never)]` so its `QueryExpr`/`SqlCommand` locals do not inflate
    /// those already-huge match frames, which are paid twice on the nested
    /// `CREATE MATERIALIZED VIEW ... AS SELECT` parse path (issue #1570).
    #[inline(never)]
    fn parse_create_vcs_ref(&mut self, kind: VcsRefKind) -> Result<SqlCommand, ParseError> {
        match self.parse_create_vcs_ref_body(kind)? {
            QueryExpr::CreateVcsRef(query) => Ok(SqlCommand::CreateVcsRef(query)),
            other => {
                let noun = match kind {
                    VcsRefKind::Branch => "BRANCH",
                    VcsRefKind::Tag => "TAG",
                };
                Err(self.syntax_error(format!(
                    "internal: CREATE {noun} produced unexpected kind {other:?}"
                )))
            }
        }
    }

    /// Parse the body of a `DROP BRANCH` / `DROP TAG` statement.
    /// Kept out of `parse_sql_command_inner` and marked `#[inline(never)]` for
    /// the same stack-frame reason as [`Self::parse_create_vcs_ref`] (#1570).
    #[inline(never)]
    fn parse_drop_vcs_ref(&mut self, kind: VcsRefKind) -> Result<SqlCommand, ParseError> {
        match self.parse_drop_vcs_ref_body(kind)? {
            QueryExpr::DropVcsRef(query) => Ok(SqlCommand::DropVcsRef(query)),
            other => {
                let noun = match kind {
                    VcsRefKind::Branch => "BRANCH",
                    VcsRefKind::Tag => "TAG",
                };
                Err(self.syntax_error(format!(
                    "internal: DROP {noun} produced unexpected kind {other:?}"
                )))
            }
        }
    }

    fn parse_sql_command_inner(&mut self) -> Result<SqlCommand, ParseError> {
        if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("MERGE"))
            && matches!(self.peek_next()?, Token::Into)
        {
            return self.parse_merge_into().map(SqlCommand::Update);
        }
        match self.peek() {
            Token::Ident(name) if name.eq_ignore_ascii_case("FORK") => {
                self.parse_fork_store_command()
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("PROMOTE") => {
                self.parse_promote_fork_command()
            }
            Token::Select => expect_query!(
                self,
                self.parse_select_query(),
                "SELECT produced unexpected query kind",
                QueryExpr::Table(q) => SqlCommand::Select(q),
                QueryExpr::Join(q) => SqlCommand::Join(q),
            ),
            Token::From => expect_query!(
                self,
                self.parse_from_query(),
                "FROM produced unexpected query kind",
                QueryExpr::Table(q) => SqlCommand::Select(q),
                QueryExpr::Join(q) => SqlCommand::Join(q),
            ),
            Token::Insert => {
                expect_query!(self, self.parse_insert_query(), "INSERT produced unexpected query kind", QueryExpr::Insert(q) => SqlCommand::Insert(q))
            }
            Token::Update => {
                expect_query!(self, self.parse_update_query(), "UPDATE produced unexpected query kind", QueryExpr::Update(q) => SqlCommand::Update(q))
            }
            Token::Delete => {
                if matches!(self.peek_next()?, Token::Ident(n) if n.eq_ignore_ascii_case("SECRET"))
                {
                    self.advance()?; // DELETE
                    self.advance()?; // SECRET
                    let key =
                        Self::normalize_secret_admin_path(self.parse_dotted_admin_path(true)?);
                    Ok(SqlCommand::DeleteSecret { key })
                } else if matches!(self.peek_next()?, Token::Kv) {
                    self.advance()?; // DELETE
                    self.advance()?; // KV
                    let key = self.parse_dotted_admin_path(true)?;
                    Ok(SqlCommand::DeleteKv { key })
                } else {
                    expect_query!(self, self.parse_delete_query(), "DELETE produced unexpected query kind", QueryExpr::Delete(q) => SqlCommand::Delete(q))
                }
            }
            Token::Truncate => {
                self.advance()?;
                let model = if self.consume(&Token::Table)? {
                    Some(CollectionModel::Table)
                } else if self.consume(&Token::Graph)? {
                    Some(CollectionModel::Graph)
                } else if self.consume(&Token::Vector)? {
                    Some(CollectionModel::Vector)
                } else if self.consume(&Token::Document)? {
                    Some(CollectionModel::Document)
                } else if self.consume(&Token::Timeseries)? {
                    Some(CollectionModel::TimeSeries)
                } else if self.consume_ident_ci("METRICS")? {
                    Some(CollectionModel::Metrics)
                } else if self.consume(&Token::Kv)? {
                    Some(CollectionModel::Kv)
                } else if self.consume(&Token::Queue)? {
                    Some(CollectionModel::Queue)
                } else if self.consume(&Token::Collection)? {
                    None
                } else {
                    return Err(self.expected(vec![
                        "TABLE",
                        "GRAPH",
                        "VECTOR",
                        "DOCUMENT",
                        "TIMESERIES",
                        "METRICS",
                        "KV",
                        "QUEUE",
                        "COLLECTION",
                    ]));
                };
                expect_query!(self, self.parse_truncate_body(model), "TRUNCATE produced unexpected kind", QueryExpr::Truncate(q) => SqlCommand::Truncate(q))
            }
            Token::Explain => {
                // Peek ahead: EXPLAIN MIGRATION name → ExplainMigration
                // EXPLAIN ALTER FOR ... → ExplainAlter (existing path)
                if matches!(self.peek_next()?, Token::Ident(n) if n.eq_ignore_ascii_case("MIGRATION"))
                {
                    self.advance()?; // consume EXPLAIN
                    expect_query!(self, self.parse_explain_migration_after_keyword(), "EXPLAIN MIGRATION produced unexpected kind", QueryExpr::ExplainMigration(q) => SqlCommand::ExplainMigration(q))
                } else {
                    expect_query!(self, self.parse_explain_alter_query(), "EXPLAIN produced unexpected query kind", QueryExpr::ExplainAlter(q) => SqlCommand::ExplainAlter(q))
                }
            }
            Token::Create => self.parse_create_command(),
            Token::Drop => {
                let pos = self.position();
                self.advance()?;

                // DROP [MATERIALIZED] VIEW [IF EXISTS] name
                let materialized = self.consume(&Token::Materialized)?;
                if self.check(&Token::View) {
                    self.advance()?;
                    let if_exists = self.match_if_exists()?;
                    let name = self.expect_ident()?;
                    return Ok(SqlCommand::DropView(DropViewQuery {
                        name,
                        materialized,
                        if_exists,
                    }));
                }
                if materialized {
                    return Err(self.expected(vec!["VIEW"]));
                }

                if self.consume_ident_ci("FORK")? {
                    let if_exists = self.match_if_exists()?;
                    let name = self.expect_ident()?;
                    Ok(SqlCommand::DropFork(DropForkQuery { name, if_exists }))
                } else if self.consume_ident_ci("BRANCH")? {
                    self.parse_drop_vcs_ref(VcsRefKind::Branch)
                } else if self.consume_ident_ci("TAG")? {
                    self.parse_drop_vcs_ref(VcsRefKind::Tag)
                } else if self.check(&Token::Index) {
                    expect_query!(self, self.parse_drop_index_query(), "DROP INDEX produced unexpected kind", QueryExpr::DropIndex(q) => SqlCommand::DropIndex(q))
                } else if self.check(&Token::Table) {
                    self.expect(Token::Table)?;
                    expect_query!(self, self.parse_drop_table_body(), "DROP TABLE produced unexpected kind", QueryExpr::DropTable(q) => SqlCommand::DropTable(q))
                } else if self.check(&Token::Graph) {
                    self.advance()?;
                    expect_query!(self, self.parse_drop_graph_body(), "DROP GRAPH produced unexpected kind", QueryExpr::DropGraph(q) => SqlCommand::DropGraph(q))
                } else if self.check(&Token::Vector) {
                    self.advance()?;
                    expect_query!(self, self.parse_drop_vector_body(), "DROP VECTOR produced unexpected kind", QueryExpr::DropVector(q) => SqlCommand::DropVector(q))
                } else if self.check(&Token::Document) {
                    self.advance()?;
                    expect_query!(self, self.parse_drop_document_body(), "DROP DOCUMENT produced unexpected kind", QueryExpr::DropDocument(q) => SqlCommand::DropDocument(q))
                } else if self.check(&Token::Kv) {
                    self.advance()?;
                    expect_query!(self, self.parse_drop_kv_body(), "DROP KV produced unexpected kind", QueryExpr::DropKv(q) => SqlCommand::DropKv(q))
                } else if self.consume_ident_ci("CONFIG")? {
                    expect_query!(self, self.parse_drop_keyed_body(CollectionModel::Config), "DROP CONFIG produced unexpected kind", QueryExpr::DropKv(q) => SqlCommand::DropKv(q))
                } else if self.consume_ident_ci("VAULT")? {
                    expect_query!(self, self.parse_drop_keyed_body(CollectionModel::Vault), "DROP VAULT produced unexpected kind", QueryExpr::DropKv(q) => SqlCommand::DropKv(q))
                } else if self.check(&Token::Collection) {
                    self.advance()?;
                    expect_query!(self, self.parse_drop_collection_body(), "DROP COLLECTION produced unexpected kind", QueryExpr::DropCollection(q) => SqlCommand::DropCollection(q))
                } else if self.check(&Token::Timeseries) {
                    self.advance()?;
                    expect_query!(self, self.parse_drop_timeseries_body(), "DROP TIMESERIES produced unexpected kind", QueryExpr::DropTimeSeries(q) => SqlCommand::DropTimeSeries(q))
                } else if self.consume_ident_ci("METRICS")? {
                    expect_query!(self, self.parse_drop_collection_model_body(Some(CollectionModel::Metrics)), "DROP METRICS produced unexpected kind", QueryExpr::DropCollection(q) => SqlCommand::DropCollection(q))
                } else if matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("HYPERTABLE"))
                {
                    // DROP HYPERTABLE name reuses the same AST as DROP TIMESERIES.
                    self.advance()?;
                    expect_query!(self, self.parse_drop_timeseries_body(), "DROP HYPERTABLE produced unexpected kind", QueryExpr::DropTimeSeries(q) => SqlCommand::DropTimeSeries(q))
                } else if self.check(&Token::Queue) {
                    self.advance()?;
                    expect_query!(self, self.parse_drop_queue_body(), "DROP QUEUE produced unexpected kind", QueryExpr::DropQueue(q) => SqlCommand::DropQueue(q))
                } else if self.check(&Token::Tree) {
                    self.advance()?;
                    expect_query!(self, self.parse_drop_tree_body(), "DROP TREE produced unexpected kind", QueryExpr::DropTree(q) => SqlCommand::DropTree(q))
                } else if matches!(self.peek(), Token::Ident(n) if
                    n.eq_ignore_ascii_case("HLL") ||
                    n.eq_ignore_ascii_case("SKETCH") ||
                    n.eq_ignore_ascii_case("FILTER"))
                {
                    expect_query!(self, self.parse_drop_probabilistic(), "DROP probabilistic produced unexpected kind", QueryExpr::ProbabilisticCommand(c) => SqlCommand::Probabilistic(c))
                } else if self.check(&Token::Schema) {
                    // DROP SCHEMA [IF EXISTS] name [CASCADE]
                    self.advance()?;
                    let if_exists = self.match_if_exists()?;
                    let name = self.expect_ident()?;
                    let cascade = self.consume(&Token::Cascade)?;
                    Ok(SqlCommand::DropSchema(DropSchemaQuery {
                        name,
                        if_exists,
                        cascade,
                    }))
                } else if self.check(&Token::Policy) {
                    // Two forms:
                    //   * IAM:   DROP POLICY '<id>'
                    //   * RLS:   DROP POLICY [IF EXISTS] name ON table
                    self.advance()?;
                    if matches!(self.peek(), Token::String(_)) {
                        let expr = self.parse_drop_iam_policy_after_keywords()?;
                        return Ok(SqlCommand::IamPolicy(expr));
                    }
                    let if_exists = self.match_if_exists()?;
                    let name = self.expect_ident()?;
                    self.expect(Token::On)?;
                    let table = self.parse_collection_name()?;
                    Ok(SqlCommand::DropPolicy(DropPolicyQuery {
                        name,
                        table,
                        if_exists,
                    }))
                } else if self.check(&Token::Server) {
                    // DROP SERVER [IF EXISTS] name [CASCADE]
                    self.advance()?;
                    let if_exists = self.match_if_exists()?;
                    let name = self.expect_ident()?;
                    let cascade = self.consume(&Token::Cascade)?;
                    Ok(SqlCommand::DropServer(DropServerQuery {
                        name,
                        if_exists,
                        cascade,
                    }))
                } else if self.check(&Token::Foreign) {
                    // DROP FOREIGN TABLE [IF EXISTS] name
                    self.advance()?;
                    self.expect(Token::Table)?;
                    let if_exists = self.match_if_exists()?;
                    let name = self.expect_ident()?;
                    Ok(SqlCommand::DropForeignTable(DropForeignTableQuery {
                        name,
                        if_exists,
                    }))
                } else if self.check(&Token::Sequence) {
                    // DROP SEQUENCE [IF EXISTS] name
                    self.advance()?;
                    let if_exists = self.match_if_exists()?;
                    let name = self.expect_ident()?;
                    Ok(SqlCommand::DropSequence(DropSequenceQuery {
                        name,
                        if_exists,
                    }))
                } else if let Some(err) =
                    ParseError::unsupported_recognized_token(self.peek(), self.position())
                {
                    Err(err)
                } else {
                    Err(ParseError::expected(
                        vec![
                            "TABLE",
                            "INDEX",
                            "TIMESERIES",
                            "QUEUE",
                            "TREE",
                            "HLL",
                            "SKETCH",
                            "FILTER",
                            "SCHEMA",
                            "SEQUENCE",
                            "BRANCH",
                            "TAG",
                        ],
                        self.peek(),
                        pos,
                    ))
                }
            }
            Token::Alter => {
                // Disambiguate ALTER USER / ALTER QUEUE / ALTER TABLE without
                // committing to a path until we've seen the target.
                // We peek the *next* token (without consuming) and
                // dispatch accordingly.
                let next = self.peek_next()?.clone();
                if matches!(next, Token::Ident(ref s) if s.eq_ignore_ascii_case("USER")) {
                    self.advance()?; // consume ALTER
                    let stmt = self.parse_alter_user_statement()?;
                    Ok(SqlCommand::AlterUser(stmt))
                } else if matches!(next, Token::Queue) {
                    self.advance()?; // consume ALTER
                    self.advance()?; // consume QUEUE
                    expect_query!(self, self.parse_alter_queue_body(), "ALTER QUEUE produced unexpected kind", QueryExpr::AlterQueue(q) => SqlCommand::AlterQueue(q))
                } else if matches!(next, Token::Metric) {
                    self.advance()?; // consume ALTER
                    self.advance()?; // consume METRIC
                    expect_query!(self, self.parse_alter_metric_body(), "ALTER METRIC produced unexpected kind", QueryExpr::AlterMetric(q) => SqlCommand::AlterMetric(q))
                } else if matches!(next, Token::Graph) {
                    // Issue #801 — `ALTER GRAPH name ADD|DROP ANALYTICS ...`
                    expect_query!(self, self.parse_alter_graph_query(), "ALTER GRAPH produced unexpected query kind", QueryExpr::AlterTable(q) => SqlCommand::AlterTable(q))
                } else if matches!(next, Token::Table | Token::Collection)
                    || matches!(next, Token::Ident(ref s) if s.eq_ignore_ascii_case("COLLECTION"))
                {
                    // Issue #522 — `ALTER COLLECTION` shares the AlterTable AST.
                    expect_query!(self, self.parse_alter_table_query(), "ALTER TABLE produced unexpected query kind", QueryExpr::AlterTable(q) => SqlCommand::AlterTable(q))
                } else if let Some(err) =
                    ParseError::unsupported_recognized_token(&next, self.position())
                {
                    Err(err)
                } else {
                    expect_query!(self, self.parse_alter_table_query(), "ALTER produced unexpected query kind", QueryExpr::AlterTable(q) => SqlCommand::AlterTable(q))
                }
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("GRANT") => {
                self.parse_grant_statement().map(SqlCommand::Grant)
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("REVOKE") => {
                self.parse_revoke_statement().map(SqlCommand::Revoke)
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("EVENTS") => {
                self.advance()?;
                if self.consume_ident_ci("BACKFILL")? {
                    return Err(self.syntax_error("EVENTS BACKFILL STATUS is not implemented; EVENTS BACKFILL runtime is available but durable progress tracking is not"));
                }
                self.expect_kw_ci("STATUS")?;
                self.parse_events_status_table().map(SqlCommand::Select)
            }
            Token::Attach => {
                let expr = self.parse_attach_policy()?;
                Ok(SqlCommand::IamPolicy(expr))
            }
            Token::Detach => {
                let expr = self.parse_detach_policy()?;
                Ok(SqlCommand::IamPolicy(expr))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("SIMULATE") => {
                let expr = self.parse_simulate_policy()?;
                Ok(SqlCommand::IamPolicy(expr))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("LINT") => {
                let expr = self.parse_lint_policy()?;
                Ok(SqlCommand::IamPolicy(expr))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("MIGRATE") => {
                // `MIGRATE POLICY MODE TO ...` is the S5B (#714) path.
                // Lookahead one token because `MIGRATE` is otherwise
                // unused at this layer.
                let next = self.peek_next()?.clone();
                let is_policy_mode = matches!(&next, Token::Policy)
                    || matches!(&next, Token::Ident(name)
                        if name.eq_ignore_ascii_case("POLICY"));
                if is_policy_mode {
                    let expr = self.parse_migrate_policy_mode()?;
                    return Ok(SqlCommand::IamPolicy(expr));
                }
                Err(self.expected(vec!["POLICY"]))
            }
            Token::Ident(name) if is_vcs_command_head(name) => {
                self.parse_vcs_command().map(SqlCommand::Vcs)
            }
            // RESOLVE CONFLICT is the VCS working-set verb. The frontend only
            // routes RESOLVE here when CONFLICT follows; plain RESOLVE / RESOLVE
            // CONFIG stays on the config surface and never reaches this arm.
            Token::Ident(name) if name.eq_ignore_ascii_case("RESOLVE") => {
                self.parse_vcs_command().map(SqlCommand::Vcs)
            }
            Token::Set => {
                self.advance()?;
                if self.consume_ident_ci("CONFIG")? {
                    let full_key = self.parse_dotted_admin_path(true)?;
                    self.expect(Token::Eq)?;
                    let value = self.parse_literal_value()?;
                    Ok(SqlCommand::SetConfig {
                        key: full_key,
                        value,
                    })
                } else if self.consume_ident_ci("SECRET")? {
                    let key =
                        Self::normalize_secret_admin_path(self.parse_dotted_admin_path(true)?);
                    self.expect(Token::Eq)?;
                    let value = self.parse_literal_value()?;
                    Ok(SqlCommand::SetSecret { key, value })
                } else if self.consume(&Token::Kv)? {
                    let key = self.parse_dotted_admin_path(true)?;
                    self.expect(Token::Eq)?;
                    let value = self.parse_literal_value()?;
                    Ok(SqlCommand::SetKv { key, value })
                } else if self.consume_ident_ci("TENANT")? {
                    // SET TENANT 'id'  |  SET TENANT = 'id'  |
                    // SET TENANT NULL  |  SET TENANT = NULL
                    let _ = self.consume(&Token::Eq)?;
                    if self.consume_ident_ci("NULL")? {
                        Ok(SqlCommand::SetTenant(None))
                    } else {
                        let value = self.parse_literal_value()?;
                        match value {
                            Value::Text(s) => Ok(SqlCommand::SetTenant(Some(s.to_string()))),
                            Value::Null => Ok(SqlCommand::SetTenant(None)),
                            other => Err(self.syntax_error(format!(
                                "SET TENANT expects a text literal or NULL, got {other:?}"
                            ))),
                        }
                    }
                } else {
                    Err(self.expected(vec!["CONFIG", "SECRET", "KV", "TENANT"]))
                }
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("APPLY") => {
                self.advance()?;
                expect_query!(self, self.parse_apply_migration(), "APPLY MIGRATION produced unexpected kind", QueryExpr::ApplyMigration(q) => SqlCommand::ApplyMigration(q))
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("RESET") => {
                // RESET TENANT clears session-local tenant state; every
                // other RESET shape in this parser belongs to the VCS
                // working-set command (`RESET [HARD|SOFT|MIXED] TO ...`).
                if matches!(self.peek_next()?, Token::Ident(next) if next.eq_ignore_ascii_case("TENANT"))
                {
                    self.advance()?;
                    self.advance()?;
                    Ok(SqlCommand::SetTenant(None))
                } else {
                    self.parse_vcs_command().map(SqlCommand::Vcs)
                }
            }
            Token::Ident(name)
                if name.eq_ignore_ascii_case("DESCRIBE") || name.eq_ignore_ascii_case("DESC") =>
            {
                self.parse_describe_command()
            }
            Token::Desc => self.parse_describe_command(),
            Token::Ident(name) if name.eq_ignore_ascii_case("SCRUB") => {
                self.advance()?;
                let background = self.consume_ident_ci("BACKGROUND")?;
                let budget = if self.consume_ident_ci("BUDGET")? {
                    Some(self.parse_positive_u64_slot("scrub budget")?)
                } else {
                    None
                };
                Ok(SqlCommand::Scrub { background, budget })
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("SHOW") => {
                self.advance()?;
                if self.consume(&Token::Create)? || self.consume_ident_ci("CREATE")? {
                    if !(self.consume(&Token::Table)? || self.consume_ident_ci("TABLE")?) {
                        return Err(self.expected(vec!["TABLE"]));
                    }
                    let collection = self.parse_dotted_admin_path(false)?;
                    Ok(SqlCommand::Select(filtered_catalog_table(
                        "red.show_create",
                        "collection",
                        collection,
                    )))
                } else if self.consume_ident_ci("CONFIG")? {
                    // Accept dotted prefixes the same way SET CONFIG does
                    // (`SHOW CONFIG durability.mode`), and empty prefix
                    // (`SHOW CONFIG`) for a catalog-wide listing.
                    let prefix = if !(self.check(&Token::Eof)
                        || self.check(&Token::As)
                        || self.check(&Token::Format))
                    {
                        Some(self.parse_dotted_admin_path(true)?)
                    } else {
                        None
                    };
                    let as_json = if self.consume(&Token::As)? || self.consume(&Token::Format)? {
                        if !self.consume(&Token::Json)? {
                            return Err(self.expected(vec!["JSON"]));
                        }
                        true
                    } else {
                        false
                    };
                    Ok(SqlCommand::ShowConfig { prefix, as_json })
                } else if self.consume_ident_ci("COLLECTIONS")? {
                    let mut query = TableQuery::new("red.collections");
                    let include_internal = self.parse_including_internal()?;
                    self.parse_table_clauses(&mut query)?;
                    if !include_internal {
                        let hide_internal = Filter::compare(
                            FieldRef::column("", "internal"),
                            CompareOp::Eq,
                            Value::Boolean(false),
                        );
                        query.filter = Some(match query.filter.take() {
                            Some(filter) => filter.and(hide_internal),
                            None => hide_internal,
                        });
                    }
                    Ok(SqlCommand::Select(query))
                } else if self.consume_ident_ci("TABLES")? {
                    Ok(SqlCommand::Select(parse_show_collections_by_model(
                        self, "table",
                    )?))
                } else if self.consume_ident_ci("QUEUES")? {
                    // Issue #535 — `SHOW QUEUES` desugars to the `red.queues`
                    // virtual table; without `INCLUDING INTERNAL`, DLQ targets
                    // and auto-created queues are hidden via `internal = false`.
                    let mut query = TableQuery::new("red.queues");
                    let include_internal = self.parse_including_internal()?;
                    self.parse_table_clauses(&mut query)?;
                    if !include_internal {
                        add_table_filter(
                            &mut query,
                            Filter::compare(
                                FieldRef::column("", "internal"),
                                CompareOp::Eq,
                                Value::Boolean(false),
                            ),
                        );
                    }
                    Ok(SqlCommand::Select(query))
                } else if self.consume_ident_ci("BRANCHES")? {
                    self.parse_show_vcs_ref_table("red.branches")
                } else if self.consume_ident_ci("TAGS")? {
                    self.parse_show_vcs_ref_table("red.tags")
                } else if self.consume(&Token::Vectors)? || self.consume_ident_ci("VECTORS")? {
                    Ok(SqlCommand::Select(parse_show_collections_by_model(
                        self, "vector",
                    )?))
                } else if self.consume_ident_ci("DOCUMENTS")? {
                    Ok(SqlCommand::Select(parse_show_collections_by_model(
                        self, "document",
                    )?))
                } else if self.consume(&Token::Timeseries)?
                    || self.consume_ident_ci("TIMESERIES")?
                {
                    Ok(SqlCommand::Select(parse_show_collections_by_model(
                        self,
                        "timeseries",
                    )?))
                } else if self.consume_ident_ci("GRAPHS")? {
                    Ok(SqlCommand::Select(parse_show_collections_by_model(
                        self, "graph",
                    )?))
                } else if self.consume_ident_ci("CONFIGS")? {
                    Ok(SqlCommand::Select(parse_show_collections_by_model(
                        self, "config",
                    )?))
                } else if self.consume_ident_ci("VAULTS")? {
                    Ok(SqlCommand::Select(parse_show_collections_by_model(
                        self, "vault",
                    )?))
                } else if self.consume(&Token::Kv)?
                    || self.consume_ident_ci("KV")?
                    || self.consume_ident_ci("KVS")?
                {
                    Ok(SqlCommand::Select(parse_show_collections_by_model(
                        self, "kv",
                    )?))
                } else if self.consume(&Token::Schema)? || self.consume_ident_ci("SCHEMA")? {
                    let collection = self.parse_dotted_admin_path(false)?;
                    Ok(SqlCommand::Select(filtered_catalog_table(
                        "red.columns",
                        "collection",
                        collection,
                    )))
                } else if self.consume_ident_ci("INDICES")? || self.consume_ident_ci("INDEXES")? {
                    let mut query = TableQuery::new("red.show_indexes");
                    if self.consume(&Token::On)? {
                        let head = self.collection_name_segment(true)?;
                        let collection = self.finish_collection_name(head, false)?;
                        let filter = Filter::Compare {
                            field: FieldRef::column("", "table"),
                            op: CompareOp::Eq,
                            value: Value::text(collection),
                        };
                        query.where_expr = Some(filter_to_expr(&filter));
                        query.filter = Some(filter);
                    }
                    self.parse_table_clauses(&mut query)?;
                    Ok(SqlCommand::Select(query))
                } else if self.consume_ident_ci("POLICIES")? {
                    if self.consume(&Token::For)? || self.consume_ident_ci("FOR")? {
                        let principal = self.parse_iam_principal_kind()?;
                        return Ok(SqlCommand::IamPolicy(QueryExpr::ShowPolicies {
                            filter: Some(principal),
                        }));
                    }
                    let mut query = TableQuery::new("red.policies");
                    let collection_filter =
                        if self.consume(&Token::On)? || self.consume_ident_ci("ON")? {
                            let collection = self.parse_dotted_admin_path(false)?;
                            Some(Filter::Compare {
                                field: FieldRef::TableColumn {
                                    table: String::new(),
                                    column: "collection".to_string(),
                                },
                                op: CompareOp::Eq,
                                value: Value::text(collection),
                            })
                        } else {
                            None
                        };
                    self.parse_table_clauses(&mut query)?;
                    if let Some(collection_filter) = collection_filter {
                        let combined = match query.filter.take() {
                            Some(existing) => {
                                Filter::And(Box::new(collection_filter), Box::new(existing))
                            }
                            None => collection_filter,
                        };
                        query.where_expr = Some(filter_to_expr(&combined));
                        query.filter = Some(combined);
                    }
                    Ok(SqlCommand::Select(query))
                } else if self.consume_ident_ci("STATS")? {
                    let mut query = TableQuery::new("red.stats");
                    // Optional `FOR` keyword: `SHOW STATS FOR <collection>`
                    // desugars identically to `SHOW STATS <collection>`.
                    let _ = self.consume(&Token::For)?;
                    let collection = self.optional_ident_or_string()?;
                    self.parse_table_clauses(&mut query)?;
                    if let Some(collection) = collection {
                        append_table_filter_and_expr(
                            &mut query,
                            Filter::compare(
                                FieldRef::column("red.stats", "collection"),
                                CompareOp::Eq,
                                Value::text(collection),
                            ),
                        );
                    }
                    Ok(SqlCommand::Select(query))
                } else if self.consume_ident_ci("SAMPLE")? {
                    let mut query = TableQuery::new(&self.expect_ident()?);
                    query.limit = if self.consume(&Token::Limit)? {
                        Some(self.parse_integer()? as u64)
                    } else {
                        Some(10)
                    };
                    Ok(SqlCommand::Select(query))
                } else if self.consume_ident_ci("SECRET")? || self.consume_ident_ci("SECRETS")? {
                    let prefix = if !self.check(&Token::Eof) {
                        Some(Self::normalize_secret_admin_path(
                            self.parse_dotted_admin_path(true)?,
                        ))
                    } else {
                        None
                    };
                    Ok(SqlCommand::ShowSecrets { prefix })
                } else if self.consume_ident_ci("TENANT")? {
                    Ok(SqlCommand::ShowTenant)
                } else if let Some(expr) = self.parse_show_iam_after_show()? {
                    Ok(SqlCommand::IamPolicy(expr))
                } else {
                    Err(self.expected(vec![
                        "CONFIG",
                        "SECRET",
                        "SECRETS",
                        "COLLECTIONS",
                        "TABLES",
                        "QUEUES",
                        "VECTORS",
                        "DOCUMENTS",
                        "TIMESERIES",
                        "GRAPHS",
                        "KV",
                        "SCHEMA",
                        "INDICES",
                        "INDEXES",
                        "SAMPLE",
                        "POLICIES",
                        "STATS",
                        "TENANT",
                        "EFFECTIVE",
                    ]))
                }
            }
            // Transaction modes are accepted in either order, with or without commas.
            Token::Begin | Token::Start => {
                self.advance()?;
                let _ = self.consume(&Token::Work)? || self.consume(&Token::Transaction)?;
                let mut isolation = None;
                let mut read_only = false;
                let mut needs_mode = false;
                loop {
                    if self.consume_ident_ci("ISOLATION")? {
                        self.expect(Token::Level)?;
                        isolation = Some(self.parse_begin_isolation_level()?);
                    } else if self.consume_ident_ci("READ")? {
                        if self.consume_ident_ci("ONLY")? {
                            read_only = true;
                        } else if self.consume_ident_ci("WRITE")? {
                            read_only = false;
                        } else {
                            return Err(self.expected(vec!["ONLY", "WRITE"]));
                        }
                    } else if needs_mode {
                        return Err(self.expected(vec![
                            "ISOLATION LEVEL",
                            "READ ONLY",
                            "READ WRITE",
                        ]));
                    } else {
                        break;
                    }
                    needs_mode = self.consume(&Token::Comma)?;
                }
                Ok(SqlCommand::TransactionControl(if read_only {
                    TxnControl::BeginReadOnly(isolation)
                } else {
                    TxnControl::Begin(isolation)
                }))
            }
            // COMMIT [WORK | TRANSACTION]
            Token::Commit => {
                self.advance()?;
                let _ = self.consume(&Token::Work)? || self.consume(&Token::Transaction)?;
                Ok(SqlCommand::TransactionControl(TxnControl::Commit))
            }
            // ROLLBACK [WORK | TRANSACTION] [TO [SAVEPOINT] name]
            // ROLLBACK MIGRATION name
            Token::Rollback => {
                self.advance()?;
                if matches!(self.peek(), Token::Ident(n) if n.eq_ignore_ascii_case("MIGRATION")) {
                    expect_query!(self, self.parse_rollback_migration_after_keyword(), "ROLLBACK MIGRATION produced unexpected kind", QueryExpr::RollbackMigration(q) => SqlCommand::RollbackMigration(q))
                } else {
                    let _ = self.consume(&Token::Work)? || self.consume(&Token::Transaction)?;
                    if self.consume(&Token::To)? {
                        let _ = self.consume(&Token::Savepoint)?;
                        let name = self.expect_ident()?;
                        Ok(SqlCommand::TransactionControl(
                            TxnControl::RollbackToSavepoint(name),
                        ))
                    } else {
                        Ok(SqlCommand::TransactionControl(TxnControl::Rollback))
                    }
                }
            }
            // SAVEPOINT name
            Token::Savepoint => {
                self.advance()?;
                let name = self.expect_ident()?;
                Ok(SqlCommand::TransactionControl(TxnControl::Savepoint(name)))
            }
            // RELEASE [SAVEPOINT] name
            Token::Release => {
                self.advance()?;
                let _ = self.consume(&Token::Savepoint)?;
                let name = self.expect_ident()?;
                Ok(SqlCommand::TransactionControl(
                    TxnControl::ReleaseSavepoint(name),
                ))
            }
            // VACUUM [FULL] [table]
            Token::Vacuum => {
                self.advance()?;
                let full = self.consume(&Token::Full)?;
                let target = if self.check(&Token::Eof) {
                    None
                } else {
                    Some(self.expect_ident()?)
                };
                Ok(SqlCommand::Maintenance(MaintenanceCommand::Vacuum {
                    target,
                    full,
                }))
            }
            // REFRESH MATERIALIZED VIEW name
            Token::Refresh => {
                self.advance()?;
                self.expect(Token::Materialized)?;
                self.expect(Token::View)?;
                let name = self.expect_ident()?;
                Ok(SqlCommand::RefreshMaterializedView(
                    RefreshMaterializedViewQuery { name },
                ))
            }
            // ANALYZE [table]
            Token::Analyze => {
                self.advance()?;
                let target = if self.check(&Token::Eof) {
                    None
                } else {
                    Some(self.expect_ident()?)
                };
                Ok(SqlCommand::Maintenance(MaintenanceCommand::Analyze {
                    target,
                }))
            }
            // COPY table FROM 'path' [WITH (...)] [DELIMITER 'x'] [HEADER [true|false]]
            //
            // Accepts both PG-style `WITH (FORMAT csv, HEADER true)` and the
            // short-form `DELIMITER ',' HEADER`. The only supported format
            // today is CSV.
            Token::Copy => {
                self.advance()?;
                let table = self.parse_collection_name()?;
                self.expect(Token::From)?;
                let path = self.parse_string()?;

                let mut delimiter: Option<char> = None;
                let mut has_header = false;
                let format = CopyFormat::Csv;

                // Optional `WITH (FORMAT csv, HEADER true, DELIMITER ',')` block.
                // `WITH` is a reserved keyword token — accept both the keyword
                // form and the ident form that non-CTE callers sometimes emit.
                if self.consume(&Token::With)? || self.consume_ident_ci("WITH")? {
                    self.expect(Token::LParen)?;
                    loop {
                        if self.consume(&Token::Format)? || self.consume_ident_ci("FORMAT")? {
                            let _ = self.consume(&Token::Eq)?;
                            // Only CSV for now — accept the ident and move on.
                            let _ = self.expect_ident()?;
                        } else if self.consume(&Token::Header)? {
                            let _ = self.consume(&Token::Eq)?;
                            // Accept `HEADER`, `HEADER = true`, `HEADER = false`,
                            // or an ident spelling of true/false.
                            has_header = match self.peek().clone() {
                                Token::True => {
                                    self.advance()?;
                                    true
                                }
                                Token::False => {
                                    self.advance()?;
                                    false
                                }
                                Token::Ident(ref n) if n.eq_ignore_ascii_case("true") => {
                                    self.advance()?;
                                    true
                                }
                                Token::Ident(ref n) if n.eq_ignore_ascii_case("false") => {
                                    self.advance()?;
                                    false
                                }
                                _ => true,
                            };
                        } else if self.consume(&Token::Delimiter)? {
                            let _ = self.consume(&Token::Eq)?;
                            let s = self.parse_string()?;
                            delimiter = s.chars().next();
                        } else {
                            break;
                        }
                        if !self.consume(&Token::Comma)? {
                            break;
                        }
                    }
                    self.expect(Token::RParen)?;
                }

                // Short form clauses outside WITH (in either order).
                loop {
                    if self.consume(&Token::Delimiter)? {
                        let s = self.parse_string()?;
                        delimiter = s.chars().next();
                    } else if self.consume(&Token::Header)? {
                        has_header = true;
                    } else {
                        break;
                    }
                }

                Ok(SqlCommand::CopyFrom(CopyFromQuery {
                    table,
                    path,
                    format,
                    delimiter,
                    has_header,
                }))
            }
            other => Err(ParseError::expected(
                vec![
                    "SELECT",
                    "FROM",
                    "INSERT",
                    "UPDATE",
                    "DELETE",
                    "EXPLAIN",
                    "CREATE",
                    "DROP",
                    "ALTER",
                    "SET",
                    "SHOW",
                    "BEGIN",
                    "COMMIT",
                    "ROLLBACK",
                    "SAVEPOINT",
                    "RELEASE",
                    "START",
                    "VACUUM",
                    "ANALYZE",
                    "COPY",
                    "REFRESH",
                    "DESCRIBE",
                    "DESC",
                ],
                other,
                self.position(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frontend(input: &str) -> FrontendStatement {
        parse_frontend(input)
            .unwrap_or_else(|err| panic!("failed to parse frontend {input:?}: {err:?}"))
    }

    fn expr(input: &str) -> QueryExpr {
        frontend(input).into_query_expr()
    }

    fn sql_command(input: &str) -> SqlCommand {
        sql_command_result(input)
            .unwrap_or_else(|err| panic!("failed to parse SQL command {input:?}: {err:?}"))
    }

    fn sql_command_result(input: &str) -> Result<SqlCommand, ParseError> {
        let mut parser = Parser::new(input)?;
        parser.parse_sql_command()
    }

    fn assert_text(value: &Value, expected: &str) {
        match value {
            Value::Text(text) => assert_eq!(text.as_ref(), expected),
            other => panic!("expected text {expected:?}, got {other:?}"),
        }
    }

    fn assert_frontend_errs(inputs: &[&str]) {
        for input in inputs {
            assert!(parse_frontend(input).is_err(), "expected err for {input:?}");
        }
    }

    fn assert_cmd_errs(inputs: &[&str]) {
        for input in inputs {
            assert!(
                sql_command_result(input).is_err(),
                "expected err for {input:?}"
            );
        }
    }

    macro_rules! assert_expr {
        ($sql:expr, $($pat:tt)+) => {
            assert!(matches!(expr($sql), $($pat)+), "unexpected expr for {:?}", $sql);
        };
    }

    macro_rules! assert_cmd {
        ($sql:expr, $($pat:tt)+) => {
            assert!(matches!(sql_command($sql), $($pat)+), "unexpected cmd for {:?}", $sql);
        };
    }

    macro_rules! extract_expr {
        ($sql:expr, $pat:pat => $val:expr) => {
            match expr($sql) {
                $pat => $val,
                other => panic!("unexpected expr for {:?}: {other:?}", $sql),
            }
        };
    }

    macro_rules! extract_cmd {
        ($sql:expr, $pat:pat => $val:expr) => {
            match sql_command($sql) {
                $pat => $val,
                other => panic!("unexpected cmd for {:?}: {other:?}", $sql),
            }
        };
    }

    macro_rules! assert_round_trips {
        (full; $( ($sql:expr, $pat:pat) ),+ $(,)?) => {
            $(
                assert!(matches!(sql_command($sql), $pat), "unexpected command for {}", $sql);
                assert!(
                    matches!(sql_command($sql).into_statement().into_command(), $pat),
                    "statement round trip changed command for {}",
                    $sql
                );
                assert!(
                    !matches!(
                        sql_command($sql).into_query_expr(),
                        QueryExpr::Table(TableQuery { table, .. }) if table.is_empty()
                    ),
                    "lowering produced an empty table placeholder for {}",
                    $sql
                );
            )+
        };
        (stmt; $( ($sql:expr, $pat:pat) ),+ $(,)?) => {
            $(
                assert!(matches!(sql_command($sql), $pat), "unexpected command for {}", $sql);
                assert!(
                    matches!(sql_command($sql).into_statement().into_command(), $pat),
                    "statement round trip changed command for {}",
                    $sql
                );
            )+
        };
    }

    #[test]
    fn parse_frontend_routes_core_sql_statements() {
        let FrontendStatement::Sql(SqlStatement::Query(SqlQuery::Select(q))) =
            frontend("SELECT * FROM users")
        else {
            panic!("SELECT should route to SqlStatement::Query::Select");
        };
        assert_eq!(q.table, "users");

        let q = extract_expr!("INSERT INTO users (id, name) VALUES (1, 'ada')", QueryExpr::Insert(q) => q);
        assert_eq!((q.table.as_str(), q.values.len()), ("users", 1));
        assert_eq!(q.columns, vec!["id", "name"]);

        let q =
            extract_expr!("UPDATE users SET name = 'ada' WHERE id = 1", QueryExpr::Update(q) => q);
        assert_eq!(
            (q.table.as_str(), q.assignments[0].0.as_str()),
            ("users", "name")
        );

        let q = extract_expr!("DELETE FROM users WHERE id = 1", QueryExpr::Delete(q) => q);
        assert_eq!(q.table, "users");
        assert!(q.filter.is_some());

        let q =
            extract_expr!("CREATE TABLE users (id INT, name TEXT)", QueryExpr::CreateTable(q) => q);
        assert_eq!(
            (
                q.collection_model,
                q.name.as_str(),
                q.columns[0].name.as_str()
            ),
            (CollectionModel::Table, "users", "id")
        );

        let q = extract_expr!("DROP TABLE IF EXISTS users", QueryExpr::DropTable(q) => q);
        assert_eq!((q.name.as_str(), q.if_exists), ("users", true));
    }

    #[test]
    fn parse_frontend_routes_admin_and_catalog_sql() {
        let q = extract_expr!("SHOW COLLECTIONS", QueryExpr::Table(q) => q);
        assert_eq!(q.table, "red.collections");
        assert!(q.filter.is_some());

        let q = extract_expr!("SHOW TABLES LIMIT 5", QueryExpr::Table(q) => q);
        assert_eq!(
            (q.table.as_str(), q.limit, q.filter.is_some()),
            ("red.collections", Some(5), true)
        );

        assert_expr!("SHOW CONFIG durability.mode", QueryExpr::ShowConfig { prefix: Some(p), as_json: false } if p == "durability.mode");
        assert_expr!(
            "SHOW CONFIG",
            QueryExpr::ShowConfig {
                prefix: None,
                as_json: false
            }
        );
        assert_expr!("SHOW CONFIG runtime.result_cache AS JSON", QueryExpr::ShowConfig { prefix: Some(p), as_json: true } if p == "runtime.result_cache");
        assert_expr!(
            "SHOW CONFIG FORMAT JSON",
            QueryExpr::ShowConfig {
                prefix: None,
                as_json: true
            }
        );

        let (key, value) = extract_expr!("SET CONFIG durability.mode = 'sync'", QueryExpr::SetConfig { key, value } => (key, value));
        assert_eq!(key, "durability.mode");
        assert_text(&value, "sync");

        let (key, value) = extract_expr!("SET SECRET provider.api_key = 'sk_test'", QueryExpr::SetSecret { key, value } => (key, value));
        assert_eq!(key, "provider.api_key");
        assert_text(&value, "sk_test");

        assert_expr!("SET SECRET red.secrets.provider.api_key = 'sk_test'", QueryExpr::SetSecret { key, .. } if key == "red.secret.provider.api_key");
        assert_expr!("DELETE SECRET provider.api_key", QueryExpr::DeleteSecret { key } if key == "provider.api_key");
        assert_expr!("DELETE SECRET red.secrets.provider.api_key", QueryExpr::DeleteSecret { key } if key == "red.secret.provider.api_key");
        assert_expr!("SHOW SECRETS provider", QueryExpr::ShowSecrets { prefix: Some(p) } if p == "provider");
        assert_expr!("SHOW SECRETS red.secrets.provider", QueryExpr::ShowSecrets { prefix: Some(p) } if p == "red.secret.provider");
        assert_expr!("SET TENANT 'acme'", QueryExpr::SetTenant(Some(t)) if t == "acme");
        assert_expr!("RESET TENANT", QueryExpr::SetTenant(None));
        assert_expr!("SHOW TENANT", QueryExpr::ShowTenant);
        assert_expr!(
            "BEGIN ISOLATION LEVEL SNAPSHOT",
            QueryExpr::TransactionControl(TxnControl::Begin(Some(
                IsolationLevel::SnapshotIsolation
            )))
        );
        assert_expr!("ROLLBACK TO SAVEPOINT sp1", QueryExpr::TransactionControl(TxnControl::RollbackToSavepoint(n)) if n == "sp1");
        assert_expr!("VACUUM FULL users", QueryExpr::MaintenanceCommand(MaintenanceCommand::Vacuum { target: Some(t), full: true }) if t == "users");
    }

    #[test]
    fn config_paths_accept_reserved_words_as_the_first_segment() {
        for (query, expected) in [
            ("SET CONFIG queue.max_wait_ms = 1", "queue.max_wait_ms"),
            (
                "SET CONFIG kv.watch.idle_timeout_ms = 1",
                "kv.watch.idle_timeout_ms",
            ),
            (
                "SET CONFIG server.max_body_size = 1",
                "server.max_body_size",
            ),
            (
                "SET CONFIG timeseries.default_chunk_size = 1",
                "timeseries.default_chunk_size",
            ),
        ] {
            assert_expr!(query, QueryExpr::SetConfig { key, .. } if key == expected);
        }
        assert_expr!("SHOW CONFIG queue.max_wait_ms", QueryExpr::ShowConfig { prefix: Some(p), as_json: false } if p == "queue.max_wait_ms");
    }

    #[test]
    fn parse_frontend_routes_extended_schema_sql() {
        assert_expr!("CREATE SCHEMA IF NOT EXISTS app", QueryExpr::CreateSchema(CreateSchemaQuery { name, if_not_exists: true }) if name == "app");
        assert_expr!("DROP SCHEMA IF EXISTS app CASCADE", QueryExpr::DropSchema(DropSchemaQuery { name, if_exists: true, cascade: true }) if name == "app");
        assert_expr!("CREATE SEQUENCE IF NOT EXISTS seq START WITH 10 INCREMENT BY 2", QueryExpr::CreateSequence(CreateSequenceQuery { name, if_not_exists: true, start: 10, increment: 2 }) if name == "seq");
        assert_expr!("DROP SEQUENCE IF EXISTS seq", QueryExpr::DropSequence(DropSequenceQuery { name, if_exists: true }) if name == "seq");

        let copy = extract_expr!("COPY users FROM '/tmp/u.csv' WITH (FORMAT = csv, HEADER = true, DELIMITER = ';')", QueryExpr::CopyFrom(c) => c);
        assert_eq!(
            (
                copy.table.as_str(),
                copy.path.as_str(),
                copy.format,
                copy.delimiter,
                copy.has_header
            ),
            ("users", "/tmp/u.csv", CopyFormat::Csv, Some(';'), true)
        );

        let view = extract_expr!(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS mv WITH RETENTION 1 h AS SELECT id FROM users REFRESH EVERY 5 s",
            QueryExpr::CreateView(v) => v
        );
        assert_eq!(
            (
                view.name.as_str(),
                view.materialized,
                view.if_not_exists,
                view.retention_duration_ms,
                view.refresh_every_ms
            ),
            ("mv", true, true, Some(3_600_000), Some(5_000))
        );
        assert!(matches!(*view.query, QueryExpr::Table(_)));

        assert_expr!("DROP MATERIALIZED VIEW IF EXISTS mv", QueryExpr::DropView(DropViewQuery { name, materialized: true, if_exists: true }) if name == "mv");
        assert_expr!("REFRESH MATERIALIZED VIEW mv", QueryExpr::RefreshMaterializedView(RefreshMaterializedViewQuery { name }) if name == "mv");
    }

    #[test]
    fn parse_frontend_routes_fdw_policy_auth_and_migrations() {
        let server = extract_expr!(
            "CREATE SERVER IF NOT EXISTS csvsrv FOREIGN DATA WRAPPER csv OPTIONS (path '/data')",
            QueryExpr::CreateServer(s) => s
        );
        assert_eq!(
            (
                server.name.as_str(),
                server.wrapper.as_str(),
                server.if_not_exists
            ),
            ("csvsrv", "csv", true)
        );
        assert_eq!(
            server.options,
            vec![("path".to_string(), "/data".to_string())]
        );

        let table = extract_expr!(
            "CREATE FOREIGN TABLE IF NOT EXISTS ext_users (id INT, name TEXT) SERVER csvsrv OPTIONS (file 'users.csv')",
            QueryExpr::CreateForeignTable(t) => t
        );
        assert_eq!(
            (
                table.name.as_str(),
                table.server.as_str(),
                table.if_not_exists,
                table.columns.len(),
                table.columns[0].not_null
            ),
            ("ext_users", "csvsrv", true, 2, false)
        );

        assert_expr!("DROP SERVER IF EXISTS csvsrv CASCADE", QueryExpr::DropServer(DropServerQuery { name, if_exists: true, cascade: true }) if name == "csvsrv");
        assert_expr!("DROP FOREIGN TABLE IF EXISTS ext_users", QueryExpr::DropForeignTable(DropForeignTableQuery { name, if_exists: true }) if name == "ext_users");

        let policy = extract_expr!(
            "CREATE POLICY readonly ON NODES OF mygraph FOR SELECT TO analytics USING (public = 1)",
            QueryExpr::CreatePolicy(p) => p
        );
        assert_eq!(
            (
                policy.name.as_str(),
                policy.table.as_str(),
                policy.action,
                policy.role.as_deref(),
                policy.target_kind.as_ident()
            ),
            (
                "readonly",
                "mygraph",
                Some(PolicyAction::Select),
                Some("analytics"),
                "nodes"
            )
        );

        assert_expr!("DROP POLICY IF EXISTS readonly ON mygraph", QueryExpr::DropPolicy(DropPolicyQuery { name, table, if_exists: true }) if name == "readonly" && table == "mygraph");
        assert_expr!("GRANT SELECT ON TABLE public.users TO tenant1.alice", QueryExpr::Grant(g) if g.actions == vec!["SELECT"] && g.objects[0].schema.as_deref() == Some("public"));
        assert_expr!("REVOKE GRANT OPTION FOR USAGE ON SCHEMA analytics FROM GROUP analysts", QueryExpr::Revoke(r) if r.grant_option_for && !r.all);
        assert_expr!("ALTER USER bob ENABLE SET search_path TO 'public'", QueryExpr::AlterUser(u) if u.username == "bob" && u.attributes.len() == 2);
        assert_expr!("CREATE USER tenant1.alice WITH PASSWORD 'pw' ROLE write", QueryExpr::CreateUser(u) if u.tenant.as_deref() == Some("tenant1") && u.username == "alice" && u.password == "pw" && u.role == "write");
        assert_expr!("CREATE POLICY 'readonly' AS '{\"Statement\":[]}'", QueryExpr::CreateIamPolicy { id, json } if id == "readonly" && json == "{\"Statement\":[]}");
        assert_expr!("DROP POLICY 'readonly'", QueryExpr::DropIamPolicy { id } if id == "readonly");
        assert_expr!("CREATE MIGRATION m2 DEPENDS ON m0 BATCH 10 ROWS AS CREATE TABLE accounts (id INT)", QueryExpr::CreateMigration(m) if m.name == "m2" && m.depends_on == vec!["m0".to_string()] && m.batch_size == Some(10));
        assert_expr!("APPLY MIGRATION * FOR TENANT tenant1", QueryExpr::ApplyMigration(a) if a.for_tenant.as_deref() == Some("tenant1"));
        assert_expr!("ROLLBACK MIGRATION m2", QueryExpr::RollbackMigration(RollbackMigrationQuery { name }) if name == "m2");
        assert_expr!("EXPLAIN MIGRATION m2", QueryExpr::ExplainMigration(ExplainMigrationQuery { name }) if name == "m2");
    }

    #[test]
    fn parse_sql_statement_covers_statement_category_wrapping() {
        macro_rules! assert_stmt {
            ($( ($sql:expr, $pat:pat) ),+ $(,)?) => {
                $(
                    let stmt = Parser::new($sql)
                        .expect("lexer")
                        .parse_sql_statement()
                        .unwrap_or_else(|err| panic!("failed to parse {:?}: {err:?}", $sql));
                    assert!(matches!(stmt, $pat), "{}", $sql);
                )+
            };
        }
        assert_stmt!(
            (
                "SELECT * FROM users",
                SqlStatement::Query(SqlQuery::Select(_))
            ),
            (
                "INSERT INTO users (id) VALUES (1)",
                SqlStatement::Mutation(SqlMutation::Insert(_))
            ),
            (
                "CREATE SCHEMA app",
                SqlStatement::Schema(SqlSchemaCommand::CreateSchema(_))
            ),
            (
                "SET TENANT 'acme'",
                SqlStatement::Admin(SqlAdminCommand::SetTenant(_))
            ),
        );
    }

    #[test]
    fn parse_frontend_routes_non_sql_frontends() {
        assert_expr!(
            "KV GET settings.feature",
            QueryExpr::KvCommand(KvCommand::Get { model: CollectionModel::Kv, collection, key })
                if collection == "settings" && key == "feature"
        );
        assert_expr!(
            "WATCH CONFIG app PREFIX feature FROM LSN 7",
            QueryExpr::ConfigCommand(ConfigCommand::Watch { collection, key, prefix: true, from_lsn: Some(7) })
                if collection == "app" && key == "feature"
        );
        assert_expr!(
            "LIST CONFIG app PREFIX feature LIMIT 3 OFFSET 1",
            QueryExpr::ConfigCommand(ConfigCommand::List { collection, prefix: Some(p), limit: Some(3), offset: 1 })
                if collection == "app" && p == "feature"
        );

        for (sql, exp_model, exp_col, exp_prefix, exp_limit, exp_offset, exp_json) in [
            (
                "KV LIST settings PREFIX 'feature.' LIMIT 10 OFFSET 2",
                CollectionModel::Kv,
                "settings",
                Some("feature."),
                Some(10),
                2,
                false,
            ),
            (
                "LIST KV settings PREFIX feature LIMIT 10 OFFSET 2",
                CollectionModel::Kv,
                "settings",
                Some("feature"),
                Some(10),
                2,
                false,
            ),
            (
                "LIST VAULT secrets PREFIX api LIMIT 10 OFFSET 2",
                CollectionModel::Vault,
                "secrets",
                Some("api"),
                Some(10),
                2,
                false,
            ),
        ] {
            let (model, collection, prefix, limit, offset, as_json) = extract_expr!(
                sql,
                QueryExpr::KvCommand(KvCommand::List { model, collection, prefix, limit, offset, as_json }) => (model, collection, prefix, limit, offset, as_json)
            );
            assert_eq!(
                (
                    model,
                    collection.as_str(),
                    prefix.as_deref(),
                    limit,
                    offset,
                    as_json
                ),
                (exp_model, exp_col, exp_prefix, exp_limit, exp_offset, exp_json),
                "{sql}"
            );
        }
        assert_expr!(
            "KV LIST settings PREFIX feature AS JSON",
            QueryExpr::KvCommand(KvCommand::List { model: CollectionModel::Kv, collection, prefix: Some(p), as_json: true, .. })
                if collection == "settings" && p == "feature"
        );
        for (sql, exp_model, exp_col, exp_key, exp_lsn) in [
            (
                "WATCH sessions.user.* FROM LSN 3",
                CollectionModel::Kv,
                "sessions",
                "user",
                Some(3),
            ),
            (
                "WATCH VAULT secrets PREFIX api FROM LSN 7",
                CollectionModel::Vault,
                "secrets",
                "api",
                Some(7),
            ),
        ] {
            let (model, collection, key, prefix, from_lsn) = extract_expr!(
                sql,
                QueryExpr::KvCommand(KvCommand::Watch { model, collection, key, prefix, from_lsn }) => (model, collection, key, prefix, from_lsn)
            );
            assert_eq!(
                (model, collection.as_str(), key.as_str(), prefix, from_lsn),
                (exp_model, exp_col, exp_key, true, exp_lsn),
                "{sql}"
            );
        }

        assert_expr!(
            "INVALIDATE CONFIG app feature_flag",
            QueryExpr::ConfigCommand(ConfigCommand::InvalidVolatileOperation { operation, collection, key: Some(key) })
                if operation == "INVALIDATE" && collection == "app" && key == "feature_flag"
        );
        assert_expr!(
            "INVALIDATE TAGS [user:42, org:7] FROM sessions",
            QueryExpr::KvCommand(KvCommand::InvalidateTags { collection, tags })
                if collection == "sessions" && tags == vec!["user:42".to_string(), "org:7".to_string()]
        );

        let q = extract_expr!("EVENTS BACKFILL users WHERE status = 'active' TO audit LIMIT 10", QueryExpr::EventsBackfill(q) => q);
        assert_eq!(
            (
                q.collection.as_str(),
                q.where_filter.as_deref(),
                q.target_queue.as_str(),
                q.limit
            ),
            ("users", Some("status = 'active'"), "audit", Some(10))
        );

        let q = extract_expr!("EVENTS STATUS users LIMIT 2", QueryExpr::Table(q) => q);
        assert_eq!(
            (q.table.as_str(), q.limit, q.filter.is_some()),
            ("red.subscriptions", Some(2), true)
        );

        assert_expr!("EVENTS BACKFILL STATUS users", QueryExpr::EventsBackfillStatus { collection } if collection == "users");
        assert_frontend_errs(&["LIST UNKNOWN", "EVENTS UNKNOWN"]);
    }

    #[test]
    fn parse_frontend_routes_ranking_reads() {
        assert_expr!("RANK OF 42 IN page_rank", QueryExpr::RankOf(RankOfQuery { ranking, entity_id: 42 }) if ranking == "page_rank");
        assert_expr!("APPROX RANK OF 7 IN page_rank", QueryExpr::ApproxRankOf(RankOfQuery { ranking, entity_id: 7 }) if ranking == "page_rank");
        assert_expr!("RANK RANGE 1 TO 3 IN page_rank", QueryExpr::RankRange(RankRangeQuery { ranking, lo: 1, hi: 3 }) if ranking == "page_rank");
        assert_expr!("ZRANK page_rank 0", QueryExpr::RankOf(RankOfQuery { ranking, entity_id: 0 }) if ranking == "page_rank");
        assert_expr!("ZRANGE page_rank 0 3 WITHSCORES", QueryExpr::RankRange(RankRangeQuery { ranking, lo: 1, hi: 4 }) if ranking == "page_rank");
        assert_frontend_errs(&["RANK RANGE 3 TO 1 IN page_rank"]);
    }

    #[test]
    fn parse_frontend_covers_multimodel_command_routing() {
        assert_expr!("GRAPH CENTRALITY ALGORITHM pagerank LIMIT 5", QueryExpr::GraphCommand(GraphCommand::Centrality { algorithm, limit: Some(5), .. }) if algorithm == "pagerank");
        assert_expr!("SEARCH TEXT 'login failure' COLLECTION incidents LIMIT 20 FUZZY", QueryExpr::SearchCommand(SearchCommand::Text { query, collection: Some(c), limit: 20, fuzzy: true, .. }) if query == "login failure" && c == "incidents");
        assert_expr!("ASK 'why did login fail?' USING openai LIMIT 3", QueryExpr::Ask(q) if q.question == "why did login fail?" && q.provider.as_deref() == Some("openai") && q.limit == Some(3));
        assert_expr!("QUEUE LEN tasks", QueryExpr::QueueCommand(QueueCommand::Len { queue }) if queue == "tasks");
        assert_expr!("TREE REBALANCE forest.org DRY RUN", QueryExpr::TreeCommand(TreeCommand::Rebalance { collection, tree_name, dry_run: true }) if collection == "forest" && tree_name == "org");
        assert_expr!("HLL COUNT visitors", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllCount { names }) if names == vec!["visitors".to_string()]);
    }

    #[test]
    fn sql_command_round_trips_multimodel_schema_variants() {
        assert_round_trips!(full;
            ("EXPLAIN ALTER FOR CREATE TABLE users (id INT) FORMAT JSON", SqlCommand::ExplainAlter(_)),
            ("CREATE TABLE users (id INT)", SqlCommand::CreateTable(_)),
            ("DROP TABLE IF EXISTS users", SqlCommand::DropTable(_)),
            ("ALTER TABLE users ADD COLUMN status TEXT", SqlCommand::AlterTable(_)),
            ("CREATE INDEX idx_email ON users (email) USING HASH", SqlCommand::CreateIndex(_)),
            ("DROP INDEX IF EXISTS idx_email ON users", SqlCommand::DropIndex(_)),
            ("CREATE GRAPH identity", SqlCommand::CreateTable(_)),
            ("CREATE DOCUMENT docs", SqlCommand::CreateTable(_)),
            ("CREATE VECTOR embeddings DIM 4", SqlCommand::CreateVector(_)),
            ("CREATE COLLECTION turbo KIND vector.turbo DIM 3", SqlCommand::CreateCollection(_)),
            ("CREATE KV settings", SqlCommand::CreateTable(_)),
            ("CREATE CONFIG app", SqlCommand::CreateTable(_)),
            ("CREATE VAULT secrets WITH OWN MASTER KEY", SqlCommand::CreateTable(_)),
            ("CREATE TIMESERIES metrics RETENTION 90 d", SqlCommand::CreateTimeSeries(_)),
            ("CREATE METRIC svc.latency TYPE gauge ROLE sli", SqlCommand::CreateMetric(_)),
            ("ALTER METRIC svc.latency SET ROLE internal", SqlCommand::AlterMetric(_)),
            ("CREATE SLO svc.availability ON svc.latency TARGET 99.9 WINDOW 5 m", SqlCommand::CreateSlo(_)),
            ("CREATE QUEUE tasks MAX_SIZE 100", SqlCommand::CreateQueue(_)),
            ("ALTER QUEUE tasks SET MODE FANOUT", SqlCommand::AlterQueue(_)),
            ("CREATE TREE org IN forest ROOT LABEL root MAX_CHILDREN 4", SqlCommand::CreateTree(_)),
            ("CREATE HLL visitors PRECISION 14", SqlCommand::Probabilistic(_)),
            ("CREATE SKETCH freqs WIDTH 512 DEPTH 3", SqlCommand::Probabilistic(_)),
            ("CREATE FILTER seen CAPACITY 1024", SqlCommand::Probabilistic(_)),
            ("COPY users FROM '/tmp/u.csv'", SqlCommand::CopyFrom(_)),
            ("CREATE VIEW active_users AS SELECT * FROM users", SqlCommand::CreateView(_)),
            ("DROP VIEW active_users", SqlCommand::DropView(_)),
            ("REFRESH MATERIALIZED VIEW active_users", SqlCommand::RefreshMaterializedView(_)),
            ("CREATE SERVER mycsv FOREIGN DATA WRAPPER csv OPTIONS (base_path '/data')", SqlCommand::CreateServer(_)),
            ("DROP SERVER IF EXISTS mycsv CASCADE", SqlCommand::DropServer(_)),
            ("CREATE FOREIGN TABLE ext_users (id INT, name TEXT) SERVER mycsv OPTIONS (path 'users.csv')", SqlCommand::CreateForeignTable(_)),
            ("DROP FOREIGN TABLE IF EXISTS ext_users", SqlCommand::DropForeignTable(_)),
        );
    }

    #[test]
    fn sql_command_round_trips_drop_truncate_and_maintenance_variants() {
        assert_round_trips!(stmt;
            ("DROP GRAPH IF EXISTS identity", SqlCommand::DropGraph(_)),
            ("DROP VECTOR IF EXISTS embeddings", SqlCommand::DropVector(_)),
            ("DROP DOCUMENT IF EXISTS docs", SqlCommand::DropDocument(_)),
            ("DROP KV IF EXISTS settings", SqlCommand::DropKv(_)),
            ("DROP CONFIG IF EXISTS app", SqlCommand::DropKv(_)),
            ("DROP VAULT IF EXISTS secrets", SqlCommand::DropKv(_)),
            ("DROP COLLECTION IF EXISTS docs", SqlCommand::DropCollection(_)),
            ("DROP TIMESERIES IF EXISTS metrics", SqlCommand::DropTimeSeries(_)),
            ("DROP HYPERTABLE IF EXISTS metrics", SqlCommand::DropTimeSeries(_)),
            ("DROP QUEUE IF EXISTS tasks", SqlCommand::DropQueue(_)),
            ("DROP TREE IF EXISTS org IN forest", SqlCommand::DropTree(_)),
            ("DROP HLL IF EXISTS visitors", SqlCommand::Probabilistic(_)),
            ("DROP SKETCH IF EXISTS freqs", SqlCommand::Probabilistic(_)),
            ("DROP FILTER IF EXISTS seen", SqlCommand::Probabilistic(_)),
            ("TRUNCATE VECTOR IF EXISTS embeddings", SqlCommand::Truncate(_)),
            ("COMMIT WORK", SqlCommand::TransactionControl(TxnControl::Commit)),
            ("ROLLBACK", SqlCommand::TransactionControl(TxnControl::Rollback)),
            ("SAVEPOINT before_batch", SqlCommand::TransactionControl(TxnControl::Savepoint(_))),
            ("RELEASE SAVEPOINT before_batch", SqlCommand::TransactionControl(TxnControl::ReleaseSavepoint(_))),
            ("ANALYZE users", SqlCommand::Maintenance(MaintenanceCommand::Analyze { .. })),
            ("VACUUM", SqlCommand::Maintenance(MaintenanceCommand::Vacuum { .. })),
        );
    }

    #[test]
    fn parse_sql_command_covers_show_and_error_branches() {
        assert_cmd!("SHOW CREATE TABLE public.users", SqlCommand::Select(TableQuery { table, .. }) if table == "red.show_create");
        assert_cmd!("SHOW COLLECTIONS INCLUDING INTERNAL LIMIT 2", SqlCommand::Select(TableQuery { table, limit: Some(2), .. }) if table == "red.collections");
        assert_cmd!("SHOW QUEUES INCLUDING INTERNAL", SqlCommand::Select(TableQuery { table, filter: None, .. }) if table == "red.queues");
        assert_cmd!("SHOW INDICES ON users", SqlCommand::Select(TableQuery { table, filter: Some(_), .. }) if table == "red.show_indexes");
        assert_cmd!("SHOW POLICIES ON users WHERE action = 'SELECT'", SqlCommand::Select(TableQuery { table, filter: Some(_), .. }) if table == "red.policies");
        assert_cmd!("SHOW STATS 'users' WHERE rows > 0", SqlCommand::Select(TableQuery { table, filter: Some(_), .. }) if table == "red.stats");
        assert_cmd!("SHOW SAMPLE users", SqlCommand::Select(TableQuery { table, limit: Some(10), .. }) if table == "users");
        assert_cmd!("DESC public.users", SqlCommand::Select(TableQuery { table, filter: Some(_), .. }) if table == "red.describe");
        assert_cmd!(
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            SqlCommand::TransactionControl(TxnControl::Begin(Some(IsolationLevel::Serializable)))
        );
        assert_cmd_errs(&[
            "CREATE VIEW v WITH RETENTION 1 h AS SELECT * FROM users",
            "CREATE TABLE bad WITH ANALYTICS (centrality)",
            "EVENTS BACKFILL STATUS users",
        ]);
    }

    #[test]
    fn parse_sql_command_covers_remaining_catalog_and_copy_shapes() {
        for input in [
            "SHOW VECTORS",
            "SHOW DOCUMENTS",
            "SHOW TIMESERIES",
            "SHOW GRAPHS",
            "SHOW CONFIGS",
            "SHOW VAULTS",
            "SHOW KV",
            "SHOW SCHEMA public.users",
        ] {
            assert_cmd!(input, SqlCommand::Select(_));
        }

        for input in [
            "TRUNCATE TABLE users",
            "TRUNCATE GRAPH identity",
            "TRUNCATE DOCUMENT docs",
            "TRUNCATE TIMESERIES metrics",
            "TRUNCATE METRICS metrics",
            "TRUNCATE KV settings",
            "TRUNCATE QUEUE tasks",
            "TRUNCATE COLLECTION docs",
        ] {
            assert_cmd!(input, SqlCommand::Truncate(_));
        }
        assert_cmd_errs(&["TRUNCATE UNKNOWN users"]);

        for (sql, has_header, delimiter) in [
            ("COPY users FROM '/tmp/u.csv' WITH (HEADER)", true, None),
            (
                "COPY users FROM '/tmp/u.csv' WITH (HEADER = false)",
                false,
                None,
            ),
            (
                "COPY users FROM '/tmp/u.csv' DELIMITER '|' HEADER",
                true,
                Some('|'),
            ),
        ] {
            let copy = extract_cmd!(sql, SqlCommand::CopyFrom(c) => c);
            assert_eq!(
                (copy.has_header, copy.delimiter),
                (has_header, delimiter),
                "{sql}"
            );
        }
    }

    #[test]
    fn parse_sql_command_covers_remaining_ranking_and_event_errors() {
        assert_expr!("APPROXIMATE RANK OF 9 IN page_rank", QueryExpr::ApproxRankOf(RankOfQuery { ranking, entity_id: 9 }) if ranking == "page_rank");
        assert_frontend_errs(&[
            "APPROX OF 7 IN page_rank",
            "RANK 1 IN page_rank",
            "RANK RANGE 0 TO 3 IN page_rank",
            "ZRANK page_rank -1",
            "ZRANGE page_rank 3 1",
            "EVENTS BACKFILL users WHERE TO audit",
        ]);

        let q =
            extract_expr!("EVENTS STATUS 'users' WHERE active = true", QueryExpr::Table(q) => q);
        assert_eq!(
            (q.table.as_str(), q.filter.is_some(), q.where_expr.is_some()),
            ("red.subscriptions", true, true)
        );

        let q = extract_expr!("EVENTS BACKFILL users TO audit", QueryExpr::EventsBackfill(q) => q);
        assert_eq!(
            (q.collection.as_str(), q.where_filter, q.limit),
            ("users", None, None)
        );
    }

    #[test]
    fn parse_sql_command_covers_analytics_non_goal_rejections() {
        for head in ["ANALYTICS", "EVENT", "COHORT", "FUNNEL", "SLA", "ADAPTER"] {
            let err = sql_command_result(&format!("CREATE {head} demo"))
                .expect_err("analytics v0 non-goal should be rejected");
            assert!(err.to_string().contains(&format!("CREATE {head}")), "{err}");
        }
    }

    #[test]
    fn parse_sql_command_covers_transaction_isolation_edges() {
        for (input, expected) in [
            (
                "BEGIN ISOLATION LEVEL READ UNCOMMITTED",
                IsolationLevel::ReadUncommitted,
            ),
            (
                "BEGIN ISOLATION LEVEL READ COMMITTED",
                IsolationLevel::ReadCommitted,
            ),
            (
                "BEGIN ISOLATION LEVEL REPEATABLE READ",
                IsolationLevel::SnapshotIsolation,
            ),
            (
                "START TRANSACTION ISOLATION LEVEL SNAPSHOT",
                IsolationLevel::SnapshotIsolation,
            ),
            (
                "BEGIN ISOLATION LEVEL SERIALIZABLE",
                IsolationLevel::Serializable,
            ),
        ] {
            assert_cmd!(input, SqlCommand::TransactionControl(TxnControl::Begin(Some(level))) if level == expected);
        }

        assert_cmd_errs(&[
            "BEGIN ISOLATION LEVEL READ",
            "BEGIN ISOLATION LEVEL REPEATABLE",
            "BEGIN ISOLATION LEVEL CHAOS",
            "BEGIN READ ONLY,",
        ]);
        for input in [
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
            "START TRANSACTION READ ONLY, ISOLATION LEVEL REPEATABLE READ",
        ] {
            assert_cmd!(
                input,
                SqlCommand::TransactionControl(TxnControl::BeginReadOnly(Some(
                    IsolationLevel::SnapshotIsolation
                )))
            );
        }
        assert_cmd!(
            "BEGIN READ ONLY READ WRITE",
            SqlCommand::TransactionControl(TxnControl::Begin(None))
        );
    }

    #[test]
    fn parse_sql_command_covers_vcs_working_set_verbs() {
        assert_cmd!(
            "CHECKPOINT 'initial import' AUTHOR 'Ada <ada@reddb.io>'",
            SqlCommand::Vcs(VcsCommand::Checkpoint { .. })
        );
        assert_cmd!(
            "CHECKOUT main",
            SqlCommand::Vcs(VcsCommand::Checkout { .. })
        );
        assert_cmd!(
            "RESET HARD TO abc123",
            SqlCommand::Vcs(VcsCommand::Reset {
                mode: VcsResetMode::Hard,
                ..
            })
        );
        assert_cmd!("MERGE 'feature'", SqlCommand::Vcs(VcsCommand::Merge { .. }));
        assert_cmd!(
            "CHERRY PICK 'abc123'",
            SqlCommand::Vcs(VcsCommand::CherryPick { .. })
        );
        assert_cmd!(
            "REVERT 'abc123'",
            SqlCommand::Vcs(VcsCommand::Revert { .. })
        );
        assert_cmd!(
            "RESOLVE CONFLICT 'orders/1' USING THEIRS",
            SqlCommand::Vcs(VcsCommand::ResolveConflict {
                resolution: VcsConflictResolution::Theirs,
                ..
            })
        );
        assert_cmd!("RESET TENANT", SqlCommand::SetTenant(None));
    }

    #[test]
    fn parse_sql_command_covers_store_fork_promotion() {
        let query = extract_cmd!("PROMOTE FORK exp", SqlCommand::PromoteFork(q) => q);
        assert_eq!(query.name, "exp");
    }

    #[test]
    fn parse_sql_command_covers_iam_and_hypertable_dispatch_edges() {
        assert_expr!("CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d'", QueryExpr::CreateTimeSeries(q) if q.name == "metrics" && q.hypertable.is_some());
        assert_cmd_errs(&[
            "CREATE OR TABLE bad (id INT)",
            "DROP MATERIALIZED TABLE bad",
        ]);

        assert_expr!("ATTACH POLICY 'readonly' TO USER tenant1.alice", QueryExpr::AttachPolicy { policy_id, .. } if policy_id == "readonly");
        assert_expr!("DETACH POLICY 'readonly' FROM GROUP analysts", QueryExpr::DetachPolicy { policy_id, .. } if policy_id == "readonly");
        assert_expr!(
            "SHOW POLICIES FOR USER alice",
            QueryExpr::ShowPolicies { filter: Some(_) }
        );
        assert_expr!(
            "SHOW EFFECTIVE PERMISSIONS FOR alice",
            QueryExpr::ShowEffectivePermissions { resource: None, .. }
        );
        assert_expr!("SIMULATE alice ACTION 'iam:PassRole' ON TABLE:public.orders", QueryExpr::SimulatePolicy { action, .. } if action == "iam:PassRole");
        assert_expr!(
            "LINT POLICY JSON '{\"Statement\":[]}'",
            QueryExpr::LintPolicy { .. }
        );
        assert_expr!("MIGRATE POLICY MODE TO 'policy_only' DRY RUN", QueryExpr::MigratePolicyMode { target, dry_run: true } if target == "policy_only");
        assert_frontend_errs(&["MIGRATE OTHER"]);
    }

    #[test]
    fn parse_frontend_rejects_trailing_tokens() {
        let err = parse_frontend("SET TENANT 'acme' junk")
            .expect_err("parse_frontend should reject trailing tokens");
        assert!(
            err.to_string().contains("Unexpected token after query"),
            "{err}"
        );
    }
}
