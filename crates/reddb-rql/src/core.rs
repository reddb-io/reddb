use std::fmt;

use super::builders::{GraphQueryBuilder, PathQueryBuilder, TableQueryBuilder};
use reddb_types::catalog::CollectionModel;
pub use reddb_types::distance::DistanceMetric;
pub use reddb_types::queue_mode::QueueMode;
use reddb_types::types::{SqlTypeName, Value};
pub use reddb_types::vector_metadata::MetadataFilter;

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum QueryExpr {
    Function(Box<crate::stored_function::FunctionCommand>),
    Table(TableQuery),
    Graph(GraphQuery),
    Join(JoinQuery),
    Path(PathQuery),
    Vector(VectorQuery),
    Hybrid(HybridQuery),
    Insert(InsertQuery),
    Update(UpdateQuery),
    Delete(DeleteQuery),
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
    ForkStore(ForkStoreQuery),
    PromoteFork(PromoteForkQuery),
    DropFork(DropForkQuery),
    GraphCommand(GraphCommand),
    SearchCommand(SearchCommand),
    Ask(AskQuery),
    CreateIndex(CreateIndexQuery),
    DropIndex(DropIndexQuery),
    ProbabilisticCommand(ProbabilisticCommand),
    CreateTimeSeries(CreateTimeSeriesQuery),
    CreateMetric(CreateMetricQuery),
    AlterMetric(AlterMetricQuery),
    CreateSlo(CreateSloQuery),
    DropTimeSeries(DropTimeSeriesQuery),
    CreateQueue(CreateQueueQuery),
    AlterQueue(AlterQueueQuery),
    DropQueue(DropQueueQuery),
    QueueSelect(QueueSelectQuery),
    QueueCommand(QueueCommand),
    CreateStream(CreateStreamQuery),
    AlterStream(AlterStreamQuery),
    DropStream(DropStreamQuery),
    StreamCommand(StreamCommand),
    KvCommand(KvCommand),
    ConfigCommand(ConfigCommand),
    CreateTree(CreateTreeQuery),
    DropTree(DropTreeQuery),
    TreeCommand(TreeCommand),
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
    ExplainAlter(ExplainAlterQuery),
    CreateMigration(CreateMigrationQuery),
    ApplyMigration(ApplyMigrationQuery),
    RollbackMigration(RollbackMigrationQuery),
    ExplainMigration(ExplainMigrationQuery),
    Explain(ExplainQuery),
    EventsBackfill(EventsBackfillQuery),
    EventsBackfillStatus {
        collection: String,
    },
    TransactionControl(TxnControl),
    MaintenanceCommand(MaintenanceCommand),
    VcsCommand(VcsCommand),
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
    Grant(GrantStmt),
    Revoke(RevokeStmt),
    AlterUser(AlterUserStmt),
    CreateUser(CreateUserStmt),
    CreateIamPolicy {
        id: String,
        json: String,
    },
    DropIamPolicy {
        id: String,
    },
    AttachPolicy {
        policy_id: String,
        principal: PolicyPrincipalRef,
    },
    DetachPolicy {
        policy_id: String,
        principal: PolicyPrincipalRef,
    },
    ShowPolicies {
        filter: Option<PolicyPrincipalRef>,
    },
    ShowEffectivePermissions {
        user: PolicyUserRef,
        resource: Option<PolicyResourceRef>,
    },
    RankOf(RankOfQuery),
    ApproxRankOf(RankOfQuery),
    RankRange(RankRangeQuery),
    SimulatePolicy {
        user: PolicyUserRef,
        action: String,
        resource: PolicyResourceRef,
    },
    LintPolicy {
        source: LintPolicySource,
    },
    MigratePolicyMode {
        target: String,
        dry_run: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LintPolicySource {
    Id(String),
    Json(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyUserRef {
    pub tenant: Option<String>,
    pub username: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyResourceRef {
    pub kind: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyPrincipalRef {
    User(PolicyUserRef),
    Group(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RankOfQuery {
    pub ranking: String,
    pub entity_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RankRangeQuery {
    pub ranking: String,
    pub lo: u64,
    pub hi: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantObjectKind {
    Table,
    Schema,
    Database,
    Function,
}

#[derive(Debug, Clone)]
pub struct GrantObject {
    pub schema: Option<String>,
    pub name: String,
}

#[derive(Debug, Clone)]
pub enum GrantPrincipalRef {
    User {
        tenant: Option<String>,
        name: String,
    },
    Public,
    Group(String),
}

#[derive(Debug, Clone)]
pub struct GrantStmt {
    pub actions: Vec<String>,
    pub columns: Option<Vec<String>>,
    pub object_kind: GrantObjectKind,
    pub objects: Vec<GrantObject>,
    pub principals: Vec<GrantPrincipalRef>,
    pub with_grant_option: bool,
    pub all: bool,
}

#[derive(Debug, Clone)]
pub struct RevokeStmt {
    pub actions: Vec<String>,
    pub columns: Option<Vec<String>>,
    pub object_kind: GrantObjectKind,
    pub objects: Vec<GrantObject>,
    pub principals: Vec<GrantPrincipalRef>,
    pub grant_option_for: bool,
    pub all: bool,
}

#[derive(Debug, Clone)]
pub enum AlterUserAttribute {
    ValidUntil(String),
    ConnectionLimit(i64),
    Enable,
    Disable,
    SetSearchPath(String),
    AddGroup(String),
    DropGroup(String),
    Password(String),
}

#[derive(Debug, Clone)]
pub struct AlterUserStmt {
    pub tenant: Option<String>,
    pub username: String,
    pub attributes: Vec<AlterUserAttribute>,
}

#[derive(Debug, Clone)]
pub struct CreateUserStmt {
    pub tenant: Option<String>,
    pub username: String,
    pub password: String,
    pub role: String,
}

#[derive(Debug, Clone)]
pub struct CreateServerQuery {
    pub name: String,
    pub wrapper: String,
    pub options: Vec<(String, String)>,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropServerQuery {
    pub name: String,
    pub if_exists: bool,
    pub cascade: bool,
}

#[derive(Debug, Clone)]
pub struct CreateForeignTableQuery {
    pub name: String,
    pub server: String,
    pub columns: Vec<ForeignColumnDef>,
    pub options: Vec<(String, String)>,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone)]
pub struct ForeignColumnDef {
    pub name: String,
    pub data_type: String,
    pub not_null: bool,
}

#[derive(Debug, Clone)]
pub struct DropForeignTableQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct CreatePolicyQuery {
    pub source_sql: Option<std::sync::Arc<str>>,
    pub name: String,
    pub table: String,
    pub action: Option<PolicyAction>,
    pub role: Option<String>,
    pub using: Box<Filter>,
    pub target_kind: PolicyTargetKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PolicyTargetKind {
    Table,
    Nodes,
    Edges,
    Vectors,
    Messages,
    Points,
    Documents,
}

impl PolicyTargetKind {
    pub fn as_ident(&self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Nodes => "nodes",
            Self::Edges => "edges",
            Self::Vectors => "vectors",
            Self::Messages => "messages",
            Self::Points => "points",
            Self::Documents => "documents",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyAction {
    Select,
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropPolicyQuery {
    pub name: String,
    pub table: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct CreateViewQuery {
    pub name: String,
    pub query: Box<QueryExpr>,
    pub materialized: bool,
    pub if_not_exists: bool,
    pub or_replace: bool,
    pub refresh_every_ms: Option<u64>,
    pub retention_duration_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropViewQuery {
    pub name: String,
    pub materialized: bool,
    pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshMaterializedViewQuery {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyFromQuery {
    pub table: String,
    pub path: String,
    pub format: CopyFormat,
    pub delimiter: Option<char>,
    pub has_header: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormat {
    Csv,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateSchemaQuery {
    pub name: String,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropSchemaQuery {
    pub name: String,
    pub if_exists: bool,
    pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateSequenceQuery {
    pub name: String,
    pub if_not_exists: bool,
    pub start: i64,
    pub increment: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropSequenceQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnControl {
    Begin(Option<IsolationLevel>),
    BeginReadOnly(Option<IsolationLevel>),
    Commit,
    Rollback,
    Savepoint(String),
    ReleaseSavepoint(String),
    RollbackToSavepoint(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    ReadUncommitted,
    ReadCommitted,
    #[default]
    SnapshotIsolation,
    Serializable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaintenanceCommand {
    Vacuum { target: Option<String>, full: bool },
    Analyze { target: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VcsCommand {
    Checkpoint {
        message: String,
        author: Option<String>,
    },
    Checkout {
        target: String,
    },
    Reset {
        mode: VcsResetMode,
        target: String,
    },
    Merge {
        branch: String,
    },
    CherryPick {
        commit: String,
    },
    Revert {
        commit: String,
    },
    ResolveConflict {
        key: String,
        resolution: VcsConflictResolution,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VcsResetMode {
    Hard,
    Soft,
    Mixed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VcsConflictResolution {
    Ours,
    Theirs,
}

#[derive(Debug, Clone)]
pub struct ExplainAlterQuery {
    pub target: CreateTableQuery,
    pub format: ExplainFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExplainFormat {
    #[default]
    Sql,
    Json,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CreateMigrationQuery {
    pub name: String,
    pub body: String,
    pub depends_on: Vec<String>,
    pub batch_size: Option<u64>,
    pub no_rollback: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ApplyMigrationQuery {
    pub target: ApplyMigrationTarget,
    pub for_tenant: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ApplyMigrationTarget {
    Named(String),
    All,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RollbackMigrationQuery {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExplainMigrationQuery {
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct ExplainQuery {
    pub inner: Box<QueryExpr>,
}

#[derive(Debug, Clone)]
pub enum ProbabilisticCommand {
    CreateHll {
        name: String,
        precision: u8,
        if_not_exists: bool,
    },
    HllAdd {
        name: String,
        elements: Vec<String>,
    },
    HllCount {
        names: Vec<String>,
    },
    HllMerge {
        dest: String,
        sources: Vec<String>,
    },
    HllInfo {
        name: String,
    },
    DropHll {
        name: String,
        if_exists: bool,
    },
    CreateSketch {
        name: String,
        width: usize,
        depth: usize,
        if_not_exists: bool,
    },
    SketchAdd {
        name: String,
        element: String,
        count: u64,
    },
    SketchCount {
        name: String,
        element: String,
    },
    SketchMerge {
        dest: String,
        sources: Vec<String>,
    },
    SketchInfo {
        name: String,
    },
    DropSketch {
        name: String,
        if_exists: bool,
    },
    CreateFilter {
        name: String,
        capacity: usize,
        if_not_exists: bool,
    },
    FilterAdd {
        name: String,
        element: String,
    },
    FilterCheck {
        name: String,
        element: String,
    },
    FilterDelete {
        name: String,
        element: String,
    },
    FilterCount {
        name: String,
    },
    FilterInfo {
        name: String,
    },
    DropFilter {
        name: String,
        if_exists: bool,
    },
}

pub const DEFAULT_H3_RESOLUTION: u8 = 9;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexMethod {
    BTree,
    Hash,
    Bitmap,
    Cron,
    Spatial,
    H3 { resolution: u8 },
}

impl fmt::Display for IndexMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BTree => write!(f, "BTREE"),
            Self::Hash => write!(f, "HASH"),
            Self::Bitmap => write!(f, "BITMAP"),
            Self::Spatial => write!(f, "SPATIAL"),
            Self::Cron => write!(f, "CRON"),
            Self::H3 { .. } => write!(f, "H3"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreateIndexQuery {
    pub concurrently: bool,
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    pub keyword_columns: Vec<String>,
    pub method: IndexMethod,
    pub unique: bool,
    pub if_not_exists: bool,
    pub predicate: Option<Box<super::Expr>>,
    pub predicate_sql: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DropIndexQuery {
    pub name: String,
    pub table: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, Default)]
pub struct AskQuery {
    pub explain: bool,
    pub question: String,
    pub question_param: Option<usize>,
    pub thread: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub depth: Option<usize>,
    pub limit: Option<usize>,
    pub min_score: Option<f32>,
    pub collection: Option<String>,
    pub temperature: Option<f32>,
    pub seed: Option<u64>,
    pub strict: bool,
    pub stream: bool,
    pub cache: AskCacheClause,
    pub plan_only: bool,
    pub steps: Option<usize>,
    pub budget_microusd: Option<u64>,
}

impl AskQuery {
    pub fn parse_budget_usd(raw: &str) -> Option<u64> {
        let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
        if !whole.bytes().all(|b| b.is_ascii_digit())
            || fraction.len() > 6
            || !fraction.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let dollars = whole.parse::<u64>().ok()?.checked_mul(1_000_000)?;
        let digits = fraction
            .bytes()
            .fold(0_u64, |n, b| n * 10 + u64::from(b - b'0'));
        dollars.checked_add(digits * 10_u64.pow(6 - fraction.len() as u32))
    }
    pub fn effort_steps(level: &str) -> Option<usize> {
        [
            ("low", 1),
            ("medium", 2),
            ("high", 3),
            ("xhigh", 5),
            ("xxhigh", 7),
        ]
        .into_iter()
        .find_map(|(name, steps)| name.eq_ignore_ascii_case(level).then_some(steps))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum AskCacheClause {
    #[default]
    Default,
    CacheTtl(String),
    NoCache,
}

impl QueryExpr {
    pub fn table(name: &str) -> TableQueryBuilder {
        TableQueryBuilder::new(name)
    }
    pub fn graph() -> GraphQueryBuilder {
        GraphQueryBuilder::new()
    }
    pub fn path(from: NodeSelector, to: NodeSelector) -> PathQueryBuilder {
        PathQueryBuilder::new(from, to)
    }
}

#[derive(Debug, Clone, Default)]
pub struct TableQuery {
    pub table: String,
    pub source: Option<TableSource>,
    pub alias: Option<String>,
    pub select_items: Vec<SelectItem>,
    pub columns: Vec<Projection>,
    pub where_expr: Option<super::Expr>,
    pub filter: Option<Filter>,
    pub group_by_exprs: Vec<super::Expr>,
    pub group_by: Vec<String>,
    pub having_expr: Option<super::Expr>,
    pub having: Option<Filter>,
    pub order_by: Vec<OrderByClause>,
    pub limit: Option<u64>,
    pub limit_param: Option<usize>,
    pub offset: Option<u64>,
    pub offset_param: Option<usize>,
    pub expand: Option<ExpandOptions>,
    pub as_of: Option<AsOfClause>,
    pub sessionize: Option<SessionizeClause>,
    pub distinct: bool,
    pub distinct_on: Vec<super::Expr>,
    pub grouping_sets: Vec<Vec<super::Expr>>,
}

#[derive(Debug, Clone, Default)]
pub struct SessionizeClause {
    pub actor_col: Option<String>,
    pub gap_ms: Option<u64>,
    pub order_col: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemTimeExpr {
    /// Relative offset in milliseconds from current wall time (must be <= 0, e.g. '-5s' -> -5_000).
    RelativeOffsetMs(i64),
    /// Absolute Unix epoch timestamp in milliseconds (integer literal or RFC3339 string).
    AbsoluteUnixMs(i64),
    /// Default follower-read timestamp helper (`follower_read_timestamp()`).
    FollowerReadTimestamp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AsOfClause {
    Commit(String),
    Branch(String),
    Tag(String),
    TimestampMs(i64),
    Snapshot(u64),
    SystemTime(SystemTimeExpr),
}

#[derive(Debug, Clone)]
pub enum TableSource {
    Name(String),
    Subquery(Box<QueryExpr>),
    SetOperation {
        left: Box<QueryExpr>,
        right: Box<QueryExpr>,
        operator: SqlSetOperator,
    },
    Values {
        columns: Vec<String>,
        rows: Vec<Vec<super::Expr>>,
    },
    Unnest {
        column: String,
        array: Box<super::Expr>,
        ordinality: Option<String>,
    },
    Recursive {
        name: String,
        columns: Vec<String>,
        anchor: Box<QueryExpr>,
        term: Box<QueryExpr>,
    },
    Function {
        name: String,
        args: Vec<String>,
        named_args: Vec<(String, f64)>,
    },
    InlineGraphFunction {
        name: String,
        nodes: Box<QueryExpr>,
        edges: Box<QueryExpr>,
        named_args: Vec<(String, f64)>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlSetOperator {
    Union { all: bool },
    Intersect { all: bool },
    Except { all: bool },
}

#[derive(Debug, Clone, Default)]
pub struct ExpandOptions {
    pub graph: bool,
    pub graph_depth: usize,
    pub cross_refs: bool,
    pub index_hint: Option<reddb_types::index_hint::IndexHint>,
}

impl ExpandOptions {
    #[inline]
    pub fn has_expansion(&self) -> bool {
        self.graph || self.cross_refs
    }
}

impl TableQuery {
    #[inline]
    pub fn has_expansion(&self) -> bool {
        self.expand
            .as_ref()
            .is_some_and(ExpandOptions::has_expansion)
    }
    pub fn new(table: &str) -> Self {
        Self {
            table: table.to_string(),
            ..Default::default()
        }
    }
    pub fn from_subquery(subquery: QueryExpr, alias: Option<String>) -> Self {
        let sentinel = match &alias {
            Some(a) => format!("__subq_{a}"),
            None => "__subq_anon".to_string(),
        };
        Self {
            table: sentinel,
            source: Some(TableSource::Subquery(Box::new(subquery))),
            alias,
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SelectItem {
    Wildcard,
    Expr {
        expr: super::Expr,
        alias: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct GraphQuery {
    pub alias: Option<String>,
    pub pattern: GraphPattern,
    pub filter: Option<Filter>,
    pub return_: Vec<Projection>,
    pub limit: Option<u64>,
}

impl GraphQuery {
    pub fn new(pattern: GraphPattern) -> Self {
        Self {
            alias: None,
            pattern,
            filter: None,
            return_: Vec::new(),
            limit: None,
        }
    }
    pub fn alias(mut self, alias: &str) -> Self {
        self.alias = Some(alias.to_string());
        self
    }
}

#[derive(Debug, Clone, Default)]
pub struct GraphPattern {
    pub nodes: Vec<NodePattern>,
    pub edges: Vec<EdgePattern>,
}

impl GraphPattern {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn node(mut self, pattern: NodePattern) -> Self {
        self.nodes.push(pattern);
        self
    }
    pub fn edge(mut self, pattern: EdgePattern) -> Self {
        self.edges.push(pattern);
        self
    }
}

#[derive(Debug, Clone)]
pub struct NodePattern {
    pub alias: String,
    pub node_label: Option<String>,
    pub properties: Vec<PropertyFilter>,
}

impl NodePattern {
    pub fn new(alias: &str) -> Self {
        Self {
            alias: alias.to_string(),
            node_label: None,
            properties: Vec::new(),
        }
    }
    pub fn of_label(mut self, label: impl Into<String>) -> Self {
        self.node_label = Some(label.into());
        self
    }
    pub fn with_property(mut self, name: &str, op: CompareOp, value: Value) -> Self {
        self.properties.push(PropertyFilter {
            name: name.to_string(),
            op,
            value,
        });
        self
    }
}

#[derive(Debug, Clone)]
pub struct EdgePattern {
    pub alias: Option<String>,
    pub from: String,
    pub to: String,
    pub edge_label: Option<String>,
    pub direction: EdgeDirection,
    pub min_hops: u32,
    pub max_hops: u32,
}

impl EdgePattern {
    pub fn new(from: &str, to: &str) -> Self {
        Self {
            alias: None,
            from: from.to_string(),
            to: to.to_string(),
            edge_label: None,
            direction: EdgeDirection::Outgoing,
            min_hops: 1,
            max_hops: 1,
        }
    }
    pub fn of_label(mut self, label: impl Into<String>) -> Self {
        self.edge_label = Some(label.into());
        self
    }
    pub fn direction(mut self, dir: EdgeDirection) -> Self {
        self.direction = dir;
        self
    }
    pub fn hops(mut self, min: u32, max: u32) -> Self {
        self.min_hops = min;
        self.max_hops = max;
        self
    }
    pub fn alias(mut self, alias: &str) -> Self {
        self.alias = Some(alias.to_string());
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeDirection {
    Outgoing,
    Incoming,
    Both,
}

#[derive(Debug, Clone)]
pub struct PropertyFilter {
    pub name: String,
    pub op: CompareOp,
    pub value: Value,
}

#[derive(Debug, Clone)]
pub struct JoinQuery {
    pub left: Box<QueryExpr>,
    pub right: Box<QueryExpr>,
    pub join_type: JoinType,
    pub lateral: bool,
    pub using_columns: Vec<String>,
    pub on: JoinCondition,
    pub filter: Option<Filter>,
    pub group_by: Vec<FieldRef>,
    pub having: Option<super::Expr>,
    pub order_by: Vec<OrderByClause>,
    pub limit: Option<u64>,
    pub limit_param: Option<usize>,
    pub offset: Option<u64>,
    pub offset_param: Option<usize>,
    pub return_items: Vec<SelectItem>,
    pub return_: Vec<Projection>,
}

impl JoinQuery {
    pub fn new(left: QueryExpr, right: QueryExpr, on: JoinCondition) -> Self {
        Self {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            lateral: false,
            using_columns: Vec::new(),
            on,
            filter: None,
            group_by: Vec::new(),
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            limit_param: None,
            offset_param: None,
            return_items: Vec::new(),
            return_: Vec::new(),
        }
    }
    pub fn join_type(mut self, jt: JoinType) -> Self {
        self.join_type = jt;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    Cross,
}

#[derive(Debug, Clone)]
pub struct JoinCondition {
    pub left_field: FieldRef,
    pub right_field: FieldRef,
}

impl JoinCondition {
    pub fn new(left: FieldRef, right: FieldRef) -> Self {
        Self {
            left_field: left,
            right_field: right,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FieldRef {
    TableColumn { table: String, column: String },
    NodeProperty { alias: String, property: String },
    EdgeProperty { alias: String, property: String },
    NodeId { alias: String },
}

impl FieldRef {
    pub fn column(table: &str, column: &str) -> Self {
        Self::TableColumn {
            table: table.to_string(),
            column: column.to_string(),
        }
    }
    pub fn node_prop(alias: &str, property: &str) -> Self {
        Self::NodeProperty {
            alias: alias.to_string(),
            property: property.to_string(),
        }
    }
    pub fn node_id(alias: &str) -> Self {
        Self::NodeId {
            alias: alias.to_string(),
        }
    }
    pub fn edge_prop(alias: &str, property: &str) -> Self {
        Self::EdgeProperty {
            alias: alias.to_string(),
            property: property.to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PathQuery {
    pub alias: Option<String>,
    pub from: NodeSelector,
    pub to: NodeSelector,
    pub via: Vec<String>,
    pub max_length: u32,
    pub filter: Option<Filter>,
    pub return_: Vec<Projection>,
}

impl PathQuery {
    pub fn new(from: NodeSelector, to: NodeSelector) -> Self {
        Self {
            alias: None,
            from,
            to,
            via: Vec::new(),
            max_length: 10,
            filter: None,
            return_: Vec::new(),
        }
    }
    pub fn alias(mut self, alias: &str) -> Self {
        self.alias = Some(alias.to_string());
        self
    }
    pub fn via_label(mut self, label: impl Into<String>) -> Self {
        self.via.push(label.into());
        self
    }
}

#[derive(Debug, Clone)]
pub enum NodeSelector {
    ById(String),
    ByType {
        node_label: String,
        filter: Option<PropertyFilter>,
    },
    ByRow {
        table: String,
        row_id: u64,
    },
}

impl NodeSelector {
    pub fn by_id(id: &str) -> Self {
        Self::ById(id.to_string())
    }
    pub fn by_label(label: impl Into<String>) -> Self {
        Self::ByType {
            node_label: label.into(),
            filter: None,
        }
    }
    pub fn by_row(table: &str, row_id: u64) -> Self {
        Self::ByRow {
            table: table.to_string(),
            row_id,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VectorSearchMode {
    #[default]
    Exact,
    Approximate,
}

#[derive(Debug, Clone, Default)]
pub struct VectorQuery {
    pub mode: VectorSearchMode,
    pub alias: Option<String>,
    pub collection: String,
    pub query_vector: VectorSource,
    pub k: usize,
    pub filter: Option<MetadataFilter>,
    pub metric: Option<DistanceMetric>,
    pub include_vectors: bool,
    pub include_metadata: bool,
    pub threshold: Option<f32>,
}

impl VectorQuery {
    pub fn new(collection: &str, query: VectorSource) -> Self {
        Self {
            mode: VectorSearchMode::Exact,
            collection: collection.to_string(),
            query_vector: query,
            k: 10,
            include_metadata: true,
            ..Default::default()
        }
    }
    pub fn limit(mut self, k: usize) -> Self {
        self.k = k;
        self
    }
    pub fn with_filter(mut self, filter: MetadataFilter) -> Self {
        self.filter = Some(filter);
        self
    }
    pub fn with_vectors(mut self) -> Self {
        self.include_vectors = true;
        self
    }
    pub fn min_similarity(mut self, threshold: f32) -> Self {
        self.threshold = Some(threshold);
        self
    }
    pub fn alias(mut self, alias: &str) -> Self {
        self.alias = Some(alias.to_string());
        self
    }
}

#[derive(Debug, Clone)]
pub enum VectorSource {
    Literal(Vec<f32>),
    Text(String),
    Reference { collection: String, vector_id: u64 },
    Subquery(Box<QueryExpr>),
}

impl Default for VectorSource {
    fn default() -> Self {
        Self::Literal(Vec::new())
    }
}

impl VectorSource {
    pub fn literal(values: Vec<f32>) -> Self {
        Self::Literal(values)
    }
    pub fn text(s: &str) -> Self {
        Self::Text(s.to_string())
    }
    pub fn reference(collection: &str, vector_id: u64) -> Self {
        Self::Reference {
            collection: collection.to_string(),
            vector_id,
        }
    }
}

#[derive(Debug, Clone)]
pub struct HybridQuery {
    pub alias: Option<String>,
    pub structured: Box<QueryExpr>,
    pub vector: VectorQuery,
    pub fusion: FusionStrategy,
    pub limit: Option<usize>,
}

impl HybridQuery {
    pub fn new(structured: QueryExpr, vector: VectorQuery) -> Self {
        Self {
            alias: None,
            structured: Box::new(structured),
            vector,
            fusion: FusionStrategy::Rerank { weight: 0.5 },
            limit: None,
        }
    }
    pub fn with_fusion(mut self, fusion: FusionStrategy) -> Self {
        self.fusion = fusion;
        self
    }
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }
    pub fn alias(mut self, alias: &str) -> Self {
        self.alias = Some(alias.to_string());
        self
    }
}

#[derive(Debug, Clone)]
pub enum FusionStrategy {
    Rerank {
        weight: f32,
    },
    FilterThenSearch,
    SearchThenFilter,
    RRF {
        k: u32,
    },
    Intersection,
    Union {
        structured_weight: f32,
        vector_weight: f32,
    },
}

impl Default for FusionStrategy {
    fn default() -> Self {
        Self::Rerank { weight: 0.5 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum InsertEntityType {
    #[default]
    Row,
    Node,
    Edge,
    Vector,
    Document,
    Kv,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UpdateTarget {
    #[default]
    Rows,
    Documents,
    Kv,
    Nodes,
    Edges,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReturningItem {
    All,
    Column(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct OnConflictClause {
    pub target: Option<Vec<String>>,
    pub target_predicate: Option<Box<super::Expr>>,
    pub action: OnConflictAction,
}

#[derive(Debug, Clone, PartialEq)]
pub enum OnConflictAction {
    DoNothing,
    DoUpdate {
        assignments: Vec<(String, super::Expr)>,
        predicate: Option<super::Expr>,
    },
    DoSelect,
}

#[derive(Debug, Clone, Default)]
pub struct InsertQuery {
    pub table: String,
    pub entity_type: InsertEntityType,
    pub columns: Vec<String>,
    pub keyword_names: Vec<String>,
    pub value_exprs: Vec<Vec<super::Expr>>,
    pub values: Vec<Vec<Value>>,
    pub source: Option<Box<QueryExpr>>,
    pub on_conflict: Option<OnConflictClause>,
    pub returning: Option<Vec<ReturningItem>>,
    pub ttl_ms: Option<u64>,
    pub expires_at_ms: Option<u64>,
    pub with_metadata: Vec<(String, Value)>,
    pub auto_embed: Option<AutoEmbedConfig>,
    pub suppress_events: bool,
}

#[derive(Debug, Clone)]
pub struct AutoEmbedConfig {
    pub fields: Vec<String>,
    pub provider: String,
    pub model: Option<String>,
}

#[derive(Debug, Clone)]
pub struct EventsBackfillQuery {
    pub collection: String,
    pub where_filter: Option<String>,
    pub target_queue: String,
    pub limit: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct UpdateQuery {
    pub table: String,
    pub source: Option<SqlDmlSource>,
    pub target: UpdateTarget,
    pub assignment_exprs: Vec<(String, super::Expr)>,
    pub compound_assignment_ops: Vec<Option<super::BinOp>>,
    pub assignments: Vec<(String, Value)>,
    pub where_expr: Option<super::Expr>,
    pub filter: Option<Filter>,
    pub ttl_ms: Option<u64>,
    pub expires_at_ms: Option<u64>,
    pub with_metadata: Vec<(String, Value)>,
    pub returning: Option<Vec<ReturningItem>>,
    pub keyword_names: Vec<String>,
    pub claim_limit: Option<u64>,
    pub claim_exact: bool,
    pub order_by: Vec<OrderByClause>,
    pub limit: Option<u64>,
    pub suppress_events: bool,
}

#[derive(Debug, Clone, Default)]
pub struct DeleteQuery {
    pub table: String,
    pub source: Option<SqlDmlSource>,
    pub where_expr: Option<super::Expr>,
    pub filter: Option<Filter>,
    pub returning: Option<Vec<ReturningItem>>,
    pub keyword_names: Vec<String>,
    pub suppress_events: bool,
}

#[derive(Debug, Clone)]
pub struct SqlDmlSource {
    pub target_alias: Option<String>,
    pub table: String,
    pub alias: Option<String>,
    pub merge_insert: Option<SqlMergeInsert>,
}

#[derive(Debug, Clone)]
pub struct SqlMergeInsert {
    pub columns: Vec<String>,
    pub values: Vec<super::Expr>,
}

#[derive(Debug, Clone)]
pub struct CreateUniqueConstraint {
    pub primary_key: bool,
    pub name: Option<String>,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CreateTableQuery {
    pub temporary: bool,
    pub as_select: Option<CreateTableSelect>,
    pub collection_model: CollectionModel,
    pub name: String,
    pub description: Option<String>,
    pub columns: Vec<CreateColumnDef>,
    pub unique_constraints: Vec<CreateUniqueConstraint>,
    pub foreign_keys: Vec<reddb_types::Constraint>,
    pub if_not_exists: bool,
    pub default_ttl_ms: Option<u64>,
    pub metrics_rollup_policies: Vec<String>,
    pub context_index_fields: Vec<String>,
    pub context_index_enabled: bool,
    pub timestamps: bool,
    pub partition_by: Option<PartitionSpec>,
    pub tenant_by: Option<String>,
    pub append_only: bool,
    pub subscriptions: Vec<reddb_types::catalog::SubscriptionDescriptor>,
    pub analytics_config: Vec<reddb_types::catalog::AnalyticsViewDescriptor>,
    pub vault_own_master_key: bool,
    pub ai_policy: Option<reddb_types::catalog::AiPolicy>,
    pub durability: Option<String>,
    pub schema_mode: Option<reddb_types::catalog::SchemaMode>,
    pub placement: Option<PlacementOptionsSpec>,
}

#[derive(Debug, Clone)]
pub struct CreateTableSelect {
    pub query: Box<QueryExpr>,
    pub sql: String,
}

#[derive(Debug, Clone)]
pub struct CreateMetricQuery {
    pub path: String,
    pub kind: String,
    pub role: String,
    pub source: Option<String>,
    pub query: Option<String>,
    pub window_ms: Option<u64>,
    pub time_field: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AlterMetricQuery {
    pub path: String,
    pub set_role: Option<String>,
    pub attempted_kind: Option<String>,
    pub attempted_path: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CreateSloQuery {
    pub path: String,
    pub metric_path: String,
    pub target: f64,
    pub window_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct CreateCollectionQuery {
    pub name: String,
    pub description: Option<String>,
    pub kind: String,
    pub if_not_exists: bool,
    pub vector_dimension: Option<usize>,
    pub vector_metric: Option<DistanceMetric>,
    pub allowed_signers: Vec<[u8; 32]>,
}

#[derive(Debug, Clone)]
pub struct CreateVectorQuery {
    pub name: String,
    pub dimension: usize,
    pub metric: DistanceMetric,
    pub if_not_exists: bool,
    pub partition_by: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlacementOptionsSpec {
    pub primary_region: Option<String>,
    pub regions: Option<Vec<String>>,
    pub owner_regions: Option<Vec<String>>,
    pub replica_regions: Option<Vec<String>>,
    pub survive: Option<String>,
    pub min_replicas: Option<usize>,
    pub min_regions: Option<usize>,
    pub colocate_with: Option<String>,
    pub locality: Option<String>,
    pub spread_key: Option<String>,
}

impl PlacementOptionsSpec {
    pub fn is_empty(&self) -> bool {
        self.primary_region.is_none()
            && self.regions.is_none()
            && self.owner_regions.is_none()
            && self.replica_regions.is_none()
            && self.survive.is_none()
            && self.min_replicas.is_none()
            && self.min_regions.is_none()
            && self.colocate_with.is_none()
            && self.locality.is_none()
            && self.spread_key.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPartitionDef {
    pub name: String,
    pub values: Vec<String>,
    pub is_default: bool,
    pub placement: Option<PlacementOptionsSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    pub kind: PartitionKind,
    pub column: String,
    pub list_partitions: Vec<ListPartitionDef>,
    pub hash_partitions: Option<u16>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionKind {
    Range,
    List,
    Hash,
}

#[derive(Debug, Clone, Default)]
pub struct CreateColumnDef {
    pub name: String,
    pub description: Option<String>,
    pub data_type: String,
    pub sql_type: SqlTypeName,
    pub not_null: bool,
    pub default: Option<String>,
    pub default_current_timestamp: bool,
    pub identity: Option<IdentityGeneration>,
    pub generated: Option<crate::schema_expression::SchemaExpression>,
    pub check: Option<crate::schema_expression::SchemaExpression>,
    pub compress: Option<u8>,
    pub unique: bool,
    pub primary_key: bool,
    pub enum_variants: Vec<String>,
    pub array_element: Option<String>,
    pub decimal_precision: Option<u8>,
    pub masking: Option<reddb_types::catalog::ColumnMaskingFunction>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityGeneration {
    Always,
    ByDefault,
}

#[derive(Debug, Clone)]
pub struct DropTableQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropGraphQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropVectorQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropDocumentQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropKvQuery {
    pub name: String,
    pub if_exists: bool,
    pub model: CollectionModel,
}

#[derive(Debug, Clone)]
pub struct DropCollectionQuery {
    pub name: String,
    pub if_exists: bool,
    pub model: Option<CollectionModel>,
}

#[derive(Debug, Clone)]
pub struct TruncateQuery {
    pub name: String,
    pub model: Option<CollectionModel>,
    pub if_exists: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VcsRefKind {
    Branch,
    Tag,
}

#[derive(Debug, Clone)]
pub struct CreateVcsRefQuery {
    pub kind: VcsRefKind,
    pub name: String,
    pub target: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DropVcsRefQuery {
    pub kind: VcsRefKind,
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct ForkStoreQuery {
    pub name: String,
    pub at_lsn: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct PromoteForkQuery {
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct DropForkQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct AlterTableQuery {
    pub name: String,
    pub operations: Vec<AlterOperation>,
}

#[derive(Debug, Clone)]
pub enum AlterOperation {
    AddColumn(CreateColumnDef),
    DropColumn(String),
    RenameColumn {
        from: String,
        to: String,
    },
    SetDescription {
        column: Option<String>,
        description: String,
    },
    SetColumnNotNull {
        column: String,
        not_null: bool,
    },
    SetColumnDefault {
        column: String,
        default: String,
        default_current_timestamp: bool,
    },
    DropColumnDefault {
        column: String,
    },
    SetColumnMasking {
        column: String,
        masking: reddb_types::catalog::ColumnMaskingFunction,
    },
    DropColumnMasking {
        column: String,
    },
    AttachPartition {
        child: String,
        bound: String,
    },
    DetachPartition {
        child: String,
    },
    EnableRowLevelSecurity,
    DisableRowLevelSecurity,
    EnableTenancy {
        column: String,
    },
    DisableTenancy,
    SetAppendOnly(bool),
    SetSchemaMode(reddb_types::catalog::SchemaMode),
    SetVersioned(bool),
    EnableEvents(reddb_types::catalog::SubscriptionDescriptor),
    DisableEvents,
    AddSubscription {
        name: String,
        descriptor: reddb_types::catalog::SubscriptionDescriptor,
    },
    DropSubscription {
        name: String,
    },
    AddSigner {
        pubkey: [u8; 32],
    },
    RevokeSigner {
        pubkey: [u8; 32],
    },
    SetRetention {
        duration_ms: u64,
        column: Option<String>,
    },
    UnsetRetention,
    AddAnalytics(Vec<reddb_types::catalog::AnalyticsViewDescriptor>),
    DropAnalytics(reddb_types::catalog::AnalyticsOutput),
    SetPlacement {
        partition: Option<String>,
        options: PlacementOptionsSpec,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum Projection {
    All,
    Column(String),
    Alias(String, String),
    Function(String, Vec<Projection>),
    Expression(Box<Filter>, Option<String>),
    Field(FieldRef, Option<String>),
    Window {
        name: String,
        args: Vec<Projection>,
        window: Box<super::WindowSpec>,
        alias: Option<String>,
    },
}

impl Projection {
    pub fn from_field(field: FieldRef) -> Self {
        Projection::Field(field, None)
    }
    pub fn column(name: &str) -> Self {
        Projection::Column(name.to_string())
    }
    pub fn with_alias(column: &str, alias: &str) -> Self {
        Projection::Alias(column.to_string(), alias.to_string())
    }
}

#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum Filter {
    Compare {
        field: FieldRef,
        op: CompareOp,
        value: Value,
    },
    CompareFields {
        left: FieldRef,
        op: CompareOp,
        right: FieldRef,
    },
    CompareExpr {
        lhs: super::Expr,
        op: CompareOp,
        rhs: super::Expr,
    },
    And(Box<Filter>, Box<Filter>),
    Or(Box<Filter>, Box<Filter>),
    Not(Box<Filter>),
    IsNull(FieldRef),
    IsNotNull(FieldRef),
    In {
        field: FieldRef,
        values: Vec<Value>,
    },
    Between {
        field: FieldRef,
        low: Value,
        high: Value,
    },
    Like {
        field: FieldRef,
        pattern: String,
    },
    StartsWith {
        field: FieldRef,
        prefix: String,
    },
    EndsWith {
        field: FieldRef,
        suffix: String,
    },
    Contains {
        field: FieldRef,
        substring: String,
    },
}

impl Filter {
    pub fn compare(field: FieldRef, op: CompareOp, value: Value) -> Self {
        Self::Compare { field, op, value }
    }
    pub fn and(self, other: Filter) -> Self {
        Self::And(Box::new(self), Box::new(other))
    }
    pub fn or(self, other: Filter) -> Self {
        Self::Or(Box::new(self), Box::new(other))
    }
    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> Self {
        Self::Not(Box::new(self))
    }
    pub fn optimize(self) -> Self {
        crate::filter_optimizer::optimize(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl fmt::Display for CompareOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompareOp::Eq => write!(f, "="),
            CompareOp::Ne => write!(f, "<>"),
            CompareOp::Lt => write!(f, "<"),
            CompareOp::Le => write!(f, "<="),
            CompareOp::Gt => write!(f, ">"),
            CompareOp::Ge => write!(f, ">="),
        }
    }
}

#[derive(Debug, Clone)]
pub struct OrderByClause {
    pub field: FieldRef,
    pub expr: Option<super::Expr>,
    pub ascending: bool,
    pub nulls_first: bool,
}

impl OrderByClause {
    pub fn asc(field: FieldRef) -> Self {
        Self {
            field,
            expr: None,
            ascending: true,
            nulls_first: false,
        }
    }
    pub fn desc(field: FieldRef) -> Self {
        Self {
            field,
            expr: None,
            ascending: false,
            nulls_first: true,
        }
    }
    pub fn with_expr(mut self, expr: super::Expr) -> Self {
        self.expr = Some(expr);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameUnit {
    Rows,
    Range,
}

#[derive(Debug, Clone, PartialEq)]
pub enum WindowFrameBound {
    UnboundedPreceding,
    UnboundedFollowing,
    CurrentRow,
    Preceding(Box<super::Expr>),
    Following(Box<super::Expr>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct WindowFrame {
    pub unit: WindowFrameUnit,
    pub start: WindowFrameBound,
    pub end: Option<WindowFrameBound>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WindowOrderItem {
    pub expr: super::Expr,
    pub ascending: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct WindowSpec {
    pub partition_by: Vec<super::Expr>,
    pub order_by: Vec<WindowOrderItem>,
    pub frame: Option<WindowFrame>,
}

#[derive(Debug, Clone)]
pub struct GraphCommandOrderBy {
    pub metric: String,
    pub ascending: bool,
}

#[derive(Debug, Clone)]
pub enum GraphCommand {
    Neighborhood {
        source: String,
        depth: u32,
        direction: String,
        edge_labels: Option<Vec<String>>,
    },
    ShortestPath {
        source: String,
        target: String,
        algorithm: String,
        direction: String,
        limit: Option<u32>,
        order_by: Option<GraphCommandOrderBy>,
    },
    Traverse {
        source: String,
        strategy: String,
        depth: u32,
        direction: String,
        edge_labels: Option<Vec<String>>,
    },
    Centrality {
        algorithm: String,
        limit: Option<u32>,
        order_by: Option<GraphCommandOrderBy>,
    },
    Community {
        algorithm: String,
        max_iterations: u32,
        limit: Option<u32>,
        order_by: Option<GraphCommandOrderBy>,
        return_assignments: bool,
    },
    Components {
        mode: String,
        limit: Option<u32>,
        order_by: Option<GraphCommandOrderBy>,
    },
    Cycles {
        max_length: u32,
    },
    Clustering,
    TopologicalSort,
    Properties {
        source: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub enum SearchCommand {
    Similar {
        vector: Vec<f32>,
        text: Option<String>,
        provider: Option<String>,
        collection: String,
        limit: usize,
        min_score: f32,
        vector_param: Option<usize>,
        limit_param: Option<usize>,
        min_score_param: Option<usize>,
        text_param: Option<usize>,
    },
    Text {
        query: String,
        collection: Option<String>,
        limit: usize,
        fuzzy: bool,
        query_param: Option<usize>,
        limit_param: Option<usize>,
    },
    Hybrid {
        vector: Option<Vec<f32>>,
        query: Option<String>,
        collection: String,
        limit: usize,
        limit_param: Option<usize>,
    },
    Multimodal {
        query: String,
        collection: Option<String>,
        limit: usize,
        limit_param: Option<usize>,
    },
    Index {
        index: String,
        value: String,
        collection: Option<String>,
        limit: usize,
        exact: bool,
        limit_param: Option<usize>,
    },
    Context {
        query: String,
        field: Option<String>,
        collection: Option<String>,
        limit: usize,
        depth: usize,
        limit_param: Option<usize>,
    },
    SpatialRadius {
        center_lat: f64,
        center_lon: f64,
        radius_km: f64,
        collection: String,
        column: String,
        limit: usize,
        limit_param: Option<usize>,
    },
    SpatialBbox {
        min_lat: f64,
        min_lon: f64,
        max_lat: f64,
        max_lon: f64,
        collection: String,
        column: String,
        limit: usize,
        limit_param: Option<usize>,
    },
    SpatialWithinPolygon {
        vertices: Vec<(f64, f64)>,
        collection: String,
        column: String,
        limit: usize,
        limit_param: Option<usize>,
    },
    SpatialNearest {
        lat: f64,
        lon: f64,
        k: usize,
        collection: String,
        column: String,
        k_param: Option<usize>,
    },
}

#[derive(Debug, Clone)]
pub struct CreateTimeSeriesQuery {
    pub name: String,
    pub retention_ms: Option<u64>,
    pub chunk_size: Option<usize>,
    pub downsample_policies: Vec<String>,
    pub if_not_exists: bool,
    pub hypertable: Option<HypertableDdl>,
    pub session_key: Option<String>,
    pub session_gap_ms: Option<u64>,
    pub columnar: bool,
}

#[derive(Debug, Clone)]
pub struct HypertableDdl {
    pub time_column: String,
    pub chunk_interval_ns: u64,
    pub default_ttl_ns: Option<u64>,
    pub space_column: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DropTimeSeriesQuery {
    pub name: String,
    pub if_exists: bool,
}

pub const DEFAULT_QUEUE_MAX_ATTEMPTS: u32 = 3;
pub const DEFAULT_QUEUE_LOCK_DEADLINE_MS: u64 = 30_000;
pub const DEFAULT_QUEUE_IN_FLIGHT_CAP_PER_GROUP: u32 = 10_000;
pub const DEFAULT_QUEUE_DEDUP_WINDOW_MS: u64 = 300_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QueueLeaseDurability {
    #[default]
    Durable,
    Volatile,
}

impl QueueLeaseDurability {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Durable => "durable",
            Self::Volatile => "volatile",
        }
    }
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.eq_ignore_ascii_case("durable") {
            Some(Self::Durable)
        } else if raw.eq_ignore_ascii_case("volatile") {
            Some(Self::Volatile)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreateQueueQuery {
    pub name: String,
    pub mode: QueueMode,
    pub priority: bool,
    pub max_size: Option<usize>,
    pub ttl_ms: Option<u64>,
    pub dlq: Option<String>,
    pub max_attempts: u32,
    pub lock_deadline_ms: u64,
    pub in_flight_cap_per_group: u32,
    pub if_not_exists: bool,
    pub retry_delay_ms: Option<u64>,
    pub dedup_window_ms: Option<u64>,
    pub lease_durability: QueueLeaseDurability,
}

#[derive(Debug, Clone, Default)]
pub struct AlterQueueQuery {
    pub name: String,
    pub mode: Option<QueueMode>,
    pub max_attempts: Option<u32>,
    pub lock_deadline_ms: Option<u64>,
    pub in_flight_cap_per_group: Option<u32>,
    pub dlq: Option<String>,
    pub retry_delay_ms: Option<u64>,
    pub dedup_window_ms: Option<u64>,
    pub lease_durability: Option<QueueLeaseDurability>,
}

#[derive(Debug, Clone)]
pub struct DropQueueQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub struct QueueSelectQuery {
    pub queue: String,
    pub columns: Vec<String>,
    pub filter: Option<Filter>,
    pub limit: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueSide {
    Left,
    Right,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueAvailability {
    DelayMs(u64),
    AtUnixMs(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueGroupSeekTarget {
    Earliest,
    Latest,
    Offset(u64),
    Position(u64),
}

pub use reddb_types::catalog::{
    StreamCleanupPolicy, StreamConfig, SubscriptionTargetKind, STREAM_PARTITIONS_DEFAULT,
    STREAM_PARTITIONS_MAX,
};

pub const STREAM_READ_LIMIT_DEFAULT: usize = 100;

pub const STREAM_READ_LIMIT_MAX: usize = 100_000;

pub const STREAM_BATCH_ENTRIES_MAX: usize = 1_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateStreamQuery {
    pub name: String,
    pub partitions: u32,
    pub retention_ms: Option<u64>,
    pub max_events: Option<u64>,
    pub max_bytes: Option<u64>,
    pub cleanup_policy: StreamCleanupPolicy,
    pub dedup_window_ms: Option<u64>,
    pub description: Option<String>,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AlterStreamQuery {
    pub name: String,
    pub partitions: Option<u32>,
    pub retention_ms: Option<Option<u64>>,
    pub max_events: Option<Option<u64>>,
    pub max_bytes: Option<Option<u64>>,
    pub cleanup_policy: Option<StreamCleanupPolicy>,
    pub dedup_window_ms: Option<Option<u64>>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropStreamQuery {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamOffsetSpec {
    Offset(u64),
    Earliest,
    Latest,
    TimestampMs(u64),
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamAppendEntry {
    pub partition: Option<u32>,
    pub key: Option<String>,
    pub headers: Option<Value>,
    pub dedup_key: Option<String>,
    pub timestamp_ms: Option<u64>,
    pub payload: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTrimMode {
    MinOffset(u64),
    MaxEvents(u64),
    MaxBytes(u64),
    Compact,
}

#[derive(Debug, Clone, PartialEq)]
pub enum StreamCommand {
    Append {
        stream: String,
        partition: Option<u32>,
        key: Option<String>,
        headers: Option<Value>,
        dedup_key: Option<String>,
        timestamp_ms: Option<u64>,
        payload: Value,
    },
    AppendBatch {
        stream: String,
        entries: Vec<StreamAppendEntry>,
    },
    Read {
        stream: String,
        partition: Option<u32>,
        from: Option<StreamOffsetSpec>,
        group: Option<String>,
        consumer: Option<String>,
        limit: usize,
        max_bytes: Option<u64>,
        wait_ms: Option<u64>,
        auto_commit: bool,
    },
    CommitOffset {
        stream: String,
        group: String,
        partition: Option<u32>,
        offset: u64,
    },
    GetOffset {
        stream: String,
        group: String,
        partition: Option<u32>,
    },
    Seek {
        stream: String,
        group: String,
        partition: Option<u32>,
        target: StreamOffsetSpec,
    },
    GroupCreate {
        stream: String,
        group: String,
        from: StreamOffsetSpec,
    },
    GroupDrop {
        stream: String,
        group: String,
    },
    Trim {
        stream: String,
        partition: Option<u32>,
        mode: StreamTrimMode,
    },
    Len {
        stream: String,
        partition: Option<u32>,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum QueueCommand {
    Push {
        queue: String,
        value: Value,
        side: QueueSide,
        priority: Option<i32>,
        key: Option<String>,
        available: Option<QueueAvailability>,
        dedup_key: Option<String>,
    },
    PushBatch {
        queue: String,
        values: Vec<Value>,
        side: QueueSide,
        priority: Option<i32>,
        key: Option<String>,
        available: Option<QueueAvailability>,
    },
    Pop {
        queue: String,
        side: QueueSide,
        count: usize,
    },
    Peek {
        queue: String,
        count: usize,
    },
    Len {
        queue: String,
    },
    Purge {
        queue: String,
    },
    GroupCreate {
        queue: String,
        group: String,
    },
    GroupSeek {
        queue: String,
        group: String,
        target: QueueGroupSeekTarget,
    },
    GroupRead {
        queue: String,
        group: Option<String>,
        consumer: String,
        count: usize,
        wait_ms: Option<u64>,
    },
    Pending {
        queue: String,
        group: String,
    },
    Claim {
        queue: String,
        group: String,
        consumer: String,
        min_idle_ms: u64,
    },
    Ack {
        queue: String,
        group: String,
        message_id: String,
        delivery_id: Option<String>,
    },
    AckBatch {
        queue: String,
        group: String,
        message_ids: Vec<String>,
    },
    Extend {
        queue: String,
        delivery_id: String,
    },
    Nack {
        queue: String,
        group: String,
        message_id: String,
        delivery_id: Option<String>,
        delay_ms: Option<u64>,
    },
    Move {
        source: String,
        destination: String,
        filter: Option<Filter>,
        limit: usize,
    },
}

#[derive(Debug, Clone)]
pub struct TreeNodeSpec {
    pub label: String,
    pub node_type: Option<String>,
    pub properties: Vec<(String, Value)>,
    pub metadata: Vec<(String, Value)>,
    pub max_children: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreePosition {
    First,
    Last,
    Index(usize),
}

#[derive(Debug, Clone)]
pub struct CreateTreeQuery {
    pub collection: String,
    pub name: String,
    pub root: TreeNodeSpec,
    pub default_max_children: usize,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone)]
pub struct DropTreeQuery {
    pub collection: String,
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub enum TreeCommand {
    Insert {
        collection: String,
        tree_name: String,
        parent_id: u64,
        node: TreeNodeSpec,
        position: TreePosition,
    },
    Move {
        collection: String,
        tree_name: String,
        node_id: u64,
        parent_id: u64,
        position: TreePosition,
    },
    Delete {
        collection: String,
        tree_name: String,
        node_id: u64,
    },
    Validate {
        collection: String,
        tree_name: String,
    },
    Rebalance {
        collection: String,
        tree_name: String,
        dry_run: bool,
    },
}

#[derive(Debug, Clone)]
pub enum KvCommand {
    Put {
        model: CollectionModel,
        collection: String,
        key: String,
        value: Value,
        ttl_ms: Option<u64>,
        tags: Vec<String>,
        if_not_exists: bool,
    },
    InvalidateTags {
        collection: String,
        tags: Vec<String>,
    },
    Get {
        model: CollectionModel,
        collection: String,
        key: String,
    },
    Reveal {
        collection: String,
        key: String,
        version: Option<i64>,
    },
    Rotate {
        collection: String,
        key: String,
        value: Value,
        tags: Vec<String>,
    },
    History {
        collection: String,
        key: String,
    },
    List {
        model: CollectionModel,
        collection: String,
        prefix: Option<String>,
        limit: Option<usize>,
        offset: usize,
        as_json: bool,
    },
    Purge {
        collection: String,
        key: String,
    },
    Watch {
        model: CollectionModel,
        collection: String,
        key: String,
        prefix: bool,
        from_lsn: Option<u64>,
    },
    Delete {
        model: CollectionModel,
        collection: String,
        key: String,
    },
    Incr {
        model: CollectionModel,
        collection: String,
        key: String,
        by: i64,
        ttl_ms: Option<u64>,
    },
    Cas {
        model: CollectionModel,
        collection: String,
        key: String,
        expected: Option<Value>,
        new_value: Value,
        ttl_ms: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigValueType {
    Bool,
    Int,
    String,
    Url,
    Object,
    Array,
}

impl ConfigValueType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Int => "int",
            Self::String => "string",
            Self::Url => "url",
            Self::Object => "object",
            Self::Array => "array",
        }
    }
    pub fn parse(input: &str) -> Option<Self> {
        match input.to_ascii_lowercase().as_str() {
            "bool" | "boolean" => Some(Self::Bool),
            "int" | "integer" => Some(Self::Int),
            "string" | "str" | "text" => Some(Self::String),
            "url" => Some(Self::Url),
            "object" | "json_object" => Some(Self::Object),
            "array" | "list" => Some(Self::Array),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ConfigCommand {
    Put {
        collection: String,
        key: String,
        value: Value,
        value_type: Option<ConfigValueType>,
        tags: Vec<String>,
    },
    Get {
        collection: String,
        key: String,
    },
    Resolve {
        collection: String,
        key: String,
    },
    Rotate {
        collection: String,
        key: String,
        value: Value,
        value_type: Option<ConfigValueType>,
        tags: Vec<String>,
    },
    Delete {
        collection: String,
        key: String,
    },
    History {
        collection: String,
        key: String,
    },
    List {
        collection: String,
        prefix: Option<String>,
        limit: Option<usize>,
        offset: usize,
    },
    Watch {
        collection: String,
        key: String,
        prefix: bool,
        from_lsn: Option<u64>,
    },
    InvalidVolatileOperation {
        operation: String,
        collection: String,
        key: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{Expr, Span};
    fn table_expr(name: &str) -> QueryExpr {
        QueryExpr::Table(TableQuery::new(name))
    }
    #[test]
    fn policy_target_kind_identifiers_cover_all_variants() {
        assert_eq!(PolicyTargetKind::Table.as_ident(), "table");
        assert_eq!(PolicyTargetKind::Nodes.as_ident(), "nodes");
        assert_eq!(PolicyTargetKind::Edges.as_ident(), "edges");
        assert_eq!(PolicyTargetKind::Vectors.as_ident(), "vectors");
        assert_eq!(PolicyTargetKind::Messages.as_ident(), "messages");
        assert_eq!(PolicyTargetKind::Points.as_ident(), "points");
        assert_eq!(PolicyTargetKind::Documents.as_ident(), "documents");
    }
    #[test]
    fn index_method_display_names_are_sql_keywords() {
        assert_eq!(IndexMethod::BTree.to_string(), "BTREE");
        assert_eq!(IndexMethod::Hash.to_string(), "HASH");
        assert_eq!(IndexMethod::Bitmap.to_string(), "BITMAP");
        assert_eq!(IndexMethod::Spatial.to_string(), "SPATIAL");
        assert_eq!(IndexMethod::H3 { resolution: 9 }.to_string(), "H3");
    }
    #[test]
    fn table_query_defaults_and_subquery_source() {
        let query = TableQuery::new("hosts");
        assert_eq!(query.table, "hosts");
        assert!(query.source.is_none());
        assert!(query.alias.is_none());
        assert!(query.select_items.is_empty());
        assert!(!query.distinct);
        let subquery = table_expr("inner");
        let wrapped = TableQuery::from_subquery(subquery, Some("h".to_string()));
        assert_eq!(wrapped.table, "__subq_h");
        assert_eq!(wrapped.alias.as_deref(), Some("h"));
        assert!(matches!(wrapped.source, Some(TableSource::Subquery(_))));
        let anonymous = TableQuery::from_subquery(table_expr("inner"), None);
        assert_eq!(anonymous.table, "__subq_anon");
        assert!(anonymous.alias.is_none());
    }
    #[test]
    fn graph_pattern_query_and_components_builders_set_fields() {
        let node = NodePattern::new("h").of_label("Host").with_property(
            "os",
            CompareOp::Eq,
            Value::text("linux"),
        );
        assert_eq!(node.alias, "h");
        assert_eq!(node.node_label.as_deref(), Some("Host"));
        assert_eq!(node.properties.len(), 1);
        let edge = EdgePattern::new("h", "s")
            .alias("r")
            .of_label("HAS_SERVICE")
            .direction(EdgeDirection::Incoming)
            .hops(2, 4);
        assert_eq!(edge.alias.as_deref(), Some("r"));
        assert_eq!(edge.edge_label.as_deref(), Some("HAS_SERVICE"));
        assert_eq!(edge.direction, EdgeDirection::Incoming);
        assert_eq!((edge.min_hops, edge.max_hops), (2, 4));
        let pattern = GraphPattern::new().node(node).edge(edge);
        assert_eq!(pattern.nodes.len(), 1);
        assert_eq!(pattern.edges.len(), 1);
        let graph = GraphQuery::new(pattern).alias("g");
        assert_eq!(graph.alias.as_deref(), Some("g"));
        assert!(graph.filter.is_none());
        assert!(graph.return_.is_empty());
    }
    #[test]
    fn join_condition_and_join_query_defaults() {
        let left = FieldRef::column("hosts", "id");
        let right = FieldRef::node_id("h");
        let condition = JoinCondition::new(left.clone(), right.clone());
        assert_eq!(condition.left_field, left);
        assert_eq!(condition.right_field, right);
        let join = JoinQuery::new(
            table_expr("hosts"),
            table_expr("services"),
            condition.clone(),
        )
        .join_type(JoinType::LeftOuter);
        assert!(matches!(*join.left, QueryExpr::Table(_)));
        assert!(matches!(*join.right, QueryExpr::Table(_)));
        assert_eq!(join.join_type, JoinType::LeftOuter);
        assert_eq!(join.on.left_field, condition.left_field);
        assert!(join.return_items.is_empty());
    }
    #[test]
    fn field_ref_projection_filter_and_order_builders() {
        let column = FieldRef::column("hosts", "ip");
        let node_prop = FieldRef::node_prop("h", "os");
        let edge_prop = FieldRef::edge_prop("r", "weight");
        assert!(matches!(column, FieldRef::TableColumn { .. }));
        assert!(matches!(node_prop, FieldRef::NodeProperty { .. }));
        assert!(matches!(edge_prop, FieldRef::EdgeProperty { .. }));
        assert!(matches!(
            Projection::from_field(column.clone()),
            Projection::Field(_, None)
        ));
        assert!(matches!(
            Projection::column("ip"),
            Projection::Column(ref name) if name == "ip"
        ));
        assert!(matches!(
            Projection::with_alias("ip", "addr"),
            Projection::Alias(ref column, ref alias) if column == "ip" && alias == "addr"
        ));
        let eq = Filter::compare(column.clone(), CompareOp::Eq, Value::text("127.0.0.1"));
        let gt = Filter::compare(node_prop, CompareOp::Gt, Value::Integer(7));
        let combined = eq.clone().and(gt.clone()).or(eq.clone().not());
        assert!(matches!(combined, Filter::Or(_, _)));
        assert!(matches!(gt.optimize(), Filter::Compare { .. }));
        assert_eq!(CompareOp::Eq.to_string(), "=");
        assert_eq!(CompareOp::Ne.to_string(), "<>");
        assert_eq!(CompareOp::Lt.to_string(), "<");
        assert_eq!(CompareOp::Le.to_string(), "<=");
        assert_eq!(CompareOp::Gt.to_string(), ">");
        assert_eq!(CompareOp::Ge.to_string(), ">=");
        let asc = OrderByClause::asc(column.clone());
        assert!(asc.ascending);
        assert!(!asc.nulls_first);
        assert!(asc.expr.is_none());
        let desc = OrderByClause::desc(column).with_expr(Expr::lit(Value::Integer(1)));
        assert!(!desc.ascending);
        assert!(desc.nulls_first);
        assert!(desc.expr.is_some());
    }
    #[test]
    fn path_and_node_selector_builders_set_expected_defaults() {
        let from = NodeSelector::by_id("a");
        let to = NodeSelector::by_row("hosts", 42);
        let path = PathQuery::new(from, to).alias("p").via_label("CONNECTS_TO");
        assert_eq!(path.alias.as_deref(), Some("p"));
        assert_eq!(path.via, vec!["CONNECTS_TO"]);
        assert_eq!(path.max_length, 10);
        assert!(path.filter.is_none());
        assert!(matches!(NodeSelector::by_id("n1"), NodeSelector::ById(id) if id == "n1"));
        assert!(matches!(
            NodeSelector::by_label("Host"),
            NodeSelector::ByType { node_label, filter: None } if node_label == "Host"
        ));
        assert!(matches!(
            NodeSelector::by_row("hosts", 7),
            NodeSelector::ByRow { table, row_id } if table == "hosts" && row_id == 7
        ));
    }
    #[test]
    fn vector_and_hybrid_builders_set_options() {
        let literal = VectorSource::literal(vec![0.1, 0.2]);
        assert!(matches!(literal, VectorSource::Literal(ref values) if values == &[0.1, 0.2]));
        assert!(matches!(VectorSource::text("ssh"), VectorSource::Text(ref text) if text == "ssh"));
        assert!(matches!(
            VectorSource::reference("embeddings", 9),
            VectorSource::Reference { collection, vector_id }
                if collection == "embeddings" && vector_id == 9
        ));
        let vector = VectorQuery::new("embeddings", VectorSource::text("ssh"))
            .limit(3)
            .with_filter(MetadataFilter::eq("source", "nmap"))
            .with_vectors()
            .min_similarity(0.8)
            .alias("sim");
        assert_eq!(vector.collection, "embeddings");
        assert_eq!(vector.k, 3);
        assert!(vector.filter.is_some());
        assert!(vector.include_vectors);
        assert!(vector.include_metadata);
        assert_eq!(vector.threshold, Some(0.8));
        assert_eq!(vector.alias.as_deref(), Some("sim"));
        let hybrid = HybridQuery::new(table_expr("hosts"), vector)
            .with_fusion(FusionStrategy::RRF { k: 60 })
            .limit(5)
            .alias("hy");
        assert!(matches!(*hybrid.structured, QueryExpr::Table(_)));
        assert_eq!(hybrid.limit, Some(5));
        assert_eq!(hybrid.alias.as_deref(), Some("hy"));
        assert!(matches!(hybrid.fusion, FusionStrategy::RRF { k: 60 }));
    }
    #[test]
    fn window_spec_structs_are_constructible() {
        let order = WindowOrderItem {
            expr: Expr::lit(Value::Integer(1)),
            ascending: false,
            nulls_first: true,
        };
        let frame = WindowFrame {
            unit: WindowFrameUnit::Rows,
            start: WindowFrameBound::UnboundedPreceding,
            end: Some(WindowFrameBound::CurrentRow),
        };
        let spec = WindowSpec {
            partition_by: vec![Expr::lit(Value::text("tenant"))],
            order_by: vec![order],
            frame: Some(frame),
        };
        assert_eq!(spec.partition_by.len(), 1);
        assert_eq!(spec.order_by.len(), 1);
        assert!(matches!(
            spec.frame,
            Some(WindowFrame {
                unit: WindowFrameUnit::Rows,
                ..
            })
        ));
        let default = WindowSpec::default();
        assert!(default.partition_by.is_empty());
        assert!(default.order_by.is_empty());
        assert!(default.frame.is_none());
        let _ = Span::synthetic();
    }
    #[test]
    fn config_value_type_aliases_and_display_names() {
        for (input, expected, as_str) in [
            ("bool", ConfigValueType::Bool, "bool"),
            ("boolean", ConfigValueType::Bool, "bool"),
            ("int", ConfigValueType::Int, "int"),
            ("integer", ConfigValueType::Int, "int"),
            ("str", ConfigValueType::String, "string"),
            ("text", ConfigValueType::String, "string"),
            ("url", ConfigValueType::Url, "url"),
            ("json_object", ConfigValueType::Object, "object"),
            ("list", ConfigValueType::Array, "array"),
        ] {
            let parsed = ConfigValueType::parse(input).expect("");
            assert_eq!(parsed, expected);
            assert_eq!(parsed.as_str(), as_str);
        }
        assert_eq!(ConfigValueType::parse("bogus"), None);
    }
}
