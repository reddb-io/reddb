//! Every kind of statement of the parser, with a statement of that kind.
//!
//! A new kind doesn't compile here until it has a line. Say with `Server` that
//! only an administrator without a tenant may use it, otherwise `User`.
use reddb_rql::ast::{
    ConfigCommand, GraphCommand, KvCommand, MaintenanceCommand, ProbabilisticCommand, QueryExpr,
    QueueCommand, SearchCommand, StreamCommand, TreeCommand, TxnControl, VcsCommand,
};
use reddb_rql::stored_function::FunctionCommand;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum For {
    User,
    Server,
}

pub struct Line {
    pub kind: &'static str,
    pub who: For,
    pub statements: &'static [&'static str],
}

macro_rules! kinds {
    ($name:ident, $lines:ident, $enum:ident, {
        $($kind:ident: $who:ident [$($sql:expr),* $(,)?],)+
    }) => {
        fn $name(value: &$enum) -> &'static str {
            match value {
                $($enum::$kind { .. } => stringify!($kind),)+
            }
        }
        const $lines: &[Line] = &[$(Line {
            kind: stringify!($kind),
            who: For::$who,
            statements: &[$($sql),*],
        }),+];
    };
}

// A kind without a statement here has a table of its own below.
kinds!(statement, STATEMENTS, QueryExpr, {
    Function: User [],
    Table: User [
        "SELECT * FROM kept",
        "SELECT 1",
        "SELECT id FROM (SELECT id FROM kept) one",
        "SHOW TABLES",
        "SHOW STATS",
        "SHOW INDEXES",
        "SHOW POLICIES",
    ],
    Graph: User ["MATCH (n) RETURN n"],
    Join: User ["SELECT one.id FROM kept one JOIN papers two ON one.id = two.id"],
    Path: User ["PATH FROM host('a') TO host('b')"],
    Vector: User ["VECTOR SEARCH marks SIMILAR TO [1, 0] LIMIT 1"],
    Hybrid: User [
        "HYBRID FROM kept WHERE id = 1 VECTOR SEARCH marks SIMILAR TO [1, 0] FUSION RRF LIMIT 10",
    ],
    Insert: User ["INSERT INTO kept (id, note) VALUES (2, 'new')"],
    Update: User ["UPDATE kept SET note = 'new' WHERE id = 1"],
    Delete: User ["DELETE FROM kept WHERE id = 1"],
    CreateTable: User ["CREATE TABLE made (id INT)"],
    CreateCollection: User ["CREATE COLLECTION made KIND document"],
    CreateVector: User ["CREATE VECTOR made DIM 2 METRIC cosine"],
    DropTable: User ["DROP TABLE kept"],
    DropGraph: User ["DROP GRAPH web"],
    DropVector: User ["DROP VECTOR marks"],
    DropDocument: User ["DROP DOCUMENT papers"],
    DropKv: User ["DROP KV cache"],
    DropCollection: User ["DROP COLLECTION kept"],
    Truncate: User ["TRUNCATE TABLE kept"],
    AlterTable: User ["ALTER TABLE kept ADD COLUMN more INT"],
    CreateVcsRef: Server ["CREATE BRANCH 'mine'"],
    DropVcsRef: Server ["DROP BRANCH 'mine'"],
    ForkStore: Server ["FORK STORE AS copied"],
    PromoteFork: Server ["PROMOTE FORK copied"],
    DropFork: Server ["DROP FORK copied"],
    GraphCommand: User [],
    SearchCommand: User [],
    Ask: User ["ASK 'what is in kept?'"],
    CreateIndex: User ["CREATE INDEX made ON kept (note)"],
    DropIndex: User ["DROP INDEX kept_id ON kept"],
    ProbabilisticCommand: User [],
    CreateTimeSeries: User ["CREATE TIMESERIES made"],
    CreateMetric: User ["CREATE METRIC svc.made TYPE gauge ROLE sli"],
    AlterMetric: User ["ALTER METRIC svc.latency SET ROLE internal"],
    CreateSlo: User ["CREATE SLO svc.available ON svc.latency TARGET 99.9 WINDOW 5 m"],
    DropTimeSeries: User ["DROP TIMESERIES points"],
    CreateQueue: User ["CREATE QUEUE made"],
    AlterQueue: User ["ALTER QUEUE jobs SET MODE FANOUT"],
    DropQueue: User ["DROP QUEUE jobs"],
    QueueSelect: User ["SELECT * FROM QUEUE jobs"],
    QueueCommand: User [],
    CreateStream: User ["CREATE STREAM made"],
    AlterStream: User ["ALTER STREAM events SET PARTITIONS = 2"],
    DropStream: User ["DROP STREAM events"],
    StreamCommand: User [],
    KvCommand: User [],
    ConfigCommand: User [],
    CreateTree: User ["CREATE TREE made IN forest ROOT LABEL root MAX_CHILDREN 4"],
    DropTree: User ["DROP TREE org IN forest"],
    TreeCommand: User [],
    SetConfig: Server ["SET CONFIG ai.default.provider = 'openai'"],
    ShowConfig: User ["SHOW CONFIG"],
    Scrub: Server ["SCRUB"],
    SetSecret: User ["SET SECRET acme.made = 'new'"],
    DeleteSecret: User ["DELETE SECRET acme.hidden_4711"],
    ShowSecrets: User ["SHOW SECRETS"],
    SetKv: User ["SET KV plain.made = 'new'"],
    DeleteKv: User ["DELETE KV plain.key"],
    SetTenant: Server ["SET TENANT 'globex'", "RESET TENANT"],
    ShowTenant: User ["SHOW TENANT"],
    ExplainAlter: User ["EXPLAIN ALTER FOR CREATE TABLE kept (id INT)"],
    CreateMigration: User ["CREATE MIGRATION made AS CREATE TABLE made (id INT)"],
    ApplyMigration: Server ["APPLY MIGRATION later"],
    RollbackMigration: Server ["ROLLBACK MIGRATION later"],
    ExplainMigration: User ["EXPLAIN MIGRATION later"],
    Explain: User ["EXPLAIN SELECT * FROM kept"],
    EventsBackfill: Server ["EVENTS BACKFILL kept TO jobs"],
    EventsBackfillStatus: User ["EVENTS BACKFILL STATUS kept"],
    TransactionControl: User [],
    MaintenanceCommand: Server [],
    VcsCommand: Server [],
    CreateSchema: Server ["CREATE SCHEMA made"],
    DropSchema: Server ["DROP SCHEMA parts"],
    CreateSequence: User ["CREATE SEQUENCE made"],
    DropSequence: User ["DROP SEQUENCE numbers"],
    CopyFrom: Server ["COPY kept FROM '/tmp/kept.csv' DELIMITER ';' HEADER"],
    CreateView: User [
        "CREATE VIEW made AS SELECT * FROM kept",
        "CREATE MATERIALIZED VIEW made AS SELECT * FROM kept",
    ],
    DropView: User ["DROP VIEW seen"],
    RefreshMaterializedView: User ["REFRESH MATERIALIZED VIEW stored"],
    CreatePolicy: User ["CREATE POLICY made ON kept USING (id = 1)"],
    DropPolicy: User ["DROP POLICY own ON papers"],
    CreateServer: Server [
        "CREATE SERVER made FOREIGN DATA WRAPPER csv OPTIONS (base_path '/tmp')",
    ],
    DropServer: Server ["DROP SERVER host"],
    CreateForeignTable: User [
        "CREATE FOREIGN TABLE made (id INT) SERVER host OPTIONS (path 'made.csv')",
    ],
    DropForeignTable: User ["DROP FOREIGN TABLE IF EXISTS made"],
    Grant: User ["GRANT SELECT ON TABLE kept TO other"],
    Revoke: User ["REVOKE SELECT ON TABLE kept FROM other"],
    AlterUser: User ["ALTER USER other CONNECTION LIMIT 5"],
    CreateUser: User ["CREATE USER made PASSWORD 'made-4-the-test' ROLE read"],
    CreateIamPolicy: User [
        r#"CREATE POLICY 'made' AS '{"id":"made","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}'"#,
    ],
    DropIamPolicy: User ["DROP POLICY 'everything'"],
    AttachPolicy: User ["ATTACH POLICY 'everything' TO USER other"],
    DetachPolicy: User ["DETACH POLICY 'everything' FROM USER root"],
    ShowPolicies: User ["SHOW POLICIES FOR USER other", "SHOW POLICIES FOR GROUP staff"],
    ShowEffectivePermissions: User ["SHOW EFFECTIVE PERMISSIONS FOR other"],
    RankOf: User ["RANK OF 1 IN best"],
    ApproxRankOf: User ["APPROX RANK OF 1 IN best"],
    RankRange: User ["RANK RANGE 1 TO 3 IN best"],
    SimulatePolicy: User ["SIMULATE other ACTION SELECT ON 'table:kept'"],
    LintPolicy: User ["LINT POLICY 'everything'"],
    MigratePolicyMode: User ["MIGRATE POLICY MODE TO 'policy_only' DRY RUN"],
});

kinds!(function, FUNCTIONS, FunctionCommand, {
    Create: User ["CREATE FUNCTION made() RETURNS INTEGER EFFECT PURE AS 'SELECT 1'"],
    Drop: User ["DROP FUNCTION hidden_4711"],
    Call: User ["CALL hidden_4711()"],
    Show: User ["SHOW FUNCTIONS"],
});

kinds!(graph, GRAPHS, GraphCommand, {
    Neighborhood: User ["GRAPH NEIGHBORHOOD 'a' DEPTH 1"],
    ShortestPath: User ["GRAPH SHORTEST_PATH 'a' TO 'b'"],
    Traverse: User ["GRAPH TRAVERSE 'a'"],
    Centrality: User ["GRAPH CENTRALITY"],
    Community: User ["GRAPH COMMUNITY ALGORITHM louvain"],
    Components: User ["GRAPH COMPONENTS MODE weak"],
    Cycles: User ["GRAPH CYCLES MAX_LENGTH 5"],
    Clustering: User ["GRAPH CLUSTERING"],
    TopologicalSort: User ["GRAPH TOPOLOGICAL_SORT"],
    Properties: User ["GRAPH PROPERTIES", "GRAPH PROPERTIES 'a'"],
});

kinds!(search, SEARCHES, SearchCommand, {
    Similar: User ["SEARCH SIMILAR [1, 0] COLLECTION marks LIMIT 1"],
    Text: User ["SEARCH TEXT 'hidden' COLLECTION kept", "SEARCH TEXT 'hidden'"],
    Hybrid: User ["SEARCH HYBRID TEXT 'hidden' COLLECTION kept"],
    Multimodal: User ["SEARCH MULTIMODAL 'hidden' COLLECTION kept"],
    Index: User ["SEARCH INDEX note VALUE 'hidden' COLLECTION kept"],
    Context: User ["SEARCH CONTEXT 'hidden'"],
    SpatialRadius: User ["SEARCH SPATIAL RADIUS 1 1 5 COLLECTION kept COLUMN spot"],
    SpatialBbox: User ["SEARCH SPATIAL BBOX 0 0 2 2 COLLECTION kept COLUMN spot"],
    SpatialWithinPolygon: User [
        "SEARCH SPATIAL WITHIN POLYGON ((0 0), (0 2), (2 2), (2 0)) COLLECTION kept COLUMN spot",
    ],
    SpatialNearest: User ["SEARCH SPATIAL NEAREST 1 1 K 1 COLLECTION kept COLUMN spot"],
});

kinds!(probabilistic, PROBABILISTIC, ProbabilisticCommand, {
    CreateHll: User ["CREATE HLL made"],
    HllAdd: User ["HLL ADD visitors 'a'"],
    HllCount: User ["HLL COUNT visitors"],
    HllMerge: User ["HLL MERGE made visitors"],
    HllInfo: User ["HLL INFO visitors"],
    DropHll: User ["DROP HLL visitors"],
    CreateSketch: User ["CREATE SKETCH made"],
    SketchAdd: User ["SKETCH ADD freqs 'a' 1"],
    SketchCount: User ["SKETCH COUNT freqs 'a'"],
    SketchMerge: User ["SKETCH MERGE made freqs"],
    SketchInfo: User ["SKETCH INFO freqs"],
    DropSketch: User ["DROP SKETCH freqs"],
    CreateFilter: User ["CREATE FILTER made"],
    FilterAdd: User ["FILTER ADD known 'a'"],
    FilterCheck: User ["FILTER CHECK known 'a'"],
    FilterDelete: User ["FILTER DELETE known 'a'"],
    FilterCount: User ["FILTER COUNT known"],
    FilterInfo: User ["FILTER INFO known"],
    DropFilter: User ["DROP FILTER known"],
});

kinds!(queue, QUEUES, QueueCommand, {
    Push: User ["QUEUE PUSH jobs 'new'"],
    PushBatch: User ["QUEUE PUSH jobs BATCH ('new', 'newer')"],
    Pop: User ["QUEUE POP jobs"],
    Peek: User ["QUEUE PEEK jobs"],
    Len: User ["QUEUE LEN jobs"],
    Purge: User ["QUEUE PURGE jobs"],
    GroupCreate: User ["QUEUE GROUP CREATE jobs made"],
    GroupSeek: User ["QUEUE GROUP SEEK jobs workers TO EARLIEST"],
    GroupRead: User ["QUEUE READ jobs GROUP workers CONSUMER c COUNT 1"],
    Pending: User ["QUEUE PENDING jobs GROUP workers"],
    Claim: User ["QUEUE CLAIM jobs GROUP workers CONSUMER c MIN_IDLE 0"],
    Ack: User ["QUEUE ACK jobs GROUP workers 'e1'"],
    AckBatch: User ["QUEUE ACK jobs BATCH GROUP workers ('e1')"],
    Extend: User ["QUEUE EXTEND jobs WITH delivery_id = 'e1'"],
    Nack: User ["QUEUE NACK jobs GROUP workers 'e1'"],
    Move: User ["QUEUE MOVE FROM jobs TO failed"],
});

kinds!(stream, STREAMS, StreamCommand, {
    Append: User ["STREAM APPEND events 'new'"],
    AppendBatch: User ["STREAM APPEND BATCH events ('new', 'newer')"],
    Read: User ["STREAM READ events FROM 0 LIMIT 1"],
    CommitOffset: User ["STREAM COMMIT OFFSET events GROUP workers OFFSET 1"],
    GetOffset: User ["STREAM GET OFFSET events GROUP workers"],
    Seek: User ["STREAM SEEK events GROUP workers TO EARLIEST"],
    GroupCreate: User ["STREAM GROUP CREATE events made"],
    GroupDrop: User ["STREAM GROUP DROP events workers"],
    Trim: User ["STREAM TRIM events MAX_EVENTS 1"],
    Len: User ["STREAM LEN events"],
});

kinds!(key_value, KEY_VALUE, KvCommand, {
    Put: User ["KV PUT cache.key = 'new'", "VAULT PUT safe.key = 'new'"],
    InvalidateTags: User ["INVALIDATE TAGS [shared] FROM cache"],
    Get: User ["KV GET cache.key", "VAULT GET safe.key"],
    Reveal: User ["UNSEAL VAULT safe.key"],
    Rotate: User ["ROTATE VAULT safe.key = 'new'"],
    History: User ["HISTORY VAULT safe.key"],
    List: User ["LIST KV cache", "LIST VAULT safe"],
    Purge: User ["PURGE VAULT safe.key"],
    Watch: User ["KV WATCH cache.key"],
    Delete: User ["KV DELETE cache.key", "VAULT DELETE safe.key"],
    Incr: User ["KV INCR cache.hits"],
    Cas: User ["KV CAS cache.key EXPECT 'a' SET 'b'"],
});

kinds!(config, CONFIGS, ConfigCommand, {
    Put: User ["PUT CONFIG app pin = 'new'"],
    Get: User ["GET CONFIG app pin"],
    Resolve: User ["RESOLVE CONFIG app pin"],
    Rotate: User ["ROTATE CONFIG app pin = 'new'"],
    Delete: User ["DELETE CONFIG app pin"],
    History: User ["HISTORY CONFIG app pin"],
    List: User ["LIST CONFIG app"],
    Watch: User ["WATCH CONFIG app pin"],
    InvalidVolatileOperation: User ["INCR CONFIG app pin"],
});

kinds!(tree, TREES, TreeCommand, {
    Insert: User ["TREE INSERT INTO forest.org PARENT 1 LABEL child"],
    Move: User ["TREE MOVE forest.org NODE 2 TO PARENT 1 POSITION 1"],
    Delete: User ["TREE DELETE forest.org NODE 2"],
    Validate: User ["TREE VALIDATE forest.org"],
    Rebalance: User ["TREE REBALANCE forest.org DRY RUN"],
});

kinds!(transaction, TRANSACTIONS, TxnControl, {
    Begin: User ["BEGIN"],
    BeginReadOnly: User ["START TRANSACTION READ ONLY"],
    Commit: User ["COMMIT"],
    Rollback: User ["ROLLBACK"],
    Savepoint: User ["SAVEPOINT here"],
    ReleaseSavepoint: User ["RELEASE SAVEPOINT here"],
    RollbackToSavepoint: User ["ROLLBACK TO SAVEPOINT here"],
});

kinds!(maintenance, MAINTENANCE, MaintenanceCommand, {
    Vacuum: Server ["VACUUM kept"],
    Analyze: Server ["ANALYZE kept"],
});

kinds!(version_control, VERSION_CONTROL, VcsCommand, {
    Checkpoint: Server ["CHECKPOINT 'made'"],
    Checkout: Server ["CHECKOUT main"],
    Reset: Server ["RESET HARD TO 'main'"],
    Merge: Server ["MERGE 'mine'"],
    CherryPick: Server ["CHERRY PICK 'abc123'"],
    Revert: Server ["REVERT 'abc123'"],
    ResolveConflict: Server ["RESOLVE CONFLICT 'kept/1' USING THEIRS"],
});

const COMMANDS: &[(&str, &[Line])] = &[
    ("Function", FUNCTIONS),
    ("GraphCommand", GRAPHS),
    ("SearchCommand", SEARCHES),
    ("ProbabilisticCommand", PROBABILISTIC),
    ("QueueCommand", QUEUES),
    ("StreamCommand", STREAMS),
    ("KvCommand", KEY_VALUE),
    ("ConfigCommand", CONFIGS),
    ("TreeCommand", TREES),
    ("TransactionControl", TRANSACTIONS),
    ("MaintenanceCommand", MAINTENANCE),
    ("VcsCommand", VERSION_CONTROL),
];

/// The kind that a statement has, and the one of its command.
fn kind_of(expr: &QueryExpr) -> (&'static str, &'static str) {
    let command = match expr {
        QueryExpr::Function(command) => function(command),
        QueryExpr::GraphCommand(command) => graph(command),
        QueryExpr::SearchCommand(command) => search(command),
        QueryExpr::ProbabilisticCommand(command) => probabilistic(command),
        QueryExpr::QueueCommand(command) => queue(command),
        QueryExpr::StreamCommand(command) => stream(command),
        QueryExpr::KvCommand(command) => key_value(command),
        QueryExpr::ConfigCommand(command) => config(command),
        QueryExpr::TreeCommand(command) => tree(command),
        QueryExpr::TransactionControl(command) => transaction(command),
        QueryExpr::MaintenanceCommand(command) => maintenance(command),
        QueryExpr::VcsCommand(command) => version_control(command),
        _ => "",
    };
    (statement(expr), command)
}

/// Every kind with its command, who may use it, and its statements.
fn lines() -> Vec<(&'static str, &'static str, &'static Line)> {
    let mut lines = Vec::new();
    for line in STATEMENTS {
        match COMMANDS.iter().find(|(kind, _)| *kind == line.kind) {
            Some((kind, commands)) => lines.extend(
                commands
                    .iter()
                    .map(|command| (*kind, command.kind, command)),
            ),
            None => lines.push((line.kind, "", line)),
        }
    }
    lines
}

/// Every statement, and who may use it.
pub fn statements() -> Vec<(&'static str, For)> {
    let mut all = Vec::new();
    for (_, _, line) in lines() {
        all.extend(line.statements.iter().map(|sql| (*sql, line.who)));
    }
    all
}

#[test]
fn every_kind_of_statement_has_a_line() {
    let mut wrong = Vec::new();
    for (kind, command, line) in lines() {
        if line.statements.is_empty() {
            wrong.push(format!("{kind} {command}: no statement"));
        }
        for sql in line.statements {
            match reddb_rql::modes::parse_multi(sql) {
                Ok(expr) if kind_of(&expr) == (kind, command) => {}
                Ok(expr) => wrong.push(format!("{kind} {command}: {sql}: {:?}", kind_of(&expr))),
                Err(error) => wrong.push(format!("{kind} {command}: {sql}: {error}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
