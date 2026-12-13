//! Parser tests

use super::*;
use crate::ast::{
    AlterOperation, AlterTableQuery, AlterUserAttribute, ApplyMigrationTarget, AskCacheClause,
    AskQuery, CompareOp, ConfigCommand, ConfigValueType, CreateCollectionQuery, CreateTableQuery,
    CreateTimeSeriesQuery, DeleteQuery, DistanceMetric, EdgeDirection, ExplainFormat, Expr,
    FieldRef, Filter, FusionStrategy, GrantObjectKind, GrantPrincipalRef, GraphCommand, GraphQuery,
    HybridQuery, IndexMethod, InsertEntityType, InsertQuery, JoinQuery, JoinType, KvCommand,
    MaintenanceCommand, MetadataFilter, OnConflictAction, OnConflictClause, PartitionKind,
    PolicyAction, PolicyPrincipalRef, ProbabilisticCommand, Projection, QueueCommand, QueueSide,
    ReturningItem, SearchCommand, TableQuery, TableSource, TreeCommand, TreePosition, TxnControl,
    UpdateQuery, UpdateTarget, VectorQuery, VectorSource,
};
use reddb_types::catalog::{AnalyticsOutput, CollectionModel, SubscriptionOperation};
use reddb_types::distance::DistanceMetric as CatalogDistanceMetric;
use reddb_types::queue_mode::QueueMode;
use reddb_types::types::Value;
use reddb_types::vector_metadata::MetadataValue;

/// Test helper that returns the legacy `QueryExpr` shape. Top-level
/// `parser::parse` returns `QueryWithCte` since #40; CTE-specific tests call
/// [`super::parse`] directly and inspect `with_clause`.
fn parse(input: &str) -> Result<QueryExpr, error::ParseError> {
    super::parse(input).map(|q| q.query)
}

macro_rules! parse_as {
    ($sql:expr, $pat:pat => $out:expr) => {
        match parse($sql).unwrap_or_else(|e| panic!("failed to parse {:?}: {e}", $sql)) {
            $pat => $out,
            other => panic!("unexpected AST for {:?}: {other:?}", $sql),
        }
    };
}

macro_rules! assert_ast {
    ($sql:expr, $($pat:tt)+) => {
        assert!(
            matches!(
                parse($sql).unwrap_or_else(|e| panic!("failed to parse {:?}: {e}", $sql)),
                $($pat)+
            ),
            "unexpected AST for {:?}",
            $sql
        );
    };
}

fn parse_table(sql: &str) -> TableQuery {
    parse_as!(sql, QueryExpr::Table(q) => q)
}

fn parse_insert(sql: &str) -> InsertQuery {
    parse_as!(sql, QueryExpr::Insert(q) => q)
}

fn parse_update(sql: &str) -> UpdateQuery {
    parse_as!(sql, QueryExpr::Update(q) => q)
}

fn parse_delete(sql: &str) -> DeleteQuery {
    parse_as!(sql, QueryExpr::Delete(q) => q)
}

fn parse_graph(sql: &str) -> GraphQuery {
    parse_as!(sql, QueryExpr::Graph(q) => q)
}

fn parse_join(sql: &str) -> JoinQuery {
    parse_as!(sql, QueryExpr::Join(q) => q)
}

fn parse_vector(sql: &str) -> VectorQuery {
    parse_as!(sql, QueryExpr::Vector(q) => q)
}

fn parse_hybrid(sql: &str) -> HybridQuery {
    parse_as!(sql, QueryExpr::Hybrid(q) => q)
}

fn parse_create_table(sql: &str) -> CreateTableQuery {
    parse_as!(sql, QueryExpr::CreateTable(q) => q)
}

fn parse_create_collection(sql: &str) -> CreateCollectionQuery {
    parse_as!(sql, QueryExpr::CreateCollection(q) => q)
}

fn parse_alter(sql: &str) -> AlterTableQuery {
    parse_as!(sql, QueryExpr::AlterTable(q) => q)
}

fn parse_ts(sql: &str) -> CreateTimeSeriesQuery {
    parse_as!(sql, QueryExpr::CreateTimeSeries(q) => q)
}

fn parse_ask(sql: &str) -> AskQuery {
    parse_as!(sql, QueryExpr::Ask(q) => q)
}

fn assert_errs(inputs: &[&str]) {
    for sql in inputs {
        assert!(parse(sql).is_err(), "expected parse error for {sql:?}");
    }
}

fn expect_err_contains(sql: &str, needle: &str) {
    let err = parse(sql).expect_err(sql);
    assert!(
        err.to_string().contains(needle),
        "{sql:?}: expected error containing {needle:?}, got: {err}"
    );
}

fn parse_json_value(value: &Value) -> reddb_types::json::Value {
    match value {
        Value::Json(bytes) => reddb_types::json::from_slice(bytes).expect("valid JSON value"),
        other => panic!("Expected Value::Json, got {other:?}"),
    }
}

fn assert_filter_eq_text(filter: &Option<Filter>, expected_col: &str, expected_val: &str) {
    assert!(
        matches!(
            filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { column, .. },
                op: CompareOp::Eq,
                value: Value::Text(val),
            }) if column == expected_col && val.as_ref() == expected_val
        ),
        "expected {expected_col} = {expected_val:?}, got {filter:?}"
    );
}

fn assert_filter_eq_bool(filter: &Option<Filter>, expected_col: &str, expected_val: bool) {
    assert!(
        matches!(
            filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { column, .. },
                op: CompareOp::Eq,
                value: Value::Boolean(val),
            }) if column == expected_col && *val == expected_val
        ),
        "expected {expected_col} = {expected_val}, got {filter:?}"
    );
}

fn assert_unsupported_token(input: &str, token: &str) {
    let err = parse(input).unwrap_err();
    assert!(
        err.to_string().contains(&format!(
            "token {token} is recognized but not supported in this position"
        )),
        "{err}"
    );
    assert!(
        !err.to_string().contains("expected:"),
        "unsupported-token errors must not render an expected list: {err}"
    );
    assert!(matches!(
        err.kind,
        ParseErrorKind::UnsupportedToken { token: ref found } if found == token
    ));
}

#[test]
fn test_parse_simple_select_and_unsupported_tokens() {
    let tq = parse_table("SELECT ip, hostname FROM hosts");
    assert_eq!((tq.table.as_str(), tq.columns.len()), ("hosts", 2));

    for (input, token) in [
        ("CREATE SELECT vt", "SELECT"),
        ("DROP SELECT vt", "SELECT"),
        ("ALTER VECTOR vt ADD COLUMN x INTEGER", "VECTOR"),
    ] {
        assert_unsupported_token(input, token);
    }
}

#[test]
fn test_parse_create_graph_document_and_collection_forms() {
    for (sql, name, model) in [
        ("CREATE GRAPH g", "g", CollectionModel::Graph),
        ("CREATE DOCUMENT docs", "docs", CollectionModel::Document),
    ] {
        let ct = parse_create_table(sql);
        assert_eq!((ct.name.as_str(), ct.collection_model), (name, model));
    }

    let c = parse_create_collection("CREATE COLLECTION c KIND graph");
    assert_eq!(
        (c.name.as_str(), c.kind.as_str(), c.if_not_exists),
        ("c", "graph", false)
    );
    assert!(c.allowed_signers.is_empty());

    assert_eq!(
        parse_create_collection("CREATE COLLECTION c KIND mystery").kind,
        "mystery"
    );

    let turbo = parse_create_collection(
        "CREATE COLLECTION turbo_embeddings KIND vector.turbo DIM 1536 METRIC IP",
    );
    assert_eq!(
        (
            turbo.name.as_str(),
            turbo.kind.as_str(),
            turbo.vector_dimension,
            turbo.vector_metric
        ),
        (
            "turbo_embeddings",
            "vector.turbo",
            Some(1536),
            Some(CatalogDistanceMetric::InnerProduct)
        )
    );

    // Signed Writes (issue #520) and ALTER COLLECTION SIGNER (#522)
    let (pk_a, pk_b, pk_add, pk_rev, pk_chain) = (
        "11".repeat(32),
        "22".repeat(32),
        "44".repeat(32),
        "55".repeat(32),
        "33".repeat(32),
    );
    let signed = parse_create_collection(&format!(
        "CREATE COLLECTION sc KIND graph SIGNED_BY ('{pk_a}', '{pk_b}')"
    ));
    assert_eq!(signed.name, "sc");
    assert_eq!(signed.allowed_signers, vec![[0x11u8; 32], [0x22u8; 32]]);

    let bad_hex = format!(
        "CREATE COLLECTION sc KIND graph SIGNED_BY ('{}')",
        "g".repeat(64)
    );
    assert_errs(&[
        "CREATE COLLECTION sc KIND graph SIGNED_BY ()",
        "CREATE COLLECTION sc KIND graph SIGNED_BY ('deadbeef')",
        &bad_hex,
        "ALTER COLLECTION sc ADD SIGNER 'deadbeef'",
    ]);

    let add = parse_alter(&format!("ALTER COLLECTION sc ADD SIGNER '{pk_add}'"));
    assert_eq!((add.name.as_str(), add.operations.len()), ("sc", 1));
    assert!(
        matches!(&add.operations[0], AlterOperation::AddSigner { pubkey } if *pubkey == [0x44u8; 32])
    );

    let rev = parse_alter(&format!("ALTER COLLECTION sc REVOKE SIGNER '{pk_rev}'"));
    assert!(
        matches!(&rev.operations[0], AlterOperation::RevokeSigner { pubkey } if *pubkey == [0x55u8; 32])
    );

    // Blockchain collection kind (#521)
    let chain = parse_create_collection("CREATE COLLECTION audit_log KIND blockchain");
    assert_eq!(
        (chain.name.as_str(), chain.kind.as_str()),
        ("audit_log", "blockchain")
    );
    assert!(chain.allowed_signers.is_empty());

    let chain_signed = parse_create_collection(&format!(
        "CREATE COLLECTION audit_log KIND blockchain SIGNED_BY ('{pk_chain}')"
    ));
    assert_eq!(chain_signed.kind, "blockchain");
    assert_eq!(chain_signed.allowed_signers, vec![[0x33u8; 32]]);

    assert_ast!(
        "CREATE HLL h PRECISION 14",
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateHll { name, precision: 14, .. }) if name == "h"
    );
}

#[test]
fn test_parse_alter_collection_set_unset_retention() {
    for (sql, expected_ms, expected_col) in [
        (
            "ALTER COLLECTION events SET RETENTION 7 DAYS",
            7 * 86_400_000,
            None,
        ),
        (
            "ALTER COLLECTION events SET RETENTION 30 m",
            30 * 60_000,
            None,
        ),
        ("ALTER TABLE events SET RETENTION 1 h", 3_600_000, None),
        (
            r#"ALTER TABLE events SET RETENTION 7 DAYS ON "Event Time""#,
            604_800_000,
            Some("Event Time"),
        ),
    ] {
        let alter = parse_alter(sql);
        assert_eq!(
            (alter.name.as_str(), alter.operations.len()),
            ("events", 1),
            "{sql}"
        );
        assert!(
            matches!(
                &alter.operations[0],
                AlterOperation::SetRetention { duration_ms, column }
                    if *duration_ms == expected_ms && column.as_deref() == expected_col
            ),
            "{sql}: {:?}",
            alter.operations[0]
        );
    }

    let unset = parse_alter("ALTER COLLECTION events UNSET RETENTION");
    assert!(matches!(
        unset.operations[0],
        AlterOperation::UnsetRetention
    ));

    assert_errs(&[
        "ALTER TABLE events SET RETENTION 7 DAYS ON",
        "ALTER COLLECTION events SET RETENTION",
        "ALTER COLLECTION events UNSET",
    ]);
}

#[test]
fn test_parse_create_vector_forms() {
    for sql in [
        "CREATE VECTOR embeddings DIM 4",
        "CREATE VECTOR embeddings DIM 4 METRIC cosine",
    ] {
        let v = parse_as!(sql, QueryExpr::CreateVector(v) => v);
        assert_eq!(
            (v.name.as_str(), v.dimension, v.metric),
            ("embeddings", 4, CatalogDistanceMetric::Cosine)
        );
    }

    let err = parse("CREATE VECTOR embeddings DIM 4 METRIC unknown").unwrap_err();
    assert!(err.to_string().contains("Unknown distance metric: unknown"));
    assert!(err.to_string().contains("L2, COSINE, INNER_PRODUCT"));
    expect_err_contains("CREATE VECTOR embeddings", "DIM");
}

#[test]
fn qualified_keyword_columns_and_aggregate_keywords_as_identifiers() {
    let table = parse_table(r#"SELECT p.KEY, p."KEY" FROM peers p WHERE p.key = 'peer'"#);
    assert!(matches!(
        table.columns.as_slice(),
        [
            Projection::Field(FieldRef::TableColumn { table: t1, column: c1 }, _),
            Projection::Field(FieldRef::TableColumn { table: t2, column: c2 }, _)
        ] if t1 == "p" && c1 == "key" && t2 == "p" && c2 == "KEY"
    ));
    assert!(matches!(
        table.filter,
        Some(Filter::Compare { field: FieldRef::TableColumn { table, column }, .. })
            if table == "p" && column == "key"
    ));

    let expected = vec!["word", "count", "sum", "avg", "min", "max"];
    let ct = parse_create_table(
        "CREATE TABLE tw (word TEXT, count INTEGER, sum INTEGER, avg INTEGER, min INTEGER, max INTEGER)",
    );
    assert_eq!(
        ct.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        expected
    );

    let ins = parse_insert(
        "INSERT INTO tw (word, count, sum, avg, min, max) VALUES ('wolf', 5, 6, 7, 8, 9)",
    );
    assert_eq!(ins.columns, expected);

    let sel = parse_table(
        "SELECT count, sum, avg, min, max, SUM(count), AVG(avg), MIN(min), MAX(max) FROM tw",
    );
    assert!(matches!(
        &sel.columns[0],
        Projection::Field(FieldRef::TableColumn { column, .. }, _) if column == "count"
    ));
    assert!(matches!(
        &sel.columns[5],
        Projection::Function(name, args)
            if name == "SUM"
                && matches!(args.first(), Some(Projection::Field(FieldRef::TableColumn { column, .. }, _)) if column == "count")
    ));
}

#[test]
fn insert_on_conflict_clauses_and_validation() {
    let sql = "INSERT INTO users (email) VALUES ('ada@example.com') ON CONFLICT (email) DO SELECT RETURNING rid, email";
    let query = parse(sql).expect("parse DO SELECT");
    let QueryExpr::Insert(insert) = &query else {
        panic!("expected INSERT");
    };
    assert_eq!(
        insert.on_conflict.as_ref().expect("conflict").action,
        OnConflictAction::DoSelect
    );
    let rendered = crate::renderer::render(&query);
    assert_eq!(rendered, sql);
    parse(&rendered).expect("reparse DO SELECT");

    for (bad, needle) in [
        ("INSERT INTO users (id) VALUES (1) ON CONFLICT DO SELECT RETURNING id", "requires a column target"),
        ("INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO SELECT", "requires RETURNING"),
        ("INSERT INTO users (id) VALUES (1), (2) ON CONFLICT (id) DO SELECT RETURNING id", "requires a single table row"),
        ("INSERT INTO users (email, name) VALUES ('a@example.com', 'Ada') ON CONFLICT DO UPDATE SET name = EXCLUDED.name", "requires a column target"),
    ] {
        expect_err_contains(bad, needle);
    }

    let ins =
        parse_insert("INSERT INTO users (email) VALUES ('a@example.com') ON CONFLICT DO NOTHING");
    assert!(matches!(
        ins.on_conflict,
        Some(OnConflictClause {
            target: None,
            action: OnConflictAction::DoNothing
        })
    ));

    let ins = parse_insert(
        "INSERT INTO users (tenant_id, email) VALUES (7, 'a@example.com') ON CONFLICT (tenant_id, email) DO NOTHING",
    );
    assert!(matches!(
        ins.on_conflict,
        Some(OnConflictClause { target: Some(cols), action: OnConflictAction::DoNothing }) if cols == ["tenant_id", "email"]
    ));

    let ins = parse_insert(
        "INSERT INTO users (email, name) VALUES ('a@example.com', 'Ada') ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name",
    );
    let Some(OnConflictClause {
        target: Some(target),
        action: OnConflictAction::DoUpdate { assignments, .. },
    }) = ins.on_conflict
    else {
        panic!("expected DO UPDATE");
    };
    assert_eq!(target, ["email"]);
    assert!(matches!(
        assignments.as_slice(),
        [(col, Expr::Column { field: FieldRef::TableColumn { table, column: src }, .. })]
            if col == "name" && table.eq_ignore_ascii_case("excluded") && src == "name"
    ));

    let ins = parse_insert(
        "INSERT INTO messages (id, payload) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET payload = ?",
    );
    let Some(OnConflictClause {
        target: Some(target),
        action: OnConflictAction::DoUpdate { assignments, .. },
    }) = ins.on_conflict
    else {
        panic!("expected DO UPDATE with param");
    };
    assert_eq!(
        (target, assignments.len(), assignments[0].0.as_str()),
        (vec!["id".to_string()], 1, "payload")
    );
}

#[test]
fn test_parse_arithmetic_cast_and_money_projections() {
    let tq = parse_table("SELECT a - b FROM t");
    assert_eq!(tq.columns.len(), 1);
    assert!(
        matches!(&tq.columns[0], Projection::Function(n, args) if n == "SUB" && args.len() == 2)
    );

    let tq = parse_table("SELECT a - b - c FROM t");
    assert!(matches!(
        &tq.columns[0],
        Projection::Function(n, args) if n == "SUB" && matches!(&args[0], Projection::Function(inner, _) if inner == "SUB")
    ));

    let tq = parse_table("SELECT CAST(age AS TEXT) FROM users");
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("Expected Function")
    };
    assert_eq!((name.as_str(), args.len()), ("CAST", 2));
    assert!(
        matches!(&args[0], Projection::Column(c) if c == "age")
            || matches!(&args[0], Projection::Field(FieldRef::TableColumn { column, .. }, _) if column == "age")
    );
    assert!(
        matches!(&args[1], Projection::Column(c) if c == "TYPE:TEXT")
            || matches!(&args[1], Projection::Field(FieldRef::TableColumn { column, .. }, _) if column == "TYPE:TEXT")
    );

    let tq = parse_table("SELECT CAST(score AS INT) AS score_int FROM matches");
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("Expected Function")
    };
    assert_eq!(name, "CAST:score_int");
    assert!(matches!(&args[1], Projection::Column(c) if c == "TYPE:INT" || c == "TYPE:INTEGER"));

    let tq = parse_table("SELECT CAST(42 AS TEXT) FROM users");
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("Expected Function")
    };
    assert_eq!(name, "CAST");
    assert!(matches!(&args[0], Projection::Column(c) if c == "LIT:42"));
    assert!(matches!(&args[1], Projection::Column(c) if c == "TYPE:TEXT"));

    let tq = parse_table("SELECT cast(age as float) FROM users");
    assert!(matches!(
        &tq.columns[0],
        Projection::Function(n, args) if n == "CAST" && matches!(&args[1], Projection::Column(c) if c == "TYPE:FLOAT")
    ));

    let tq = parse_table("SELECT MONEY('BTC 0.125') FROM wallets");
    assert!(
        matches!(&tq.columns[0], Projection::Function(n, args) if n == "MONEY" && args.len() == 1)
    );
}

#[test]
fn test_parse_between_and_compare_rhs_forms() {
    let tq = parse_table("SELECT * FROM sensors WHERE temp BETWEEN min_temp AND max_temp");
    let Some(Filter::And(left, right)) = tq.filter else {
        panic!("Expected AND of CompareFields")
    };
    assert!(matches!(
        &*left,
        Filter::CompareFields { op: CompareOp::Ge, right: FieldRef::TableColumn { column, .. }, .. } if column == "min_temp"
    ));
    assert!(matches!(
        &*right,
        Filter::CompareFields { op: CompareOp::Le, right: FieldRef::TableColumn { column, .. }, .. } if column == "max_temp"
    ));

    let tq = parse_table("SELECT * FROM sensors WHERE temp BETWEEN 10 AND 20");
    assert!(matches!(tq.filter, Some(Filter::Between { .. })));

    let tq = parse_table("SELECT * FROM sensors WHERE temp BETWEEN 0 AND max_temp");
    let Some(Filter::And(left, right)) = tq.filter else {
        panic!("Expected AND for mixed bounds")
    };
    assert!(matches!(
        &*left,
        Filter::Compare {
            op: CompareOp::Ge,
            ..
        }
    ));
    assert!(matches!(
        &*right,
        Filter::CompareFields {
            op: CompareOp::Le,
            ..
        }
    ));

    let tq = parse_table("SELECT * FROM sensors WHERE temp = max_temp");
    assert!(matches!(
        tq.filter,
        Some(Filter::CompareFields { op: CompareOp::Eq, right: FieldRef::TableColumn { table, column }, .. })
            if table.is_empty() && column == "max_temp"
    ));

    let tq = parse_table("SELECT * FROM sensors WHERE temp = max_temp + 1");
    assert!(matches!(tq.filter, Some(Filter::CompareExpr { .. })));

    let tq = parse_table("SELECT * FROM sensors WHERE created_at >= CURRENT_TIMESTAMP - 86400000");
    let Some(Filter::CompareExpr {
        rhs: Expr::BinaryOp { lhs, .. },
        ..
    }) = tq.filter
    else {
        panic!("Expected CompareExpr with binary timestamp expression");
    };
    assert!(
        matches!(*lhs, Expr::FunctionCall { name, args, .. } if name == "CURRENT_TIMESTAMP" && args.is_empty())
    );
}

#[test]
fn test_parse_table_functions_and_select_universal_and_where_variants() {
    for (sql, exp_table, exp_args) in [
        ("SELECT * FROM components(g)", "components", vec!["g"]),
        (
            "SELECT * FROM components(g, h)",
            "components",
            vec!["g", "h"],
        ),
        (
            "SELECT * FROM red.diff('a', 'b')",
            "red.diff",
            vec!["a", "b"],
        ),
    ] {
        let tq = parse_table(sql);
        assert_eq!(tq.table, exp_table, "{sql}");
        assert!(
            matches!(
                tq.source,
                Some(TableSource::Function { ref name, ref args, ref named_args })
                    if name == exp_table && args == &exp_args && named_args.is_empty()
            ),
            "{sql}: {:?}",
            tq.source
        );
    }
    expect_err_contains(
        "SELECT * FROM components()",
        "requires at least one argument",
    );
    assert_errs(&["SELECT * FROM components(g", "SELECT * FROM components(g,"]);

    // SELECT star / ANY / ALL / ENTITY / UNIVERSAL / mixed / aliases
    for (sql, exp_table, exp_alias, has_filter) in [
        ("SELECT * FROM hosts", "hosts", None, false),
        ("SELECT * FROM *", "*", None, false),
        ("SELECT *", "any", None, false),
        ("SELECT h.ip FROM hosts h", "hosts", Some("h"), false),
        ("SELECT * FROM ANY u", "ANY", Some("u"), false),
        ("SELECT * FROM entity e", "entity", Some("e"), false),
        (
            "SELECT ip FROM hosts WHERE os = 'Linux'",
            "hosts",
            None,
            true,
        ),
        (
            "SELECT * FROM ANY WHERE _entity_type = 'graph_node'",
            "ANY",
            None,
            true,
        ),
        (
            "SELECT * FROM _any WHERE _entity_type = 'vector'",
            "_any",
            None,
            true,
        ),
        (
            "SELECT * FROM all WHERE _entity_type = 'vector'",
            "all",
            None,
            true,
        ),
        (
            "SELECT * FROM ALL WHERE _entity_type = 'vector'",
            "all",
            None,
            true,
        ),
        (
            "SELECT * FROM UNIVERSAL WHERE _entity_type = 'vector'",
            "UNIVERSAL",
            None,
            true,
        ),
        (
            "SELECT * FROM mixed WHERE _entity_type = 'document'",
            "mixed",
            None,
            true,
        ),
        (
            "SELECT * FROM ENTITY WHERE _entity_type = 'document'",
            "ENTITY",
            None,
            true,
        ),
    ] {
        let tq = parse_table(sql);
        assert_eq!(
            (tq.table.as_str(), tq.alias.as_deref(), tq.filter.is_some()),
            (exp_table, exp_alias, has_filter),
            "{sql}"
        );
    }

    let tq = parse_table("SELECT * WHERE passport = 'ABC123123'");
    assert_eq!(tq.table, "any");
    assert!(matches!(
        tq.filter,
        Some(Filter::Compare { field: FieldRef::TableColumn { ref column, .. }, op: CompareOp::Eq, .. }) if column == "passport"
    ));
    expect_err_contains("SELECT * docs", "Unexpected token after query");

    let tq = parse_table("SELECT u._entity_type FROM ANY u WHERE u._entity_type = 'vector' ORDER BY u._score DESC LIMIT 10");
    assert_eq!(
        (
            tq.table.as_str(),
            tq.alias.as_deref(),
            tq.filter.is_some(),
            tq.order_by.len(),
            tq.order_by[0].ascending,
            tq.limit
        ),
        ("ANY", Some("u"), true, 1, false, Some(10))
    );

    for (sql, exp_table, exp_alias, exp_field_table, exp_field_col) in [
        (
            "SELECT payload.name FROM ANY",
            "ANY",
            None,
            "payload",
            "name",
        ),
        (
            "SELECT payload.owner.name FROM ANY",
            "ANY",
            None,
            "payload",
            "owner.name",
        ),
        (
            "SELECT d.payload.owner.name FROM docs AS d",
            "docs",
            Some("d"),
            "d",
            "payload.owner.name",
        ),
    ] {
        let tq = parse_table(sql);
        assert_eq!(
            (tq.table.as_str(), tq.alias.as_deref()),
            (exp_table, exp_alias),
            "{sql}"
        );
        assert!(matches!(
            &tq.columns[0],
            Projection::Field(FieldRef::TableColumn { table, column }, _)
                if table == exp_field_table && column == exp_field_col
        ));
    }

    let tq = parse_table("SELECT ip FROM hosts ORDER BY created_at DESC LIMIT 10");
    assert_eq!(
        (tq.order_by.len(), tq.order_by[0].ascending, tq.limit),
        (1, false, Some(10))
    );

    // WHERE filter variants
    assert!(matches!(
        parse_table(
            "SELECT * FROM ANY WHERE _capabilities IN ('vector', 'graph_node', 'document')"
        )
        .filter,
        Some(Filter::In { .. })
    ));
    assert!(matches!(
        parse_table("SELECT * FROM hosts WHERE os = 'Linux' AND status = 'active'").filter,
        Some(Filter::And(_, _))
    ));
    assert!(matches!(
        parse_table("SELECT * FROM hosts WHERE port BETWEEN 80 AND 443").filter,
        Some(Filter::Between { .. })
    ));
    assert!(
        matches!(parse_table("SELECT * FROM hosts WHERE os IN ('Linux', 'Windows')").filter, Some(Filter::In { values, .. }) if values.len() == 2)
    );
    assert!(matches!(
        parse_table("SELECT * FROM hosts WHERE hostname LIKE '%server%'").filter,
        Some(Filter::Like { .. })
    ));
    assert!(
        matches!(parse_table("SELECT * FROM hosts WHERE hostname NOT LIKE 'a%'").filter, Some(Filter::Not(inner)) if matches!(inner.as_ref(), Filter::Like { .. }))
    );
    assert!(
        matches!(parse_table("SELECT * FROM t1 WHERE a NOT IN (1, 3)").filter, Some(Filter::Not(inner)) if matches!(inner.as_ref(), Filter::In { .. }))
    );
}

#[test]
fn test_parse_match_path_and_join_queries() {
    let gq = parse_graph("MATCH (h:Host) RETURN h");
    assert_eq!(
        (
            gq.pattern.nodes.len(),
            gq.pattern.nodes[0].alias.as_str(),
            gq.pattern.nodes[0].node_label.as_deref()
        ),
        (1, "h", Some("host"))
    );

    let gq = parse_graph("MATCH (h:Host)-[:HAS_SERVICE]->(s:Service) RETURN h, s");
    assert_eq!(
        (
            gq.pattern.nodes.len(),
            gq.pattern.edges.len(),
            gq.pattern.edges[0].edge_label.as_deref(),
            gq.pattern.edges[0].direction
        ),
        (2, 1, Some("has_service"), EdgeDirection::Outgoing)
    );

    let gq = parse_graph("MATCH (a)-[:CONNECTS]->(b) RETURN a, b");
    assert_eq!(
        gq.pattern.edges[0].edge_label.as_deref(),
        Some("connects_to")
    );

    let gq = parse_graph("MATCH (a)-[*1..5]->(b) RETURN a, b");
    assert_eq!(
        (gq.pattern.edges[0].min_hops, gq.pattern.edges[0].max_hops),
        (1, 5)
    );

    let gq = parse_graph("MATCH (a)<-[:CONTAINS]-(b) RETURN a, b");
    assert_eq!(gq.pattern.edges[0].direction, EdgeDirection::Incoming);

    assert_eq!(parse_graph("MATCH (n) RETURN n LIMIT 1").limit, Some(1));
    assert_eq!(parse_graph("MATCH (n) RETURN n LIMIT 0").limit, Some(0));
    expect_err_contains("MATCH (n) RETURN n LIMIT -1", "MATCH LIMIT");
    expect_err_contains("MATCH (n) RETURN n LIMIT nope", "integer");

    let pq = parse_as!("PATH FROM host('192.168.1.1') TO host('10.0.0.1') VIA [:AUTH_ACCESS]", QueryExpr::Path(q) => q);
    assert_eq!(pq.via, vec!["auth_access"]);

    // FROM-led JOIN variants
    let jq = parse_join("FROM hosts h JOIN GRAPH (n:Host)-[:AFFECTED_BY]->(v) AS g ON h.ip = n.id");
    assert!(matches!(*jq.left, QueryExpr::Table(_)));
    assert!(matches!(jq.right.as_ref(), QueryExpr::Graph(gq) if gq.alias.as_deref() == Some("g")));

    let jq =
        parse_join("FROM ANY a JOIN GRAPH (n:Host)-[:AFFECTED_BY]->(v) ON a._entity_id = n.id");
    assert!(matches!(&*jq.left, QueryExpr::Table(tq) if tq.alias.as_deref() == Some("a")));
    assert!(matches!(*jq.right, QueryExpr::Graph(_)));

    let jq = parse_join("FROM hosts h JOIN ANY a ON h.id = a._entity_id RETURN h.id, a._score");
    assert!(
        matches!(&*jq.right, QueryExpr::Table(tq) if tq.table == "ANY" && tq.alias.as_deref() == Some("a"))
    );

    let jq = parse_join(
        "FROM docs d JOIN ALL a ON d.id = a._entity_id WHERE a._entity_type = 'vector' LIMIT 2",
    );
    assert!(
        matches!(&*jq.right, QueryExpr::Table(tq) if tq.table == "all" && tq.alias.as_deref() == Some("a"))
    );
    assert!(jq.filter.is_some());

    assert_eq!(
        parse_join("FROM hosts h LEFT JOIN GRAPH (n:Host) ON h.ip = n.id").join_type,
        JoinType::LeftOuter
    );

    let jq =
        parse_join("FROM users u RIGHT OUTER JOIN orders o ON u.id = o.user_id RETURN u.id, o.id");
    assert_eq!((jq.join_type, jq.return_.len()), (JoinType::RightOuter, 2));

    let jq = parse_join(
        "FROM users u FULL OUTER JOIN profiles p ON u.id = p.user_id WHERE p.id IS NOT NULL",
    );
    assert_eq!(
        (jq.join_type, jq.filter.is_some()),
        (JoinType::FullOuter, true)
    );

    let jq = parse_join("FROM users u CROSS JOIN regions r LIMIT 5 OFFSET 2");
    assert_eq!(
        (jq.join_type, jq.limit, jq.offset),
        (JoinType::Cross, Some(5), Some(2))
    );

    let tq = parse_table("FROM (SELECT id FROM users WHERE active = true) AS u RETURN u.id");
    assert_eq!(
        (
            tq.table.as_str(),
            tq.alias.as_deref(),
            tq.columns.len(),
            tq.source.is_some()
        ),
        ("__subq_u", Some("u"), 1, true)
    );
    assert_errs(&["FROM (MATCH (n) RETURN n) AS g"]);

    // SELECT-led table JOINs
    for (sql, expected) in [
        (
            "SELECT u.name, o.total FROM users u JOIN orders o ON u.id = o.user_id",
            JoinType::Inner,
        ),
        (
            "SELECT u.name, o.total FROM users u INNER JOIN orders o ON u.id = o.user_id",
            JoinType::Inner,
        ),
        (
            "SELECT u.name, o.total FROM users u LEFT JOIN orders o ON u.id = o.user_id",
            JoinType::LeftOuter,
        ),
        (
            "SELECT u.name, o.total FROM users u RIGHT JOIN orders o ON u.id = o.user_id",
            JoinType::RightOuter,
        ),
        (
            "SELECT u.name, o.total FROM users u FULL JOIN orders o ON u.id = o.user_id",
            JoinType::FullOuter,
        ),
        (
            "SELECT u.name, r.name FROM users u CROSS JOIN regions r",
            JoinType::Cross,
        ),
    ] {
        let join = parse_join(sql);
        assert_eq!(
            (join.join_type, join.return_items.len(), join.return_.len()),
            (expected, 2, 2),
            "{sql}"
        );
        assert!(
            matches!(join.left.as_ref(), QueryExpr::Table(l) if l.select_items.is_empty() && l.columns.is_empty())
        );
    }

    let multi = parse_join(
        "SELECT u.name, o.total, r.name FROM users u JOIN orders o ON u.id = o.user_id JOIN regions r ON o.region_id = r.id",
    );
    assert_eq!(multi.return_items.len(), 3);
    assert!(matches!(multi.left.as_ref(), QueryExpr::Join(_)));

    // Multi-model JOINs (explicit + implicit alias)
    let jq = parse_join("FROM docs d JOIN VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] LIMIT 5 AS sim ON d.id = sim.entity_id RETURN d.id, sim.score");
    assert!(matches!(*jq.left, QueryExpr::Table(_)));
    assert!(
        matches!(jq.right.as_ref(), QueryExpr::Vector(vq) if vq.alias.as_deref() == Some("sim"))
    );
    assert_eq!((jq.limit, jq.return_.len()), (None, 2));

    let jq = parse_join("FROM docs d JOIN VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] LIMIT 5 sim ON d.id = sim.entity_id RETURN d.id, sim.score");
    assert!(
        matches!(jq.right.as_ref(), QueryExpr::Vector(vq) if vq.alias.as_deref() == Some("sim"))
    );

    let jq = parse_join("FROM hosts h JOIN PATH FROM host('host:a') TO host('host:b') LIMIT 4 AS p ON h.id = p.entity_id WHERE h.status = 'active' RETURN h.id, p.entity_id");
    assert!(matches!(*jq.left, QueryExpr::Table(_)));
    assert!(matches!(jq.right.as_ref(), QueryExpr::Path(pq) if pq.alias.as_deref() == Some("p")));
    assert_eq!((jq.filter.is_some(), jq.return_.len()), (true, 2));

    let jq = parse_join("FROM hosts h JOIN PATH FROM host('host:a') TO host('host:b') LIMIT 4 p ON h.id = p.entity_id RETURN h.id, p.entity_id");
    assert!(matches!(jq.right.as_ref(), QueryExpr::Path(pq) if pq.alias.as_deref() == Some("p")));

    let jq = parse_join("FROM docs d JOIN HYBRID SELECT * FROM hosts VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] FUSION RERANK AS hy ON d.id = hy.entity_id RETURN d.id, hy.score");
    assert!(matches!(*jq.left, QueryExpr::Table(_)));
    assert!(
        matches!(jq.right.as_ref(), QueryExpr::Hybrid(hq) if hq.alias.as_deref() == Some("hy"))
    );
    assert_eq!(jq.return_.len(), 2);

    let jq = parse_join("FROM docs d JOIN HYBRID SELECT * FROM hosts VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] FUSION RERANK h ON d.id = h.entity_id RETURN d.id, h.score");
    assert!(matches!(jq.right.as_ref(), QueryExpr::Hybrid(hq) if hq.alias.as_deref() == Some("h")));
}

#[test]
fn test_parse_vector_hybrid_and_fusion_queries() {
    let vq = parse_vector("VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2, 0.3] LIMIT 10");
    assert_eq!((vq.collection.as_str(), vq.k), ("embeddings", 10));
    assert!(
        matches!(vq.query_vector, VectorSource::Literal(v) if v.len() == 3 && (v[0] - 0.1).abs() < 0.001)
    );

    let vq =
        parse_vector("VECTOR SEARCH cve_embeddings SIMILAR TO 'remote code execution' LIMIT 5");
    assert_eq!((vq.collection.as_str(), vq.k), ("cve_embeddings", 5));
    assert!(matches!(vq.query_vector, VectorSource::Text(t) if t == "remote code execution"));

    let vq = parse_vector("VECTOR SEARCH embeddings SIMILAR TO (VECTOR SEARCH seeds SIMILAR TO [1.0, 0.0] LIMIT 1) LIMIT 3");
    assert_eq!((vq.collection.as_str(), vq.k), ("embeddings", 3));
    assert!(matches!(
        &vq.query_vector,
        VectorSource::Subquery(expr)
            if matches!(expr.as_ref(), QueryExpr::Vector(inner) if inner.collection == "seeds" && inner.k == 1 && matches!(&inner.query_vector, VectorSource::Literal(v) if *v == [1.0, 0.0]))
    ));

    let vq =
        parse_vector("VECTOR SEARCH docs SIMILAR TO [0.5, 0.5] WHERE source = 'nmap' LIMIT 20");
    assert_eq!(vq.collection, "docs");
    assert!(
        matches!(vq.filter, Some(MetadataFilter::Eq(f, MetadataValue::String(v))) if f == "source" && v == "nmap")
    );

    assert_eq!(
        parse_vector("VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] METRIC COSINE LIMIT 5").metric,
        Some(DistanceMetric::Cosine)
    );

    let vq = parse_vector(
        "VECTOR SEARCH knowledge SIMILAR TO 'vulnerability scan' WHERE severity >= 7 AND type = 'CVE' METRIC L2 THRESHOLD 0.5 INCLUDE VECTORS INCLUDE METADATA LIMIT 100",
    );
    assert_eq!(
        (
            vq.collection.as_str(),
            vq.k,
            vq.filter.is_some(),
            vq.metric,
            vq.threshold,
            vq.include_vectors,
            vq.include_metadata
        ),
        (
            "knowledge",
            100,
            true,
            Some(DistanceMetric::L2),
            Some(0.5),
            true,
            true
        )
    );

    let hq = parse_hybrid("HYBRID SELECT * FROM hosts WHERE os = 'Linux' VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] FUSION RERANK(0.7) LIMIT 50");
    assert!(matches!(*hq.structured, QueryExpr::Table(_)));
    assert_eq!(
        (hq.vector.collection.as_str(), hq.limit),
        ("embeddings", Some(50))
    );
    assert!(matches!(hq.fusion, FusionStrategy::Rerank { weight } if (weight - 0.7).abs() < 0.01));

    let hq = parse_hybrid("HYBRID MATCH (h:Host)-[:HAS_SERVICE]->(s:Service) RETURN h, s VECTOR SEARCH service_vectors SIMILAR TO 'ssh vulnerable' FUSION RRF(60) LIMIT 20");
    assert!(matches!(*hq.structured, QueryExpr::Graph(_)));
    assert_eq!(hq.vector.collection, "service_vectors");
    assert!(matches!(hq.fusion, FusionStrategy::RRF { k: 60 }));

    // Fusion strategy keyword + identifier forms
    assert!(matches!(
        parse_hybrid("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION RERANK LIMIT 10")
            .fusion,
        FusionStrategy::Rerank { .. }
    ));
    assert!(matches!(
        parse_hybrid("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION RRF(30) LIMIT 10")
            .fusion,
        FusionStrategy::RRF { k: 30 }
    ));
    assert!(matches!(
        parse_hybrid(
            "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION INTERSECTION LIMIT 10"
        )
        .fusion,
        FusionStrategy::Intersection
    ));
    assert!(matches!(
        parse_hybrid("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION UNION(0.3, 0.7) LIMIT 10").fusion,
        FusionStrategy::Union { structured_weight, vector_weight } if (structured_weight - 0.3).abs() < 0.01 && (vector_weight - 0.7).abs() < 0.01
    ));
    assert!(matches!(
        parse_hybrid(
            "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION FILTER_THEN_SEARCH LIMIT 10"
        )
        .fusion,
        FusionStrategy::FilterThenSearch
    ));
    assert!(matches!(
        parse_hybrid(
            "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION SEARCH_THEN_FILTER LIMIT 10"
        )
        .fusion,
        FusionStrategy::SearchThenFilter
    ));
    assert!(matches!(
        parse_hybrid("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION RERANK(0.25) LIMIT 10").fusion,
        FusionStrategy::Rerank { weight } if (weight - 0.25).abs() < 0.01
    ));
    assert_errs(&["HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION NOPE LIMIT 10"]);
}

#[test]
fn test_parse_dml_insert_update_delete_returning_and_explain() {
    let iq = parse_insert("INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01')");
    assert_eq!(
        (
            iq.table.as_str(),
            iq.values.len(),
            iq.values[0].len(),
            iq.returning.is_none()
        ),
        ("hosts", 1, 2, true)
    );
    assert_eq!(iq.columns, vec!["ip", "hostname"]);

    let iq = parse_insert(
        "INSERT INTO hosts (ip, port) VALUES ('10.0.0.1', 22), ('10.0.0.2', 80), ('10.0.0.3', 443)",
    );
    assert_eq!((iq.table.as_str(), iq.values.len()), ("hosts", 3));
    assert_eq!(iq.columns, vec!["ip", "port"]);
    assert!(iq.values.iter().all(|row| row.len() == 2));

    let iq =
        parse_insert("INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01') RETURNING *");
    assert!(matches!(
        iq.returning.as_deref(),
        Some([ReturningItem::All])
    ));

    let iq = parse_insert(
        "INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01') RETURNING ip, hostname",
    );
    assert!(matches!(
        iq.returning.as_deref(),
        Some([ReturningItem::Column(c1), ReturningItem::Column(c2)]) if c1 == "ip" && c2 == "hostname"
    ));

    assert_errs(&["INSERT INTO hosts (ip) VALUES ('10.0.0.1') RETURNING"]);
    for sql in [
        "INSERT INTO hosts (id) VALUES (1) RETURNING id + 1",
        "UPDATE hosts SET id = 1 RETURNING UPPER(name)",
        "DELETE FROM hosts RETURNING name || '!'",
    ] {
        expect_err_contains(sql, "NOT_YET_SUPPORTED");
    }

    assert!(matches!(
        parse_update("UPDATE hosts SET hostname = 'x' WHERE ip = '10.0.0.1' RETURNING *")
            .returning
            .as_deref(),
        Some([ReturningItem::All])
    ));
    assert_eq!(
        parse_update("UPDATE hosts SET hostname = 'x' WHERE id = 1 RETURNING id, hostname")
            .returning
            .unwrap()
            .len(),
        2
    );
    assert!(matches!(
        parse_delete("DELETE FROM hosts WHERE id = 1 RETURNING *")
            .returning
            .as_deref(),
        Some([ReturningItem::All])
    ));
    assert_eq!(
        parse_delete("DELETE FROM hosts WHERE id = 1 RETURNING id, hostname")
            .returning
            .unwrap()
            .len(),
        2
    );

    let iq = parse_insert("INSERT INTO metrics (name, value, active) VALUES ('cpu', 3.14, true)");
    assert!(matches!(
        iq.values[0].as_slice(),
        [Value::Text(_), Value::Float(_), Value::Boolean(true)]
    ));

    let iq =
        parse_insert("INSERT INTO accounts (username, pw) VALUES ('alice', PASSWORD('MyP@ss123'))");
    assert_eq!(
        iq.values[0][1],
        Value::Password("@@plain@@MyP@ss123".to_string())
    );

    let iq =
        parse_insert("INSERT INTO creds (name, token) VALUES ('stripe', SECRET('sk_live_abc'))");
    assert_eq!(
        iq.values[0][1],
        Value::Secret(b"@@plain@@sk_live_abc".to_vec())
    );

    let uq = parse_update("UPDATE hosts SET hostname = 'new-name' WHERE ip = '10.0.0.1'");
    assert_eq!(
        (
            uq.table.as_str(),
            uq.target,
            uq.assignments.len(),
            uq.assignments[0].0.as_str(),
            uq.filter.is_some()
        ),
        ("hosts", UpdateTarget::Rows, 1, "hostname", true)
    );

    for (sql, expected) in [
        (
            "UPDATE social NODES SET status = 'seen'",
            UpdateTarget::Nodes,
        ),
        (
            "UPDATE social EDGES SET status = 'linked'",
            UpdateTarget::Edges,
        ),
        ("UPDATE hosts SET status = 'active'", UpdateTarget::Rows),
    ] {
        assert_eq!(parse_update(sql).target, expected, "{sql}");
    }
    for marker in ["DOCUMENTS", "ROWS", "KV"] {
        let msg = parse(&format!("UPDATE docs {marker} SET status = 'published'"))
            .unwrap_err()
            .to_string();
        assert!(
            msg.contains(marker) && msg.contains("has been removed"),
            "{msg}"
        );
    }

    let dotted_sql = "UPDATE docs SET profile.address.city = 'Lisbon' WHERE name = 'ada'";
    let query = parse(dotted_sql).unwrap();
    let QueryExpr::Update(update) = &query else {
        panic!("Expected UpdateQuery")
    };
    assert_eq!(
        (
            update.target,
            update.assignment_exprs[0].0.as_str(),
            update.assignments[0].0.as_str()
        ),
        (
            UpdateTarget::Rows,
            "profile.address.city",
            "profile.address.city"
        )
    );
    assert_eq!(crate::renderer::render(&query), dotted_sql);

    for (sql, check) in [
        (
            "EXPLAIN INSERT INTO audit (id, note) VALUES (1, 'planned')",
            "insert",
        ),
        (
            "EXPLAIN UPDATE audit SET note = 'planned' WHERE id = 1",
            "update",
        ),
        ("EXPLAIN DELETE FROM audit WHERE id = 1", "delete"),
    ] {
        let query = parse(sql).unwrap();
        let QueryExpr::Explain(explain) = &query else {
            panic!("Expected Explain")
        };
        let ok = match check {
            "insert" => matches!(explain.inner.as_ref(), QueryExpr::Insert(_)),
            "update" => matches!(explain.inner.as_ref(), QueryExpr::Update(_)),
            _ => matches!(explain.inner.as_ref(), QueryExpr::Delete(_)),
        };
        assert!(ok, "{sql}");
        assert_eq!(crate::renderer::render(&query), sql);
    }

    expect_err_contains("UPDATE FROM ANY SET status = 'bad'", "expected: identifier");

    let uq = parse_update("UPDATE hosts SET status = 'inactive'");
    assert_eq!(
        (uq.table.as_str(), uq.assignments.len(), uq.filter.is_none()),
        ("hosts", 1, true)
    );

    let uq = parse_update(
        "UPDATE hosts SET hostname = 'web01', port = 8080, active = true WHERE id = 1",
    );
    assert_eq!(
        uq.assignments
            .iter()
            .map(|(k, _)| k.as_str())
            .collect::<Vec<_>>(),
        vec!["hostname", "port", "active"]
    );
    assert!(uq.filter.is_some());

    let dq = parse_delete("DELETE FROM hosts WHERE status = 'inactive'");
    assert_eq!((dq.table.as_str(), dq.filter.is_some()), ("hosts", true));
    let dq = parse_delete("DELETE FROM hosts");
    assert_eq!((dq.table.as_str(), dq.filter.is_none()), ("hosts", true));
}

#[test]
fn test_parse_dml_extended_literals_auto_embed_and_ask_forms() {
    let ins = parse_insert("INSERT INTO docs (body) VALUES ('hello') WITH AUTO EMBED (body) USING 'red-router' MODEL 'Provider/Embedding'");
    let ae = ins.auto_embed.expect("auto embed");
    assert_eq!(
        (ae.provider.as_str(), ae.model.as_deref()),
        ("red-router", Some("Provider/Embedding"))
    );
    assert_ast!(
        "SEARCH SIMILAR TEXT 'hello' COLLECTION docs USING 'openai-compat'",
        QueryExpr::SearchCommand(SearchCommand::Similar { provider: Some(p), .. }) if p == "openai-compat"
    );

    let ins = parse_insert("INSERT INTO docs (id, body) VALUES (1, 'hello') WITH AUTO EMBED (body) USING ollama MODEL 'nomic-embed-text'");
    let ae = ins.auto_embed.expect("auto embed");
    assert_eq!(ae.fields, vec!["body"]);
    assert_eq!(
        (ae.provider.as_str(), ae.model.as_deref()),
        ("ollama", Some("nomic-embed-text"))
    );

    let ins = parse_insert("INSERT INTO docs (body) VALUES ('hello') WITH AUTO EMBED (body)");
    let ae = ins.auto_embed.expect("auto embed");
    assert_eq!((ae.provider.as_str(), ae.model), ("", None));

    let ins = parse_insert("INSERT INTO payloads (tags, body) VALUES (['a', true, null], {'kind' = 'event', count: 2})");
    assert!(matches!(
        ins.values[0].as_slice(),
        [Value::Array(_), Value::Json(_)]
    ));

    assert_eq!(
        parse_insert("INSERT INTO cache (key) VALUES ('k') WITH EXPIRES AT '1735689600000'")
            .expires_at_ms,
        Some(1_735_689_600_000)
    );

    let ins = parse_insert(
        "INSERT INTO events (name) VALUES ('login') WITH TTL 42 WITH METADATA (empty = [], mixed = ['a', true, null, 3, 1.5], nested = {kind: 'event', attrs: {ok: true}}, raw = {\"x\":1})",
    );
    assert_eq!((ins.ttl_ms, ins.with_metadata.len()), (Some(42_000), 4));
    assert!(ins
        .with_metadata
        .iter()
        .all(|(_, v)| matches!(v, Value::Json(_) | Value::Array(_))));

    let upd =
        parse_update("UPDATE counters SET value = value + 1 WHERE id = 7 LIMIT 50 RETURNING id");
    assert_eq!(
        (
            upd.limit,
            upd.assignment_exprs.len(),
            upd.assignments.is_empty()
        ),
        (Some(50), 1, true)
    );
    assert!(matches!(upd.returning.as_deref(), Some([ReturningItem::Column(c)]) if c == "id"));
    assert!(matches!(
        upd.assignment_exprs[0].1,
        Expr::BinaryOp { .. } | Expr::FunctionCall { .. }
    ));

    let ask = parse_ask("ASK 'why did login fail?' USING openai MODEL 'gpt-4.1-mini' DEPTH 3 LIMIT 25 MIN_SCORE 0.7 COLLECTION events");
    assert_eq!(
        (
            ask.question.as_str(),
            ask.provider.as_deref(),
            ask.model.as_deref(),
            ask.depth,
            ask.limit,
            ask.min_score,
            ask.collection.as_deref(),
            ask.temperature,
            ask.seed
        ),
        (
            "why did login fail?",
            Some("openai"),
            Some("gpt-4.1-mini"),
            Some(3),
            Some(25),
            Some(0.7),
            Some("events"),
            None,
            None
        )
    );

    let ask = parse_ask("ASK 'q' TEMPERATURE 0.7 SEED 42");
    assert_eq!((ask.temperature, ask.seed), (Some(0.7_f32), Some(42)));

    let ask = parse_ask("ASK 'q' SEED 7 USING openai TEMPERATURE 0");
    assert_eq!(
        (ask.provider.as_deref(), ask.temperature, ask.seed),
        (Some("openai"), Some(0.0_f32), Some(7))
    );

    assert_eq!(
        parse_ask("ASK 'q' USING 'groq,openai'").provider.as_deref(),
        Some("groq,openai")
    );

    let ask = parse_ask("ASK $1 USING openai LIMIT 1");
    assert_eq!(
        (
            ask.question_param,
            ask.question.is_empty(),
            ask.provider.as_deref()
        ),
        (Some(0), true, Some("openai"))
    );
    assert!(!parse_ask("ASK 'q' STRICT OFF").strict);
    assert!(parse_ask("ASK 'q' STRICT ON").strict);
    let ask = parse_ask("ASK 'q' STREAM");
    assert!((ask.stream, ask.explain) == (true, false));
    assert!(
        matches!(parse_ask("ASK 'q' CACHE TTL '5m'").cache, AskCacheClause::CacheTtl(ref ttl) if ttl == "5m")
    );
    assert!(matches!(
        parse_ask("ASK 'q' NOCACHE").cache,
        AskCacheClause::NoCache
    ));
    let ask = parse_ask("ASK 'who owns passport FDD-12313?' PLAN");
    assert_eq!((ask.plan_only, ask.explain), (true, false));

    for (bad, needle) in [
        (
            "ASK 'who owns passport FDD-12313?' AS RQL",
            "AS RQL was removed",
        ),
        ("ASK 'list travelers' EXECUTE", "EXECUTE was removed"),
    ] {
        let msg = parse(bad).unwrap_err().to_string();
        assert!(msg.contains(needle) && msg.contains("PLAN"), "{msg}");
    }

    let ask = parse_ask("EXPLAIN ASK 'q' USING openai LIMIT 3 MIN_SCORE 0.7 DEPTH 2");
    assert_eq!(
        (
            ask.explain,
            ask.provider.as_deref(),
            ask.limit,
            ask.min_score,
            ask.depth
        ),
        (true, Some("openai"), Some(3), Some(0.7_f32), Some(2))
    );

    assert_errs(&[
        "INSERT INTO docs (body) VALUES ('x') WITH UNKNOWN",
        "INSERT INTO docs (body) VALUES ('x') WITH TTL 1 parsec",
        "INSERT INTO docs (body) VALUES ('x') WITH EXPIRES AT 'tomorrow'",
        "INSERT INTO docs (body) VALUES ('x') WITH EXPIRES AT true",
        "INSERT INTO docs (body) VALUES ('x') WITH METADATA (source)",
        "INSERT INTO docs (body) VALUES ('x') WITH AUTO EMBED ()",
        "INSERT INTO docs (body) VALUES ('x') WITH AUTO EMBED (body) USING",
        "ASK",
        "ASK 'q' MODEL gpt4",
        "ASK 'q' DEPTH",
        "ASK 'q' COLLECTION",
        "ASK 'q' TEMPERATURE",
        "ASK 'q' SEED",
        "ASK 'q' STRICT",
        "ASK 'q' STRICT MAYBE",
        "ASK 'q' CACHE",
        "ASK 'q' CACHE FOR '5m'",
        "ASK 'q' CACHE TTL",
        "ASK 'q' CACHE TTL '5m' NOCACHE",
        "ASK 'q' NOCACHE CACHE TTL '5m'",
    ]);
}

#[test]
fn test_parse_dml_literal_value_array_and_object_branches() {
    let parse_lit = |s: &str| Parser::new(s).unwrap().parse_literal_value().unwrap();
    assert!(
        matches!(parse_lit("[1, 2.5]"), Value::Array(items) if items == vec![Value::Integer(1), Value::Float(2.5)])
    );
    assert!(matches!(parse_lit("[]"), Value::Array(items) if items.is_empty()));
    assert!(
        matches!(parse_lit("[PASSWORD('pw')]"), Value::Array(items) if matches!(items.as_slice(), [Value::Password(_)]))
    );

    let parsed = parse_json_value(&parse_lit(
        "{'quoted': 'text', ident = 1, type: true, nested: {ok: false}, raw: {\"x\":1}, secret: SECRET('s')}",
    ));
    assert_eq!(parsed.get("quoted").and_then(|v| v.as_str()), Some("text"));
    assert_eq!(parsed.get("ident").and_then(|v| v.as_f64()), Some(1.0));
    assert_eq!(parsed.get("type").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(
        parsed
            .get("nested")
            .and_then(|v| v.get("ok"))
            .and_then(|v| v.as_bool()),
        Some(false)
    );
    assert_eq!(
        parsed
            .get("raw")
            .and_then(|v| v.get("x"))
            .and_then(|v| v.as_f64()),
        Some(1.0)
    );
    assert_eq!(parsed.get("secret"), Some(&reddb_types::json::Value::Null));
}

#[test]
fn test_parse_secrets_show_desugaring_rank_and_dollar_refs() {
    assert_ast!("SET SECRET mycompany.stripe.key = 'sk_live'", QueryExpr::SetSecret { key, value } if key == "mycompany.stripe.key" && value == Value::Text("sk_live".into()));
    assert_ast!("DELETE SECRET mycompany.stripe.key", QueryExpr::DeleteSecret { key } if key == "mycompany.stripe.key");
    assert_ast!("SHOW SECRET mycompany.stripe", QueryExpr::ShowSecrets { prefix: Some(p) } if p == "mycompany.stripe");
    assert_ast!("SHOW SECRETS", QueryExpr::ShowSecrets { prefix: None });

    // Catalog SHOW / DESCRIBE / EVENTS STATUS desugaring (unfiltered virtual tables)
    for (sql, table) in [
        ("SHOW COLLECTIONS INCLUDING INTERNAL", "red.collections"),
        ("SHOW QUEUES INCLUDING INTERNAL", "red.queues"),
        ("SHOW BRANCHES", "red.branches"),
        ("SHOW TAGS", "red.tags"),
        ("SHOW INDICES", "red.show_indexes"),
        ("SHOW INDEXES", "red.show_indexes"),
        ("SHOW POLICIES", "red.policies"),
        ("SHOW STATS", "red.stats"),
        ("EVENTS STATUS", "red.subscriptions"),
    ] {
        let tq = parse_table(sql);
        assert_eq!(
            (
                tq.table.as_str(),
                tq.columns.is_empty(),
                tq.select_items.is_empty(),
                tq.filter.is_none()
            ),
            (table, true, true, true),
            "{sql}"
        );
    }

    // Internal-hidden defaults
    for (sql, table) in [
        ("SHOW COLLECTIONS", "red.collections"),
        ("SHOW QUEUES", "red.queues"),
    ] {
        let tq = parse_table(sql);
        assert_eq!(
            (
                tq.table.as_str(),
                tq.columns.is_empty(),
                tq.select_items.is_empty()
            ),
            (table, true, true),
            "{sql}"
        );
        assert_filter_eq_bool(&tq.filter, "internal", false);
    }

    // SHOW COLLECTIONS WHERE composes user filter with internal = false
    let tq = parse_table("SHOW COLLECTIONS WHERE model = 'table'");
    assert_eq!(tq.table, "red.collections");
    let Some(Filter::And(left, right)) = tq.filter else {
        panic!("Expected AND filter")
    };
    assert_filter_eq_text(&Some(*left), "model", "table");
    assert_filter_eq_bool(&Some(*right), "internal", false);

    // Typed SHOW / DESCRIBE / SHOW CREATE / INDICES ON / POLICIES ON / STATS / EVENTS STATUS
    for (sql, table, col, val) in [
        ("SHOW TABLES", "red.collections", "model", "table"),
        ("SHOW VECTORS", "red.collections", "model", "vector"),
        ("SHOW DOCUMENTS", "red.collections", "model", "document"),
        ("SHOW TIMESERIES", "red.collections", "model", "timeseries"),
        ("SHOW GRAPHS", "red.collections", "model", "graph"),
        ("SHOW KV", "red.collections", "model", "kv"),
        ("SHOW KVS", "red.collections", "model", "kv"),
        ("SHOW CONFIGS", "red.collections", "model", "config"),
        ("SHOW VAULTS", "red.collections", "model", "vault"),
        ("SHOW SCHEMA users", "red.columns", "collection", "users"),
        ("DESCRIBE users", "red.describe", "collection", "users"),
        ("DESC users", "red.describe", "collection", "users"),
        (
            "SHOW CREATE TABLE users",
            "red.show_create",
            "collection",
            "users",
        ),
        (
            "SHOW INDICES ON users",
            "red.show_indexes",
            "table",
            "users",
        ),
        (
            "SHOW INDEXES ON users",
            "red.show_indexes",
            "table",
            "users",
        ),
        (
            "SHOW POLICIES ON users",
            "red.policies",
            "collection",
            "users",
        ),
        ("SHOW STATS users", "red.stats", "collection", "users"),
        ("SHOW STATS FOR users", "red.stats", "collection", "users"),
        (
            "EVENTS STATUS users",
            "red.subscriptions",
            "collection",
            "users",
        ),
    ] {
        let tq = parse_table(sql);
        assert_eq!(
            (
                tq.table.as_str(),
                tq.columns.is_empty(),
                tq.select_items.is_empty()
            ),
            (table, true, true),
            "{sql}"
        );
        assert_filter_eq_text(&tq.filter, col, val);
    }

    // SHOW SAMPLE
    let tq = parse_table("SHOW SAMPLE users");
    assert_eq!(
        (
            tq.table.as_str(),
            tq.columns.is_empty(),
            tq.select_items.is_empty(),
            tq.limit,
            tq.filter.is_none(),
            tq.order_by.is_empty()
        ),
        ("users", true, true, Some(10), true, true)
    );
    let tq = parse_table("SHOW SAMPLE users LIMIT 5");
    assert_eq!((tq.table.as_str(), tq.limit), ("users", Some(5)));
    assert_errs(&[
        "SHOW SAMPLE users WHERE active = true",
        "SHOW SAMPLE users ORDER BY id",
    ]);

    // ZRANK / ZRANGE / canonical RANK reads
    assert_ast!("ZRANK top_players 42", QueryExpr::RankOf(r) if r.ranking == "top_players" && r.entity_id == 42);
    assert_ast!("ZRANGE top_players 1 3 WITHSCORES", QueryExpr::RankRange(r) if r.ranking == "top_players" && r.lo == 2 && r.hi == 4);
    assert_ast!("RANK OF 7 IN top_players", QueryExpr::RankOf(r) if r.ranking == "top_players" && r.entity_id == 7);
    assert_ast!("RANK RANGE 2 TO 4 IN top_players", QueryExpr::RankRange(r) if r.ranking == "top_players" && r.lo == 2 && r.hi == 4);

    // $secret / $red.config projections and filters
    let tq = parse_table("SELECT $secret.mycompany.stripe.key AS secret_value FROM tokens");
    assert_eq!((tq.table.as_str(), tq.columns.len()), ("tokens", 1));
    assert!(
        matches!(&tq.columns[0], Projection::Function(n, args) if n == "__SECRET_REF:secret_value" && args.len() == 1)
    );

    let tq = parse_table("SELECT id FROM tokens WHERE token = $red.secret.tokens.active");
    assert_eq!(tq.table, "tokens");
    assert!(matches!(tq.filter, Some(Filter::CompareExpr { .. })));

    let tq = parse_table("SELECT $red.config.ai.provider AS provider FROM tokens");
    assert!(
        matches!(&tq.columns[0], Projection::Function(n, args) if n == "CONFIG:provider" && args.len() == 1)
    );
}

#[test]
fn test_parse_ddl_create_drop_truncate_alter_and_graph_analytics() {
    let ct = parse_create_table("CREATE TABLE hosts (ip TEXT, hostname TEXT, port INTEGER)");
    assert_eq!(
        (
            ct.collection_model,
            ct.name.as_str(),
            ct.columns.len(),
            ct.if_not_exists,
            ct.default_ttl_ms
        ),
        (CollectionModel::Table, "hosts", 3, false, None)
    );
    assert_eq!(
        (
            ct.columns[0].name.as_str(),
            ct.columns[0].data_type.as_str(),
            ct.columns[1].name.as_str(),
            ct.columns[2].name.as_str(),
            ct.columns[2].data_type.as_str()
        ),
        ("ip", "TEXT", "hostname", "port", "INTEGER")
    );

    for (sql, name, model, if_not_exists) in [
        ("CREATE KV sessions", "sessions", CollectionModel::Kv, false),
        (
            "CREATE CONFIG IF NOT EXISTS app_settings",
            "app_settings",
            CollectionModel::Config,
            true,
        ),
        (
            "CREATE VAULT secrets",
            "secrets",
            CollectionModel::Vault,
            false,
        ),
    ] {
        let ct = parse_create_table(sql);
        assert_eq!(
            (
                ct.name.as_str(),
                ct.collection_model,
                ct.if_not_exists,
                ct.columns.is_empty()
            ),
            (name, model, if_not_exists, true),
            "{sql}"
        );
    }

    let ct = parse_create_table("CREATE VAULT secrets WITH OWN MASTER KEY");
    assert_eq!(
        (
            ct.name.as_str(),
            ct.collection_model,
            ct.vault_own_master_key
        ),
        ("secrets", CollectionModel::Vault, true)
    );

    let ct = parse_create_table(
        "CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE, name TEXT DEFAULT = 'unknown', bio TEXT COMPRESS:3)",
    );
    assert_eq!(
        (
            ct.name.as_str(),
            ct.if_not_exists,
            ct.default_ttl_ms,
            ct.columns.len()
        ),
        ("users", true, None, 4)
    );
    assert_eq!(
        (
            ct.columns[0].name.as_str(),
            ct.columns[0].data_type.as_str(),
            ct.columns[0].primary_key
        ),
        ("id", "INTEGER", true)
    );
    assert_eq!(
        (
            ct.columns[1].name.as_str(),
            ct.columns[1].data_type.as_str(),
            ct.columns[1].not_null,
            ct.columns[1].unique
        ),
        ("email", "TEXT", true, true)
    );
    assert_eq!(
        (
            ct.columns[2].name.as_str(),
            ct.columns[2].default.as_deref()
        ),
        ("name", Some("unknown"))
    );
    assert_eq!(
        (ct.columns[3].name.as_str(), ct.columns[3].compress),
        ("bio", Some(3))
    );

    let ct =
        parse_create_table("CREATE TABLE statuses (status ENUM('active','inactive','pending'))");
    assert_eq!(
        (ct.columns[0].data_type.as_str(), ct.default_ttl_ms),
        ("ENUM('active','inactive','pending')", None)
    );

    let ct = parse_create_table("CREATE TABLE sessions (token TEXT, user_id TEXT) WITH TTL 60s");
    assert_eq!(
        (ct.name.as_str(), ct.default_ttl_ms, ct.columns.len()),
        ("sessions", Some(60_000), 2)
    );

    let ct = parse_create_table("CREATE TABLE users (id INT) WITH EVENTS");
    assert_eq!(ct.subscriptions.len(), 1);
    let sub = &ct.subscriptions[0];
    assert_eq!(
        (
            sub.source.as_str(),
            sub.target_queue.as_str(),
            sub.ops_filter.is_empty(),
            sub.redact_fields.is_empty(),
            sub.where_filter.as_deref(),
            sub.enabled
        ),
        ("users", "users_events", true, true, None, true)
    );

    let ct = parse_create_table(
        "CREATE TABLE users (id INT, email TEXT, phone TEXT, status TEXT) WITH EVENTS (INSERT, UPDATE) TO audit_log REDACT (email, phone) WHERE status = 'active'",
    );
    let sub = &ct.subscriptions[0];
    assert_eq!(
        (sub.target_queue.as_str(), sub.where_filter.as_deref()),
        ("audit_log", Some("status = 'active'"))
    );
    assert_eq!(
        sub.ops_filter,
        vec![SubscriptionOperation::Insert, SubscriptionOperation::Update]
    );
    assert_eq!(sub.redact_fields, vec!["email", "phone"]);

    let bf = parse_as!("EVENTS BACKFILL users WHERE status = 'active' TO audit LIMIT 10", QueryExpr::EventsBackfill(q) => q);
    assert_eq!(
        (
            bf.collection.as_str(),
            bf.where_filter.as_deref(),
            bf.target_queue.as_str(),
            bf.limit
        ),
        ("users", Some("status = 'active'"), "audit", Some(10))
    );
    assert_ast!("EVENTS BACKFILL STATUS users", QueryExpr::EventsBackfillStatus { collection } if collection == "users");

    // Graph analytics DDL + ALTER GRAPH + dotted analytics view
    let ct = parse_create_table(
        "CREATE GRAPH g WITH ANALYTICS (communities (using = louvain, resolution = 1.5), components, centrality (using = pagerank, max_iterations = 100))",
    );
    assert_eq!(
        (ct.collection_model, ct.analytics_config.len()),
        (CollectionModel::Graph, 3)
    );
    assert_eq!(
        (
            ct.analytics_config[0].output,
            ct.analytics_config[0].algorithm.as_deref(),
            ct.analytics_config[0].resolution
        ),
        (AnalyticsOutput::Communities, Some("louvain"), Some(1.5))
    );
    assert_eq!(
        (
            ct.analytics_config[1].output,
            ct.analytics_config[1].algorithm.as_deref(),
            ct.analytics_config[1].resolution
        ),
        (AnalyticsOutput::Components, None, None)
    );
    assert_eq!(
        (
            ct.analytics_config[2].output,
            ct.analytics_config[2].algorithm.as_deref(),
            ct.analytics_config[2].max_iterations
        ),
        (AnalyticsOutput::Centrality, Some("pagerank"), Some(100))
    );

    let ct = parse_create_table(
        "CREATE GRAPH g WITH ANALYTICS (centrality (using = eigenvector, tolerance = 0.0001))",
    );
    assert_eq!(
        (
            ct.analytics_config.len(),
            ct.analytics_config[0].algorithm.as_deref(),
            ct.analytics_config[0].tolerance
        ),
        (1, Some("eigenvector"), Some(0.0001))
    );
    assert!(parse_create_table("CREATE GRAPH g")
        .analytics_config
        .is_empty());

    expect_err_contains(
        "CREATE GRAPH g WITH ANALYTICS (pagerank)",
        "unknown analytics output",
    );
    expect_err_contains(
        "CREATE GRAPH g WITH ANALYTICS (communities (damping = 0.85))",
        "unknown analytics option",
    );
    expect_err_contains(
        "CREATE GRAPH g WITH ANALYTICS (components, components)",
        "duplicate analytics output",
    );

    let alter = parse_alter(
        "ALTER GRAPH g ADD ANALYTICS (communities (using = louvain, resolution = 1.5), centrality)",
    );
    assert_eq!((alter.name.as_str(), alter.operations.len()), ("g", 1));
    let AlterOperation::AddAnalytics(views) = &alter.operations[0] else {
        panic!("expected AddAnalytics")
    };
    assert_eq!(views.len(), 2);
    assert_eq!(
        (
            views[0].output,
            views[0].algorithm.as_deref(),
            views[0].resolution
        ),
        (AnalyticsOutput::Communities, Some("louvain"), Some(1.5))
    );
    assert_eq!(
        (views[1].output, views[1].algorithm.as_deref()),
        (AnalyticsOutput::Centrality, None)
    );

    for (sql, expected) in [
        (
            "ALTER GRAPH g DROP ANALYTICS communities",
            AnalyticsOutput::Communities,
        ),
        (
            "ALTER GRAPH g DROP ANALYTICS components",
            AnalyticsOutput::Components,
        ),
    ] {
        let alter = parse_alter(sql);
        assert_eq!((alter.name.as_str(), alter.operations.len()), ("g", 1));
        assert!(
            matches!(alter.operations[0], AlterOperation::DropAnalytics(out) if out == expected),
            "{sql}"
        );
    }
    expect_err_contains(
        "ALTER GRAPH g DROP ANALYTICS pagerank",
        "unknown analytics output",
    );

    for (sql, expected) in [
        ("SELECT * FROM g.communities", "g.communities"),
        ("SELECT * FROM g.components", "g.components"),
        ("SELECT * FROM g.centrality", "g.centrality"),
    ] {
        assert_eq!(parse_table(sql).table, expected, "{sql}");
    }

    // DROP TABLE + polymorphic DROP + polymorphic TRUNCATE
    assert_ast!("DROP TABLE hosts", QueryExpr::DropTable(dt) if dt.name == "hosts" && !dt.if_exists);
    assert_ast!("DROP TABLE IF EXISTS hosts", QueryExpr::DropTable(dt) if dt.name == "hosts" && dt.if_exists);
    assert_ast!("DROP GRAPH identity", QueryExpr::DropGraph(q) if q.name == "identity" && !q.if_exists);
    assert_ast!("DROP VECTOR notes", QueryExpr::DropVector(q) if q.name == "notes" && !q.if_exists);
    assert_ast!("DROP DOCUMENT logs", QueryExpr::DropDocument(q) if q.name == "logs" && !q.if_exists);
    assert_ast!("DROP KV settings", QueryExpr::DropKv(q) if q.name == "settings" && !q.if_exists && q.model == CollectionModel::Kv);
    assert_ast!("DROP CONFIG app_settings", QueryExpr::DropKv(q) if q.name == "app_settings" && !q.if_exists && q.model == CollectionModel::Config);
    assert_ast!("DROP VAULT secrets", QueryExpr::DropKv(q) if q.name == "secrets" && !q.if_exists && q.model == CollectionModel::Vault);
    assert_ast!("DROP COLLECTION IF EXISTS users", QueryExpr::DropCollection(q) if q.name == "users" && q.if_exists);

    for (sql, name, if_exists, model) in [
        (
            "TRUNCATE TABLE users",
            "users",
            false,
            Some(CollectionModel::Table),
        ),
        (
            "TRUNCATE GRAPH identity",
            "identity",
            false,
            Some(CollectionModel::Graph),
        ),
        (
            "TRUNCATE VECTOR notes",
            "notes",
            false,
            Some(CollectionModel::Vector),
        ),
        (
            "TRUNCATE DOCUMENT IF EXISTS logs",
            "logs",
            true,
            Some(CollectionModel::Document),
        ),
        (
            "TRUNCATE TIMESERIES metrics",
            "metrics",
            false,
            Some(CollectionModel::TimeSeries),
        ),
        (
            "TRUNCATE KV settings",
            "settings",
            false,
            Some(CollectionModel::Kv),
        ),
        (
            "TRUNCATE QUEUE tasks",
            "tasks",
            false,
            Some(CollectionModel::Queue),
        ),
        ("TRUNCATE COLLECTION IF EXISTS users", "users", true, None),
    ] {
        assert_ast!(sql, QueryExpr::Truncate(q) if q.name == name && q.if_exists == if_exists && q.model == model);
    }

    // ALTER TABLE column operations
    let at = parse_alter("ALTER TABLE hosts ADD COLUMN status TEXT NOT NULL");
    assert_eq!((at.name.as_str(), at.operations.len()), ("hosts", 1));
    assert!(
        matches!(&at.operations[0], AlterOperation::AddColumn(c) if c.name == "status" && c.data_type == "TEXT" && c.not_null)
    );

    let at = parse_alter("ALTER TABLE hosts DROP COLUMN old_field");
    assert_eq!((at.name.as_str(), at.operations.len()), ("hosts", 1));
    assert!(matches!(&at.operations[0], AlterOperation::DropColumn(n) if n == "old_field"));

    let at = parse_alter("ALTER TABLE hosts RENAME COLUMN old_name TO new_name");
    assert_eq!((at.name.as_str(), at.operations.len()), ("hosts", 1));
    assert!(
        matches!(&at.operations[0], AlterOperation::RenameColumn { from, to } if from == "old_name" && to == "new_name")
    );
}

#[test]
fn test_parse_ddl_table_options_types_and_alter_forms() {
    let legacy = Parser::new(
        "CREATE TABLE legacy (id INT, body TEXT) WITH CONTEXT INDEX ON (body) WITH TIMESTAMPS = true WITH TTL 2 h",
    )
    .unwrap()
    .parse_create_table_query()
    .unwrap();
    let QueryExpr::CreateTable(table) = legacy else {
        panic!("Expected CreateTableQuery")
    };
    assert_eq!(
        (
            table.name.as_str(),
            table.context_index_enabled,
            table.timestamps,
            table.default_ttl_ms
        ),
        ("legacy", true, true, Some(7_200_000))
    );
    assert_eq!(table.context_index_fields, vec!["body"]);

    let legacy_drop = Parser::new("DROP TABLE IF EXISTS legacy")
        .unwrap()
        .parse_drop_table_query()
        .unwrap();
    assert!(matches!(legacy_drop, QueryExpr::DropTable(d) if d.name == "legacy" && d.if_exists));

    let table = parse_create_table(
        "CREATE TABLE IF NOT EXISTS audit (id DECIMAL(10) PRIMARY KEY, tags ARRAY(TEXT), active BOOLEAN DEFAULT = true, score FLOAT DEFAULT = 1.5, deleted_at TEXT DEFAULT = null) WITH (tenant_by = 'tenant_id', append_only = true, timestamps = true, context_index = false)",
    );
    assert_eq!(
        (
            table.name.as_str(),
            table.if_not_exists,
            table.tenant_by.as_deref(),
            table.append_only,
            table.timestamps,
            table.context_index_enabled
        ),
        ("audit", true, Some("tenant_id"), true, true, false)
    );
    assert_eq!(
        (
            table.columns[0].decimal_precision,
            table.columns[1].array_element.as_deref(),
            table.columns[2].default.as_deref(),
            table.columns[3].default.as_deref(),
            table.columns[4].default.as_deref()
        ),
        (
            Some(10),
            Some("TEXT"),
            Some("true"),
            Some("1.5"),
            Some("null")
        )
    );

    let table = parse_create_table("CREATE TABLE events (id INT) PARTITION BY HASH (id) APPEND ONLY TENANT BY (metadata.tenant)");
    assert_eq!(
        (
            table.partition_by.expect("partition").kind,
            table.append_only,
            table.tenant_by.as_deref()
        ),
        (PartitionKind::Hash, true, Some("METADATA.tenant"))
    );

    assert_ast!("EXPLAIN ALTER FOR CREATE TABLE users (id INT, email TEXT NOT NULL) FORMAT JSON", QueryExpr::ExplainAlter(e) if matches!(e.format, ExplainFormat::Json) && e.target.name == "users");

    let alter = parse_alter("ALTER TABLE users ADD nickname TEXT DEFAULT = 'n/a', DROP old_name, RENAME nickname TO display_name");
    assert_eq!(alter.operations.len(), 3);
    assert!(matches!(alter.operations[0], AlterOperation::AddColumn(_)));
    assert!(matches!(alter.operations[1], AlterOperation::DropColumn(_)));
    assert!(matches!(
        alter.operations[2],
        AlterOperation::RenameColumn { .. }
    ));

    assert_ast!("ALTER TABLE users ENABLE TENANCY ON (metadata.tenant)", QueryExpr::AlterTable(a) if matches!(&a.operations[0], AlterOperation::EnableTenancy { column } if column == "METADATA.tenant"));
    assert_ast!("ALTER TABLE users DISABLE TENANCY", QueryExpr::AlterTable(a) if matches!(a.operations[0], AlterOperation::DisableTenancy));
    let alter = parse_alter("ALTER TABLE users ENABLE EVENTS (DELETE) TO audit_log");
    assert!(
        matches!(&alter.operations[0], AlterOperation::EnableEvents(s) if s.source == "users" && s.target_queue == "audit_log" && s.ops_filter == vec![SubscriptionOperation::Delete])
    );
    assert_ast!("ALTER TABLE users DISABLE EVENTS", QueryExpr::AlterTable(a) if matches!(a.operations[0], AlterOperation::DisableEvents));
    assert_ast!("ALTER TABLE users SET APPEND_ONLY = false", QueryExpr::AlterTable(a) if matches!(a.operations[0], AlterOperation::SetAppendOnly(false)));
    assert_ast!("ALTER TABLE users SET VERSIONED = true", QueryExpr::AlterTable(a) if matches!(a.operations[0], AlterOperation::SetVersioned(true)));

    assert_errs(&[
        "CREATE TABLE bad (id INT NOT UNIQUE)",
        "CREATE TABLE bad (id INT DEFAULT = {})",
        "CREATE TABLE bad (id INT) WITH (tenant_by = 42)",
        "CREATE TABLE bad (id INT) WITH (append_only = maybe)",
        "CREATE TABLE bad (id INT) WITH unknown = true",
        "CREATE TABLE bad (id INT) WITH TTL 0.1 ms",
        "CREATE TABLE bad (id INT) WITH TTL 1 parsec",
        "CREATE TABLE bad (id INT) WITH TTL -1 s",
        "CREATE TABLE bad (id INT) PARTITION BY RANDOM (id)",
        "CREATE TABLE bad (id INT) APPEND SOMETIMES",
        "CREATE TABLE bad (id INT) TENANT id",
        "EXPLAIN ALTER FOR CREATE TABLE bad (id INT) FORMAT YAML",
        "ALTER TABLE users ENABLE TENANCY id",
        "ALTER TABLE users SET OTHER = true",
        "ALTER TABLE users UNKNOWN action",
    ]);
}

#[test]
fn test_parse_insert_entity_types_and_vector_array_literals() {
    let ins = parse_insert("INSERT INTO hosts (ip, port) VALUES ('10.0.0.1', 22)");
    assert_eq!(
        (ins.table.as_str(), ins.entity_type, ins.values.len()),
        ("hosts", InsertEntityType::Row, 1)
    );
    assert_eq!(ins.columns, vec!["ip", "port"]);

    let ins = parse_insert(
        "INSERT INTO network NODE (label, node_type, ip) VALUES ('router', 'device', '10.0.0.1')",
    );
    assert_eq!(
        (
            ins.table.as_str(),
            ins.entity_type,
            ins.values.len(),
            ins.values[0].len()
        ),
        ("network", InsertEntityType::Node, 1, 3)
    );
    assert_eq!(ins.columns, vec!["label", "node_type", "ip"]);

    let ins = parse_insert(
        "INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 1, 2, 0.5)",
    );
    assert_eq!(
        (ins.table.as_str(), ins.entity_type, ins.columns.len()),
        ("network", InsertEntityType::Edge, 4)
    );
    for (col, exp) in ins.columns.iter().zip(["label", "from", "to", "weight"]) {
        assert!(col.eq_ignore_ascii_case(exp), "{col} != {exp}");
    }

    let ins = parse_insert(
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([0.1, 0.2, 0.3], 'hello world')",
    );
    assert_eq!(
        (ins.table.as_str(), ins.entity_type, ins.values.len()),
        ("embeddings", InsertEntityType::Vector, 1)
    );
    assert_eq!(ins.columns, vec!["dense", "content"]);
    assert_eq!(
        ins.values[0][0],
        Value::Array(vec![
            Value::Float(0.1),
            Value::Float(0.2),
            Value::Float(0.3)
        ])
    );

    let ins = parse_insert(r#"INSERT INTO docs DOCUMENT VALUES ({"name":"test","value":42})"#);
    assert_eq!(
        (ins.table.as_str(), ins.entity_type),
        ("docs", InsertEntityType::Document)
    );
    assert_eq!(ins.columns, vec!["body"]);

    let ins = parse_insert("INSERT INTO cache KV (key, value) VALUES ('session:123', 'token-abc')");
    assert_eq!(
        (ins.table.as_str(), ins.entity_type, ins.columns.len()),
        ("cache", InsertEntityType::Kv, 2)
    );
    assert!(
        ins.columns[0].eq_ignore_ascii_case("key") && ins.columns[1].eq_ignore_ascii_case("value")
    );

    let ins = parse_insert("INSERT INTO emb VECTOR (dense) VALUES ([1, 2, 3])");
    assert_eq!(
        ins.values[0][0],
        Value::Array(vec![
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(3)
        ])
    );
}

#[test]
fn test_parse_graph_commands() {
    assert_ast!("GRAPH NEIGHBORHOOD 'node_1'", QueryExpr::GraphCommand(GraphCommand::Neighborhood { source, depth: 3, direction, edge_labels: None }) if source == "node_1" && direction == "outgoing");
    assert_ast!("GRAPH NEIGHBORHOOD 'node_a' DEPTH 5 DIRECTION both", QueryExpr::GraphCommand(GraphCommand::Neighborhood { source, depth: 5, direction, edge_labels: None }) if source == "node_a" && direction.eq_ignore_ascii_case("both"));
    assert_ast!("GRAPH NEIGHBORHOOD 'node_a' DEPTH 5 EDGES IN ('EATS', 'KILLS')", QueryExpr::GraphCommand(GraphCommand::Neighborhood { source, depth: 5, direction, edge_labels: Some(l) }) if source == "node_a" && direction == "outgoing" && l == vec!["EATS", "KILLS"]);

    for (sql, src, dst, algo) in [
        (
            "GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM dijkstra",
            "a",
            "b",
            "dijkstra",
        ),
        (
            "GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM astar",
            "a",
            "b",
            "astar",
        ),
        (
            "GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM bellman_ford",
            "a",
            "b",
            "bellman_ford",
        ),
        (
            "GRAPH SHORTEST_PATH FROM 'alice' TO 'charlie' ALGORITHM dijkstra",
            "alice",
            "charlie",
            "dijkstra",
        ),
    ] {
        assert_ast!(sql, QueryExpr::GraphCommand(GraphCommand::ShortestPath { source, target, algorithm, direction, .. }) if source == src && target == dst && algorithm == algo && direction == "outgoing");
    }

    assert_ast!("GRAPH TRAVERSE 'root' STRATEGY dfs DEPTH 10 DIRECTION incoming", QueryExpr::GraphCommand(GraphCommand::Traverse { source, strategy, depth: 10, direction, edge_labels: None }) if source == "root" && strategy == "dfs" && direction.eq_ignore_ascii_case("incoming"));
    assert_ast!("GRAPH TRAVERSE FROM 'alice' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 3", QueryExpr::GraphCommand(GraphCommand::Traverse { source, strategy, depth: 3, direction, edge_labels: None }) if source == "alice" && strategy == "bfs" && direction.eq_ignore_ascii_case("outgoing"));
    assert_ast!("GRAPH TRAVERSE FROM 'alice' EDGES IN ('EATS') STRATEGY bfs MAX_DEPTH 3", QueryExpr::GraphCommand(GraphCommand::Traverse { source, strategy, depth: 3, direction, edge_labels: Some(l) }) if source == "alice" && strategy == "bfs" && direction == "outgoing" && l == vec!["EATS"]);

    for (sql, exp_algo, exp_limit) in [
        ("GRAPH CENTRALITY ALGORITHM pagerank", "pagerank", None),
        ("GRAPH CENTRALITY", "degree", None),
        ("GRAPH CENTRALITY LIMIT 10", "degree", Some(10)),
        (
            "GRAPH CENTRALITY ALGORITHM pagerank LIMIT 5",
            "pagerank",
            Some(5),
        ),
        ("GRAPH CENTRALITY LIMIT 0", "degree", Some(0)),
    ] {
        assert_ast!(sql, QueryExpr::GraphCommand(GraphCommand::Centrality { algorithm, limit, .. }) if algorithm == exp_algo && limit == exp_limit);
    }
    expect_err_contains("GRAPH CENTRALITY LIMIT -1", "expected: integer");

    assert_ast!("GRAPH COMMUNITY ALGORITHM louvain MAX_ITERATIONS 50", QueryExpr::GraphCommand(GraphCommand::Community { algorithm, max_iterations: 50, .. }) if algorithm == "louvain");
    assert_ast!("GRAPH COMPONENTS MODE strong", QueryExpr::GraphCommand(GraphCommand::Components { mode, limit: None, .. }) if mode == "strong");
    assert_ast!(
        "GRAPH CYCLES MAX_LENGTH 5",
        QueryExpr::GraphCommand(GraphCommand::Cycles { max_length: 5 })
    );
    assert_ast!(
        "GRAPH CLUSTERING",
        QueryExpr::GraphCommand(GraphCommand::Clustering)
    );
    assert_ast!(
        "GRAPH TOPOLOGICAL_SORT",
        QueryExpr::GraphCommand(GraphCommand::TopologicalSort)
    );
    assert_ast!(
        "GRAPH PROPERTIES",
        QueryExpr::GraphCommand(GraphCommand::Properties { source: None })
    );
    assert_ast!("GRAPH PROPERTIES 'cinderella'", QueryExpr::GraphCommand(GraphCommand::Properties { source: Some(s) }) if s == "cinderella");
    assert_ast!("GRAPH PROPERTIES '177'", QueryExpr::GraphCommand(GraphCommand::Properties { source: Some(s) }) if s == "177");
}

#[test]
fn test_parse_search_commands_and_group_by() {
    assert_ast!("SEARCH SIMILAR [0.1, 0.2, 0.3] COLLECTION embeddings LIMIT 5 MIN_SCORE 0.8", QueryExpr::SearchCommand(SearchCommand::Similar { vector, collection, limit: 5, min_score, .. }) if vector.len() == 3 && (vector[0] - 0.1).abs() < 0.01 && collection == "embeddings" && (min_score - 0.8).abs() < 0.01);
    assert_ast!("SEARCH SIMILAR [1, 2, 3] COLLECTION vecs", QueryExpr::SearchCommand(SearchCommand::Similar { limit: 10, min_score, .. }) if min_score.abs() < 0.01);
    assert_ast!("SEARCH TEXT 'find all vulnerabilities' COLLECTION hosts LIMIT 20 FUZZY", QueryExpr::SearchCommand(SearchCommand::Text { query, collection: Some(c), limit: 20, fuzzy: true, .. }) if query == "find all vulnerabilities" && c == "hosts");
    assert_ast!("SEARCH TEXT 'hello world'", QueryExpr::SearchCommand(SearchCommand::Text { query, collection: None, limit: 10, fuzzy: false, .. }) if query == "hello world");
    assert_ast!("SEARCH HYBRID SIMILAR [0.1, 0.2] TEXT 'query string' COLLECTION data LIMIT 15", QueryExpr::SearchCommand(SearchCommand::Hybrid { vector: Some(v), query: Some(q), collection, limit: 15, .. }) if v.len() == 2 && q == "query string" && collection == "data");
    assert_ast!("SEARCH HYBRID TEXT 'query' COLLECTION data", QueryExpr::SearchCommand(SearchCommand::Hybrid { vector: None, query: Some(q), .. }) if q == "query");
    assert_ast!(
        "SEARCH HYBRID SIMILAR [1, 2, 3] COLLECTION data",
        QueryExpr::SearchCommand(SearchCommand::Hybrid {
            vector: Some(_),
            query: None,
            ..
        })
    );
    assert_errs(&["SEARCH HYBRID COLLECTION data"]);

    assert_ast!("SEARCH MULTIMODAL 'CPF: 000.000.000-00' COLLECTION people LIMIT 20", QueryExpr::SearchCommand(SearchCommand::Multimodal { query, collection: Some(c), limit: 20, .. }) if query == "CPF: 000.000.000-00" && c == "people");
    assert_ast!("SEARCH MULTIMODAL 'user:123'", QueryExpr::SearchCommand(SearchCommand::Multimodal { query, collection: None, limit: 25, .. }) if query == "user:123");
    assert_ast!("SEARCH INDEX cpf VALUE '000.000.000-00'", QueryExpr::SearchCommand(SearchCommand::Index { index, value, collection: None, limit: 25, exact: true, .. }) if index == "cpf" && value == "000.000.000-00");
    assert_ast!("SEARCH INDEX cpf VALUE '000.000.000-00' COLLECTION people LIMIT 20 FUZZY", QueryExpr::SearchCommand(SearchCommand::Index { index, value, collection: Some(c), limit: 20, exact: false, .. }) if index == "cpf" && value == "000.000.000-00" && c == "people");
    assert_ast!("SEARCH CONTEXT '000.000.000-00'", QueryExpr::SearchCommand(SearchCommand::Context { query, field: None, collection: None, limit: 25, depth: 1, .. }) if query == "000.000.000-00");
    assert_ast!("SEARCH CONTEXT '000.000.000-00' FIELD cpf COLLECTION customers LIMIT 50 DEPTH 2", QueryExpr::SearchCommand(SearchCommand::Context { query, field: Some(f), collection: Some(c), limit: 50, depth: 2, .. }) if query == "000.000.000-00" && f == "cpf" && c == "customers");
    assert_ast!("SEARCH SPATIAL RADIUS 48.8566 2.3522 10.0 COLLECTION sites COLUMN location LIMIT 50", QueryExpr::SearchCommand(SearchCommand::SpatialRadius { center_lat, center_lon, radius_km, collection, limit: 50, .. }) if (center_lat - 48.8566).abs() < 0.001 && (center_lon - 2.3522).abs() < 0.001 && (radius_km - 10.0).abs() < 0.001 && collection == "sites");

    // GROUP BY + keyword field ref
    let tq = parse_table("SELECT status FROM users GROUP BY status");
    assert_eq!((tq.table.as_str(), tq.having.is_none()), ("users", true));
    assert_eq!(tq.group_by, vec!["status"]);

    let tq = parse_table("SELECT dept, role FROM employees GROUP BY dept, role");
    assert_eq!(tq.table, "employees");
    assert_eq!(tq.group_by, vec!["dept", "role"]);

    let tq = parse_table("SELECT dept FROM employees GROUP BY dept HAVING dept > 5 ORDER BY dept");
    assert_eq!(
        (
            tq.table.as_str(),
            tq.having.is_some(),
            !tq.order_by.is_empty()
        ),
        ("employees", true, true)
    );
    assert_eq!(tq.group_by, vec!["dept"]);

    let tq = parse_table("SELECT * FROM logs GROUP BY level LIMIT 10");
    assert_eq!((tq.table.as_str(), tq.limit), ("logs", Some(10)));
    assert_eq!(tq.group_by, vec!["level"]);

    let tq = parse_table("SELECT time_bucket(5m) AS bucket, avg(value) AS avg_value FROM cpu_metrics GROUP BY time_bucket(5m)");
    assert_eq!((tq.table.as_str(), tq.columns.len()), ("cpu_metrics", 2));
    assert_eq!(tq.group_by, vec!["TIME_BUCKET(5m)"]);
    assert_eq!(
        tq.columns[0],
        Projection::Function(
            "TIME_BUCKET:bucket".into(),
            vec![Projection::Column("LIT:5m".into())]
        )
    );
    let Projection::Function(name, args) = &tq.columns[1] else {
        panic!("Expected AVG function")
    };
    assert_eq!((name.as_str(), args.len()), ("AVG:avg_value", 1));
    assert!(
        matches!(&args[0], Projection::Column(c) if c == "value")
            || matches!(&args[0], Projection::Field(FieldRef::TableColumn { column, .. }, _) if column == "value")
    );

    let tq = parse_table("SELECT metric FROM cpu_metrics WHERE metric = 'cpu.usage'");
    assert_eq!(tq.table, "cpu_metrics");
    assert!(
        matches!(tq.filter, Some(Filter::Compare { field: FieldRef::TableColumn { table, column }, .. }) if table.is_empty() && column == "metric")
    );
}

#[test]
fn test_parse_ttl_metadata_expand_inline_json_and_timeseries() {
    let iq = parse_insert("INSERT INTO sessions (token) VALUES ('abc') WITH TTL 60 s");
    assert_eq!(
        (iq.table.as_str(), iq.ttl_ms, iq.with_metadata.is_empty()),
        ("sessions", Some(60_000), true)
    );
    assert_eq!(
        parse_insert("INSERT INTO cache (key, value) VALUES ('k', 'v') WITH TTL 24 h").ttl_ms,
        Some(24 * 3_600_000)
    );

    let iq = parse_insert(
        "INSERT INTO events (name) VALUES ('login') WITH METADATA (priority = 'high', level = 3)",
    );
    assert_eq!(
        (
            iq.table.as_str(),
            iq.with_metadata.len(),
            iq.with_metadata[0].0.as_str(),
            iq.with_metadata[1].0.as_str()
        ),
        ("events", 2, "priority", "level")
    );

    let iq = parse_insert(
        "INSERT INTO sessions (token) VALUES ('abc') WITH TTL 1 h WITH METADATA (source = 'web')",
    );
    assert_eq!(
        (
            iq.ttl_ms,
            iq.with_metadata.len(),
            iq.with_metadata[0].0.as_str()
        ),
        (Some(3_600_000), 1, "source")
    );

    let iq =
        parse_insert("INSERT INTO events (name) VALUES ('launch') WITH EXPIRES AT 1735689600000");
    assert_eq!((iq.expires_at_ms, iq.ttl_ms), (Some(1735689600000), None));

    let uq = parse_update("UPDATE sessions SET active = true WHERE id = 1 WITH TTL 2 h");
    assert_eq!(
        (uq.table.as_str(), uq.ttl_ms, uq.filter.is_some()),
        ("sessions", Some(7_200_000), true)
    );
    let uq =
        parse_update("UPDATE users SET name = 'Alice' WHERE id = 1 WITH METADATA (role = 'admin')");
    assert_eq!(
        (uq.with_metadata.len(), uq.with_metadata[0].0.as_str()),
        (1, "role")
    );
    assert_eq!(
        parse_update("UPDATE cache SET value = 'x' WHERE name = 'k' WITH EXPIRES AT 1735689600000")
            .expires_at_ms,
        Some(1735689600000)
    );

    // WITH EXPAND
    let e = parse_table("SELECT * FROM customers WHERE cpf = '081' WITH EXPAND GRAPH DEPTH 2")
        .expand
        .unwrap();
    assert_eq!((e.graph, e.graph_depth), (true, 2));
    let e = parse_table("SELECT * FROM ANY WHERE name = 'Alice' WITH EXPAND CROSS_REFS")
        .expand
        .unwrap();
    assert_eq!((e.cross_refs, e.graph), (true, false));
    let e = parse_table("SELECT * FROM hosts WITH EXPAND ALL")
        .expand
        .unwrap();
    assert_eq!((e.graph, e.cross_refs), (true, true));

    // CREATE TABLE WITH CONTEXT INDEX
    let ct = parse_create_table("CREATE TABLE customers (name TEXT, cpf TEXT, email TEXT) WITH CONTEXT INDEX ON (cpf, email)");
    assert_eq!(ct.name, "customers");
    assert_eq!(ct.context_index_fields, vec!["cpf", "email"]);
    let ct = parse_create_table(
        "CREATE TABLE sessions (token TEXT) WITH TTL 24 h WITH CONTEXT INDEX ON (token)",
    );
    assert_eq!(ct.default_ttl_ms, Some(86_400_000));
    assert_eq!(ct.context_index_fields, vec!["token"]);

    // Inline JSON object inserts
    let iq = parse_insert("INSERT INTO logs (data) VALUES ({level: 'info', msg: 'hello'})");
    assert_eq!((iq.table.as_str(), iq.values.len()), ("logs", 1));
    let j = parse_json_value(&iq.values[0][0]);
    assert_eq!(
        (
            j.get("level").and_then(|v| v.as_str()),
            j.get("msg").and_then(|v| v.as_str())
        ),
        (Some("info"), Some("hello"))
    );

    let j = parse_json_value(
        &parse_insert(
            "INSERT INTO events (payload) VALUES ({type: 'click', meta: {x: 100, y: 200}})",
        )
        .values[0][0],
    );
    let meta = j.get("meta").unwrap();
    assert_eq!(
        (
            j.get("type").and_then(|v| v.as_str()),
            meta.get("x").and_then(|v| v.as_f64()),
            meta.get("y").and_then(|v| v.as_f64())
        ),
        (Some("click"), Some(100.0), Some(200.0))
    );

    let j = parse_json_value(
        &parse_insert(r#"INSERT INTO logs (data) VALUES ({"host": "srv1", "port": 8080})"#).values
            [0][0],
    );
    assert_eq!(
        (
            j.get("host").and_then(|v| v.as_str()),
            j.get("port").and_then(|v| v.as_f64())
        ),
        (Some("srv1"), Some(8080.0))
    );

    // TIMESERIES, DOWNSAMPLE, HYPERTABLE, SESSIONIZE DDL
    let ts = parse_ts("CREATE TIMESERIES cpu_metrics RETENTION 90 d");
    assert_eq!(
        (
            ts.name.as_str(),
            ts.retention_ms,
            ts.downsample_policies.is_empty()
        ),
        ("cpu_metrics", Some(90 * 86_400_000), true)
    );

    let ts =
        parse_ts("CREATE TIMESERIES cpu_metrics RETENTION 90 d DOWNSAMPLE 1h:5m:avg, 1d:1h:max");
    assert_eq!(ts.downsample_policies, vec!["1h:5m:avg", "1d:1h:max"]);

    let ts = parse_ts("CREATE TIMESERIES IF NOT EXISTS metrics CHUNK_SIZE 2048 RETENTION 5 min");
    assert_eq!(
        (
            ts.name.as_str(),
            ts.if_not_exists,
            ts.chunk_size,
            ts.retention_ms
        ),
        ("metrics", true, Some(2048), Some(5 * 60_000))
    );

    let ts = parse_ts("CREATE TIMESERIES metrics DOWNSAMPLE 1.5h:raw, 10m:1m:sum");
    assert_eq!(ts.downsample_policies, vec!["1.5h:raw:avg", "10m:1m:sum"]);

    let ts = parse_ts(
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '2h' RETENTION 7 day",
    );
    let ht = ts.hypertable.expect("hypertable");
    assert_eq!(
        (
            ht.time_column.as_str(),
            ht.chunk_interval_ns,
            ht.default_ttl_ns,
            ts.retention_ms
        ),
        (
            "ts",
            86_400_000_000_000,
            Some(7_200_000_000_000),
            Some(7 * 86_400_000)
        )
    );
    assert_ast!("DROP HYPERTABLE IF EXISTS metrics", QueryExpr::DropTimeSeries(ts) if ts.name == "metrics" && ts.if_exists);

    let ts = parse_ts(
        "CREATE TIMESERIES events RETENTION 7 d WITH SESSION_KEY user_id SESSION_GAP 30 m",
    );
    assert_eq!(
        (
            ts.session_key.as_deref(),
            ts.session_gap_ms,
            ts.retention_ms
        ),
        (Some("user_id"), Some(30 * 60_000), Some(7 * 86_400_000))
    );
    let ts = parse_ts("CREATE TIMESERIES events RETENTION 7 d");
    assert_eq!((ts.session_key.as_deref(), ts.session_gap_ms), (None, None));
    let ts =
        parse_ts("CREATE TIMESERIES events WITH SESSION_KEY uid SESSION_GAP 15 s RETENTION 1 d");
    assert_eq!(
        (
            ts.session_key.as_deref(),
            ts.session_gap_ms,
            ts.retention_ms
        ),
        (Some("uid"), Some(15_000), Some(86_400_000))
    );

    assert_errs(&[
        "CREATE TIMESERIES metrics RETENTION 1 fortnights",
        "CREATE TIMESERIES metrics RETENTION 1 MAX",
        "CREATE TIMESERIES metrics RETENTION 1 AVG",
        "CREATE TIMESERIES metrics DOWNSAMPLE raw:",
        "CREATE HYPERTABLE metrics CHUNK_INTERVAL '1d'",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 42",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 'nope'",
        "CREATE TIMESERIES events WITH SESSION_KEY SESSION_GAP 30 m",
        "CREATE TIMESERIES events WITH SESSION_KEY user_id",
        "CREATE TIMESERIES events WITH SESSION_KEY user_id RETENTION 1 d",
        "CREATE TIMESERIES events WITH RETENTION 1 d",
        "CREATE TABLE events (id INTEGER) WITH SESSION_KEY user_id SESSION_GAP 30 m",
        "CREATE QUEUE jobs WITH SESSION_KEY user_id SESSION_GAP 30 m",
        "CREATE COLLECTION rooms KIND blockchain WITH SESSION_KEY user_id SESSION_GAP 30 m",
    ]);
}

#[test]
fn test_parse_queue_tree_index_and_hll_commands() {
    let q = parse_as!("CREATE QUEUE tasks MAX_SIZE 1000 PRIORITY", QueryExpr::CreateQueue(q) => q);
    assert_eq!(
        (
            q.name.as_str(),
            q.mode,
            q.max_size,
            q.priority,
            q.max_attempts,
            q.dlq.as_deref()
        ),
        ("tasks", QueueMode::Work, Some(1000), true, 3, None)
    );

    for (sql, name, mode) in [
        (
            "CREATE QUEUE fanout_tasks FANOUT",
            "fanout_tasks",
            QueueMode::Fanout,
        ),
        (
            "CREATE QUEUE work_tasks WORK",
            "work_tasks",
            QueueMode::Work,
        ),
        (
            "CREATE QUEUE standard_tasks STANDARD",
            "standard_tasks",
            QueueMode::Work,
        ),
        (
            "CREATE QUEUE fifo_tasks FIFO",
            "fifo_tasks",
            QueueMode::Work,
        ),
    ] {
        assert_ast!(sql, QueryExpr::CreateQueue(q) if q.name == name && q.mode == mode);
    }
    for (sql, name, mode) in [
        (
            "ALTER QUEUE fanout_tasks SET MODE FANOUT",
            "fanout_tasks",
            QueueMode::Fanout,
        ),
        (
            "ALTER QUEUE standard_tasks SET MODE STANDARD",
            "standard_tasks",
            QueueMode::Work,
        ),
        (
            "ALTER QUEUE fifo_tasks SET MODE FIFO",
            "fifo_tasks",
            QueueMode::Work,
        ),
    ] {
        assert_ast!(sql, QueryExpr::AlterQueue(q) if q.name == name && q.mode == Some(mode));
    }

    assert_ast!("CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 5", QueryExpr::CreateQueue(q) if q.name == "tasks" && q.dlq.as_deref() == Some("failed_tasks") && q.max_attempts == 5);
    expect_err_contains(
        "CREATE QUEUE tasks WITH EVENTS",
        "queues cannot have event subscriptions",
    );
    assert_ast!("CREATE QUEUE IF NOT EXISTS tasks WITH TTL 2.5 s", QueryExpr::CreateQueue(q) if q.name == "tasks" && q.if_not_exists && q.ttl_ms == Some(2_500));

    for (sql, expected_ttl_ms) in [
        ("CREATE QUEUE q_ms WITH TTL 10 ms", 10),
        ("CREATE QUEUE q_min WITH TTL 2 mins", 120_000),
        ("CREATE QUEUE q_hr WITH TTL 3 hrs", 10_800_000),
        ("CREATE QUEUE q_day WITH TTL 1 day", 86_400_000),
        ("CREATE QUEUE q_default WITH TTL 4", 4_000),
    ] {
        assert_ast!(sql, QueryExpr::CreateQueue(q) if q.ttl_ms == Some(expected_ttl_ms));
    }
    assert_ast!("CREATE QUEUE retries MAXATTEMPTS 0 MAXSIZE 10", QueryExpr::CreateQueue(q) if q.max_attempts == 1 && q.max_size == Some(10));

    // Queue control / group / read / wait / ack / nack / push / pop / pending / claim
    assert_ast!("QUEUE PEEK tasks 5", QueryExpr::QueueCommand(QueueCommand::Peek { queue, count: 5 }) if queue == "tasks");
    assert_ast!("QUEUE PEEK tasks COUNT 5", QueryExpr::QueueCommand(QueueCommand::Peek { queue, count: 5 }) if queue == "tasks");
    assert_ast!("QUEUE PEEK tasks", QueryExpr::QueueCommand(QueueCommand::Peek { queue, count: 1 }) if queue == "tasks");
    assert_ast!("QUEUE LEN tasks", QueryExpr::QueueCommand(QueueCommand::Len { queue }) if queue == "tasks");
    assert_ast!("QUEUE PURGE tasks", QueryExpr::QueueCommand(QueueCommand::Purge { queue }) if queue == "tasks");
    assert_ast!("QUEUE MOVE FROM failed_jobs TO jobs WHERE attempts >= 3 LIMIT 100", QueryExpr::QueueCommand(QueueCommand::Move { source, destination, limit: 100, filter: Some(_) }) if source == "failed_jobs" && destination == "jobs");
    assert_ast!("QUEUE MOVE FROM failed_jobs TO jobs", QueryExpr::QueueCommand(QueueCommand::Move { source, destination, limit: 1, filter: None }) if source == "failed_jobs" && destination == "jobs");
    expect_err_contains(
        "QUEUE MOVE FROM failed_jobs TO jobs WHERE attempts >= 3",
        "LIMIT",
    );

    let qs = parse_as!("SELECT id, payload, attempts, last_error, enqueued_at FROM QUEUE failed_jobs WHERE attempts >= 3 LIMIT 50", QueryExpr::QueueSelect(q) => q);
    assert_eq!(
        (qs.queue.as_str(), qs.filter.is_some(), qs.limit),
        ("failed_jobs", true, Some(50))
    );
    assert_eq!(
        qs.columns,
        vec!["id", "payload", "attempts", "last_error", "enqueued_at"]
    );

    assert_ast!("QUEUE GROUP CREATE tasks workers", QueryExpr::QueueCommand(QueueCommand::GroupCreate { queue, group }) if queue == "tasks" && group == "workers");
    assert_ast!("QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 10", QueryExpr::QueueCommand(QueueCommand::GroupRead { queue, group: Some(g), consumer, count: 10, wait_ms: None }) if queue == "tasks" && g == "workers" && consumer == "worker1");
    assert_ast!("QUEUE READ tasks CONSUMER worker1 COUNT 10", QueryExpr::QueueCommand(QueueCommand::GroupRead { queue, group: None, consumer, count: 10, wait_ms: None }) if queue == "tasks" && consumer == "worker1");
    assert_ast!("QUEUE READ tasks GROUP workers CONSUMER worker1 WAIT 5s", QueryExpr::QueueCommand(QueueCommand::GroupRead { queue, group: Some(g), consumer, count: 1, wait_ms: Some(5000) }) if queue == "tasks" && g == "workers" && consumer == "worker1");
    assert_ast!("QUEUE READ tasks GROUP workers CONSUMER worker1", QueryExpr::QueueCommand(QueueCommand::GroupRead { queue, group: Some(g), consumer, count: 1, wait_ms: None }) if queue == "tasks" && g == "workers" && consumer == "worker1");
    assert_ast!(
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 3 WAIT 250ms",
        QueryExpr::QueueCommand(QueueCommand::GroupRead {
            count: 3,
            wait_ms: Some(250),
            ..
        })
    );

    for (sql, exp_group, exp_msg, exp_did) in [
        (
            "QUEUE ACK tasks GROUP workers 'msg-1'",
            "workers",
            "msg-1",
            None,
        ),
        (
            "QUEUE ACK tasks WITH delivery_id = 'abc123'",
            "",
            "",
            Some("abc123"),
        ),
        (
            "QUEUE ACK tasks GROUP workers 'msg-1' WITH delivery_id = 'abc123'",
            "workers",
            "msg-1",
            Some("abc123"),
        ),
    ] {
        assert_ast!(sql, QueryExpr::QueueCommand(QueueCommand::Ack { queue, group, message_id, delivery_id }) if queue == "tasks" && group == exp_group && message_id == exp_msg && delivery_id.as_deref() == exp_did);
    }
    assert_ast!("QUEUE NACK tasks GROUP workers 'msg-2'", QueryExpr::QueueCommand(QueueCommand::Nack { queue, group, message_id, delivery_id: None, delay_ms: None }) if queue == "tasks" && group == "workers" && message_id == "msg-2");
    assert_ast!("QUEUE NACK tasks WITH delivery_id = 'xyz'", QueryExpr::QueueCommand(QueueCommand::Nack { queue, group, message_id, delivery_id: Some(did), delay_ms: None }) if queue == "tasks" && group.is_empty() && message_id.is_empty() && did == "xyz");

    assert_ast!("QUEUE RPUSH tasks 'right' PRIORITY 9", QueryExpr::QueueCommand(QueueCommand::Push { queue, side: QueueSide::Right, priority: Some(9), .. }) if queue == "tasks");
    assert_ast!("QUEUE POP tasks COUNT 3", QueryExpr::QueueCommand(QueueCommand::Pop { queue, side: QueueSide::Left, count: 3 }) if queue == "tasks");
    assert_ast!("DROP QUEUE tasks", QueryExpr::DropQueue(q) if q.name == "tasks" && !q.if_exists);
    assert_ast!("QUEUE PUSH tasks 'hello world'", QueryExpr::QueueCommand(QueueCommand::Push { queue, value, .. }) if queue == "tasks" && value == Value::text("hello world".to_string()));

    let val = parse_as!("QUEUE PUSH tasks {job: 'hello', retries: 3}", QueryExpr::QueueCommand(QueueCommand::Push { queue, value, .. }) => { assert_eq!(queue, "tasks"); value });
    let j = parse_json_value(&val);
    assert_eq!(
        (
            j.get("job").and_then(|v| v.as_str()),
            j.get("retries").and_then(|v| v.as_i64())
        ),
        (Some("hello"), Some(3))
    );

    assert_ast!("QUEUE POP tasks", QueryExpr::QueueCommand(QueueCommand::Pop { queue, count: 1, .. }) if queue == "tasks");
    assert_ast!(
        "QUEUE LPUSH tasks 'left'",
        QueryExpr::QueueCommand(QueueCommand::Push {
            side: QueueSide::Left,
            ..
        })
    );
    assert_ast!(
        "QUEUE RPUSH tasks 'right'",
        QueryExpr::QueueCommand(QueueCommand::Push {
            side: QueueSide::Right,
            ..
        })
    );
    assert_ast!(
        "QUEUE LPOP tasks",
        QueryExpr::QueueCommand(QueueCommand::Pop {
            side: QueueSide::Left,
            ..
        })
    );
    assert_ast!(
        "QUEUE RPOP tasks",
        QueryExpr::QueueCommand(QueueCommand::Pop {
            side: QueueSide::Right,
            ..
        })
    );
    assert_ast!("QUEUE PENDING tasks GROUP workers", QueryExpr::QueueCommand(QueueCommand::Pending { queue, group }) if queue == "tasks" && group == "workers");
    assert_ast!("QUEUE CLAIM tasks GROUP workers CONSUMER worker2 MIN_IDLE 60000", QueryExpr::QueueCommand(QueueCommand::Claim { queue, group, consumer, min_idle_ms: 60000 }) if queue == "tasks" && group == "workers" && consumer == "worker2");

    assert_errs(&[
        "CREATE QUEUE q WITH TTL 5 fortnights",
        "QUEUE READ tasks workers CONSUMER worker1",
        "QUEUE CLAIM tasks GROUP workers CONSUMER worker1",
        "QUEUE CLAIM tasks GROUP workers MIN_IDLE 1",
        "QUEUE ACK tasks GROUP workers",
        "QUEUE UNKNOWN tasks",
        "QUEUE READ tasks GROUP workers CONSUMER worker1 WAIT",
        "QUEUE POP tasks WAIT 5s",
        "QUEUE PEEK tasks WAIT 5s",
        "QUEUE POP tasks COUNT 2 WAIT 5s",
        "QUEUE PEEK tasks COUNT 2 WAIT 5s",
        "QUEUE ACK tasks",
        "QUEUE NACK tasks",
        "QUEUE ACK tasks WITH wrong = 'x'",
    ]);

    // TREE, INDEX, HLL
    let tree = parse_as!("CREATE TREE org IN forest ROOT LABEL company TYPE root PROPERTIES {name: 'Acme'} MAX_CHILDREN 3", QueryExpr::CreateTree(t) => t);
    assert_eq!(
        (
            tree.name.as_str(),
            tree.collection.as_str(),
            tree.root.label.as_str(),
            tree.root.node_type.as_deref(),
            tree.default_max_children,
            tree.root.properties.len(),
            tree.root.properties[0].0.as_str()
        ),
        ("org", "forest", "company", Some("root"), 3, 1, "name")
    );

    let (col, tn, pid, node, pos) = parse_as!(
        "TREE INSERT INTO forest.org PARENT 42 LABEL team TYPE branch PROPERTIES {name: 'A'} METADATA {owner: 'ops'} MAX_CHILDREN 5 POSITION FIRST",
        QueryExpr::TreeCommand(TreeCommand::Insert { collection, tree_name, parent_id, node, position }) => (collection, tree_name, parent_id, node, position)
    );
    assert_eq!(
        (
            col.as_str(),
            tn.as_str(),
            pid,
            node.label.as_str(),
            node.node_type.as_deref(),
            node.max_children,
            node.properties.len(),
            node.metadata.len(),
            pos
        ),
        (
            "forest",
            "org",
            42,
            "team",
            Some("branch"),
            Some(5),
            1,
            1,
            TreePosition::First
        )
    );
    assert_ast!("TREE REBALANCE forest.org DRY RUN", QueryExpr::TreeCommand(TreeCommand::Rebalance { collection, tree_name, dry_run: true }) if collection == "forest" && tree_name == "org");

    let ci = parse_as!("CREATE INDEX idx_email ON users (email) USING HASH", QueryExpr::CreateIndex(ci) => ci);
    assert_eq!(
        (ci.name.as_str(), ci.table.as_str(), ci.method, ci.unique),
        ("idx_email", "users", IndexMethod::Hash, false)
    );
    assert_eq!(ci.columns, vec!["email"]);
    assert_ast!("CREATE UNIQUE INDEX idx_pk ON orders (id) USING HASH", QueryExpr::CreateIndex(ci) if ci.unique && ci.method == IndexMethod::Hash);

    assert_ast!(
        "CREATE HLL visitors",
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateHll { .. })
    );
    assert_ast!("HLL ADD visitors 'user1' 'user2'", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllAdd { name, elements }) if name == "visitors" && elements == vec!["user1", "user2"]);
    assert_ast!(
        "HLL COUNT visitors",
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllCount { .. })
    );
}

#[test]
fn test_parse_auth_iam_and_migration_forms() {
    let cu = parse_as!("CREATE USER tenant1.alice WITH PASSWORD 'pw' ROLE write", QueryExpr::CreateUser(s) => s);
    assert_eq!(
        (
            cu.tenant.as_deref(),
            cu.username.as_str(),
            cu.password.as_str(),
            cu.role.as_str()
        ),
        (Some("tenant1"), "alice", "pw", "write")
    );

    let g = parse_as!("GRANT ALL PRIVILEGES ON DATABASE maindb TO PUBLIC WITH GRANT OPTION", QueryExpr::Grant(g) => g);
    assert_eq!(
        (
            g.all,
            g.object_kind,
            g.objects[0].name.as_str(),
            g.with_grant_option
        ),
        (true, GrantObjectKind::Database, "maindb", true)
    );
    assert_eq!(g.actions, vec!["ALL"]);
    assert!(matches!(g.principals[0], GrantPrincipalRef::Public));

    let g = parse_as!("GRANT SELECT, UPDATE (name, email) ON TABLE public.users TO tenant1.alice", QueryExpr::Grant(g) => g);
    assert_eq!(g.actions, vec!["SELECT", "UPDATE"]);
    assert_eq!(
        g.columns.as_deref(),
        Some(&["name".to_string(), "email".to_string()][..])
    );
    assert_eq!(
        (
            g.object_kind,
            g.objects[0].schema.as_deref(),
            g.objects[0].name.as_str()
        ),
        (GrantObjectKind::Table, Some("public"), "users")
    );
    assert!(
        matches!(&g.principals[0], GrantPrincipalRef::User { tenant: Some(t), name } if t == "tenant1" && name == "alice")
    );

    let r = parse_as!("REVOKE GRANT OPTION FOR USAGE ON SCHEMA analytics FROM analysts", QueryExpr::Revoke(r) => r);
    assert_eq!(
        (r.grant_option_for, r.object_kind),
        (true, GrantObjectKind::Schema)
    );
    assert_eq!(r.actions, vec!["USAGE"]);
    assert!(
        matches!(&r.principals[0], GrantPrincipalRef::User { tenant: None, name } if name == "analysts")
    );

    let au = parse_as!(
        "ALTER USER tenant1.alice VALID UNTIL '2030-01-01' CONNECTION LIMIT 5 DISABLE SET search_path = 'public,analytics' ADD GROUP analysts DROP GROUP temp PASSWORD 'newpw'",
        QueryExpr::AlterUser(s) => s
    );
    assert_eq!(
        (au.tenant.as_deref(), au.username.as_str()),
        (Some("tenant1"), "alice")
    );
    assert!(matches!(au.attributes[0], AlterUserAttribute::ValidUntil(ref s) if s == "2030-01-01"));
    assert!(matches!(
        au.attributes[1],
        AlterUserAttribute::ConnectionLimit(5)
    ));
    assert!(matches!(au.attributes[2], AlterUserAttribute::Disable));
    assert!(
        matches!(au.attributes[3], AlterUserAttribute::SetSearchPath(ref s) if s == "public,analytics")
    );
    assert!(matches!(au.attributes[4], AlterUserAttribute::AddGroup(ref g) if g == "analysts"));
    assert!(matches!(au.attributes[5], AlterUserAttribute::DropGroup(ref g) if g == "temp"));
    assert!(matches!(au.attributes[6], AlterUserAttribute::Password(ref p) if p == "newpw"));

    let g = parse_as!(
        "GRANT INSERT, DELETE, TRUNCATE, REFERENCES, EXECUTE ON FUNCTION public.recalc TO GROUP analysts, bob",
        QueryExpr::Grant(g) => g
    );
    assert_eq!(
        g.actions,
        vec!["INSERT", "DELETE", "TRUNCATE", "REFERENCES", "EXECUTE"]
    );
    assert_eq!(
        (g.object_kind, g.objects[0].schema.as_deref()),
        (GrantObjectKind::Function, Some("public"))
    );
    assert!(matches!(&g.principals[0], GrantPrincipalRef::Group(group) if group == "analysts"));
    assert!(
        matches!(&g.principals[1], GrantPrincipalRef::User { tenant: None, name } if name == "bob")
    );

    let r = parse_as!("REVOKE ALL ON public.users, audit.events FROM GROUP analysts", QueryExpr::Revoke(r) => r);
    assert_eq!(
        (r.all, r.object_kind, r.objects.len()),
        (true, GrantObjectKind::Table, 2)
    );
    assert!(matches!(&r.principals[0], GrantPrincipalRef::Group(group) if group == "analysts"));

    let au = parse_as!("ALTER USER bob ENABLE SET search_path TO 'public'", QueryExpr::AlterUser(s) => s);
    assert_eq!((au.tenant.as_deref(), au.username.as_str()), (None, "bob"));
    assert!(matches!(au.attributes[0], AlterUserAttribute::Enable));
    assert!(matches!(au.attributes[1], AlterUserAttribute::SetSearchPath(ref s) if s == "public"));

    // IAM policy forms
    assert_ast!("CREATE POLICY 'readonly' AS '{\"Statement\":[]}'", QueryExpr::CreateIamPolicy { ref id, ref json } if id == "readonly" && json == "{\"Statement\":[]}");
    assert_ast!("DROP POLICY 'readonly'", QueryExpr::DropIamPolicy { ref id } if id == "readonly");
    assert_ast!("ATTACH POLICY 'readonly' TO USER tenant1.alice", QueryExpr::AttachPolicy { ref policy_id, principal: PolicyPrincipalRef::User(ref u) } if policy_id == "readonly" && u.tenant.as_deref() == Some("tenant1") && u.username == "alice");
    assert_ast!("DETACH POLICY 'readonly' FROM GROUP analysts", QueryExpr::DetachPolicy { ref policy_id, principal: PolicyPrincipalRef::Group(ref g) } if policy_id == "readonly" && g == "analysts");
    assert_ast!("SHOW POLICIES FOR GROUP analysts", QueryExpr::ShowPolicies { filter: Some(PolicyPrincipalRef::Group(ref g)) } if g == "analysts");
    assert_ast!("SHOW EFFECTIVE PERMISSIONS FOR tenant1.alice ON table:public.orders", QueryExpr::ShowEffectivePermissions { ref user, resource: Some(ref r) } if user.tenant.as_deref() == Some("tenant1") && user.username == "alice" && r.kind == "table" && r.name == "public.orders");
    assert_ast!("SIMULATE tenant1.alice ACTION SELECT ON 'table:public.orders'", QueryExpr::SimulatePolicy { ref user, ref action, ref resource } if user.tenant.as_deref() == Some("tenant1") && user.username == "alice" && action == "select" && resource.kind == "table" && resource.name == "public.orders");
    assert_ast!("SHOW POLICIES", QueryExpr::Table(ref tq) if tq.table == "red.policies");
    assert_ast!("SHOW POLICIES FOR USER alice", QueryExpr::ShowPolicies { filter: Some(PolicyPrincipalRef::User(ref u)) } if u.tenant.is_none() && u.username == "alice");
    assert_ast!("SHOW EFFECTIVE PERMISSIONS FOR alice", QueryExpr::ShowEffectivePermissions { ref user, resource: None } if user.tenant.is_none() && user.username == "alice");
    assert_ast!("SIMULATE alice ACTION 'iam:PassRole' ON TABLE:public.orders", QueryExpr::SimulatePolicy { ref user, ref action, ref resource } if user.tenant.is_none() && user.username == "alice" && action == "iam:PassRole" && resource.kind == "table" && resource.name == "public.orders");

    assert_errs(&[
        "ATTACH ROLE 'readonly' TO USER alice",
        "DETACH POLICY 'readonly' TO USER alice",
        "SHOW EFFECTIVE ACTIONS FOR alice",
        "SIMULATE alice ON SELECT ON table:public.orders",
        "SIMULATE alice ACTION SELECT ON 'missing-colon'",
        "GRANT UNKNOWN ON TABLE users TO alice",
        "GRANT SELECT users TO alice",
        "GRANT SELECT ON TABLE users TO GROUP",
        "GRANT SELECT ON TABLE users TO alice WITH OPTION",
        "GRANT SELECT ON TABLE users TO alice WITH GRANT",
        "REVOKE GRANT SELECT ON TABLE users FROM alice",
        "REVOKE GRANT OPTION SELECT ON TABLE users FROM alice",
        "ALTER USER alice",
        "ALTER USER alice VALID '2030-01-01'",
        "ALTER USER alice CONNECTION 5",
        "ALTER USER alice SET timezone = 'UTC'",
        "ALTER USER alice SET search_path 'public'",
        "ALTER USER alice ADD ROLE analysts",
        "ALTER USER alice DROP ROLE analysts",
        "ATTACH POLICY 'readonly' TO ROLE analysts",
        "SIMULATE alice ACTION SELECT ON table public.orders",
        "SIMULATE alice ACTION 42 ON table:public.orders",
    ]);

    // Migration forms
    let m = parse_as!(
        "CREATE MIGRATION m2 DEPENDS ON m0, m1 BATCH 500 ROWS NO ROLLBACK AS CREATE TABLE accounts (id INTEGER)",
        QueryExpr::CreateMigration(m) => m
    );
    assert_eq!(
        (
            m.name.as_str(),
            m.batch_size,
            m.no_rollback,
            m.body.as_str()
        ),
        (
            "m2",
            Some(500),
            true,
            "CREATE TABLE accounts ( id INTEGER )"
        )
    );
    assert_eq!(m.depends_on, vec!["m0", "m1"]);

    assert_ast!("APPLY MIGRATION * FOR TENANT tenant1", QueryExpr::ApplyMigration(a) if matches!(a.target, ApplyMigrationTarget::All) && a.for_tenant.as_deref() == Some("tenant1"));
    assert_ast!("ROLLBACK MIGRATION m2", QueryExpr::RollbackMigration(r) if r.name == "m2");
    assert_ast!("EXPLAIN MIGRATION m2", QueryExpr::ExplainMigration(e) if e.name == "m2");
    assert_ast!("EXPLAIN MIGRATION *", QueryExpr::ExplainMigration(e) if e.name == "*");
    assert_ast!("APPLY MIGRATION m2 FOR TENANT 'tenant-string'", QueryExpr::ApplyMigration(a) if matches!(a.target, ApplyMigrationTarget::Named(ref n) if n == "m2") && a.for_tenant.as_deref() == Some("tenant-string"));
    assert_ast!("CREATE MIGRATION m3 CREATE INDEX idx ON accounts (id)", QueryExpr::CreateMigration(m) if m.name == "m3" && m.depends_on.is_empty() && m.batch_size.is_none() && !m.no_rollback && m.body == "CREATE INDEX idx ON accounts ( id )");
    expect_err_contains(
        "CREATE MIGRATION m4 BATCH 0 ROWS AS UPDATE accounts SET done = true",
        "positive BATCH size",
    );
    assert_errs(&[
        "APPLY m2",
        "APPLY MIGRATION * FOR m2",
        "APPLY MIGRATION * FOR TENANT 42",
        "CREATE MIGRATION m4 DEPENDS m3 AS SELECT 1",
    ]);
}

#[test]
fn test_parse_probabilistic_txn_and_maintenance() {
    assert_ast!("CREATE HLL IF NOT EXISTS visitors", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateHll { ref name, if_not_exists: true, .. }) if name == "visitors");
    assert_ast!("HLL COUNT visitors signups", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllCount { ref names }) if names == &vec!["visitors".to_string(), "signups".to_string()]);
    assert_ast!("HLL MERGE all_visitors visitors signups", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllMerge { ref dest, ref sources }) if dest == "all_visitors" && sources == &vec!["visitors".to_string(), "signups".to_string()]);
    assert_ast!("HLL INFO visitors", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllInfo { ref name }) if name == "visitors");
    assert_ast!("DROP HLL IF EXISTS visitors", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::DropHll { ref name, if_exists: true }) if name == "visitors");
    assert_ast!("CREATE SKETCH IF NOT EXISTS freqs WIDTH 2048 DEPTH 7", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateSketch { ref name, width: 2048, depth: 7, if_not_exists: true }) if name == "freqs");
    assert_ast!("SKETCH ADD freqs 'red' 3", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchAdd { ref name, ref element, count: 3 }) if name == "freqs" && element == "red");
    assert_ast!("SKETCH ADD freqs 'blue'", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchAdd { ref name, ref element, count: 1 }) if name == "freqs" && element == "blue");
    assert_ast!("SKETCH COUNT freqs 'red'", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchCount { ref name, ref element }) if name == "freqs" && element == "red");
    assert_ast!("SKETCH MERGE total freqs other_freqs", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchMerge { ref dest, ref sources }) if dest == "total" && sources == &vec!["freqs".to_string(), "other_freqs".to_string()]);
    assert_ast!("SKETCH INFO freqs", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchInfo { ref name }) if name == "freqs");
    assert_ast!("DROP SKETCH IF EXISTS freqs", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::DropSketch { ref name, if_exists: true }) if name == "freqs");
    assert_ast!("CREATE FILTER IF NOT EXISTS seen CAPACITY 4096", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateFilter { ref name, capacity: 4096, if_not_exists: true }) if name == "seen");
    assert_ast!("FILTER ADD seen 'a'", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterAdd { ref name, ref element }) if name == "seen" && element == "a");
    assert_ast!("FILTER CHECK seen 'a'", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterCheck { ref name, ref element }) if name == "seen" && element == "a");
    assert_ast!("FILTER DELETE seen 'a'", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterDelete { ref name, ref element }) if name == "seen" && element == "a");
    assert_ast!("FILTER COUNT seen", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterCount { ref name }) if name == "seen");
    assert_ast!("FILTER INFO seen", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterInfo { ref name }) if name == "seen");
    assert_ast!("DROP FILTER IF EXISTS seen", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::DropFilter { ref name, if_exists: true }) if name == "seen");
    assert_ast!("CREATE HLL visitors2", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateHll { ref name, if_not_exists: false, .. }) if name == "visitors2");
    assert_ast!("CREATE SKETCH freqs2 DEPTH 3 WIDTH 512", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateSketch { ref name, width: 512, depth: 3, if_not_exists: false }) if name == "freqs2");
    assert_ast!("CREATE FILTER seen2", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateFilter { ref name, capacity: 100_000, if_not_exists: false }) if name == "seen2");
    assert_ast!("DROP FILTER seen2", QueryExpr::ProbabilisticCommand(ProbabilisticCommand::DropFilter { ref name, if_exists: false }) if name == "seen2");

    assert_errs(&[
        "HLL DESCRIBE visitors",
        "SKETCH DESCRIBE freqs",
        "FILTER DESCRIBE seen",
        "CREATE BLOOM seen",
        "DROP BLOOM seen",
    ]);

    // Transaction control
    for s in [
        "BEGIN",
        "BEGIN WORK",
        "BEGIN TRANSACTION",
        "START TRANSACTION",
    ] {
        assert_ast!(s, QueryExpr::TransactionControl(TxnControl::Begin(None)));
    }
    for s in ["COMMIT", "COMMIT WORK", "COMMIT TRANSACTION"] {
        assert_ast!(s, QueryExpr::TransactionControl(TxnControl::Commit));
    }
    for s in ["ROLLBACK", "ROLLBACK WORK", "ROLLBACK TRANSACTION"] {
        assert_ast!(s, QueryExpr::TransactionControl(TxnControl::Rollback));
    }
    assert_ast!("SAVEPOINT sp1", QueryExpr::TransactionControl(TxnControl::Savepoint(n)) if n == "sp1");
    assert_ast!("RELEASE SAVEPOINT sp1", QueryExpr::TransactionControl(TxnControl::ReleaseSavepoint(n)) if n == "sp1");
    assert_ast!("RELEASE sp2", QueryExpr::TransactionControl(TxnControl::ReleaseSavepoint(n)) if n == "sp2");
    assert_ast!("ROLLBACK TO SAVEPOINT sp1", QueryExpr::TransactionControl(TxnControl::RollbackToSavepoint(n)) if n == "sp1");
    assert_ast!("ROLLBACK TO sp3", QueryExpr::TransactionControl(TxnControl::RollbackToSavepoint(n)) if n == "sp3");

    // Maintenance
    for (sql, exp_target, exp_full) in [
        ("VACUUM", None, false),
        ("VACUUM users", Some("users"), false),
        ("VACUUM FULL", None, true),
        ("VACUUM FULL users", Some("users"), true),
    ] {
        assert_ast!(sql, QueryExpr::MaintenanceCommand(MaintenanceCommand::Vacuum { target, full }) if target.as_deref() == exp_target && full == exp_full);
    }
    assert_ast!(
        "ANALYZE",
        QueryExpr::MaintenanceCommand(MaintenanceCommand::Analyze { target: None })
    );
    assert_ast!("ANALYZE users", QueryExpr::MaintenanceCommand(MaintenanceCommand::Analyze { target }) if target.as_deref() == Some("users"));
}

#[test]
fn test_parse_schema_sequence_copy_view_partition_rls_and_fdw_ddl() {
    // Schema & Sequence DDL
    assert_ast!("CREATE SCHEMA app", QueryExpr::CreateSchema(q) if q.name == "app" && !q.if_not_exists);
    assert_ast!("CREATE SCHEMA IF NOT EXISTS app", QueryExpr::CreateSchema(q) if q.name == "app" && q.if_not_exists);
    assert_ast!("DROP SCHEMA app", QueryExpr::DropSchema(q) if q.name == "app" && !q.if_exists && !q.cascade);
    assert_ast!("DROP SCHEMA IF EXISTS app CASCADE", QueryExpr::DropSchema(q) if q.name == "app" && q.if_exists && q.cascade);

    assert_ast!("CREATE SEQUENCE s1", QueryExpr::CreateSequence(q) if q.name == "s1" && q.start == 1 && q.increment == 1 && !q.if_not_exists);
    assert_ast!("CREATE SEQUENCE s1 START WITH 100 INCREMENT BY 5", QueryExpr::CreateSequence(q) if q.name == "s1" && q.start == 100 && q.increment == 5);
    assert_ast!("CREATE SEQUENCE s1 INCREMENT 3 START 10", QueryExpr::CreateSequence(q) if q.start == 10 && q.increment == 3);
    assert_ast!("CREATE SEQUENCE IF NOT EXISTS s1", QueryExpr::CreateSequence(q) if q.if_not_exists);
    assert_ast!("DROP SEQUENCE s1", QueryExpr::DropSequence(q) if q.name == "s1" && !q.if_exists);
    assert_ast!("DROP SEQUENCE IF EXISTS s1", QueryExpr::DropSequence(q) if q.if_exists);

    // COPY FROM
    assert_ast!("COPY users FROM '/tmp/u.csv'", QueryExpr::CopyFrom(q) if q.table == "users" && q.path == "/tmp/u.csv" && !q.has_header && q.delimiter.is_none());
    assert_ast!("COPY users FROM '/tmp/u.csv' DELIMITER ';' HEADER", QueryExpr::CopyFrom(q) if q.table == "users" && q.delimiter == Some(';') && q.has_header);
    assert_ast!("COPY users FROM '/tmp/u.csv' WITH (FORMAT = csv, HEADER = true, DELIMITER = ',')", QueryExpr::CopyFrom(q) if q.delimiter == Some(',') && q.has_header);

    // View & Materialized View DDL
    let v =
        parse_as!("CREATE VIEW active_users AS SELECT * FROM users", QueryExpr::CreateView(q) => q);
    assert_eq!(
        (
            v.name.as_str(),
            v.materialized,
            v.if_not_exists,
            v.or_replace
        ),
        ("active_users", false, false, false)
    );
    assert!(matches!(*v.query, QueryExpr::Table(ref tq) if tq.table == "users"));
    assert_ast!("CREATE OR REPLACE VIEW v AS SELECT id FROM t", QueryExpr::CreateView(q) if q.or_replace && !q.materialized);
    assert_ast!("CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS SELECT id FROM t", QueryExpr::CreateView(q) if q.materialized && q.if_not_exists);
    assert_ast!("DROP VIEW v", QueryExpr::DropView(q) if q.name == "v" && !q.materialized && !q.if_exists);
    assert_ast!("DROP MATERIALIZED VIEW IF EXISTS mv", QueryExpr::DropView(q) if q.materialized && q.if_exists);
    assert_ast!("REFRESH MATERIALIZED VIEW mv", QueryExpr::RefreshMaterializedView(q) if q.name == "mv");

    // Issue #583 slice 10: CREATE MATERIALIZED VIEW ... REFRESH EVERY <duration>
    for (sql, expected_ms) in [
        (
            "CREATE MATERIALIZED VIEW daily AS SELECT id FROM t REFRESH EVERY 5 s",
            Some(5_000),
        ),
        (
            "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY 250 ms",
            Some(250),
        ),
        (
            "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY 2 m",
            Some(120_000),
        ),
        ("CREATE MATERIALIZED VIEW mv AS SELECT id FROM t", None),
    ] {
        assert_ast!(sql, QueryExpr::CreateView(q) if q.materialized && q.refresh_every_ms == expected_ms);
    }
    assert_errs(&[
        "CREATE VIEW v AS SELECT id FROM t REFRESH EVERY 5 s",
        "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY",
        "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH 5 s",
    ]);

    // Partitioning DDL
    let t = parse_create_table("CREATE TABLE events (id INT, ts INT) PARTITION BY RANGE (ts)");
    let spec = t.partition_by.expect("partition_by");
    assert_eq!(
        (t.name.as_str(), spec.kind, spec.column.as_str()),
        ("events", PartitionKind::Range, "ts")
    );
    let spec = parse_create_table("CREATE TABLE logs (region TEXT) PARTITION BY LIST (region)")
        .partition_by
        .unwrap();
    assert_eq!(
        (spec.kind, spec.column.as_str()),
        (PartitionKind::List, "region")
    );
    assert_eq!(
        parse_create_table("CREATE TABLE shards (uid INT) PARTITION BY HASH (uid)")
            .partition_by
            .unwrap()
            .kind,
        PartitionKind::Hash
    );

    let a = parse_alter(
        "ALTER TABLE events ATTACH PARTITION events_2024 FOR VALUES FROM (2024) TO (2025)",
    );
    assert_eq!(a.name, "events");
    assert!(
        matches!(&a.operations[0], AlterOperation::AttachPartition { child, bound } if child == "events_2024" && bound.contains("FROM") && bound.contains("TO"))
    );
    assert!(
        matches!(&parse_alter("ALTER TABLE events DETACH PARTITION events_2024").operations[0], AlterOperation::DetachPartition { child } if child == "events_2024")
    );

    // Row-level security DDL
    assert_ast!("CREATE POLICY owner_only ON users USING (owner_id = 1)", QueryExpr::CreatePolicy(q) if q.name == "owner_only" && q.table == "users" && q.action.is_none() && q.role.is_none());
    assert_ast!("CREATE POLICY readonly ON t FOR SELECT TO analytics USING (public = 1)", QueryExpr::CreatePolicy(q) if q.action == Some(PolicyAction::Select) && q.role.as_deref() == Some("analytics"));
    assert_ast!("DROP POLICY owner_only ON users", QueryExpr::DropPolicy(q) if q.name == "owner_only" && q.table == "users" && !q.if_exists);
    assert_ast!("DROP POLICY IF EXISTS p ON t", QueryExpr::DropPolicy(q) if q.if_exists);
    assert!(matches!(
        parse_alter("ALTER TABLE users ENABLE ROW LEVEL SECURITY").operations[0],
        AlterOperation::EnableRowLevelSecurity
    ));
    assert!(matches!(
        parse_alter("ALTER TABLE users DISABLE ROW LEVEL SECURITY").operations[0],
        AlterOperation::DisableRowLevelSecurity
    ));

    // FDW DDL
    let s = parse_as!("CREATE SERVER mycsv FOREIGN DATA WRAPPER csv OPTIONS (base_path '/data')", QueryExpr::CreateServer(q) => q);
    assert_eq!(
        (
            s.name.as_str(),
            s.wrapper.as_str(),
            s.options.len(),
            s.options[0].0.as_str(),
            s.options[0].1.as_str()
        ),
        ("mycsv", "csv", 1, "base_path", "/data")
    );
    assert_ast!("CREATE SERVER IF NOT EXISTS s2 FOREIGN DATA WRAPPER csv OPTIONS (a 'x', b 'y')", QueryExpr::CreateServer(q) if q.if_not_exists && q.options.len() == 2);
    assert_ast!("DROP SERVER mycsv", QueryExpr::DropServer(q) if q.name == "mycsv" && !q.if_exists && !q.cascade);
    assert_ast!("DROP SERVER IF EXISTS mycsv CASCADE", QueryExpr::DropServer(q) if q.if_exists && q.cascade);
    let ft = parse_as!("CREATE FOREIGN TABLE users (id INT, name TEXT) SERVER mycsv OPTIONS (path 'users.csv')", QueryExpr::CreateForeignTable(q) => q);
    assert_eq!(
        (
            ft.name.as_str(),
            ft.server.as_str(),
            ft.columns.len(),
            ft.columns[0].name.as_str(),
            ft.columns[1].name.as_str(),
            ft.options.len(),
            ft.options[0].0.as_str()
        ),
        ("users", "mycsv", 2, "id", "name", 1, "path")
    );
    assert_ast!("DROP FOREIGN TABLE IF EXISTS users", QueryExpr::DropForeignTable(q) if q.name == "users" && q.if_exists);
}

#[test]
fn test_parse_cte_with_clauses() {
    let parsed = super::parse("SELECT * FROM users").unwrap();
    assert!(parsed.with_clause.is_none() && matches!(parsed.query, QueryExpr::Table(_)));

    let parsed = super::parse(
        "WITH active AS (SELECT * FROM users WHERE status = 'active') SELECT count(*) FROM active",
    )
    .unwrap();
    let with = parsed.with_clause.as_ref().expect("with_clause");
    assert_eq!(
        (
            with.ctes.len(),
            with.ctes[0].name.as_str(),
            with.ctes[0].columns.is_empty(),
            with.has_recursive
        ),
        (1, "active", true, false)
    );
    assert!(matches!(parsed.query, QueryExpr::Table(_)));

    let with = super::parse("WITH a AS (SELECT * FROM t1), b AS (SELECT * FROM a) SELECT * FROM b")
        .unwrap()
        .with_clause
        .expect("with_clause");
    assert_eq!(
        (
            with.ctes.len(),
            with.ctes[0].name.as_str(),
            with.ctes[1].name.as_str()
        ),
        (2, "a", "b")
    );

    let with = super::parse("WITH x(a, b) AS (SELECT id, name FROM users) SELECT * FROM x")
        .unwrap()
        .with_clause
        .expect("with_clause");
    assert_eq!((with.ctes.len(), with.ctes[0].name.as_str()), (1, "x"));
    assert_eq!(with.ctes[0].columns, vec!["a", "b"]);

    let with = super::parse("WITH RECURSIVE walk AS (SELECT * FROM nodes) SELECT * FROM walk")
        .unwrap()
        .with_clause
        .expect("with_clause");
    assert!(with.has_recursive && with.ctes[0].recursive);
}

// --- Issue #87 & #1255: hardening / DoS-limit / fuzz-regression tests ------

fn decode_hex_fixture(hex: &str) -> Vec<u8> {
    let hex = hex.trim();
    assert_eq!(hex.len() % 2, 0, "hex fixture must contain whole bytes");
    hex.as_bytes()
        .chunks_exact(2)
        .map(|c| {
            let hi = (c[0] as char).to_digit(16).expect("hex digit");
            let lo = (c[1] as char).to_digit(16).expect("hex digit");
            ((hi << 4) | lo) as u8
        })
        .collect()
}

#[test]
fn test_dos_limits_depth_caps_and_fuzz_regressions() {
    use super::limits::ParserLimits;
    use super::ParseErrorKind;

    let err = super::Parser::with_limits(
        "SELECT * FROM users WHERE x = 1",
        ParserLimits {
            max_input_bytes: 16,
            ..ParserLimits::default()
        },
    )
    .err()
    .expect("oversized input must error");
    assert!(matches!(
        err.kind,
        ParseErrorKind::InputTooLarge {
            limit_name: "max_input_bytes",
            value: 16
        }
    ));

    let err = super::Parser::with_limits(
        "SELECT * FROM userstable_long_identifier_name",
        ParserLimits {
            max_identifier_chars: 8,
            ..ParserLimits::default()
        },
    )
    .and_then(|mut p| p.parse())
    .err()
    .expect("oversized ident must error");
    assert!(
        matches!(
            err.kind,
            ParseErrorKind::IdentifierTooLong {
                limit_name: "max_identifier_chars",
                ..
            }
        ),
        "kind: {:?}",
        err.kind
    );

    let nested = format!("SELECT {}1{} FROM t", "(".repeat(50), ")".repeat(50));
    let err = super::Parser::with_limits(
        &nested,
        ParserLimits {
            max_depth: 8,
            ..ParserLimits::default()
        },
    )
    .expect("ctor ok")
    .parse()
    .err()
    .expect("deep nesting must error");
    assert!(matches!(
        err.kind,
        ParseErrorKind::DepthLimit {
            limit_name: "max_depth",
            value: 8
        }
    ));

    let tok_in = format!("SELECT a{} FROM t", " + a".repeat(16));
    let err = super::Parser::with_limits(
        &tok_in,
        ParserLimits {
            max_tokens: 8,
            ..ParserLimits::default()
        },
    )
    .expect("ctor ok")
    .parse()
    .err()
    .expect("token budget must error");
    assert!(matches!(
        err.kind,
        ParseErrorKind::TokenLimit {
            limit_name: "max_tokens",
            value: 8
        }
    ));

    let default_tokens = ParserLimits::default().max_tokens;
    for input in [
        format!("SELECT a{} FROM t", " + a".repeat(default_tokens)),
        format!(
            "SELECT secreany.pay5{} FROM t",
            " / tmpa + r".repeat(default_tokens)
        ),
        format!(
            "CREATE MIGRATION m AS {}",
            "SELECT\nKV(INSERTCATESE, ApTLTEttt, ETOPOLOGICALSORT, ".repeat(default_tokens)
        ),
    ] {
        let err = super::parse(&input).err().expect("must hit token budget");
        assert!(
            matches!(
                err.kind,
                ParseErrorKind::TokenLimit {
                    limit_name: "max_tokens",
                    ..
                }
            ),
            "kind: {:?}",
            err.kind
        );
    }

    // Issue #2099 & #1479 fuzz seeds
    let prefixes = [
        "CREATE MIGRATION ",
        "APPLY MIGRATION ",
        "ROLLBACK MIGRATION ",
        "EXPLAIN MIGRATION ",
    ];
    for seed in [
        include_str!("fuzz_seeds/issue_2099_migration_1.hex"),
        include_str!("fuzz_seeds/issue_2099_migration_2.hex"),
    ] {
        let bytes = decode_hex_fixture(seed);
        let raw = std::str::from_utf8(&bytes).expect("utf8");
        let (prefix_byte, tail) = bytes.split_first().expect("nonempty");
        let prefixed = format!(
            "{}{}",
            prefixes[usize::from(*prefix_byte) % prefixes.len()],
            std::str::from_utf8(tail).expect("utf8")
        );
        assert!(super::parse(&prefixed).is_err() && super::parse(raw).is_err());
    }

    let bytes = decode_hex_fixture(include_str!("fuzz_seeds/issue_1479_migration_parser.hex"));
    let raw = std::str::from_utf8(&bytes).expect("utf8");
    let (prefix_byte, tail) = raw.as_bytes().split_first().expect("nonempty");
    let prefixed = format!(
        "{}{}",
        prefixes[*prefix_byte as usize % prefixes.len()],
        std::str::from_utf8(tail).expect("utf8")
    );
    let _ = super::parse(&prefixed);
    let _ = super::parse(raw);

    let sql_bytes = decode_hex_fixture(include_str!("fuzz_seeds/issue_1479_sql_parser.hex"));
    let err = super::parse(std::str::from_utf8(&sql_bytes).expect("utf8"))
        .err()
        .expect("bounded error");
    assert!(
        matches!(
            err.kind,
            ParseErrorKind::DepthLimit {
                limit_name: "max_depth",
                value: 16
            }
        ),
        "kind: {:?}",
        err.kind
    );

    let levels = ParserLimits::default().max_depth + 8;
    let nested_kv = format!(
        "SELECT {}1{}",
        "KV(INSERTCATESE, ApTLTEttt, ETOPOLOGICALSORT, (SELECT ".repeat(levels),
        "))".repeat(levels)
    );
    let err = super::parse(&nested_kv)
        .err()
        .expect("nested SELECT/KV must hit depth");
    assert!(
        matches!(
            err.kind,
            ParseErrorKind::DepthLimit {
                limit_name: "max_depth",
                ..
            }
        ),
        "kind: {:?}",
        err.kind
    );

    // Pathological inputs never panic / OOM
    let _ = super::parse(&format!(
        "{}SELECT 1{}",
        "(".repeat(2_000),
        ")".repeat(2_000)
    ));
    let _ = super::parse(&format!("SELECT {} FROM t", "x".repeat(10_000)));
    let err = super::parse(&"a".repeat(2 * 1024 * 1024))
        .err()
        .expect("must reject");
    assert!(matches!(err.kind, ParseErrorKind::InputTooLarge { .. }));

    // Issue #1255 depth-cap conformance
    let mut deep_subq = "SELECT 1 FROM t".to_string();
    for _ in 0..200 {
        deep_subq = format!("SELECT ({deep_subq}) FROM t");
    }
    for sql in [
        format!(
            "SELECT * FROM t WHERE x = {}1{}",
            "(".repeat(200),
            ")".repeat(200)
        ),
        format!("SELECT * FROM t WHERE {}x = 1", "NOT ".repeat(200)),
        format!("SELECT ({deep_subq}) FROM t"),
    ] {
        expect_err_contains(&sql, "max_depth");
    }
    for sql in [
        format!(
            "SELECT * FROM t WHERE x = {}1{}",
            "(".repeat(10),
            ")".repeat(10)
        ),
        format!("SELECT * FROM t WHERE {}x = 1", "NOT ".repeat(5)),
        "SELECT (SELECT (SELECT 1 FROM t) FROM t) FROM t".to_string(),
    ] {
        parse(&sql).expect("within depth cap must parse");
    }
}

#[test]
fn dos_limit_chained_not_in_where_does_not_overflow_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let sql = format!("SELECT * FROM t WHERE {}x", "NOT ".repeat(10_000));
            let err = super::parse(&sql).err().expect("must error, not panic");
            assert!(
                matches!(
                    err.kind,
                    super::ParseErrorKind::DepthLimit {
                        limit_name: "max_depth",
                        ..
                    }
                ),
                "expected DepthLimit, got: {:?}",
                err.kind
            );
        })
        .expect("spawn deep-NOT thread");
    handle.join().expect("deep-NOT thread must not panic");
}

// --- Documented raw JSON literal forms & Queue KEY/DEDUP/ACK BATCH ---------

#[test]
fn doc_form_queue_push_raw_json_literal() {
    let (queue, value) = parse_as!(r#"QUEUE PUSH tasks {"job":"process","id":123}"#, QueryExpr::QueueCommand(QueueCommand::Push { queue, value, .. }) => (queue, value));
    assert_eq!(queue, "tasks");
    let v = parse_json_value(&value);
    assert_eq!(
        (
            v.get("job").and_then(|x| x.as_str()),
            v.get("id").and_then(|x| x.as_i64())
        ),
        (Some("process"), Some(123))
    );
}

#[test]
fn doc_form_queue_rpush_raw_json_literal() {
    assert_ast!(
        r#"QUEUE RPUSH tasks {"job":"process","id":456}"#,
        QueryExpr::QueueCommand(QueueCommand::Push { .. })
    );
}

#[test]
fn doc_form_queue_lpush_raw_json_literal() {
    assert_ast!(
        r#"QUEUE LPUSH tasks {"urgent":true}"#,
        QueryExpr::QueueCommand(QueueCommand::Push { .. })
    );
}

#[test]
fn doc_form_queue_push_raw_json_with_priority_suffix() {
    assert_ast!(
        r#"QUEUE PUSH urgent_tasks {"job":"deploy"} PRIORITY 10"#,
        QueryExpr::QueueCommand(QueueCommand::Push {
            priority: Some(10),
            value: Value::Json(_),
            ..
        })
    );
}

#[test]
fn doc_form_insert_document_with_raw_json_literal_in_values() {
    assert_ast!(
        r#"INSERT INTO logs DOCUMENT VALUES ({"level":"warn","ip":"10.0.0.1"})"#,
        QueryExpr::Insert(_)
    );
}

#[test]
fn doc_form_timeseries_insert_with_raw_json_tags_3_tuple() {
    assert_ast!(
        r#"INSERT INTO cpu_metrics (metric, value, tags) VALUES ('cpu.idle', 95.2, {"host":"srv1"})"#,
        QueryExpr::Insert(_)
    );
}

#[test]
fn doc_form_timeseries_insert_with_raw_json_tags_4_tuple() {
    assert_ast!(
        r#"INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 94.8, {"host":"srv1"}, 1704067200000000000)"#,
        QueryExpr::Insert(_)
    );
}

#[test]
fn doc_form_timeseries_multi_row_insert_with_raw_json_tags() {
    assert_ast!(
        r#"INSERT INTO cpu_metrics (metric, value, tags) VALUES ('cpu.idle', 95.2, {"host":"srv1"}), ('cpu.busy', 4.8, {"host":"srv1"})"#,
        QueryExpr::Insert(_)
    );
}

#[test]
fn queue_push_key_dedup_and_ack_batch() {
    assert_ast!("QUEUE PUSH tasks 'job-1' KEY 'customer-42'", QueryExpr::QueueCommand(QueueCommand::Push { key, .. }) if key.as_deref() == Some("customer-42"));
    assert_ast!("QUEUE PUSH tasks 'job-1' DEDUP 'retry-42'", QueryExpr::QueueCommand(QueueCommand::Push { dedup_key, .. }) if dedup_key.as_deref() == Some("retry-42"));
    assert_ast!("CREATE QUEUE tasks DEDUP_WINDOW 5 min", QueryExpr::CreateQueue(c) if c.dedup_window_ms == Some(300_000));
    assert_ast!("ALTER QUEUE tasks SET DEDUP_WINDOW 30 s", QueryExpr::AlterQueue(a) if a.dedup_window_ms == Some(30_000));
    for sql in [
        "QUEUE PUSH tasks 'job-1' KEY 'customer-42' DELAY 1s",
        "QUEUE PUSH tasks 'job-1' AVAILABLE AT 1735689600000 KEY 'customer-42'",
    ] {
        expect_err_contains(
            sql,
            "QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT",
        );
    }

    assert_ast!(
        "QUEUE ACK tasks BATCH GROUP workers ('one', 'two')",
        QueryExpr::QueueCommand(QueueCommand::AckBatch { queue, group, message_ids })
            if queue == "tasks" && group == "workers" && message_ids == ["one", "two"]
    );
    assert_errs(&[
        "QUEUE ACK tasks BATCH GROUP workers ()",
        "QUEUE ACK tasks BATCH GROUP workers ('one',)",
    ]);
    let ids = vec!["'one'"; 256].join(",");
    assert!(parse(&format!("QUEUE ACK tasks BATCH GROUP workers ({ids})")).is_ok());
    assert!(parse(&format!(
        "QUEUE ACK tasks BATCH GROUP workers ({ids}, 'extra')"
    ))
    .is_err());
    assert_ast!(
        "QUEUE ACK tasks GROUP workers 'one'",
        QueryExpr::QueueCommand(QueueCommand::Ack { .. })
    );
}

// --- KV, Config, and Vault DSL ---------------------------------------------

#[test]
fn test_parse_kv_dsl() {
    assert_ast!(
        "KV PUT name = 'alice'",
        QueryExpr::KvCommand(KvCommand::Put { collection, key, value, ttl_ms: None, if_not_exists: false, .. })
            if collection == "kv_default" && key == "name" && value == Value::text("alice")
    );
    assert_ast!("KV PUT sessions.abc123 = 'data'", QueryExpr::KvCommand(KvCommand::Put { collection, key, .. }) if collection == "sessions" && key == "abc123");

    let msg = parse("KV GET characters:hansel")
        .expect_err("unquoted colon key")
        .to_string();
    assert!(
        msg.contains("quote") && msg.contains("'characters:hansel'"),
        "{msg}"
    );

    for (sql, expected_ms) in [
        ("KV PUT token = 'jwt-xyz' EXPIRE 30 s", 30_000u64),
        ("KV PUT mykey = 1 EXPIRE 100 ms", 100),
        ("KV PUT mykey = 1 EXPIRE 2 s", 2_000),
        ("KV PUT mykey = 1 EXPIRE 1 min", 60_000),
        ("KV PUT mykey = 1 EXPIRE 1 hr", 3_600_000),
        ("KV PUT mykey = 1 EXPIRE 1 day", 86_400_000),
    ] {
        assert_ast!(sql, QueryExpr::KvCommand(KvCommand::Put { ttl_ms: Some(ms), .. }) if ms == expected_ms);
    }
    assert_ast!(
        "KV PUT lock.deploy = 'free' IF NOT EXISTS",
        QueryExpr::KvCommand(KvCommand::Put {
            if_not_exists: true,
            ..
        })
    );
    assert_ast!(
        "KV PUT slot = 'v1' EXPIRE 5 s IF NOT EXISTS",
        QueryExpr::KvCommand(KvCommand::Put {
            ttl_ms: Some(5_000),
            if_not_exists: true,
            ..
        })
    );
    assert_ast!("KV PUT sessions.blob = 'data' TAGS [user:42, org:7]", QueryExpr::KvCommand(KvCommand::Put { collection, key, tags, .. }) if collection == "sessions" && key == "blob" && tags == ["user:42", "org:7"]);
    assert_ast!("INVALIDATE TAGS [user:42, org:7] FROM sessions", QueryExpr::KvCommand(KvCommand::InvalidateTags { collection, tags }) if collection == "sessions" && tags == ["user:42", "org:7"]);

    assert_ast!("KV GET name", QueryExpr::KvCommand(KvCommand::Get { collection, key, .. }) if collection == "kv_default" && key == "name");
    assert_ast!("KV GET sessions.abc123", QueryExpr::KvCommand(KvCommand::Get { collection, key, .. }) if collection == "sessions" && key == "abc123");
    assert_ast!("KV DELETE name", QueryExpr::KvCommand(KvCommand::Delete { collection, key, .. }) if collection == "kv_default" && key == "name");
    assert_ast!("KV DELETE sessions.abc123", QueryExpr::KvCommand(KvCommand::Delete { collection, key, .. }) if collection == "sessions" && key == "abc123");

    for (sql, col, k, pfx, lsn) in [
        (
            "WATCH feature_flag",
            "kv_default",
            "feature_flag",
            false,
            None,
        ),
        (
            "KV WATCH sessions.abc123",
            "sessions",
            "abc123",
            false,
            None,
        ),
        ("WATCH account.*", "kv_default", "account", true, None),
        (
            "KV WATCH sessions.account.* FROM LSN 42",
            "sessions",
            "account",
            true,
            Some(42),
        ),
    ] {
        assert_ast!(sql, QueryExpr::KvCommand(KvCommand::Watch { collection, key, prefix, from_lsn, .. }) if collection == col && key == k && prefix == pfx && from_lsn == lsn);
    }

    let err = parse("KV SCAN prefix")
        .expect_err("should fail")
        .to_string();
    assert!(err.contains("PUT") || err.contains("GET"));

    assert_ast!("KV INCR hits", QueryExpr::KvCommand(KvCommand::Incr { collection, key, by: 1, ttl_ms: None, .. }) if collection == "kv_default" && key == "hits");
    assert_ast!("KV INCR counters.page_views BY 5", QueryExpr::KvCommand(KvCommand::Incr { collection, key, by: 5, .. }) if collection == "counters" && key == "page_views");
    assert_ast!(
        "KV INCR counters.rate BY 1 EXPIRE 60 s",
        QueryExpr::KvCommand(KvCommand::Incr {
            by: 1,
            ttl_ms: Some(60_000),
            ..
        })
    );
    assert_ast!(
        "KV DECR stock",
        QueryExpr::KvCommand(KvCommand::Incr { by: -1, .. })
    );
    assert_ast!(
        "KV DECR inventory.item BY 3",
        QueryExpr::KvCommand(KvCommand::Incr { by: -3, .. })
    );

    for (verb, sign) in [("INCR", 1), ("DECR", -1)] {
        for (literal, magnitude) in [
            ("9007199254740993", 9_007_199_254_740_993_i64),
            ("9223372036854775806", i64::MAX - 1),
            ("2.5", 3),
            ("0", 1),
            ("-2", 1),
        ] {
            let sql = format!("KV {verb} hits BY {literal}");
            assert_ast!(&sql, QueryExpr::KvCommand(KvCommand::Incr { by, .. }) if by == sign * magnitude);
        }
    }
}

#[test]
fn test_parse_config_and_vault_dsl() {
    assert_ast!("PUT CONFIG app feature_flag = true", QueryExpr::ConfigCommand(ConfigCommand::Put { collection, key, value, value_type: None, .. }) if collection == "app" && key == "feature_flag" && value == Value::Boolean(true));
    assert_ast!("ROTATE CONFIG app api_key = 'v2' TYPE string", QueryExpr::ConfigCommand(ConfigCommand::Rotate { collection, key, value, value_type: Some(ConfigValueType::String), .. }) if collection == "app" && key == "api_key" && value == Value::text("v2"));
    assert_ast!("PUT CONFIG app feature_flag = true WITH TYPE bool", QueryExpr::ConfigCommand(ConfigCommand::Put { collection, key, value, value_type: Some(ConfigValueType::Bool), .. }) if collection == "app" && key == "feature_flag" && value == Value::Boolean(true));

    let Value::Json(bytes) = parse_as!("PUT CONFIG app api_key = SECRET_REF(vault, secrets.api_key)", QueryExpr::ConfigCommand(ConfigCommand::Put { value, .. }) => value)
    else {
        panic!("expected secret ref to parse as structured JSON");
    };
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        (
            json["type"].as_str(),
            json["store"].as_str(),
            json["collection"].as_str(),
            json["key"].as_str(),
        ),
        (
            Some("secret_ref"),
            Some("vault"),
            Some("secrets"),
            Some("api_key")
        )
    );
    assert_ast!(
        "RESOLVE CONFIG app api_key",
        QueryExpr::ConfigCommand(ConfigCommand::Resolve { .. })
    );

    assert_ast!("LIST CONFIG app PREFIX feature LIMIT 10 OFFSET 2", QueryExpr::ConfigCommand(ConfigCommand::List { collection, prefix: Some(p), limit: Some(10), offset: 2 }) if collection == "app" && p == "feature");
    assert_ast!("WATCH CONFIG app PREFIX feature FROM LSN 7", QueryExpr::ConfigCommand(ConfigCommand::Watch { collection, key, prefix: true, from_lsn: Some(7) }) if collection == "app" && key == "feature");
    assert_ast!("PUT CONFIG app feature = 'on' TAGS [scope:prod]", QueryExpr::ConfigCommand(ConfigCommand::Put { tags, .. }) if tags == ["scope:prod"]);
    assert_ast!(
        "GET CONFIG app feature_flag",
        QueryExpr::ConfigCommand(ConfigCommand::Get { .. })
    );
    assert_ast!(
        "DELETE CONFIG app feature_flag",
        QueryExpr::ConfigCommand(ConfigCommand::Delete { .. })
    );
    assert_ast!(
        "HISTORY CONFIG app feature_flag",
        QueryExpr::ConfigCommand(ConfigCommand::History { .. })
    );

    for sql in [
        "PUT CONFIG app ttl_key = 'v' EXPIRE 1 s",
        "ROTATE CONFIG app ttl_key = 'v2' TTL 10",
        "INCR CONFIG app counter",
        "DECR CONFIG app counter",
        "ADD CONFIG app member",
        "INVALIDATE CONFIG app feature_flag",
    ] {
        assert_ast!(
            sql,
            QueryExpr::ConfigCommand(ConfigCommand::InvalidVolatileOperation { .. })
        );
    }

    // Vault lifecycle & canonical reveal + secret namespaces
    assert_ast!("VAULT PUT secrets.api_key = 'sk-test'", QueryExpr::KvCommand(KvCommand::Put { model: CollectionModel::Vault, collection, key, .. }) if collection == "secrets" && key == "api_key");
    for sql in [
        "UNSEAL VAULT secrets.api_key",
        "VAULT UNSEAL secrets.api_key",
    ] {
        assert_ast!(sql, QueryExpr::KvCommand(KvCommand::Reveal { collection, key, version: None }) if collection == "secrets" && key == "api_key");
    }
    assert_ast!("ROTATE VAULT secrets.api_key = 'v2'", QueryExpr::KvCommand(KvCommand::Rotate { collection, key, .. }) if collection == "secrets" && key == "api_key");
    assert_ast!("HISTORY VAULT secrets.api_key", QueryExpr::KvCommand(KvCommand::History { collection, key }) if collection == "secrets" && key == "api_key");
    assert_ast!("PURGE VAULT secrets.api_key", QueryExpr::KvCommand(KvCommand::Purge { collection, key }) if collection == "secrets" && key == "api_key");
    assert_ast!("UNSEAL VAULT secrets.api_key VERSION 1", QueryExpr::KvCommand(KvCommand::Reveal { collection, key, version: Some(1) }) if collection == "secrets" && key == "api_key");
    for sql in [
        "VAULT REVEAL app.api.token VERSION 2",
        "REVEAL VAULT app.api.token VERSION 2",
    ] {
        assert_ast!(sql, QueryExpr::KvCommand(KvCommand::Reveal { collection, key, version: Some(2) }) if collection == "app" && key == "api.token");
    }
    for (reference, expected_path) in [
        ("$secrets.app.api.token", "app/api.token"),
        ("$secrets.default.api.token", "red.vault/api.token"),
        ("$secrets.red.vault.api.token", "red.vault/api.token"),
        ("$secrets.platform.app.api.token", "platform/app.api.token"),
        ("$secret.api.token", "red.vault/api.token"),
    ] {
        let query = parse_table(&format!("SELECT {reference} AS value"));
        let Projection::Function(name, args) = &query.columns[0] else {
            panic!("secret reference function");
        };
        assert_eq!(name, "__SECRET_REF:value");
        assert!(
            matches!(&args[0], Projection::Column(path) if path == &format!("LIT:{expected_path}")),
            "{reference}: {args:?}"
        );
    }
}

#[test]
fn test_parse_vault_list_and_watch() {
    assert_ast!("KV LIST settings PREFIX 'feature.' LIMIT 10 OFFSET 2", QueryExpr::KvCommand(KvCommand::List { model: CollectionModel::Kv, collection, prefix: Some(p), limit: Some(10), offset: 2, as_json: false }) if collection == "settings" && p == "feature.");
    assert_ast!("LIST KV settings PREFIX feature LIMIT 10 OFFSET 2", QueryExpr::KvCommand(KvCommand::List { model: CollectionModel::Kv, collection, prefix: Some(p), limit: Some(10), offset: 2, as_json: false }) if collection == "settings" && p == "feature");
    assert_ast!("KV LIST settings PREFIX feature AS JSON", QueryExpr::KvCommand(KvCommand::List { model: CollectionModel::Kv, collection, prefix: Some(p), as_json: true, .. }) if collection == "settings" && p == "feature");
    assert_ast!("LIST VAULT secrets PREFIX api LIMIT 10 OFFSET 2", QueryExpr::KvCommand(KvCommand::List { model: CollectionModel::Vault, collection, prefix: Some(p), limit: Some(10), offset: 2, as_json: false }) if collection == "secrets" && p == "api");
    assert_ast!("VAULT LIST secrets PREFIX api LIMIT 10 OFFSET 2", QueryExpr::KvCommand(KvCommand::List { model: CollectionModel::Vault, collection, prefix: Some(p), limit: Some(10), offset: 2, as_json: false }) if collection == "secrets" && p == "api");
    assert_ast!("WATCH VAULT secrets PREFIX api FROM LSN 7", QueryExpr::KvCommand(KvCommand::Watch { model: CollectionModel::Vault, collection, key, prefix: true, from_lsn: Some(7) }) if collection == "secrets" && key == "api");
}
