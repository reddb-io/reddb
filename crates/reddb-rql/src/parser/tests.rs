use super::*;
use crate::ast::{
    AlterOperation, CompareOp, ConfigCommand, ConfigValueType, DistanceMetric, EdgeDirection, Expr,
    FieldRef, Filter, FusionStrategy, GraphCommand, JoinType, KvCommand, MaintenanceCommand,
    MetadataFilter, ProbabilisticCommand, Projection, QueueCommand, QueueSide, ReturningItem,
    SearchCommand, TableQuery, TableSource, TreeCommand, TreePosition, TxnControl, VectorSource,
};
use reddb_types::catalog::{CollectionModel, SubscriptionOperation};
use reddb_types::vector_metadata::MetadataValue;

fn parse(input: &str) -> Result<QueryExpr, error::ParseError> {
    super::parse(input).map(|q| q.query)
}

macro_rules! parse_as {
    ($sql:expr, $variant:ident) => {
        match parse($sql).unwrap() {
            QueryExpr::$variant(v) => v,
            other => panic!(
                concat!("expected ", stringify!($variant), ", got {:?}"),
                other
            ),
        }
    };
}

macro_rules! assert_parse {
    ($sql:expr, $pat:pat) => {{
        let sql: &str = $sql;
        match parse(sql).unwrap() {
            $pat => {}
            other => panic!("{sql}: got {other:?}"),
        }
    }};
    ($sql:expr, $pat:pat if $guard:expr) => {{
        let sql: &str = $sql;
        match parse(sql).unwrap() {
            $pat if $guard => {}
            other => panic!("{sql}: got {other:?}"),
        }
    }};
}

macro_rules! assert_as {
    ($sql:expr, $variant:ident, $pat:pat) => {{
        let sql: &str = $sql;
        match parse_as!(sql, $variant) {
            $pat => {}
            other => panic!("{sql}: got {other:?}"),
        }
    }};
    ($sql:expr, $variant:ident, $pat:pat if $guard:expr) => {{
        let sql: &str = $sql;
        match parse_as!(sql, $variant) {
            $pat if $guard => {}
            other => panic!("{sql}: got {other:?}"),
        }
    }};
}

macro_rules! cmd_tests {
    ($variant:ident => $($name:ident($sql:expr) => $pat:pat $(if $guard:expr)?),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                let sql: &str = $sql;
                match parse_as!(sql, $variant) {
                    $pat $(if $guard)? => {}
                    other => panic!("{sql}: got {other:?}"),
                }
            }
        )*
    };
}

macro_rules! parse_tests {
    ($($name:ident($sql:expr) => $pat:pat $(if $guard:expr)?),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                let sql: &str = $sql;
                match parse(sql).unwrap() {
                    $pat $(if $guard)? => {}
                    other => panic!("{sql}: got {other:?}"),
                }
            }
        )*
    };
}

fn assert_parse_errs(cases: &[&str]) {
    for sql in cases {
        assert!(parse(sql).is_err(), "expected error for: {sql}");
    }
}

fn assert_err_contains(sql: &str, needle: &str) {
    let err = parse(sql).unwrap_err();
    assert!(err.to_string().contains(needle), "{sql}: {err}");
}

fn filter_eq(filter: Option<&Filter>, col: &str, expected: Value) -> bool {
    matches!(
        filter,
        Some(Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value,
        }) if column == col && *value == expected
    )
}

fn assert_show_eq(sql: &str, table: &str, col: &str, expected: Value) {
    let tq = parse_as!(sql, Table);
    assert_eq!(tq.table, table);
    assert!(filter_eq(tq.filter.as_ref(), col, expected));
}

fn assert_show_bare(sql: &str, table: &str) {
    let tq = parse_as!(sql, Table);
    assert_eq!(tq.table, table);
    assert!(tq.columns.is_empty() && tq.select_items.is_empty() && tq.filter.is_none());
}

fn assert_first_col(tq: &TableQuery, expected_table: &str, expected_col: &str) {
    assert!(matches!(
        &tq.columns[0],
        Projection::Field(FieldRef::TableColumn { table, column }, _)
            if table == expected_table && column == expected_col
    ));
}

fn assert_first_fn<'a>(tq: &'a TableQuery, expected_name: &str) -> &'a [Projection] {
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("{:?}", tq.columns[0]);
    };
    assert_eq!(name, expected_name);
    args
}

fn parse_alter_op(sql: &str, expected_name: &str) -> AlterOperation {
    let alter = parse_as!(sql, AlterTable);
    assert_eq!(alter.name, expected_name);
    assert_eq!(alter.operations.len(), 1);
    alter.operations.into_iter().next().unwrap()
}

fn parse_json_val(value: &Value) -> reddb_types::json::Value {
    let Value::Json(bytes) = value else {
        panic!("{value:?}");
    };
    reddb_types::json::from_slice(bytes).unwrap()
}

#[test]
fn test_parse_simple_select() {
    let tq = parse_as!("SELECT ip, hostname FROM hosts", Table);
    assert_eq!(tq.table, "hosts");
    assert_eq!(tq.columns.len(), 2);
}

fn assert_unsupported_token(input: &str, token: &str) {
    let err = parse(input).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains(&format!(
        "token {token} is recognized but not supported in this position"
    )));
    assert!(!msg.contains("expected:"));
    assert!(
        matches!(err.kind, ParseErrorKind::UnsupportedToken { token: ref found } if found == token)
    );
}

#[test]
fn test_parse_create_unsupported_recognized_tokens_use_clear_error() {
    assert_unsupported_token("CREATE SELECT vt", "SELECT");
}

#[test]
fn test_parse_create_graph_document_and_collection_forms() {
    let graph = parse_as!("CREATE GRAPH g", CreateTable);
    assert_eq!(
        (graph.name.as_str(), graph.collection_model),
        ("g", CollectionModel::GRAPH)
    );
    let document = parse_as!("CREATE DOCUMENT docs", CreateTable);
    assert_eq!(
        (document.name.as_str(), document.collection_model),
        ("docs", CollectionModel::Document)
    );
    let c = parse_as!("CREATE COLLECTION c KIND graph", CreateCollection);
    assert_eq!(
        (c.name.as_str(), c.kind.as_str(), c.if_not_exists),
        ("c", "graph", false)
    );
    assert!(c.allowed_signers.is_empty());
    assert_eq!(
        parse_as!("CREATE COLLECTION c KIND mystery", CreateCollection).kind,
        "mystery"
    );
    let turbo = parse_as!(
        "CREATE COLLECTION turbo_embeddings KIND vector.turbo DIM 1536 METRIC IP",
        CreateCollection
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
            Some(DistanceMetric::InnerProduct)
        )
    );
    let (pk_a, pk_b) = ("11".repeat(32), "22".repeat(32));
    let signed = parse_as!(
        &format!("CREATE COLLECTION sc KIND graph SIGNED_BY ('{pk_a}', '{pk_b}')"),
        CreateCollection
    );
    assert_eq!(signed.name, "sc");
    assert_eq!(signed.allowed_signers, [[0x11u8; 32], [0x22u8; 32]]);
    let bad = format!(
        "CREATE COLLECTION sc KIND graph SIGNED_BY ('{}')",
        "g".repeat(64)
    );
    assert_parse_errs(&[
        "CREATE COLLECTION sc KIND graph SIGNED_BY ()",
        "CREATE COLLECTION sc KIND graph SIGNED_BY ('deadbeef')",
        &bad,
        "ALTER COLLECTION sc ADD SIGNER 'deadbeef'",
    ]);
    let (pk_add, pk_rev) = ("44".repeat(32), "55".repeat(32));
    assert!(matches!(
        parse_alter_op(&format!("ALTER COLLECTION sc ADD SIGNER '{pk_add}'"), "sc"),
        AlterOperation::AddSigner { pubkey } if pubkey == [0x44u8; 32]
    ));
    assert!(matches!(
        parse_alter_op(&format!("ALTER COLLECTION sc REVOKE SIGNER '{pk_rev}'"), "sc"),
        AlterOperation::RevokeSigner { pubkey } if pubkey == [0x55u8; 32]
    ));
    let chain = parse_as!(
        "CREATE COLLECTION audit_log KIND blockchain",
        CreateCollection
    );
    assert_eq!(
        (chain.name.as_str(), chain.kind.as_str()),
        ("audit_log", "blockchain")
    );
    assert!(chain.allowed_signers.is_empty());
    let pk = "33".repeat(32);
    let chain_signed = parse_as!(
        &format!("CREATE COLLECTION audit_log KIND blockchain SIGNED_BY ('{pk}')"),
        CreateCollection
    );
    assert_eq!(chain_signed.kind, "blockchain");
    assert_eq!(chain_signed.allowed_signers, [[0x33u8; 32]]);
    assert_as!(
        "CREATE HLL h PRECISION 14",
        ProbabilisticCommand,
        ProbabilisticCommand::CreateHll { name, precision: 14, .. } if name == "h"
    );
}

#[test]
fn test_parse_alter_collection_set_unset_retention() {
    for (sql, expected_ms) in [
        (
            "ALTER COLLECTION events SET RETENTION 7 DAYS",
            7 * 86_400_000,
        ),
        ("ALTER COLLECTION events SET RETENTION 30 m", 30 * 60_000),
        ("ALTER TABLE events SET RETENTION 1 h", 3_600_000),
    ] {
        assert!(matches!(
            parse_alter_op(sql, "events"),
            AlterOperation::SetRetention { duration_ms, column: None } if duration_ms == expected_ms
        ));
    }
    assert!(matches!(
        parse_alter_op("ALTER COLLECTION events UNSET RETENTION", "events"),
        AlterOperation::UnsetRetention
    ));
    assert!(matches!(
        parse_alter_op(r#"ALTER TABLE events SET RETENTION 7 DAYS ON "Event Time""#, "events"),
        AlterOperation::SetRetention { duration_ms: 604_800_000, column: Some(col) } if col == "Event Time"
    ));
    assert_parse_errs(&[
        "ALTER TABLE events SET RETENTION 7 DAYS ON",
        "ALTER COLLECTION events SET RETENTION",
        "ALTER COLLECTION events UNSET",
    ]);
}

#[test]
fn test_parse_create_vector_forms() {
    let vector = parse_as!("CREATE VECTOR embeddings DIM 4", CreateVector);
    assert_eq!(
        (vector.name.as_str(), vector.dimension, vector.metric),
        ("embeddings", 4, DistanceMetric::Cosine)
    );
    assert_eq!(
        parse_as!("CREATE VECTOR embeddings DIM 4 METRIC cosine", CreateVector).metric,
        DistanceMetric::Cosine
    );
    let err = parse("CREATE VECTOR embeddings DIM 4 METRIC unknown")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Unknown distance metric: unknown")
            && err.contains("L2, COSINE, INNER_PRODUCT")
    );
    assert_err_contains("CREATE VECTOR embeddings", "DIM");
}

#[test]
fn test_parse_unsupported_recognized_tokens_in_other_statement_positions() {
    assert_unsupported_token("DROP SELECT vt", "SELECT");
    assert_unsupported_token("ALTER VECTOR vt ADD COLUMN x INTEGER", "VECTOR");
}

#[test]
fn qualified_keyword_columns_preserve_quoted_case() {
    let table = parse_as!(
        r#"SELECT p.KEY, p."KEY" FROM peers p WHERE p.key = 'peer'"#,
        Table
    );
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
}

#[test]
fn test_parse_aggregate_keywords_as_column_identifiers() {
    let expected = ["word", "count", "sum", "avg", "min", "max"];
    let table = parse_as!(
        "CREATE TABLE tw (word TEXT, count INTEGER, sum INTEGER, avg INTEGER, min INTEGER, max INTEGER)",
        CreateTable
    );
    assert_eq!(
        table
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    let insert = parse_as!(
        "INSERT INTO tw (word, count, sum, avg, min, max) VALUES ('wolf', 5, 6, 7, 8, 9)",
        Insert
    );
    assert_eq!(insert.columns, expected);
    let table = parse_as!(
        "SELECT count, sum, avg, min, max, SUM(count), AVG(avg), MIN(min), MAX(max) FROM tw",
        Table
    );
    assert!(matches!(
        &table.columns[0],
        Projection::Field(FieldRef::TableColumn { column, .. }, _) if column == "count"
    ));
    assert!(matches!(
        &table.columns[5],
        Projection::Function(name, args)
            if name == "SUM"
                && matches!(args.first(), Some(Projection::Field(FieldRef::TableColumn { column, .. }, _)) if column == "count")
    ));
}

#[test]
fn insert_on_conflict_do_select_round_trips() {
    let sql = "INSERT INTO users (email) VALUES ('ada@example.com') ON CONFLICT (email) DO SELECT RETURNING rid, email";
    let query = parse(sql).expect("");
    let QueryExpr::Insert(insert) = &query else {
        panic!()
    };
    assert_eq!(
        insert.on_conflict.as_ref().expect("").action,
        crate::ast::OnConflictAction::DoSelect
    );
    let rendered = crate::renderer::render(&query);
    assert_eq!(rendered, sql);
    parse(&rendered).expect("");
}

#[test]
fn insert_on_conflict_do_select_requires_target_returning_and_single_row() {
    for (sql, expected) in [
        (
            "INSERT INTO users (id) VALUES (1) ON CONFLICT DO SELECT RETURNING id",
            "requires a column target",
        ),
        (
            "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO SELECT",
            "requires RETURNING",
        ),
        (
            "INSERT INTO users (id) VALUES (1), (2) ON CONFLICT (id) DO SELECT RETURNING id",
            "requires a single table row",
        ),
    ] {
        assert_err_contains(sql, expected);
    }
}

#[test]
fn insert_on_conflict_do_nothing_is_preserved_in_the_ast() {
    let insert = parse_as!(
        "INSERT INTO users (email) VALUES ('a@example.com') ON CONFLICT DO NOTHING",
        Insert
    );
    assert!(matches!(
        insert.on_conflict,
        Some(crate::ast::OnConflictClause {
            target: None,
            target_predicate: None,
            action: crate::ast::OnConflictAction::DoNothing
        })
    ));
}

#[test]
fn insert_on_conflict_column_target_is_preserved_in_the_ast() {
    let insert = parse_as!(
        "INSERT INTO users (tenant_id, email) VALUES (7, 'a@example.com') ON CONFLICT (tenant_id, email) DO NOTHING",
        Insert
    );
    assert!(matches!(
        insert.on_conflict,
        Some(crate::ast::OnConflictClause { target: Some(columns), target_predicate: None, action: crate::ast::OnConflictAction::DoNothing })
            if columns == ["tenant_id", "email"]
    ));
}

#[test]
fn insert_on_conflict_do_update_preserves_excluded_assignments() {
    let insert = parse_as!(
        "INSERT INTO users (email, name) VALUES ('a@example.com', 'Ada') ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name",
        Insert
    );
    let Some(crate::ast::OnConflictClause {
        target: Some(target),
        target_predicate: None,
        action: crate::ast::OnConflictAction::DoUpdate { assignments, .. },
    }) = insert.on_conflict
    else {
        panic!();
    };
    assert_eq!(target, ["email"]);
    assert!(matches!(
        assignments.as_slice(),
        [(column, Expr::Column { field: FieldRef::TableColumn { table, column: source }, .. })]
            if column == "name" && table.eq_ignore_ascii_case("excluded") && source == "name"
    ));
}

#[test]
fn insert_on_conflict_do_update_accepts_a_bound_parameter() {
    let insert = parse_as!(
        "INSERT INTO messages (id, payload) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET payload = ?",
        Insert
    );
    let Some(crate::ast::OnConflictClause {
        target: Some(target),
        target_predicate: None,
        action: crate::ast::OnConflictAction::DoUpdate { assignments, .. },
    }) = insert.on_conflict
    else {
        panic!();
    };
    assert_eq!(target, ["id"]);
    assert_eq!(assignments.len(), 1);
    assert_eq!(assignments[0].0, "payload");
}

#[test]
fn insert_on_conflict_target_where_predicate_is_preserved_in_the_ast() {
    let insert = parse_as!(
        "INSERT INTO users (email, deleted_at) VALUES ('a@example.com', NULL) ON CONFLICT (email) WHERE deleted_at IS NULL DO NOTHING",
        Insert
    );
    let Some(crate::ast::OnConflictClause {
        target: Some(target),
        target_predicate: Some(pred),
        action: crate::ast::OnConflictAction::DoNothing,
    }) = insert.on_conflict
    else {
        panic!();
    };
    assert_eq!(target, ["email"]);
    assert!(matches!(pred.as_ref(), Expr::IsNull { negated: false, .. }));
}

#[test]
fn insert_on_conflict_do_update_requires_a_conflict_target() {
    assert_err_contains(
        "INSERT INTO users (email, name) VALUES ('a@example.com', 'Ada') ON CONFLICT DO UPDATE SET name = EXCLUDED.name",
        "requires a column target",
    );
}

#[test]
fn test_parse_arithmetic_projection_sub() {
    let tq = parse_as!("SELECT a - b FROM t", Table);
    assert_eq!(tq.columns.len(), 1);
    assert_eq!(assert_first_fn(&tq, "SUB").len(), 2);
}

#[test]
fn test_parse_arithmetic_projection_chain() {
    let tq = parse_as!("SELECT a - b - c FROM t", Table);
    assert!(matches!(&assert_first_fn(&tq, "SUB")[0], Projection::Function(n, _) if n == "SUB"));
}

#[test]
fn test_parse_cast_column_to_text() {
    let tq = parse_as!("SELECT CAST(age AS TEXT) FROM users", Table);
    assert_eq!(tq.columns.len(), 1);
    let args = assert_first_fn(&tq, "CAST");
    assert_eq!(args.len(), 2);
    let is_col = |p: &Projection, name: &str| {
        matches!(p, Projection::Column(c) if c == name)
            || matches!(p, Projection::Field(FieldRef::TableColumn { column, .. }, _) if column == name)
    };
    assert!(is_col(&args[0], "age"));
    assert!(is_col(&args[1], "TYPE:TEXT"));
}

#[test]
fn test_parse_cast_with_alias() {
    let tq = parse_as!("SELECT CAST(score AS INT) AS score_int FROM matches", Table);
    assert!(
        matches!(&assert_first_fn(&tq, "CAST:score_int")[1], Projection::Column(c) if c == "TYPE:INT" || c == "TYPE:INTEGER")
    );
}

#[test]
fn test_parse_cast_literal_integer() {
    let tq = parse_as!("SELECT CAST(42 AS TEXT) FROM users", Table);
    let args = assert_first_fn(&tq, "CAST");
    assert!(matches!(&args[0], Projection::Column(c) if c == "LIT:42"));
    assert!(matches!(&args[1], Projection::Column(c) if c == "TYPE:TEXT"));
}

#[test]
fn test_parse_money_scalar_function() {
    let tq = parse_as!("SELECT MONEY('BTC 0.125') FROM wallets", Table);
    assert_eq!(assert_first_fn(&tq, "MONEY").len(), 1);
}

#[test]
fn test_parse_between_with_column_bounds() {
    let tq = parse_as!(
        "SELECT * FROM sensors WHERE temp BETWEEN min_temp AND max_temp",
        Table
    );
    let Some(Filter::And(left, right)) = tq.filter else {
        panic!("{:?}", tq.filter)
    };
    assert!(matches!(
        (&*left, &*right),
        (
            Filter::CompareFields { op: CompareOp::Ge, right: FieldRef::TableColumn { column: lo, .. }, .. },
            Filter::CompareFields { op: CompareOp::Le, right: FieldRef::TableColumn { column: hi, .. }, .. },
        ) if lo == "min_temp" && hi == "max_temp"
    ));
}

#[test]
fn test_parse_between_literal_bounds_preserved() {
    assert!(matches!(
        parse_as!("SELECT * FROM sensors WHERE temp BETWEEN 10 AND 20", Table).filter,
        Some(Filter::Between { .. })
    ));
}

#[test]
fn test_parse_between_mixed_bounds() {
    let Some(Filter::And(left, right)) = parse_as!(
        "SELECT * FROM sensors WHERE temp BETWEEN 0 AND max_temp",
        Table
    )
    .filter
    else {
        panic!();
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
}

#[test]
fn test_parse_compare_rhs_bare_identifier_uses_compare_fields() {
    let tq = parse_as!("SELECT * FROM sensors WHERE temp = max_temp", Table);
    assert!(matches!(
        tq.filter,
        Some(Filter::CompareFields { op: CompareOp::Eq, right: FieldRef::TableColumn { table, column }, .. })
            if table.is_empty() && column == "max_temp"
    ));
}

#[test]
fn test_parse_compare_rhs_column_expression_stays_compare_expr() {
    assert!(matches!(
        parse_as!("SELECT * FROM sensors WHERE temp = max_temp + 1", Table).filter,
        Some(Filter::CompareExpr { .. })
    ));
}

#[test]
fn test_parse_compare_rhs_current_timestamp_expression_stays_compare_expr() {
    let tq = parse_as!(
        "SELECT * FROM sensors WHERE created_at >= CURRENT_TIMESTAMP - 86400000",
        Table
    );
    let Some(Filter::CompareExpr {
        rhs: Expr::BinaryOp { lhs, .. },
        ..
    }) = tq.filter
    else {
        panic!();
    };
    assert!(
        matches!(*lhs, Expr::FunctionCall { name, args, .. } if name == "CURRENT_TIMESTAMP" && args.is_empty())
    );
}

#[test]
fn test_parse_cast_lowercase_keyword() {
    let tq = parse_as!("SELECT cast(age as float) FROM users", Table);
    assert!(matches!(&assert_first_fn(&tq, "CAST")[1], Projection::Column(c) if c == "TYPE:FLOAT"));
}

cmd_tests! { Table =>
    test_parse_select_star("SELECT * FROM hosts") => t if t.table == "hosts" && t.columns.is_empty(),
    test_parse_table_function_single_arg("SELECT * FROM components(g)") =>
        t if t.table == "components" && matches!(&t.source, Some(TableSource::Function { name, args, named_args }) if name == "components" && args == &["g"] && named_args.is_empty()),
    test_parse_table_function_multiple_args("SELECT * FROM components(g, h)") =>
        t if matches!(&t.source, Some(TableSource::Function { name, args, named_args }) if name == "components" && args == &["g", "h"] && named_args.is_empty()),
    test_parse_red_diff_tvf_with_string_commitish_args("SELECT * FROM red.diff('a', 'b')") =>
        t if t.table == "red.diff" && matches!(&t.source, Some(TableSource::Function { name, args, .. }) if name == "red.diff" && args == &["a", "b"]),
    test_parse_select_star_from_asterisk_defaults_to_any("SELECT * FROM *") => t if t.table == "*",
    test_parse_select_without_from_defaults_to_any("SELECT *") =>
        t if t.table == "any" && t.columns.is_empty() && t.alias.is_none(),
    test_parse_select_without_from_with_where_defaults_to_any("SELECT * WHERE passport = 'ABC123123'") =>
        t if t.table == "any" && matches!(&t.filter, Some(Filter::Compare { field: FieldRef::TableColumn { column, .. }, op: CompareOp::Eq, .. }) if column == "passport"),
    test_parse_select_with_alias("SELECT h.ip FROM hosts h") => t if t.table == "hosts" && t.alias.as_deref() == Some("h"),
    test_parse_select_any_with_alias("SELECT * FROM ANY u") => t if t.table == "ANY" && t.alias.as_deref() == Some("u"),
    test_parse_select_entity_with_alias("SELECT * FROM entity e") => t if t.table == "entity" && t.alias.as_deref() == Some("e"),
    test_parse_select_with_where("SELECT ip FROM hosts WHERE os = 'Linux'") => t if t.filter.is_some(),
    test_parse_select_any_with_where("SELECT * FROM ANY WHERE _entity_type = 'graph_node'") => t if t.table == "ANY" && t.filter.is_some(),
    test_parse_select_any_with_alias_where_order_limit("SELECT u._entity_type FROM ANY u WHERE u._entity_type = 'vector' ORDER BY u._score DESC LIMIT 10") =>
        t if t.table == "ANY" && t.alias.as_deref() == Some("u") && t.filter.is_some() && t.order_by.len() == 1 && !t.order_by[0].ascending && t.limit == Some(10),
    test_parse_select_alt_any_with_where("SELECT * FROM _any WHERE _entity_type = 'vector'") => t if t.table == "_any" && t.alias.is_none() && t.filter.is_some(),
    test_parse_select_all_with_where("SELECT * FROM all WHERE _entity_type = 'vector'") => t if t.table == "all" && t.alias.is_none() && t.filter.is_some(),
    test_parse_select_all_keyword_with_where("SELECT * FROM ALL WHERE _entity_type = 'vector'") => t if t.table == "all" && t.alias.is_none() && t.filter.is_some(),
    test_parse_select_any_with_capabilities_in("SELECT * FROM ANY WHERE _capabilities IN ('vector', 'graph_node', 'document')") =>
        t if matches!(t.filter, Some(Filter::In { .. })),
    test_parse_select_universal_with_where("SELECT * FROM UNIVERSAL WHERE _entity_type = 'vector'") => t if t.table == "UNIVERSAL" && t.filter.is_some(),
    test_parse_select_mixed_with_where("SELECT * FROM mixed WHERE _entity_type = 'document'") => t if t.table == "mixed" && t.filter.is_some(),
    test_parse_select_entity_with_where("SELECT * FROM ENTITY WHERE _entity_type = 'document'") => t if t.table == "ENTITY" && t.alias.is_none() && t.filter.is_some(),
    test_parse_select_entity_lowercase_without_from_alias("SELECT * FROM entity e") => t if t.table == "entity" && t.alias.as_deref() == Some("e"),
    test_parse_select_with_order_limit("SELECT ip FROM hosts ORDER BY created_at DESC LIMIT 10") =>
        t if t.order_by.len() == 1 && !t.order_by[0].ascending && t.limit == Some(10),
    test_parse_where_and_or("SELECT * FROM hosts WHERE os = 'Linux' AND status = 'active'") => t if matches!(t.filter, Some(Filter::And(_, _))),
    test_parse_where_between("SELECT * FROM hosts WHERE port BETWEEN 80 AND 443") => t if matches!(t.filter, Some(Filter::Between { .. })),
    test_parse_where_in("SELECT * FROM hosts WHERE os IN ('Linux', 'Windows')") => t if matches!(&t.filter, Some(Filter::In { values, .. }) if values.len() == 2),
    test_parse_where_like("SELECT * FROM hosts WHERE hostname LIKE '%server%'") => t if matches!(t.filter, Some(Filter::Like { .. })),
    test_parse_where_not_like("SELECT * FROM hosts WHERE hostname NOT LIKE 'a%'") => t if matches!(&t.filter, Some(Filter::Not(i)) if matches!(**i, Filter::Like { .. })),
    test_parse_where_not_in("SELECT * FROM t1 WHERE a NOT IN (1, 3)") => t if matches!(&t.filter, Some(Filter::Not(i)) if matches!(**i, Filter::In { .. })),
}

#[test]
fn test_parse_table_function_rejects_zero_args() {
    assert!(parse("SELECT * FROM components()")
        .unwrap_err()
        .message
        .contains("requires at least one argument"));
}

#[test]
fn test_parse_table_function_rejects_unclosed_paren() {
    assert_parse_errs(&["SELECT * FROM components(g", "SELECT * FROM components(g,"]);
}

#[test]
fn test_parse_select_without_from_with_trailing_identifier_errors() {
    assert_err_contains("SELECT * docs", "Unexpected token after query");
}

#[test]
fn test_parse_select_any_document_path_projection() {
    let tq = parse_as!("SELECT payload.name FROM ANY", Table);
    assert_eq!(tq.table, "ANY");
    assert_first_col(&tq, "payload", "name");
}

#[test]
fn test_parse_select_any_nested_document_path_projection() {
    let tq = parse_as!("SELECT payload.owner.name FROM ANY", Table);
    assert_eq!(tq.table, "ANY");
    assert_first_col(&tq, "payload", "owner.name");
}

#[test]
fn test_parse_select_table_alias_nested_document_path_projection() {
    let tq = parse_as!("SELECT d.payload.owner.name FROM docs AS d", Table);
    assert!(tq.table == "docs" && tq.alias.as_deref() == Some("d"));
    assert_first_col(&tq, "d", "payload.owner.name");
}

#[test]
fn not_between_is_the_negation_of_between() {
    for (infix, prefix) in [
        ("a NOT BETWEEN 1 AND 3", "NOT (a BETWEEN 1 AND 3)"),
        (
            "a NOT BETWEEN 1 AND 3 AND b = 2",
            "NOT (a BETWEEN 1 AND 3) AND b = 2",
        ),
    ] {
        let filter = |cond: &str| {
            format!(
                "{:?}",
                parse_as!(&format!("SELECT * FROM t1 WHERE {cond}"), Table)
                    .filter
                    .expect("")
            )
        };
        assert_eq!(filter(infix), filter(prefix));
    }
    assert_parse_errs(&[
        "SELECT * FROM t1 WHERE a NOT 3",
        "SELECT * FROM t1 WHERE a NOT BETWEEN 1",
    ]);
}

cmd_tests! { Graph =>
    test_parse_simple_match("MATCH (h:Host) RETURN h") =>
        g if g.pattern.nodes.len() == 1 && g.pattern.nodes[0].alias == "h" && g.pattern.nodes[0].node_label.as_deref() == Some("host"),
    test_parse_match_with_edge("MATCH (h:Host)-[:HAS_SERVICE]->(s:Service) RETURN h, s") =>
        g if g.pattern.nodes.len() == 2 && g.pattern.edges.len() == 1 && g.pattern.edges[0].edge_label.as_deref() == Some("has_service") && g.pattern.edges[0].direction == EdgeDirection::Outgoing,
    test_parse_match_canonicalizes_edge_label_aliases("MATCH (a)-[:CONNECTS]->(b) RETURN a, b") =>
        g if g.pattern.edges.len() == 1 && g.pattern.edges[0].edge_label.as_deref() == Some("connects_to"),
    test_parse_match_variable_length("MATCH (a)-[*1..5]->(b) RETURN a, b") =>
        g if g.pattern.edges[0].min_hops == 1 && g.pattern.edges[0].max_hops == 5,
    test_parse_match_incoming_edge("MATCH (a)<-[:CONTAINS]-(b) RETURN a, b") =>
        g if g.pattern.edges[0].direction == EdgeDirection::Incoming,
    test_parse_match_limit("MATCH (n) RETURN n LIMIT 1") => g if g.limit == Some(1),
    test_parse_match_limit_zero("MATCH (n) RETURN n LIMIT 0") => g if g.limit == Some(0),
}

#[test]
fn test_parse_match_limit_rejects_negative_and_non_integer() {
    assert_err_contains("MATCH (n) RETURN n LIMIT -1", "MATCH LIMIT");
    assert_err_contains("MATCH (n) RETURN n LIMIT nope", "integer");
}

#[test]
fn test_parse_path_query() {
    let pq = parse_as!(
        "PATH FROM host('192.168.1.1') TO host('10.0.0.1') VIA [:AUTH_ACCESS]",
        Path
    );
    assert_eq!(pq.via, ["auth_access"]);
}

cmd_tests! { Join =>
    test_parse_join_query("FROM hosts h JOIN GRAPH (n:Host)-[:AFFECTED_BY]->(v) AS g ON h.ip = n.id") =>
        j if matches!(*j.left, QueryExpr::Table(_)) && matches!(j.right.as_ref(), QueryExpr::Graph(gq) if gq.alias.as_deref() == Some("g")),
    test_parse_join_with_universal_left_alias("FROM ANY a JOIN GRAPH (n:Host)-[:AFFECTED_BY]->(v) ON a._entity_id = n.id") =>
        j if matches!(&*j.left, QueryExpr::Table(tq) if tq.alias.as_deref() == Some("a")) && matches!(*j.right, QueryExpr::Graph(_)),
    test_parse_join_with_universal_right_alias("FROM hosts h JOIN ANY a ON h.id = a._entity_id RETURN h.id, a._score") =>
        j if matches!(&*j.right, QueryExpr::Table(tq) if tq.table == "ANY" && tq.alias.as_deref() == Some("a")),
    test_parse_join_with_all_keyword("FROM docs d JOIN ALL a ON d.id = a._entity_id WHERE a._entity_type = 'vector' LIMIT 2") =>
        j if matches!(&*j.right, QueryExpr::Table(tq) if tq.table == "all" && tq.alias.as_deref() == Some("a")) && j.filter.is_some(),
    test_parse_left_join("FROM hosts h LEFT JOIN GRAPH (n:Host) ON h.ip = n.id") =>
        j if j.join_type == JoinType::LeftOuter,
    test_parse_select_led_multiple_table_joins("SELECT u.name, o.total, r.name FROM users u JOIN orders o ON u.id = o.user_id JOIN regions r ON o.region_id = r.id") =>
        j if j.return_items.len() == 3 && matches!(j.left.as_ref(), QueryExpr::Join(_)),
    test_parse_join_vector_query("FROM docs d JOIN VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] LIMIT 5 AS sim ON d.id = sim.entity_id RETURN d.id, sim.score") =>
        j if matches!(*j.left, QueryExpr::Table(_)) && matches!(j.right.as_ref(), QueryExpr::Vector(v) if v.alias.as_deref() == Some("sim")) && j.limit.is_none() && j.return_.len() == 2,
    test_parse_join_vector_query_with_implicit_alias("FROM docs d JOIN VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] LIMIT 5 sim ON d.id = sim.entity_id RETURN d.id, sim.score") =>
        j if matches!(j.right.as_ref(), QueryExpr::Vector(v) if v.alias.as_deref() == Some("sim")),
    test_parse_join_path_query("FROM hosts h JOIN PATH FROM host('host:a') TO host('host:b') LIMIT 4 AS p ON h.id = p.entity_id WHERE h.status = 'active' RETURN h.id, p.entity_id") =>
        j if matches!(*j.left, QueryExpr::Table(_)) && matches!(j.right.as_ref(), QueryExpr::Path(p) if p.alias.as_deref() == Some("p")) && j.filter.is_some() && j.return_.len() == 2,
    test_parse_join_path_query_with_implicit_alias("FROM hosts h JOIN PATH FROM host('host:a') TO host('host:b') LIMIT 4 p ON h.id = p.entity_id RETURN h.id, p.entity_id") =>
        j if matches!(j.right.as_ref(), QueryExpr::Path(p) if p.alias.as_deref() == Some("p")),
    test_parse_join_hybrid_query("FROM docs d JOIN HYBRID SELECT * FROM hosts VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] FUSION RERANK AS hy ON d.id = hy.entity_id RETURN d.id, hy.score") =>
        j if matches!(*j.left, QueryExpr::Table(_)) && matches!(j.right.as_ref(), QueryExpr::Hybrid(h) if h.alias.as_deref() == Some("hy")) && j.return_.len() == 2,
    test_parse_join_hybrid_query_with_implicit_alias("FROM docs d JOIN HYBRID SELECT * FROM hosts VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] FUSION RERANK h ON d.id = h.entity_id RETURN d.id, h.score") =>
        j if matches!(j.right.as_ref(), QueryExpr::Hybrid(h) if h.alias.as_deref() == Some("h")),
}

#[test]
fn test_parse_table_join_variants_and_from_subquery() {
    let join = parse_as!(
        "FROM users u RIGHT OUTER JOIN orders o ON u.id = o.user_id RETURN u.id, o.id",
        Join
    );
    assert!(join.join_type == JoinType::RightOuter && join.return_.len() == 2);
    let join = parse_as!(
        "FROM users u FULL OUTER JOIN profiles p ON u.id = p.user_id WHERE p.id IS NOT NULL",
        Join
    );
    assert!(join.join_type == JoinType::FullOuter && join.filter.is_some());
    let t = parse_as!("FROM ANY LIMIT $1 OFFSET $2", Table);
    assert!(
        t.limit.is_none()
            && t.limit_param == Some(0)
            && t.offset.is_none()
            && t.offset_param == Some(1)
    );
    let join = parse_as!("FROM users u CROSS JOIN regions r LIMIT 5 OFFSET 2", Join);
    assert!(join.join_type == JoinType::Cross && join.limit == Some(5) && join.offset == Some(2));
    let t = parse_as!(
        "FROM (SELECT id FROM users WHERE active = true) AS u RETURN u.id",
        Table
    );
    assert!(
        t.table == "__subq_u"
            && t.alias.as_deref() == Some("u")
            && t.columns.len() == 1
            && t.source.is_some()
    );
    assert!(parse("FROM (MATCH (n) RETURN n) AS g").is_err());
}

#[test]
fn test_parse_select_led_table_join_variants() {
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
        let j = parse_as!(sql, Join);
        assert!(j.join_type == expected && j.return_items.len() == 2 && j.return_.len() == 2);
        assert!(
            matches!(j.left.as_ref(), QueryExpr::Table(l) if l.select_items.is_empty() && l.columns.is_empty())
        );
    }
}

#[test]
fn test_parse_inner_join_on_keeps_every_condition() {
    let join = |on: &str| {
        parse_as!(
            &format!("SELECT u.id FROM users u JOIN orders o ON {on}"),
            Join
        )
    };
    let key = |on: &str| match (join(on).on.left_field, join(on).on.right_field) {
        (
            FieldRef::TableColumn {
                table: t1,
                column: c1,
            },
            FieldRef::TableColumn {
                table: t2,
                column: c2,
            },
        ) => {
            format!("{t1}.{c1}={t2}.{c2}")
        }
        other => panic!("{other:?}"),
    };
    let total = Some(Filter::Compare {
        field: FieldRef::column("o", "total"),
        op: CompareOp::Eq,
        value: Value::Integer(50),
    });
    for on in [
        "u.id = o.user_id AND o.total = 50",
        "o.total = 50 AND u.id = o.user_id",
        "(u.id = o.user_id AND o.total = 50)",
        "(u.id = o.user_id) AND (o.total = 50)",
    ] {
        assert_eq!(join(on).join_type, JoinType::Inner);
        assert_eq!(key(on), "u.id=o.user_id");
        assert_eq!(join(on).filter, total);
    }
    assert_eq!(join("u.id = o.user_id").filter, None);
    let on = "u.id = u.boss AND o.user_id = u.id";
    assert_eq!(key(on), "o.user_id=u.id");
    assert_eq!(
        join(on).filter,
        Some(Filter::CompareFields {
            left: FieldRef::column("u", "id"),
            op: CompareOp::Eq,
            right: FieldRef::column("u", "boss"),
        })
    );
    assert_eq!(key("id = user_id AND o.total = 50"), ".id=.user_id");
    for on in [
        "o.total = 50",
        "u.id = u.boss",
        "u.id = o.user_id OR o.total = 50",
        "1 = 1",
        "TRUE",
    ] {
        assert!(join(on).join_type == JoinType::Cross && join(on).filter.is_some());
    }
    let Some(Filter::And(first, _)) =
        join("u.id = o.user_id AND o.total = 50 WHERE u.id = 1").filter
    else {
        panic!();
    };
    assert_eq!(Some(*first), total);
}

#[test]
fn test_parse_join_on_refuses_a_value_as_join_key() {
    for sql in [
        "SELECT u.id FROM users u LEFT JOIN orders o ON o.total = 50",
        "SELECT u.id FROM users u LEFT JOIN orders o ON 1 = 1",
        "SELECT u.id FROM users u RIGHT JOIN orders o ON o.state = 'open'",
        "SELECT u.id FROM users u FULL JOIN orders o ON o.open = true",
        "SELECT u.id FROM users u FULL JOIN orders o ON NULL = o.total",
        "SELECT u.id FROM users u LEFT JOIN orders o ON o.total = $1",
        "FROM hosts h JOIN GRAPH (n:Host) ON 2 = n.id",
    ] {
        assert_err_contains(sql, "not a value");
    }
}

#[test]
fn test_parse_vector_search_join_graph() {
    let join = parse_as!(
        "FROM (VECTOR SEARCH embeddings SIMILAR TO [1, 0] LIMIT 5) AS sim \
         JOIN GRAPH (n:Person) ON sim.content = n.id RETURN sim.score, n.name",
        Join
    );
    assert!(
        matches!(join.left.as_ref(), QueryExpr::Vector(v) if v.alias.as_deref() == Some("sim") && v.k == 5)
    );
    assert!(matches!(join.right.as_ref(), QueryExpr::Graph(_)) && join.return_items.len() == 2);
    assert!(matches!(
        join.return_.as_slice(),
        [
            Projection::Field(FieldRef::TableColumn { table, column }, _),
            Projection::Field(FieldRef::NodeProperty { alias, property }, _),
        ] if table == "sim" && column == "score" && alias == "n" && property == "name"
    ));
}

cmd_tests! { Vector =>
    test_parse_simple_vector_query("VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2, 0.3] LIMIT 10") =>
        v if v.collection == "embeddings" && v.k == 10 && matches!(&v.query_vector, VectorSource::Literal(vec) if vec.len() == 3 && (vec[0] - 0.1).abs() < 0.001),
    test_parse_vector_query_with_text("VECTOR SEARCH cve_embeddings SIMILAR TO 'remote code execution' LIMIT 5") =>
        v if v.collection == "cve_embeddings" && v.k == 5 && matches!(&v.query_vector, VectorSource::Text(t) if t == "remote code execution"),
    test_parse_vector_query_with_filter("VECTOR SEARCH docs SIMILAR TO [0.5, 0.5] WHERE source = 'nmap' LIMIT 20") =>
        v if v.collection == "docs" && matches!(&v.filter, Some(MetadataFilter::Eq(f, val)) if f == "source" && *val == MetadataValue::String("nmap".into())),
    test_parse_vector_query_with_metric("VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] METRIC COSINE LIMIT 5") =>
        v if v.metric == Some(DistanceMetric::Cosine),
    test_parse_vector_query_full("VECTOR SEARCH knowledge SIMILAR TO 'vulnerability scan' WHERE severity >= 7 AND type = 'CVE' METRIC L2 THRESHOLD 0.5 INCLUDE VECTORS INCLUDE METADATA LIMIT 100") =>
        v if v.collection == "knowledge" && v.k == 100 && v.filter.is_some() && v.metric == Some(DistanceMetric::L2) && v.threshold == Some(0.5) && v.include_vectors && v.include_metadata,
}

#[test]
fn test_parse_vector_query_with_subquery() {
    let vq = parse_as!(
        "VECTOR SEARCH embeddings SIMILAR TO (VECTOR SEARCH seeds SIMILAR TO [1.0, 0.0] LIMIT 1) LIMIT 3",
        Vector
    );
    assert!(vq.collection == "embeddings" && vq.k == 3);
    let VectorSource::Subquery(expr) = vq.query_vector else {
        panic!()
    };
    let QueryExpr::Vector(inner) = *expr else {
        panic!()
    };
    assert!(inner.collection == "seeds" && inner.k == 1);
    assert!(matches!(inner.query_vector, VectorSource::Literal(v) if v == [1.0, 0.0]));
}

#[test]
fn test_parse_hybrid_query() {
    let hq = parse_as!(
        "HYBRID SELECT * FROM hosts WHERE os = 'Linux' VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] FUSION RERANK(0.7) LIMIT 50",
        Hybrid
    );
    assert!(matches!(*hq.structured, QueryExpr::Table(_)));
    assert_eq!(
        (hq.vector.collection.as_str(), hq.limit),
        ("embeddings", Some(50))
    );
    assert!(matches!(hq.fusion, FusionStrategy::Rerank { weight } if (weight - 0.7).abs() < 0.01));
}

#[test]
fn test_parse_hybrid_with_graph() {
    let hq = parse_as!(
        "HYBRID MATCH (h:Host)-[:HAS_SERVICE]->(s:Service) RETURN h, s \
         VECTOR SEARCH service_vectors SIMILAR TO 'ssh vulnerable' FUSION RRF(60) LIMIT 20",
        Hybrid
    );
    assert!(matches!(*hq.structured, QueryExpr::Graph(_)));
    assert_eq!(hq.vector.collection, "service_vectors");
    assert!(matches!(hq.fusion, FusionStrategy::RRF { k: 60 }));
}

#[test]
fn test_parse_fusion_strategies() {
    let p = "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION";
    assert_as!(&format!("{p} RERANK LIMIT 10"), Hybrid, hq if matches!(hq.fusion, FusionStrategy::Rerank { .. }));
    assert_as!(&format!("{p} RRF(30) LIMIT 10"), Hybrid, hq if matches!(hq.fusion, FusionStrategy::RRF { k: 30 }));
    assert_as!(&format!("{p} INTERSECTION LIMIT 10"), Hybrid, hq if matches!(hq.fusion, FusionStrategy::Intersection));
    assert_as!(
        &format!("{p} UNION(0.3, 0.7) LIMIT 10"),
        Hybrid,
        hq if matches!(hq.fusion, FusionStrategy::Union { structured_weight: s, vector_weight: v } if (s - 0.3).abs() < 0.01 && (v - 0.7).abs() < 0.01)
    );
}

#[test]
fn test_parse_fusion_strategy_identifier_forms() {
    let p = "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION";
    assert_as!(&format!("{p} FILTER_THEN_SEARCH LIMIT 10"), Hybrid, hq if matches!(hq.fusion, FusionStrategy::FilterThenSearch));
    assert_as!(&format!("{p} SEARCH_THEN_FILTER LIMIT 10"), Hybrid, hq if matches!(hq.fusion, FusionStrategy::SearchThenFilter));
    assert_as!(&format!("{p} RERANK(0.25) LIMIT 10"), Hybrid, hq if matches!(hq.fusion, FusionStrategy::Rerank { weight } if (weight - 0.25).abs() < 0.01));
    assert!(parse(&format!("{p} NOPE LIMIT 10")).is_err());
}

#[test]
fn test_parse_insert_single_row() {
    let iq = parse_as!(
        "INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01')",
        Insert
    );
    assert_eq!(
        (iq.table.as_str(), iq.values.len(), iq.values[0].len()),
        ("hosts", 1, 2)
    );
    assert_eq!(iq.columns, ["ip", "hostname"]);
    assert!(iq.returning.is_none());
}

#[test]
fn test_parse_insert_multi_row() {
    let iq = parse_as!(
        "INSERT INTO hosts (ip, port) VALUES ('10.0.0.1', 22), ('10.0.0.2', 80), ('10.0.0.3', 443)",
        Insert
    );
    assert_eq!((iq.table.as_str(), iq.values.len()), ("hosts", 3));
    assert_eq!(iq.columns, ["ip", "port"]);
    assert!(iq.values.iter().all(|row| row.len() == 2));
}

#[test]
fn test_parse_insert_returning_star() {
    let iq = parse_as!(
        "INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01') RETURNING *",
        Insert
    );
    assert_eq!(iq.returning, Some(vec![ReturningItem::All]));
}

#[test]
fn test_parse_insert_returning_columns() {
    let iq = parse_as!(
        "INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01') RETURNING ip, hostname",
        Insert
    );
    assert_eq!(
        iq.returning,
        Some(vec![
            ReturningItem::Column("ip".into()),
            ReturningItem::Column("hostname".into())
        ])
    );
}

#[test]
fn test_parse_insert_bare_returning_errors() {
    assert!(parse("INSERT INTO hosts (ip) VALUES ('10.0.0.1') RETURNING").is_err());
}

#[test]
fn test_parse_returning_expression_reports_not_yet_supported() {
    for sql in [
        "INSERT INTO hosts (id) VALUES (1) RETURNING id + 1",
        "UPDATE hosts SET id = 1 RETURNING UPPER(name)",
        "DELETE FROM hosts RETURNING name || '!'",
    ] {
        assert_err_contains(sql, "NOT_YET_SUPPORTED");
    }
}

#[test]
fn test_parse_update_returning_star() {
    let uq = parse_as!(
        "UPDATE hosts SET hostname = 'x' WHERE ip = '10.0.0.1' RETURNING *",
        Update
    );
    assert_eq!(uq.returning, Some(vec![ReturningItem::All]));
}

#[test]
fn test_parse_update_returning_columns() {
    let uq = parse_as!(
        "UPDATE hosts SET hostname = 'x' WHERE id = 1 RETURNING id, hostname",
        Update
    );
    assert_eq!(uq.returning.as_ref().expect("").len(), 2);
}

#[test]
fn test_parse_delete_returning_star() {
    let dq = parse_as!("DELETE FROM hosts WHERE id = 1 RETURNING *", Delete);
    assert_eq!(dq.returning, Some(vec![ReturningItem::All]));
}

#[test]
fn test_parse_delete_returning_columns() {
    let dq = parse_as!(
        "DELETE FROM hosts WHERE id = 1 RETURNING id, hostname",
        Delete
    );
    assert_eq!(dq.returning.as_ref().expect("").len(), 2);
}

#[test]
fn test_parse_insert_mixed_types() {
    let iq = parse_as!(
        "INSERT INTO metrics (name, value, active) VALUES ('cpu', 3.14, true)",
        Insert
    );
    assert!(matches!(
        iq.values[0].as_slice(),
        [Value::Text(_), Value::Float(_), Value::Boolean(true)]
    ));
}

#[test]
fn test_parse_insert_with_password_literal_constructor() {
    let iq = parse_as!(
        "INSERT INTO accounts (username, pw) VALUES ('alice', PASSWORD('MyP@ss123'))",
        Insert
    );
    assert_eq!(
        iq.values[0][1],
        Value::Password("@@plain@@MyP@ss123".into())
    );
}

#[test]
fn test_parse_insert_with_secret_literal_constructor() {
    let iq = parse_as!(
        "INSERT INTO creds (name, token) VALUES ('stripe', SECRET('sk_live_abc'))",
        Insert
    );
    assert_eq!(
        iq.values[0][1],
        Value::Secret(b"@@plain@@sk_live_abc".to_vec())
    );
}

#[test]
fn quoted_gateway_providers_preserve_identity_in_ai_clauses() {
    let insert = parse_as!(
        "INSERT INTO docs (body) VALUES ('hello') WITH AUTO EMBED (body) USING 'red-router' MODEL 'Provider/Embedding'",
        Insert
    );
    let ae = insert.auto_embed.expect("");
    assert_eq!(
        (ae.provider.as_str(), ae.model.as_deref()),
        ("red-router", Some("Provider/Embedding"))
    );
    assert_as!(
        "SEARCH SIMILAR TEXT 'hello' COLLECTION docs USING 'openai-compat'",
        SearchCommand,
        SearchCommand::Similar { provider, .. } if provider.as_deref() == Some("openai-compat")
    );
}

#[test]
fn test_parse_dml_extended_literals_auto_embed_and_ask_forms() {
    let ae = parse_as!("INSERT INTO docs (id, body) VALUES (1, 'hello') WITH AUTO EMBED (body) USING ollama MODEL 'nomic-embed-text'", Insert).auto_embed.expect("");
    assert!(
        ae.fields == ["body"]
            && ae.provider == "ollama"
            && ae.model.as_deref() == Some("nomic-embed-text")
    );
    let ae = parse_as!(
        "INSERT INTO docs (body) VALUES ('hello') WITH AUTO EMBED (body)",
        Insert
    )
    .auto_embed
    .expect("");
    assert!(ae.provider.is_empty() && ae.model.is_none());
    assert_as!("INSERT INTO payloads (tags, body) VALUES (['a', true, null], {'kind' = 'event', count: 2})", Insert, i if matches!(i.values[0].as_slice(), [Value::Array(_), Value::Json(_)]));
    assert_as!("INSERT INTO cache (key) VALUES ('k') WITH EXPIRES AT '1735689600000'", Insert, i if i.expires_at_ms == Some(1_735_689_600_000));
    assert_as!(
        "INSERT INTO events (name) VALUES ('login') WITH TTL 42 WITH METADATA (empty = [], mixed = ['a', true, null, 3, 1.5], nested = {kind: 'event', attrs: {ok: true}}, raw = {\"x\":1})",
        Insert,
        i if i.ttl_ms == Some(42_000) && i.with_metadata.len() == 4 && i.with_metadata.iter().all(|(_, v)| matches!(v, Value::Json(_) | Value::Array(_)))
    );
    assert_as!(
        "UPDATE counters SET value = value + 1 WHERE id = 7 LIMIT 50 RETURNING id",
        Update,
        u if u.limit == Some(50) && u.assignment_exprs.len() == 1 && u.assignments.is_empty() && u.returning == Some(vec![ReturningItem::Column("id".into())]) && matches!(u.assignment_exprs[0].1, Expr::BinaryOp { .. } | Expr::FunctionCall { .. })
    );
    assert_as!(
        "ASK 'why did login fail?' USING openai MODEL 'gpt-4.1-mini' DEPTH 3 LIMIT 25 MIN_SCORE 0.7 COLLECTION events",
        Ask,
        a if a.question == "why did login fail?" && a.provider.as_deref() == Some("openai") && a.model.as_deref() == Some("gpt-4.1-mini") && a.depth == Some(3) && a.limit == Some(25) && a.min_score == Some(0.7) && a.collection.as_deref() == Some("events") && a.temperature.is_none() && a.seed.is_none()
    );
    assert_as!("ASK 'q' TEMPERATURE 0.7 SEED 42", Ask, a if a.temperature == Some(0.7_f32) && a.seed == Some(42_u64));
    assert_as!("ASK 'q' SEED 7 USING openai TEMPERATURE 0", Ask, a if a.provider.as_deref() == Some("openai") && a.temperature == Some(0.0_f32) && a.seed == Some(7_u64));
    assert_as!("ASK 'q' USING 'groq,openai'", Ask, a if a.provider.as_deref() == Some("groq,openai"));
    assert_as!("ASK $1 USING openai LIMIT 1", Ask, a if a.question_param == Some(0) && a.question.is_empty() && a.provider.as_deref() == Some("openai"));
    assert_as!("ASK 'q' STRICT OFF", Ask, a if !a.strict);
    assert_as!("ASK 'q' STRICT ON", Ask, a if a.strict);
    assert_as!("ASK 'q' STREAM", Ask, a if a.stream && !a.explain);
    assert_as!("ASK 'q' CACHE TTL '5m'", Ask, a if matches!(&a.cache, crate::ast::AskCacheClause::CacheTtl(t) if t == "5m"));
    assert_as!("ASK 'q' NOCACHE", Ask, a if matches!(a.cache, crate::ast::AskCacheClause::NoCache));
    assert_as!("ASK 'who owns passport FDD-12313?' PLAN", Ask, a if a.plan_only && !a.explain);
    assert_as!("EXPLAIN ASK 'q' USING openai LIMIT 3 MIN_SCORE 0.7 DEPTH 2", Ask, a if a.explain && a.provider.as_deref() == Some("openai") && a.limit == Some(3) && a.min_score == Some(0.7_f32) && a.depth == Some(2));
    let err = parse("ASK 'who owns passport FDD-12313?' AS RQL")
        .unwrap_err()
        .to_string();
    assert!(err.contains("AS RQL was removed") && err.contains("PLAN"));
    let err = parse("ASK 'list travelers' EXECUTE")
        .unwrap_err()
        .to_string();
    assert!(err.contains("EXECUTE was removed") && err.contains("PLAN"));
    assert_parse_errs(&[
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
    let lit = |s: &str| Parser::new(s).unwrap().parse_literal_value().unwrap();
    assert_eq!(
        lit("[1, 2.5]"),
        Value::Array(vec![Value::Integer(1), Value::Float(2.5)])
    );
    assert_eq!(lit("[]"), Value::Array(vec![]));
    assert!(
        matches!(lit("[PASSWORD('pw')]"), Value::Array(items) if matches!(items.as_slice(), [Value::Password(_)]))
    );
    let p = parse_json_val(&lit(
        "{'quoted': 'text', ident = 1, type: true, nested: {ok: false}, raw: {\"x\":1}, secret: SECRET('s')}",
    ));
    assert_eq!(p.get("quoted").and_then(|v| v.as_str()), Some("text"));
    assert_eq!(p.get("ident").and_then(|v| v.as_f64()), Some(1.0));
    assert_eq!(p.get("type").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(
        p.get("nested")
            .and_then(|v| v.get("ok"))
            .and_then(|v| v.as_bool()),
        Some(false)
    );
    assert_eq!(
        p.get("raw")
            .and_then(|v| v.get("x"))
            .and_then(|v| v.as_f64()),
        Some(1.0)
    );
    assert_eq!(p.get("secret"), Some(&reddb_types::json::Value::Null));
}

#[test]
fn test_parse_update_graph_markers_stay_others_removed() {
    for (sql, expected) in [
        (
            "UPDATE social NODES SET status = 'seen'",
            crate::ast::UpdateTarget::Nodes,
        ),
        (
            "UPDATE social EDGES SET status = 'linked'",
            crate::ast::UpdateTarget::Edges,
        ),
        (
            "UPDATE hosts SET status = 'active'",
            crate::ast::UpdateTarget::Rows,
        ),
    ] {
        assert_eq!(parse_as!(sql, Update).target, expected);
    }
    for marker in ["DOCUMENTS", "ROWS", "KV"] {
        let msg = parse(&format!("UPDATE docs {marker} SET status = 'published'"))
            .unwrap_err()
            .to_string();
        assert!(msg.contains(marker) && msg.contains("has been removed"));
    }
}

#[test]
fn test_parse_update_dotted_path_target_round_trips_unmarked() {
    let sql = "UPDATE docs SET profile.address.city = 'Lisbon' WHERE name = 'ada'";
    let query = parse(sql).unwrap();
    assert!(matches!(
        &query,
        QueryExpr::Update(u) if u.target == crate::ast::UpdateTarget::Rows && u.assignment_exprs[0].0 == "profile.address.city" && u.assignments[0].0 == "profile.address.city"
    ));
    assert_eq!(crate::renderer::render(&query), sql);
}

#[test]
fn explain_insert_round_trips_as_plan_only_wrapper() {
    let sql = "EXPLAIN INSERT INTO audit (id, note) VALUES (1, 'planned')";
    let query = parse(sql).unwrap();
    assert!(
        matches!(&query, QueryExpr::Explain(e) if matches!(e.inner.as_ref(), QueryExpr::Insert(_)))
    );
    assert_eq!(crate::renderer::render(&query), sql);
}

#[test]
fn explain_update_round_trips_as_plan_only_wrapper() {
    let sql = "EXPLAIN UPDATE audit SET note = 'planned' WHERE id = 1";
    let query = parse(sql).unwrap();
    assert!(
        matches!(&query, QueryExpr::Explain(e) if matches!(e.inner.as_ref(), QueryExpr::Update(_)))
    );
    assert_eq!(crate::renderer::render(&query), sql);
}

#[test]
fn explain_delete_round_trips_as_plan_only_wrapper() {
    let sql = "EXPLAIN DELETE FROM audit WHERE id = 1";
    let query = parse(sql).unwrap();
    assert!(
        matches!(&query, QueryExpr::Explain(e) if matches!(e.inner.as_ref(), QueryExpr::Delete(_)))
    );
    assert_eq!(crate::renderer::render(&query), sql);
}

#[test]
fn test_parse_update_from_any_remains_rejected() {
    assert_err_contains("UPDATE FROM ANY SET status = 'bad'", "expected: identifier");
}

cmd_tests! { Update =>
    test_parse_update_with_where("UPDATE hosts SET hostname = 'new-name' WHERE ip = '10.0.0.1'") =>
        u if u.table == "hosts" && u.target == crate::ast::UpdateTarget::Rows && u.assignments.len() == 1 && u.assignments[0].0 == "hostname" && u.filter.is_some(),
    test_parse_update_no_where("UPDATE hosts SET status = 'inactive'") =>
        u if u.table == "hosts" && u.assignments.len() == 1 && u.filter.is_none(),
    test_parse_update_multiple_assignments("UPDATE hosts SET hostname = 'web01', port = 8080, active = true WHERE id = 1") =>
        u if u.assignments.iter().map(|(c, _)| c.as_str()).collect::<Vec<_>>() == ["hostname", "port", "active"] && u.filter.is_some(),
}

cmd_tests! { Delete =>
    test_parse_delete_with_where("DELETE FROM hosts WHERE status = 'inactive'") => d if d.table == "hosts" && d.filter.is_some(),
    test_parse_delete_no_where("DELETE FROM hosts") => d if d.table == "hosts" && d.filter.is_none(),
}

parse_tests! {
    test_parse_set_secret("SET SECRET mycompany.stripe.key = 'sk_live'") =>
        QueryExpr::SetSecret { key, value } if key == "mycompany.stripe.key" && value == Value::Text("sk_live".into()),
    test_parse_delete_secret("DELETE SECRET mycompany.stripe.key") =>
        QueryExpr::DeleteSecret { key } if key == "mycompany.stripe.key",
    test_parse_show_secret_prefix("SHOW SECRET mycompany.stripe") =>
        QueryExpr::ShowSecrets { prefix } if prefix.as_deref() == Some("mycompany.stripe"),
    test_parse_show_secrets_all("SHOW SECRETS") => QueryExpr::ShowSecrets { prefix: None },
    test_parse_zrank_desugars_to_rank_of("ZRANK top_players 42") =>
        QueryExpr::RankOf(r) if r.ranking == "top_players" && r.entity_id == 42,
    test_parse_zrange_withscores_desugars_to_rank_range("ZRANGE top_players 1 3 WITHSCORES") =>
        QueryExpr::RankRange(r) if r.ranking == "top_players" && r.lo == 2 && r.hi == 4,
}

cmd_tests! { Table =>
    test_parse_show_collections_desugars_to_red_collections_select("SHOW COLLECTIONS") =>
        t if t.table == "red.collections" && t.columns.is_empty() && t.select_items.is_empty() && filter_eq(t.filter.as_ref(), "internal", Value::Boolean(false)),
    test_parse_show_collections_including_internal_desugars_without_filter("SHOW COLLECTIONS INCLUDING INTERNAL") =>
        t if t.table == "red.collections" && t.columns.is_empty() && t.select_items.is_empty() && t.filter.is_none(),
    test_parse_show_collections_where_desugars_with_filter("SHOW COLLECTIONS WHERE model = 'table'") =>
        t if t.table == "red.collections" && matches!(&t.filter, Some(Filter::And(l, r)) if filter_eq(Some(l), "model", Value::text("table")) && filter_eq(Some(r), "internal", Value::Boolean(false))),
    test_parse_show_queues_desugars_to_red_queues_select("SHOW QUEUES") =>
        t if t.table == "red.queues" && filter_eq(t.filter.as_ref(), "internal", Value::Boolean(false)),
    test_parse_show_queues_including_internal_omits_internal_filter("SHOW QUEUES INCLUDING INTERNAL") =>
        t if t.table == "red.queues" && t.filter.is_none(),
    test_parse_show_schema_desugars_to_red_columns_select("SHOW SCHEMA users") =>
        t if t.table == "red.columns" && filter_eq(t.filter.as_ref(), "collection", Value::text("users")),
    test_parse_show_create_table_desugars_to_red_show_create_select("SHOW CREATE TABLE users") =>
        t if t.table == "red.show_create" && filter_eq(t.filter.as_ref(), "collection", Value::text("users")),
    test_parse_show_policies_desugars_to_red_policies_select("SHOW POLICIES") =>
        t if t.table == "red.policies" && t.columns.is_empty() && t.select_items.is_empty() && t.filter.is_none(),
    test_parse_show_policies_on_desugars_with_collection_filter("SHOW POLICIES ON users") =>
        t if t.table == "red.policies" && filter_eq(t.filter.as_ref(), "collection", Value::text("users")),
    test_parse_show_stats_desugars_to_red_stats_select("SHOW STATS") =>
        t if t.table == "red.stats" && t.columns.is_empty() && t.select_items.is_empty() && t.filter.is_none(),
    test_parse_show_stats_name_desugars_with_collection_filter("SHOW STATS users") =>
        t if t.table == "red.stats" && filter_eq(t.filter.as_ref(), "collection", Value::text("users")),
    test_parse_show_stats_for_name_desugars_with_collection_filter("SHOW STATS FOR users") =>
        t if t.table == "red.stats" && filter_eq(t.filter.as_ref(), "collection", Value::text("users")),
    test_parse_events_status_desugars_to_red_subscriptions_select("EVENTS STATUS") =>
        t if t.table == "red.subscriptions" && t.columns.is_empty() && t.select_items.is_empty() && t.filter.is_none(),
    test_parse_events_status_name_desugars_with_collection_filter("EVENTS STATUS users") =>
        t if t.table == "red.subscriptions" && filter_eq(t.filter.as_ref(), "collection", Value::text("users")),
    test_parse_show_sample_desugars_to_limited_select("SHOW SAMPLE users") =>
        t if t.table == "users" && t.columns.is_empty() && t.select_items.is_empty() && t.limit == Some(10) && t.filter.is_none() && t.order_by.is_empty(),
    test_parse_show_sample_accepts_explicit_limit("SHOW SAMPLE users LIMIT 5") =>
        t if t.table == "users" && t.limit == Some(5),
    test_parse_dollar_secret_reference_filter("SELECT id FROM tokens WHERE token = $red.secret.tokens.active") =>
        t if t.table == "tokens" && matches!(t.filter, Some(Filter::CompareExpr { .. })),
}

#[test]
fn test_parse_typed_show_desugars_to_red_collections_model_filter() {
    for (input, model) in [
        ("SHOW TABLES", "table"),
        ("SHOW VECTORS", "vector"),
        ("SHOW DOCUMENTS", "document"),
        ("SHOW TIMESERIES", "timeseries"),
        ("SHOW GRAPHS", "graph"),
    ] {
        let tq = parse_as!(input, Table);
        assert!(
            tq.table == "red.collections" && tq.columns.is_empty() && tq.select_items.is_empty()
        );
        assert!(filter_eq(tq.filter.as_ref(), "model", Value::text(model)));
    }
    for (input, model, profile) in [
        ("SHOW KV", "kv", "standard"),
        ("SHOW KVS", "kv", "standard"),
        ("SHOW CONFIGS", "kv", "config"),
        ("SHOW VAULTS", "kv", "vault"),
    ] {
        let tq = parse_as!(input, Table);
        assert_eq!(tq.table, "red.collections");
        assert!(matches!(
            &tq.filter,
            Some(Filter::And(l, r))
                if filter_eq(Some(l), "model", Value::text(model))
                    && filter_eq(Some(r), "profile", Value::text(profile))
        ));
    }
}

#[test]
fn test_parse_show_branches_and_tags_desugar_to_vcs_virtual_tables() {
    assert_eq!(parse_as!("SHOW BRANCHES", Table).table, "red.branches");
    assert_eq!(parse_as!("SHOW TAGS", Table).table, "red.tags");
}

#[test]
fn test_parse_describe_desugars_to_red_describe_select() {
    for input in ["DESCRIBE users", "DESC users"] {
        assert_show_eq(input, "red.describe", "collection", Value::text("users"));
    }
}

#[test]
fn test_parse_show_indices_desugars_to_red_indices_select() {
    for sql in ["SHOW INDICES", "SHOW INDEXES"] {
        assert_show_bare(sql, "red.show_indexes");
    }
}

#[test]
fn test_parse_show_indices_on_desugars_with_collection_filter() {
    for sql in ["SHOW INDICES ON users", "SHOW INDEXES ON users"] {
        assert_show_eq(sql, "red.show_indexes", "table", Value::text("users"));
    }
}

#[test]
fn test_parse_show_sample_rejects_where_and_order_by() {
    assert_parse_errs(&[
        "SHOW SAMPLE users WHERE active = true",
        "SHOW SAMPLE users ORDER BY id",
    ]);
}

#[test]
fn test_parse_canonical_rank_reads() {
    assert_as!("RANK OF 7 IN top_players", RankOf, r if r.ranking == "top_players" && r.entity_id == 7);
    assert_as!("RANK RANGE 2 TO 4 IN top_players", RankRange, r if r.ranking == "top_players" && r.lo == 2 && r.hi == 4);
}

#[test]
fn test_parse_dollar_secret_reference_projection() {
    let tq = parse_as!(
        "SELECT $secret.mycompany.stripe.key AS secret_value FROM tokens",
        Table
    );
    assert!(tq.table == "tokens" && tq.columns.len() == 1);
    assert_eq!(assert_first_fn(&tq, "__SECRET_REF:secret_value").len(), 1);
}

#[test]
fn test_parse_dollar_config_reference_projection() {
    let tq = parse_as!(
        "SELECT $red.config.ai.provider AS provider FROM tokens",
        Table
    );
    assert_eq!(assert_first_fn(&tq, "CONFIG:provider").len(), 1);
}

cmd_tests! { CreateTable =>
    test_parse_create_table_simple("CREATE TABLE hosts (ip TEXT, hostname TEXT, port INTEGER)") =>
        ct if ct.collection_model == CollectionModel::TABLE && ct.name == "hosts" && ct.columns.len() == 3 && !ct.if_not_exists && ct.default_ttl_ms.is_none()
            && ct.columns[0].name == "ip" && ct.columns[0].data_type == "TEXT" && ct.columns[1].name == "hostname" && ct.columns[2].name == "port" && ct.columns[2].data_type == "INTEGER",
    test_parse_create_vault_with_own_master_key("CREATE VAULT secrets WITH OWN MASTER KEY") =>
        q if q.name == "secrets" && q.collection_model == CollectionModel::VAULT && q.vault_own_master_key,
    test_parse_create_table_full("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE, name TEXT DEFAULT = 'unknown', bio TEXT COMPRESS:3)") =>
        ct if ct.name == "users" && ct.if_not_exists && ct.default_ttl_ms.is_none() && ct.columns.len() == 4
            && ct.columns[0].name == "id" && ct.columns[0].data_type == "INTEGER" && ct.columns[0].primary_key
            && ct.columns[1].name == "email" && ct.columns[1].data_type == "TEXT" && ct.columns[1].not_null && ct.columns[1].unique
            && ct.columns[2].name == "name" && ct.columns[2].default.as_deref() == Some("unknown")
            && ct.columns[3].name == "bio" && ct.columns[3].compress == Some(3),
    test_parse_create_table_with_enum("CREATE TABLE statuses (status ENUM('active','inactive','pending'))") =>
        ct if ct.columns[0].data_type == "ENUM('active','inactive','pending')" && ct.default_ttl_ms.is_none(),
    test_parse_create_table_with_ttl_clause("CREATE TABLE sessions (token TEXT, user_id TEXT) WITH TTL 60s") =>
        ct if ct.name == "sessions" && ct.default_ttl_ms == Some(60_000) && ct.columns.len() == 2,
    test_parse_create_table_with_events_default_queue("CREATE TABLE users (id INT) WITH EVENTS") =>
        ct if ct.subscriptions.len() == 1 && ct.subscriptions[0].source == "users" && ct.subscriptions[0].target_queue == "users_events"
            && ct.subscriptions[0].ops_filter.is_empty() && ct.subscriptions[0].redact_fields.is_empty() && ct.subscriptions[0].where_filter.is_none() && ct.subscriptions[0].enabled,
    test_parse_create_table_with_events_options("CREATE TABLE users (id INT, email TEXT, phone TEXT, status TEXT) WITH EVENTS (INSERT, UPDATE) TO audit_log REDACT (email, phone) WHERE status = 'active'") =>
        ct if ct.subscriptions[0].target_queue == "audit_log" && ct.subscriptions[0].ops_filter == [SubscriptionOperation::Insert, SubscriptionOperation::Update]
            && ct.subscriptions[0].redact_fields == ["email", "phone"] && ct.subscriptions[0].where_filter.as_deref() == Some("status = 'active'"),
    test_parse_create_graph_with_analytics_centrality_tolerance("CREATE GRAPH g WITH ANALYTICS (centrality (using = eigenvector, tolerance = 0.0001))") =>
        ct if ct.analytics_config.len() == 1 && ct.analytics_config[0].algorithm.as_deref() == Some("eigenvector") && ct.analytics_config[0].tolerance == Some(0.0001),
    test_parse_create_graph_without_analytics_has_empty_config("CREATE GRAPH g") => ct if ct.analytics_config.is_empty(),
}

#[test]
fn test_parse_create_keyed_models() {
    for (sql, name, model, if_not_exists) in [
        ("CREATE KV sessions", "sessions", CollectionModel::KV, false),
        (
            "CREATE CONFIG IF NOT EXISTS app_settings",
            "app_settings",
            CollectionModel::CONFIG,
            true,
        ),
        (
            "CREATE VAULT secrets",
            "secrets",
            CollectionModel::VAULT,
            false,
        ),
    ] {
        let q = parse_as!(sql, CreateTable);
        assert!(
            q.name == name
                && q.collection_model == model
                && q.if_not_exists == if_not_exists
                && q.columns.is_empty()
        );
    }
}

#[test]
fn an_event_filter_keeps_its_text() {
    for (clauses, filter) in [
        (
            "TO q WHERE a IN ('x', 'y') AND b > 1",
            "a IN ('x', 'y') AND b > 1",
        ),
        ("WHERE a = 'it''s' TO q", "a = 'it''s'"),
        (
            "REDACT (b) WHERE \"Key\" = 1 TO q ON ALL TENANTS",
            "\"Key\" = 1",
        ),
    ] {
        for sql in [
            format!("CREATE TABLE t (a TEXT, b INT) WITH EVENTS {clauses}"),
            format!("ALTER TABLE t ENABLE EVENTS {clauses}"),
        ] {
            let sub = match parse(&sql).expect(&sql) {
                QueryExpr::CreateTable(table) => table.subscriptions[0].clone(),
                QueryExpr::AlterTable(table) => match &table.operations[0] {
                    AlterOperation::EnableEvents(s) => s.clone(),
                    other => panic!("{other:?}"),
                },
                other => panic!("{other:?}"),
            };
            assert!(
                sub.target_queue == "q"
                    && sub.where_filter.as_deref() == Some(filter)
                    && sub.all_tenants == clauses.contains("TENANTS")
                    && sub.redact_fields.len() == clauses.contains("REDACT") as usize
            );
            crate::parser::parse_event_filter(filter).expect(filter);
        }
    }
    assert_as!(
        "EVENTS BACKFILL t WHERE a = 'it''s' AND b IN (1, 2) TO q",
        EventsBackfill,
        bf if bf.where_filter.as_deref() == Some("a = 'it''s' AND b IN (1, 2)")
    );
}

parse_tests! {
    test_parse_events_backfill("EVENTS BACKFILL users WHERE status = 'active' TO audit LIMIT 10") =>
        QueryExpr::EventsBackfill(bf) if bf.collection == "users" && bf.where_filter.as_deref() == Some("status = 'active'") && bf.target_queue == "audit" && bf.limit == Some(10),
    test_parse_events_backfill_status_stub("EVENTS BACKFILL STATUS users") =>
        QueryExpr::EventsBackfillStatus { collection } if collection == "users",
    test_parse_drop_table("DROP TABLE hosts") => QueryExpr::DropTable(dt) if dt.name == "hosts" && !dt.if_exists,
    test_parse_drop_table_if_exists("DROP TABLE IF EXISTS hosts") => QueryExpr::DropTable(dt) if dt.name == "hosts" && dt.if_exists,
}

#[test]
fn test_parse_create_graph_with_analytics_full_grammar() {
    use reddb_types::catalog::AnalyticsOutput as Ao;
    let ct = parse_as!(
        "CREATE GRAPH g WITH ANALYTICS (communities (using = louvain, resolution = 1.5), components, centrality (using = pagerank, max_iterations = 100))",
        CreateTable
    );
    assert!(ct.collection_model == CollectionModel::GRAPH && ct.analytics_config.len() == 3);
    let [a, b, c] = &ct.analytics_config[..] else {
        panic!()
    };
    assert!(
        a.output == Ao::Communities
            && a.algorithm.as_deref() == Some("louvain")
            && a.resolution == Some(1.5)
    );
    assert!(b.output == Ao::Components && b.algorithm.is_none() && b.resolution.is_none());
    assert!(
        c.output == Ao::Centrality
            && c.algorithm.as_deref() == Some("pagerank")
            && c.max_iterations == Some(100)
    );
}

#[test]
fn test_parse_create_graph_with_analytics_rejects_unknown_output() {
    assert_err_contains(
        "CREATE GRAPH g WITH ANALYTICS (pagerank)",
        "unknown analytics output",
    );
}

#[test]
fn test_parse_create_graph_with_analytics_rejects_unknown_option() {
    assert_err_contains(
        "CREATE GRAPH g WITH ANALYTICS (communities (damping = 0.85))",
        "unknown analytics option",
    );
}

#[test]
fn test_parse_create_graph_with_analytics_rejects_duplicate_output() {
    assert_err_contains(
        "CREATE GRAPH g WITH ANALYTICS (components, components)",
        "duplicate analytics output",
    );
}

#[test]
fn test_parse_alter_graph_add_analytics() {
    use reddb_types::catalog::AnalyticsOutput as Ao;
    let AlterOperation::AddAnalytics(v) = parse_alter_op(
        "ALTER GRAPH g ADD ANALYTICS (communities (using = louvain, resolution = 1.5), centrality)",
        "g",
    ) else {
        panic!();
    };
    assert!(
        v.len() == 2
            && v[0].output == Ao::Communities
            && v[0].algorithm.as_deref() == Some("louvain")
            && v[0].resolution == Some(1.5)
            && v[1].output == Ao::Centrality
            && v[1].algorithm.is_none()
    );
}

#[test]
fn test_parse_alter_graph_drop_analytics() {
    assert!(matches!(
        parse_alter_op("ALTER GRAPH g DROP ANALYTICS communities", "g"),
        AlterOperation::DropAnalytics(reddb_types::catalog::AnalyticsOutput::Communities)
    ));
}

#[test]
fn test_parse_alter_graph_drop_analytics_keyword_output() {
    assert!(matches!(
        parse_alter_op("ALTER GRAPH g DROP ANALYTICS components", "g"),
        AlterOperation::DropAnalytics(reddb_types::catalog::AnalyticsOutput::Components)
    ));
}

#[test]
fn test_parse_alter_graph_drop_analytics_rejects_unknown_output() {
    assert_err_contains(
        "ALTER GRAPH g DROP ANALYTICS pagerank",
        "unknown analytics output",
    );
}

#[test]
fn test_parse_select_from_dotted_analytics_view() {
    for expected in ["g.communities", "g.components", "g.centrality"] {
        assert_eq!(
            parse_as!(&format!("SELECT * FROM {expected}"), Table).table,
            expected
        );
    }
}

#[test]
fn test_parse_polymorphic_drop_models() {
    assert_as!("DROP GRAPH identity", DropGraph, q if q.name == "identity" && !q.if_exists);
    assert_as!("DROP VECTOR notes", DropVector, q if q.name == "notes" && !q.if_exists);
    assert_as!("DROP DOCUMENT logs", DropDocument, q if q.name == "logs" && !q.if_exists);
    assert_as!("DROP KV settings", DropKv, q if q.name == "settings" && !q.if_exists && q.model == CollectionModel::KV);
    assert_as!("DROP CONFIG app_settings", DropKv, q if q.name == "app_settings" && !q.if_exists && q.model == CollectionModel::CONFIG);
    assert_as!("DROP VAULT secrets", DropKv, q if q.name == "secrets" && !q.if_exists && q.model == CollectionModel::VAULT);
    assert_as!("DROP COLLECTION IF EXISTS users", DropCollection, q if q.name == "users" && q.if_exists);
}

#[test]
fn test_parse_polymorphic_truncate_models() {
    for (sql, name, if_exists, model) in [
        (
            "TRUNCATE TABLE users",
            "users",
            false,
            Some(CollectionModel::TABLE),
        ),
        (
            "TRUNCATE GRAPH identity",
            "identity",
            false,
            Some(CollectionModel::GRAPH),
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
            Some(CollectionModel::TIME_SERIES),
        ),
        (
            "TRUNCATE KV settings",
            "settings",
            false,
            Some(CollectionModel::KV),
        ),
        (
            "TRUNCATE QUEUE tasks",
            "tasks",
            false,
            Some(CollectionModel::Queue),
        ),
        ("TRUNCATE COLLECTION IF EXISTS users", "users", true, None),
    ] {
        let q = parse_as!(sql, Truncate);
        assert!(q.name == name && q.if_exists == if_exists && q.model == model);
    }
}

#[test]
fn test_parse_alter_table_add_column() {
    assert!(matches!(
        parse_alter_op("ALTER TABLE hosts ADD COLUMN status TEXT NOT NULL", "hosts"),
        AlterOperation::AddColumn(col) if col.name == "status" && col.data_type == "TEXT" && col.not_null
    ));
}

#[test]
fn test_parse_alter_table_drop_column() {
    assert!(matches!(
        parse_alter_op("ALTER TABLE hosts DROP COLUMN old_field", "hosts"),
        AlterOperation::DropColumn(name) if name == "old_field"
    ));
}

#[test]
fn test_parse_alter_table_rename_column() {
    assert!(matches!(
        parse_alter_op("ALTER TABLE hosts RENAME COLUMN old_name TO new_name", "hosts"),
        AlterOperation::RenameColumn { from, to } if from == "old_name" && to == "new_name"
    ));
}

#[test]
fn test_parse_ddl_table_options_types_and_alter_forms() {
    use crate::ast::{ExplainFormat, PartitionKind};
    let legacy = Parser::new("CREATE TABLE legacy (id INT, body TEXT) WITH CONTEXT INDEX ON (body) WITH TIMESTAMPS = true WITH TTL 2 h")
        .unwrap()
        .parse_create_table_query()
        .unwrap();
    assert!(matches!(
        legacy,
        QueryExpr::CreateTable(t) if t.name == "legacy" && t.context_index_enabled && t.timestamps && t.default_ttl_ms == Some(7_200_000) && t.context_index_fields == ["body"]
    ));
    let legacy_drop = Parser::new("DROP TABLE IF EXISTS legacy")
        .unwrap()
        .parse_drop_table_query()
        .unwrap();
    assert!(matches!(legacy_drop, QueryExpr::DropTable(d) if d.name == "legacy" && d.if_exists));
    let t = parse_as!(
        "CREATE TABLE IF NOT EXISTS audit (id DECIMAL(10) PRIMARY KEY, tags ARRAY(TEXT), active BOOLEAN DEFAULT = true, score FLOAT DEFAULT = 1.5, deleted_at TEXT DEFAULT = null) WITH (tenant_by = 'tenant_id', append_only = true, timestamps = true, context_index = false)",
        CreateTable
    );
    assert!(
        t.name == "audit"
            && t.if_not_exists
            && t.tenant_by.as_deref() == Some("tenant_id")
            && t.append_only
            && t.timestamps
            && !t.context_index_enabled
    );
    assert!(
        t.columns[0].decimal_precision == Some(10)
            && t.columns[1].array_element.as_deref() == Some("TEXT")
    );
    assert_eq!(
        [
            t.columns[2].default.as_deref(),
            t.columns[3].default.as_deref(),
            t.columns[4].default.as_deref()
        ],
        [Some("true"), Some("1.5"), Some("null")]
    );
    let t = parse_as!("CREATE TABLE events (id INT) PARTITION BY HASH (id) APPEND ONLY TENANT BY (metadata.tenant)", CreateTable);
    assert!(
        t.partition_by.expect("").kind == PartitionKind::Hash
            && t.append_only
            && t.tenant_by.as_deref() == Some("METADATA.tenant")
    );
    assert_as!("EXPLAIN ALTER FOR CREATE TABLE users (id INT, email TEXT NOT NULL) FORMAT JSON", ExplainAlter, e if matches!(e.format, ExplainFormat::Json) && e.target.name == "users");
    let alter = parse_as!("ALTER TABLE users ADD nickname TEXT DEFAULT = 'n/a', DROP old_name, RENAME nickname TO display_name", AlterTable);
    assert!(matches!(
        alter.operations.as_slice(),
        [
            AlterOperation::AddColumn(_),
            AlterOperation::DropColumn(_),
            AlterOperation::RenameColumn { .. }
        ]
    ));
    assert!(
        matches!(parse_alter_op("ALTER TABLE users ENABLE TENANCY ON (metadata.tenant)", "users"), AlterOperation::EnableTenancy { column } if column == "METADATA.tenant")
    );
    assert!(matches!(
        parse_alter_op("ALTER TABLE users DISABLE TENANCY", "users"),
        AlterOperation::DisableTenancy
    ));
    assert!(
        matches!(parse_alter_op("ALTER TABLE users ENABLE EVENTS (DELETE) TO audit_log", "users"), AlterOperation::EnableEvents(s) if s.source == "users" && s.target_queue == "audit_log" && s.ops_filter == [SubscriptionOperation::Delete])
    );
    assert!(matches!(
        parse_alter_op("ALTER TABLE users DISABLE EVENTS", "users"),
        AlterOperation::DisableEvents
    ));
    assert!(matches!(
        parse_alter_op("ALTER TABLE users SET APPEND_ONLY = false", "users"),
        AlterOperation::SetAppendOnly(false)
    ));
    assert!(matches!(
        parse_alter_op("ALTER TABLE users SET VERSIONED = true", "users"),
        AlterOperation::SetVersioned(true)
    ));
    assert_parse_errs(&[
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

cmd_tests! { Insert =>
    test_parse_insert_row_default("INSERT INTO hosts (ip, port) VALUES ('10.0.0.1', 22)") =>
        i if i.table == "hosts" && i.entity_type == crate::ast::InsertEntityType::Row && i.columns == ["ip", "port"] && i.values.len() == 1,
    test_parse_insert_node("INSERT INTO network NODE (label, node_type, ip) VALUES ('router', 'device', '10.0.0.1')") =>
        i if i.table == "network" && i.entity_type == crate::ast::InsertEntityType::Node && i.columns == ["label", "node_type", "ip"] && i.values.len() == 1 && i.values[0].len() == 3,
    test_parse_insert_edge("INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 1, 2, 0.5)") =>
        i if i.table == "network" && i.entity_type == crate::ast::InsertEntityType::Edge && i.columns.len() == 4 && i.columns.iter().zip(["label", "from", "to", "weight"]).all(|(a, b)| a.eq_ignore_ascii_case(b)),
    test_parse_insert_vector("INSERT INTO embeddings VECTOR (dense, content) VALUES ([0.1, 0.2, 0.3], 'hello world')") =>
        i if i.table == "embeddings" && i.entity_type == crate::ast::InsertEntityType::Vector && i.columns == ["dense", "content"] && i.values.len() == 1 && i.values[0][0] == Value::Array(vec![Value::Float(0.1), Value::Float(0.2), Value::Float(0.3)]),
    test_parse_insert_document(r#"INSERT INTO docs DOCUMENT VALUES ({"name":"test","value":42})"#) =>
        i if i.table == "docs" && i.entity_type == crate::ast::InsertEntityType::Document && i.columns == ["body"],
    test_parse_insert_kv("INSERT INTO cache KV (key, value) VALUES ('session:123', 'token-abc')") =>
        i if i.table == "cache" && i.entity_type == crate::ast::InsertEntityType::Kv && i.columns.len() == 2 && i.columns[0].eq_ignore_ascii_case("key") && i.columns[1].eq_ignore_ascii_case("value"),
    test_parse_insert_vector_array_literal("INSERT INTO emb VECTOR (dense) VALUES ([1, 2, 3])") =>
        i if i.values[0][0] == Value::Array(vec![Value::Integer(1), Value::Integer(2), Value::Integer(3)]),
}

cmd_tests! { GraphCommand =>
    test_parse_graph_neighborhood_defaults("GRAPH NEIGHBORHOOD 'node_1'") =>
        GraphCommand::Neighborhood { source, depth: 3, direction, edge_labels: None } if source == "node_1" && direction == "outgoing",
    test_parse_graph_neighborhood_with_options("GRAPH NEIGHBORHOOD 'node_a' DEPTH 5 DIRECTION both") =>
        GraphCommand::Neighborhood { source, depth: 5, direction, edge_labels: None } if source == "node_a" && direction.eq_ignore_ascii_case("both"),
    test_parse_graph_neighborhood_edges_in("GRAPH NEIGHBORHOOD 'node_a' DEPTH 5 EDGES IN ('EATS', 'KILLS')") =>
        GraphCommand::Neighborhood { source, depth: 5, direction, edge_labels } if source == "node_a" && direction == "outgoing" && edge_labels == Some(vec!["EATS".into(), "KILLS".into()]),
    test_parse_graph_shortest_path("GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM dijkstra") =>
        GraphCommand::ShortestPath { source, target, algorithm, direction, .. } if source == "a" && target == "b" && algorithm == "dijkstra" && direction == "outgoing",
    test_parse_graph_shortest_path_astar("GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM astar") =>
        GraphCommand::ShortestPath { algorithm, .. } if algorithm == "astar",
    test_parse_graph_shortest_path_bellman_ford("GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM bellman_ford") =>
        GraphCommand::ShortestPath { algorithm, .. } if algorithm == "bellman_ford",
    test_parse_graph_traverse("GRAPH TRAVERSE 'root' STRATEGY dfs DEPTH 10 DIRECTION incoming") =>
        GraphCommand::Traverse { source, strategy, depth: 10, direction, edge_labels: None } if source == "root" && strategy == "dfs" && direction.eq_ignore_ascii_case("incoming"),
    test_parse_graph_traverse_docs_form("GRAPH TRAVERSE FROM 'alice' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 3") =>
        GraphCommand::Traverse { source, strategy, depth: 3, direction, edge_labels: None } if source == "alice" && strategy == "bfs" && direction.eq_ignore_ascii_case("outgoing"),
    test_parse_graph_traverse_edges_in("GRAPH TRAVERSE FROM 'alice' EDGES IN ('EATS') STRATEGY bfs MAX_DEPTH 3") =>
        GraphCommand::Traverse { source, strategy, depth: 3, direction, edge_labels } if source == "alice" && strategy == "bfs" && direction == "outgoing" && edge_labels == Some(vec!["EATS".into()]),
    test_parse_graph_shortest_path_docs_form("GRAPH SHORTEST_PATH FROM 'alice' TO 'charlie' ALGORITHM dijkstra") =>
        GraphCommand::ShortestPath { source, target, algorithm, .. } if source == "alice" && target == "charlie" && algorithm == "dijkstra",
    test_parse_graph_centrality("GRAPH CENTRALITY ALGORITHM pagerank") =>
        GraphCommand::Centrality { algorithm, limit: None, .. } if algorithm == "pagerank",
    test_parse_graph_centrality_default("GRAPH CENTRALITY") =>
        GraphCommand::Centrality { algorithm, limit: None, .. } if algorithm == "degree",
    test_parse_graph_community("GRAPH COMMUNITY ALGORITHM louvain MAX_ITERATIONS 50") =>
        GraphCommand::Community { algorithm, max_iterations: 50, .. } if algorithm == "louvain",
    test_parse_graph_components("GRAPH COMPONENTS MODE strong") =>
        GraphCommand::Components { mode, limit: None, .. } if mode == "strong",
    test_parse_graph_cycles("GRAPH CYCLES MAX_LENGTH 5") => GraphCommand::Cycles { max_length: 5 },
    test_parse_graph_clustering("GRAPH CLUSTERING") => GraphCommand::Clustering,
    test_parse_graph_topological_sort("GRAPH TOPOLOGICAL_SORT") => GraphCommand::TopologicalSort,
    test_parse_graph_properties("GRAPH PROPERTIES") => GraphCommand::Properties { source: None },
}

#[test]
fn test_parse_graph_centrality_with_limit() {
    assert_as!("GRAPH CENTRALITY LIMIT 10", GraphCommand, GraphCommand::Centrality { algorithm, limit: Some(10), .. } if algorithm == "degree");
    assert_as!("GRAPH CENTRALITY ALGORITHM pagerank LIMIT 5", GraphCommand, GraphCommand::Centrality { algorithm, limit: Some(5), .. } if algorithm == "pagerank");
}

#[test]
fn test_parse_graph_centrality_negative_limit_errors() {
    assert_err_contains("GRAPH CENTRALITY LIMIT -1", "expected: integer");
    assert_as!(
        "GRAPH CENTRALITY LIMIT 0",
        GraphCommand,
        GraphCommand::Centrality { limit: Some(0), .. }
    );
}

#[test]
fn test_parse_graph_properties_with_source() {
    assert_as!("GRAPH PROPERTIES 'cinderella'", GraphCommand, GraphCommand::Properties { source: Some(s) } if s == "cinderella");
    assert_as!("GRAPH PROPERTIES '177'", GraphCommand, GraphCommand::Properties { source: Some(s) } if s == "177");
}

cmd_tests! { SearchCommand =>
    test_parse_search_similar("SEARCH SIMILAR [0.1, 0.2, 0.3] COLLECTION embeddings LIMIT 5 MIN_SCORE 0.8") =>
        SearchCommand::Similar { vector, collection, limit: 5, min_score, .. } if vector.len() == 3 && (vector[0] - 0.1).abs() < 0.01 && collection == "embeddings" && (min_score - 0.8).abs() < 0.01,
    test_parse_search_similar_defaults("SEARCH SIMILAR [1, 2, 3] COLLECTION vecs") =>
        SearchCommand::Similar { limit: 10, min_score, .. } if min_score.abs() < 0.01,
    test_parse_search_text("SEARCH TEXT 'find all vulnerabilities' COLLECTION hosts LIMIT 20 FUZZY") =>
        SearchCommand::Text { query, collection, limit: 20, fuzzy: true, .. } if query == "find all vulnerabilities" && collection.as_deref() == Some("hosts"),
    test_parse_search_text_minimal("SEARCH TEXT 'hello world'") =>
        SearchCommand::Text { query, collection: None, limit: 10, fuzzy: false, .. } if query == "hello world",
    test_parse_search_hybrid("SEARCH HYBRID SIMILAR [0.1, 0.2] TEXT 'query string' COLLECTION data LIMIT 15") =>
        SearchCommand::Hybrid { vector: Some(v), query: Some(q), collection, limit: 15, .. } if v.len() == 2 && q == "query string" && collection == "data",
    test_parse_search_hybrid_text_only("SEARCH HYBRID TEXT 'query' COLLECTION data") =>
        SearchCommand::Hybrid { vector: None, query: Some(q), .. } if q == "query",
    test_parse_search_hybrid_vector_only("SEARCH HYBRID SIMILAR [1, 2, 3] COLLECTION data") =>
        SearchCommand::Hybrid { vector: Some(_), query: None, .. },
    test_parse_search_multimodal("SEARCH MULTIMODAL 'CPF: 000.000.000-00' COLLECTION people LIMIT 20") =>
        SearchCommand::Multimodal { query, collection, limit: 20, .. } if query == "CPF: 000.000.000-00" && collection.as_deref() == Some("people"),
    test_parse_search_multimodal_defaults("SEARCH MULTIMODAL 'user:123'") =>
        SearchCommand::Multimodal { query, collection: None, limit: 25, .. } if query == "user:123",
    test_parse_search_index_defaults("SEARCH INDEX cpf VALUE '000.000.000-00'") =>
        SearchCommand::Index { index, value, collection: None, limit: 25, exact: true, .. } if index == "cpf" && value == "000.000.000-00",
    test_parse_search_index_with_collection_limit_fuzzy("SEARCH INDEX cpf VALUE '000.000.000-00' COLLECTION people LIMIT 20 FUZZY") =>
        SearchCommand::Index { index, value, collection, limit: 20, exact: false, .. } if index == "cpf" && value == "000.000.000-00" && collection.as_deref() == Some("people"),
    test_parse_search_context_defaults("SEARCH CONTEXT '000.000.000-00'") =>
        SearchCommand::Context { query, field: None, collection: None, limit: 25, depth: 1, .. } if query == "000.000.000-00",
    test_parse_search_context_with_field_collection_limit_depth("SEARCH CONTEXT '000.000.000-00' FIELD cpf COLLECTION customers LIMIT 50 DEPTH 2") =>
        SearchCommand::Context { query, field, collection, limit: 50, depth: 2, .. } if query == "000.000.000-00" && field.as_deref() == Some("cpf") && collection.as_deref() == Some("customers"),
}

#[test]
fn test_parse_search_hybrid_requires_input() {
    assert!(parse("SEARCH HYBRID COLLECTION data").is_err());
}

cmd_tests! { Table =>
    test_parse_group_by("SELECT status FROM users GROUP BY status") =>
        t if t.table == "users" && t.group_by == ["status"] && t.having.is_none(),
    test_parse_group_by_multiple_fields("SELECT dept, role FROM employees GROUP BY dept, role") =>
        t if t.table == "employees" && t.group_by == ["dept", "role"],
    test_parse_group_by_with_having("SELECT dept FROM employees GROUP BY dept HAVING dept > 5 ORDER BY dept") =>
        t if t.table == "employees" && t.group_by == ["dept"] && t.having.is_some() && !t.order_by.is_empty(),
    test_parse_group_by_with_limit("SELECT * FROM logs GROUP BY level LIMIT 10") =>
        t if t.table == "logs" && t.group_by == ["level"] && t.limit == Some(10),
    test_parse_keyword_field_reference_in_where("SELECT metric FROM cpu_metrics WHERE metric = 'cpu.usage'") =>
        t if t.table == "cpu_metrics" && matches!(&t.filter, Some(Filter::Compare { field: FieldRef::TableColumn { table, column }, .. }) if table.is_empty() && column == "metric"),
    test_parse_select_with_expand_graph("SELECT * FROM customers WHERE cpf = '081' WITH EXPAND GRAPH DEPTH 2") =>
        t if matches!(&t.expand, Some(e) if e.graph && e.graph_depth == 2),
    test_parse_select_with_expand_cross_refs("SELECT * FROM ANY WHERE name = 'Alice' WITH EXPAND CROSS_REFS") =>
        t if matches!(&t.expand, Some(e) if e.cross_refs && !e.graph),
    test_parse_select_with_expand_all("SELECT * FROM hosts WITH EXPAND ALL") =>
        t if matches!(&t.expand, Some(e) if e.graph && e.cross_refs),
}

#[test]
fn test_parse_group_by_time_bucket() {
    let tq = parse_as!("SELECT time_bucket(5m) AS bucket, avg(value) AS avg_value FROM cpu_metrics GROUP BY time_bucket(5m)", Table);
    assert!(
        tq.table == "cpu_metrics" && tq.columns.len() == 2 && tq.group_by == ["TIME_BUCKET(5m)"]
    );
    assert_eq!(
        tq.columns[0],
        Projection::Function(
            "TIME_BUCKET:bucket".into(),
            vec![Projection::Column("LIT:5m".into())]
        )
    );
    let Projection::Function(name, args) = &tq.columns[1] else {
        panic!("{:?}", tq.columns[1])
    };
    assert!(name == "AVG:avg_value" && args.len() == 1);
    assert!(
        matches!(&args[0], Projection::Column(c) if c == "value")
            || matches!(&args[0], Projection::Field(FieldRef::TableColumn { column, .. }, _) if column == "value")
    );
}

cmd_tests! { Insert =>
    test_parse_insert_with_ttl("INSERT INTO sessions (token) VALUES ('abc') WITH TTL 60 s") =>
        i if i.table == "sessions" && i.ttl_ms == Some(60_000) && i.with_metadata.is_empty(),
    test_parse_insert_with_ttl_hours("INSERT INTO cache (key, value) VALUES ('k', 'v') WITH TTL 24 h") =>
        i if i.ttl_ms == Some(24 * 3_600_000),
    test_parse_insert_with_metadata("INSERT INTO events (name) VALUES ('login') WITH METADATA (priority = 'high', level = 3)") =>
        i if i.table == "events" && i.with_metadata.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>() == ["priority", "level"],
    test_parse_insert_with_ttl_and_metadata("INSERT INTO sessions (token) VALUES ('abc') WITH TTL 1 h WITH METADATA (source = 'web')") =>
        i if i.ttl_ms == Some(3_600_000) && i.with_metadata.len() == 1 && i.with_metadata[0].0 == "source",
    test_parse_insert_with_expires_at("INSERT INTO events (name) VALUES ('launch') WITH EXPIRES AT 1735689600000") =>
        i if i.expires_at_ms == Some(1_735_689_600_000) && i.ttl_ms.is_none(),
}

cmd_tests! { Update =>
    test_parse_update_with_ttl("UPDATE sessions SET active = true WHERE id = 1 WITH TTL 2 h") =>
        u if u.table == "sessions" && u.ttl_ms == Some(7_200_000) && u.filter.is_some(),
    test_parse_update_with_metadata("UPDATE users SET name = 'Alice' WHERE id = 1 WITH METADATA (role = 'admin')") =>
        u if u.with_metadata.len() == 1 && u.with_metadata[0].0 == "role",
    test_parse_update_with_expires_at("UPDATE cache SET value = 'x' WHERE name = 'k' WITH EXPIRES AT 1735689600000") =>
        u if u.expires_at_ms == Some(1_735_689_600_000),
}

cmd_tests! { CreateTable =>
    test_parse_create_table_with_context_index("CREATE TABLE customers (name TEXT, cpf TEXT, email TEXT) WITH CONTEXT INDEX ON (cpf, email)") =>
        ct if ct.name == "customers" && ct.context_index_fields == ["cpf", "email"],
    test_parse_create_table_with_ttl_and_context_index("CREATE TABLE sessions (token TEXT) WITH TTL 24 h WITH CONTEXT INDEX ON (token)") =>
        ct if ct.default_ttl_ms == Some(86_400_000) && ct.context_index_fields == ["token"],
}

#[test]
fn test_parse_insert_with_inline_json_object() {
    let iq = parse_as!(
        "INSERT INTO logs (data) VALUES ({level: 'info', msg: 'hello'})",
        Insert
    );
    assert!(iq.table == "logs" && iq.values.len() == 1);
    let p = parse_json_val(&iq.values[0][0]);
    assert!(
        p.get("level").and_then(|v| v.as_str()) == Some("info")
            && p.get("msg").and_then(|v| v.as_str()) == Some("hello")
    );
}

#[test]
fn test_parse_insert_with_nested_json() {
    let p = parse_json_val(
        &parse_as!(
            "INSERT INTO events (payload) VALUES ({type: 'click', meta: {x: 100, y: 200}})",
            Insert
        )
        .values[0][0],
    );
    let meta = p.get("meta").unwrap();
    assert!(
        p.get("type").and_then(|v| v.as_str()) == Some("click")
            && meta.get("x").and_then(|v| v.as_f64()) == Some(100.0)
            && meta.get("y").and_then(|v| v.as_f64()) == Some(200.0)
    );
}

#[test]
fn test_parse_insert_json_with_colon_separator() {
    let p = parse_json_val(
        &parse_as!(
            r#"INSERT INTO logs (data) VALUES ({"host": "srv1", "port": 8080})"#,
            Insert
        )
        .values[0][0],
    );
    assert!(
        p.get("host").and_then(|v| v.as_str()) == Some("srv1")
            && p.get("port").and_then(|v| v.as_f64()) == Some(8080.0)
    );
}

cmd_tests! { CreateTimeSeries =>
    test_parse_create_timeseries("CREATE TIMESERIES cpu_metrics RETENTION 90 d") =>
        ts if ts.name == "cpu_metrics" && ts.retention_ms == Some(90 * 86_400_000) && ts.downsample_policies.is_empty(),
    test_parse_create_timeseries_with_downsample("CREATE TIMESERIES cpu_metrics RETENTION 90 d DOWNSAMPLE 1h:5m:avg, 1d:1h:max") =>
        ts if ts.downsample_policies == ["1h:5m:avg", "1d:1h:max"],
}

#[test]
fn test_parse_timeseries_duration_downsample_and_hypertable_forms() {
    let ts = parse_as!(
        "CREATE TIMESERIES IF NOT EXISTS metrics CHUNK_SIZE 2048 RETENTION 5 min",
        CreateTimeSeries
    );
    assert_eq!(
        (
            ts.name.as_str(),
            ts.if_not_exists,
            ts.chunk_size,
            ts.retention_ms
        ),
        ("metrics", true, Some(2048), Some(5 * 60_000))
    );
    let ts = parse_as!(
        "CREATE TIMESERIES metrics DOWNSAMPLE 1.5h:raw, 10m:1m:sum",
        CreateTimeSeries
    );
    assert_eq!(ts.downsample_policies, ["1.5h:raw:avg", "10m:1m:sum"]);
    let ts = parse_as!(
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '2h' RETENTION 7 day",
        CreateTimeSeries
    );
    let ht = ts.hypertable.expect("");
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
    assert_as!("DROP HYPERTABLE IF EXISTS metrics", DropTimeSeries, ts if ts.name == "metrics" && ts.if_exists);
    assert_parse_errs(&[
        "CREATE TIMESERIES metrics RETENTION 1 fortnights",
        "CREATE TIMESERIES metrics RETENTION 1 MAX",
        "CREATE TIMESERIES metrics RETENTION 1 AVG",
        "CREATE TIMESERIES metrics DOWNSAMPLE raw:",
        "CREATE HYPERTABLE metrics CHUNK_INTERVAL '1d'",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 42",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 'nope'",
    ]);
}

#[test]
fn test_parse_create_timeseries_with_session_clause() {
    let ts = parse_as!(
        "CREATE TIMESERIES events RETENTION 7 d WITH SESSION_KEY user_id SESSION_GAP 30 m",
        CreateTimeSeries
    );
    assert_eq!(
        (
            ts.session_key.as_deref(),
            ts.session_gap_ms,
            ts.retention_ms
        ),
        (Some("user_id"), Some(30 * 60_000), Some(7 * 86_400_000))
    );
    let ts = parse_as!("CREATE TIMESERIES events RETENTION 7 d", CreateTimeSeries);
    assert_eq!((ts.session_key, ts.session_gap_ms), (None, None));
    let ts = parse_as!(
        "CREATE TIMESERIES events WITH SESSION_KEY uid SESSION_GAP 15 s RETENTION 1 d",
        CreateTimeSeries
    );
    assert_eq!(
        (
            ts.session_key.as_deref(),
            ts.session_gap_ms,
            ts.retention_ms
        ),
        (Some("uid"), Some(15_000), Some(86_400_000))
    );
    assert_parse_errs(&[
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
fn test_parse_create_queue() {
    let q = parse_as!("CREATE QUEUE tasks MAX_SIZE 1000 PRIORITY", CreateQueue);
    assert_eq!(
        (
            q.name.as_str(),
            q.mode,
            q.max_size,
            q.priority,
            q.max_attempts,
            q.dlq.as_deref()
        ),
        (
            "tasks",
            reddb_types::queue_mode::QueueMode::Work,
            Some(1000),
            true,
            3,
            None
        )
    );
}

#[test]
fn test_parse_queue_mode_ddl() {
    use reddb_types::queue_mode::QueueMode;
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
        let q = parse_as!(sql, CreateQueue);
        assert_eq!((q.name.as_str(), q.mode), (name, mode));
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
        let q = parse_as!(sql, AlterQueue);
        assert_eq!((q.name.as_str(), q.mode), (name, Some(mode)));
    }
}

#[test]
fn test_parse_create_queue_with_dlq_and_attempts() {
    let q = parse_as!(
        "CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 5",
        CreateQueue
    );
    assert_eq!(
        (q.name.as_str(), q.dlq.as_deref(), q.max_attempts),
        ("tasks", Some("failed_tasks"), 5)
    );
}

#[test]
fn test_parse_create_queue_with_events_rejected() {
    assert_err_contains(
        "CREATE QUEUE tasks WITH EVENTS",
        "queues cannot have event subscriptions",
    );
}

#[test]
fn test_parse_queue_control_and_group_command_forms() {
    use QueueCommand as Qc;
    assert_as!("CREATE QUEUE IF NOT EXISTS tasks WITH TTL 2.5 s", CreateQueue, q if q.name == "tasks" && q.if_not_exists && q.ttl_ms == Some(2_500));
    for (sql, expected_ttl_ms) in [
        ("CREATE QUEUE q_ms WITH TTL 10 ms", 10),
        ("CREATE QUEUE q_min WITH TTL 2 mins", 120_000),
        ("CREATE QUEUE q_hr WITH TTL 3 hrs", 10_800_000),
        ("CREATE QUEUE q_day WITH TTL 1 day", 86_400_000),
        ("CREATE QUEUE q_default WITH TTL 4", 4_000),
    ] {
        assert_eq!(parse_as!(sql, CreateQueue).ttl_ms, Some(expected_ttl_ms));
    }
    assert_as!("CREATE QUEUE retries MAXATTEMPTS 0 MAXSIZE 10", CreateQueue, q if q.max_attempts == 1 && q.max_size == Some(10));
    assert_as!("QUEUE PEEK tasks 5", QueueCommand, Qc::Peek { queue, count: 5 } if queue == "tasks");
    assert_as!("QUEUE PEEK tasks COUNT 5", QueueCommand, Qc::Peek { queue, count: 5 } if queue == "tasks");
    assert_as!("QUEUE PEEK tasks", QueueCommand, Qc::Peek { queue, count: 1 } if queue == "tasks");
    assert_as!("QUEUE LEN tasks", QueueCommand, Qc::Len { queue } if queue == "tasks");
    assert_as!("QUEUE PURGE tasks", QueueCommand, Qc::Purge { queue } if queue == "tasks");
    assert_as!(
        "QUEUE MOVE FROM failed_jobs TO jobs WHERE attempts >= 3 LIMIT 100",
        QueueCommand,
        Qc::Move { source, destination, limit: 100, filter: Some(_) } if source == "failed_jobs" && destination == "jobs"
    );
    assert_as!(
        "QUEUE MOVE FROM failed_jobs TO jobs",
        QueueCommand,
        Qc::Move { source, destination, limit: 1, filter: None } if source == "failed_jobs" && destination == "jobs"
    );
    assert_err_contains(
        "QUEUE MOVE FROM failed_jobs TO jobs WHERE attempts >= 3",
        "LIMIT",
    );
    let qs = parse_as!("SELECT id, payload, attempts, last_error, enqueued_at FROM QUEUE failed_jobs WHERE attempts >= 3 LIMIT 50", QueueSelect);
    assert_eq!((qs.queue.as_str(), qs.limit), ("failed_jobs", Some(50)));
    assert_eq!(
        qs.columns,
        ["id", "payload", "attempts", "last_error", "enqueued_at"]
    );
    assert!(qs.filter.is_some());
    assert_as!("QUEUE GROUP CREATE tasks workers", QueueCommand, Qc::GroupCreate { queue, group } if queue == "tasks" && group == "workers");
    assert_as!(
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 10",
        QueueCommand,
        Qc::GroupRead { queue, group: Some(g), consumer, count: 10, wait_ms: None }
            if queue == "tasks" && g == "workers" && consumer == "worker1"
    );
    assert_as!(
        "QUEUE READ tasks CONSUMER worker1 COUNT 10",
        QueueCommand,
        Qc::GroupRead { queue, group: None, consumer, count: 10, wait_ms: None }
            if queue == "tasks" && consumer == "worker1"
    );
    assert_as!(
        "QUEUE ACK tasks GROUP workers 'msg-1'",
        QueueCommand,
        Qc::Ack { queue, group, message_id, delivery_id: None }
            if queue == "tasks" && group == "workers" && message_id == "msg-1"
    );
    assert_as!(
        "QUEUE NACK tasks GROUP workers 'msg-2'",
        QueueCommand,
        Qc::Nack { queue, group, message_id, delivery_id: None, delay_ms: None }
            if queue == "tasks" && group == "workers" && message_id == "msg-2"
    );
    assert_as!(
        "QUEUE RPUSH tasks 'right' PRIORITY 9",
        QueueCommand,
        Qc::Push { queue, side: QueueSide::Right, priority: Some(9), .. } if queue == "tasks"
    );
    assert_as!(
        "QUEUE POP tasks COUNT 3",
        QueueCommand,
        Qc::Pop { queue, side: QueueSide::Left, count: 3 } if queue == "tasks"
    );
    assert_as!("DROP QUEUE tasks", DropQueue, q if q.name == "tasks" && !q.if_exists);
    assert_parse_errs(&[
        "CREATE QUEUE q WITH TTL 5 fortnights",
        "QUEUE READ tasks workers CONSUMER worker1",
        "QUEUE CLAIM tasks GROUP workers CONSUMER worker1",
        "QUEUE CLAIM tasks GROUP workers MIN_IDLE 1",
        "QUEUE ACK tasks GROUP workers",
        "QUEUE UNKNOWN tasks",
    ]);
}

#[test]
fn test_parse_queue_read_wait_clause() {
    for (sql, exp_count, exp_wait) in [
        (
            "QUEUE READ tasks GROUP workers CONSUMER worker1 WAIT 5s",
            1,
            Some(5000),
        ),
        ("QUEUE READ tasks GROUP workers CONSUMER worker1", 1, None),
        (
            "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 3 WAIT 250ms",
            3,
            Some(250),
        ),
    ] {
        assert_as!(
            sql,
            QueueCommand,
            QueueCommand::GroupRead { queue, group: Some(g), consumer, count, wait_ms }
                if queue == "tasks" && g == "workers" && consumer == "worker1" && count == exp_count && wait_ms == exp_wait
        );
    }
    assert_parse_errs(&[
        "QUEUE READ tasks GROUP workers CONSUMER worker1 WAIT",
        "QUEUE POP tasks WAIT 5s",
        "QUEUE PEEK tasks WAIT 5s",
        "QUEUE POP tasks COUNT 2 WAIT 5s",
        "QUEUE PEEK tasks COUNT 2 WAIT 5s",
    ]);
}

#[test]
fn test_parse_queue_ack_nack_delivery_id_forms() {
    for (rql, exp_group, exp_msg, exp_del) in [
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
        assert_as!(
            rql,
            QueueCommand,
            QueueCommand::Ack { queue, group, message_id, delivery_id }
                if queue == "tasks" && group == exp_group && message_id == exp_msg && delivery_id.as_deref() == exp_del
        );
    }
    assert_as!(
        "QUEUE NACK tasks WITH delivery_id = 'xyz'",
        QueueCommand,
        QueueCommand::Nack { queue, group, message_id, delivery_id: Some(did), delay_ms: None }
            if queue == "tasks" && group.is_empty() && message_id.is_empty() && did == "xyz"
    );
    assert_parse_errs(&[
        "QUEUE ACK tasks",
        "QUEUE NACK tasks",
        "QUEUE ACK tasks WITH wrong = 'x'",
    ]);
}

cmd_tests! { QueueCommand =>
    test_parse_queue_push("QUEUE PUSH tasks 'hello world'") => QueueCommand::Push { queue, value, .. } if queue == "tasks" && value == Value::text("hello world"),
    test_parse_queue_pop("QUEUE POP tasks") => QueueCommand::Pop { queue, count: 1, .. } if queue == "tasks",
    test_parse_queue_pending("QUEUE PENDING tasks GROUP workers") => QueueCommand::Pending { queue, group } if queue == "tasks" && group == "workers",
    test_parse_queue_claim("QUEUE CLAIM tasks GROUP workers CONSUMER worker2 MIN_IDLE 60000") =>
        QueueCommand::Claim { queue, group, consumer, min_idle_ms: 60000 } if queue == "tasks" && group == "workers" && consumer == "worker2",
}

#[test]
fn test_parse_queue_push_inline_json_literal() {
    let QueueCommand::Push { queue, value, .. } =
        parse_as!("QUEUE PUSH tasks {job: 'hello', retries: 3}", QueueCommand)
    else {
        panic!()
    };
    let json = parse_json_val(&value);
    assert!(
        queue == "tasks"
            && json.get("job").and_then(|v| v.as_str()) == Some("hello")
            && json.get("retries").and_then(|v| v.as_i64()) == Some(3)
    );
}

#[test]
fn test_parse_queue_alias_sides() {
    for (sql, expected) in [
        ("QUEUE LPUSH tasks 'left'", QueueSide::Left),
        ("QUEUE RPUSH tasks 'right'", QueueSide::Right),
    ] {
        assert_as!(sql, QueueCommand, QueueCommand::Push { side, .. } if side == expected);
    }
    for (sql, expected) in [
        ("QUEUE LPOP tasks", QueueSide::Left),
        ("QUEUE RPOP tasks", QueueSide::Right),
    ] {
        assert_as!(sql, QueueCommand, QueueCommand::Pop { side, .. } if side == expected);
    }
}

parse_tests! {
    test_parse_create_tree("CREATE TREE org IN forest ROOT LABEL company TYPE root PROPERTIES {name: 'Acme'} MAX_CHILDREN 3") =>
        QueryExpr::CreateTree(t) if t.name == "org" && t.collection == "forest" && t.root.label == "company" && t.root.node_type.as_deref() == Some("root") && t.default_max_children == 3 && t.root.properties.len() == 1 && t.root.properties[0].0 == "name",
    test_parse_tree_insert("TREE INSERT INTO forest.org PARENT 42 LABEL team TYPE branch PROPERTIES {name: 'A'} METADATA {owner: 'ops'} MAX_CHILDREN 5 POSITION FIRST") =>
        QueryExpr::TreeCommand(TreeCommand::Insert { collection, tree_name, parent_id: 42, node, position: TreePosition::First })
            if collection == "forest" && tree_name == "org" && node.label == "team" && node.node_type.as_deref() == Some("branch") && node.max_children == Some(5) && node.properties.len() == 1 && node.metadata.len() == 1,
    test_parse_tree_rebalance_dry_run("TREE REBALANCE forest.org DRY RUN") =>
        QueryExpr::TreeCommand(TreeCommand::Rebalance { collection, tree_name, dry_run: true }) if collection == "forest" && tree_name == "org",
    test_parse_create_index_hash("CREATE INDEX idx_email ON users (email) USING HASH") =>
        QueryExpr::CreateIndex(ci) if ci.name == "idx_email" && ci.table == "users" && ci.columns == ["email"] && ci.method == crate::ast::IndexMethod::Hash && !ci.unique,
    test_parse_create_unique_index("CREATE UNIQUE INDEX idx_pk ON orders (id) USING HASH") =>
        QueryExpr::CreateIndex(ci) if ci.unique && ci.method == crate::ast::IndexMethod::Hash,
    test_parse_search_spatial_radius("SEARCH SPATIAL RADIUS 48.8566 2.3522 10.0 COLLECTION sites COLUMN location LIMIT 50") =>
        QueryExpr::SearchCommand(SearchCommand::SpatialRadius { center_lat, center_lon, radius_km, collection, limit: 50, .. })
            if (center_lat - 48.8566).abs() < 0.001 && (center_lon - 2.3522).abs() < 0.001 && (radius_km - 10.0).abs() < 0.001 && collection == "sites",
}

#[test]
fn test_parse_hll_commands() {
    assert_as!(
        "CREATE HLL visitors",
        ProbabilisticCommand,
        ProbabilisticCommand::CreateHll { .. }
    );
    assert_as!("HLL ADD visitors 'user1' 'user2'", ProbabilisticCommand, ProbabilisticCommand::HllAdd { name, elements } if name == "visitors" && elements == ["user1", "user2"]);
    assert_as!(
        "HLL COUNT visitors",
        ProbabilisticCommand,
        ProbabilisticCommand::HllCount { .. }
    );
}

#[test]
fn test_parse_auth_grant_revoke_and_alter_user_forms() {
    use crate::ast::{AlterUserAttribute as Attr, GrantObjectKind as Obj, GrantPrincipalRef as Pr};
    assert_as!("CREATE USER tenant1.alice WITH PASSWORD 'pw' ROLE write", CreateUser, s if s.tenant.as_deref() == Some("tenant1") && s.username == "alice" && s.password == "pw" && s.role == "write");
    assert_as!("GRANT ALL PRIVILEGES ON DATABASE maindb TO PUBLIC WITH GRANT OPTION", Grant, g if g.all && g.actions == ["ALL"] && g.object_kind == Obj::Database && g.objects[0].name == "maindb" && matches!(g.principals[0], Pr::Public) && g.with_grant_option);
    assert_as!(
        "GRANT SELECT, UPDATE (name, email) ON TABLE public.users TO tenant1.alice",
        Grant,
        g if g.actions == ["SELECT", "UPDATE"] && g.columns.as_deref() == Some(&["name".to_string(), "email".to_string()][..]) && g.object_kind == Obj::Table && g.objects[0].schema.as_deref() == Some("public") && g.objects[0].name == "users" && matches!(&g.principals[0], Pr::User { tenant: Some(t), name } if t == "tenant1" && name == "alice")
    );
    assert_as!(
        "REVOKE GRANT OPTION FOR USAGE ON SCHEMA analytics FROM analysts",
        Revoke,
        r if r.grant_option_for && r.actions == ["USAGE"] && r.object_kind == Obj::Schema && matches!(&r.principals[0], Pr::User { tenant: None, name } if name == "analysts")
    );
    assert_as!(
        "ALTER USER tenant1.alice VALID UNTIL '2030-01-01' CONNECTION LIMIT 5 DISABLE SET search_path = 'public,analytics' ADD GROUP analysts DROP GROUP temp PASSWORD 'newpw'",
        AlterUser,
        s if s.tenant.as_deref() == Some("tenant1") && s.username == "alice" && matches!(
            s.attributes.as_slice(),
            [Attr::ValidUntil(v), Attr::ConnectionLimit(5), Attr::Disable, Attr::SetSearchPath(sp), Attr::AddGroup(ag), Attr::DropGroup(dg), Attr::Password(pw)]
                if v == "2030-01-01" && sp == "public,analytics" && ag == "analysts" && dg == "temp" && pw == "newpw"
        )
    );
    assert_as!(
        "GRANT INSERT, DELETE, TRUNCATE, REFERENCES, EXECUTE ON FUNCTION public.recalc TO GROUP analysts, bob",
        Grant,
        g if g.actions == ["INSERT", "DELETE", "TRUNCATE", "REFERENCES", "EXECUTE"] && g.object_kind == Obj::Function && g.objects[0].schema.as_deref() == Some("public") && matches!(g.principals.as_slice(), [Pr::Group(gr), Pr::User { tenant: None, name }] if gr == "analysts" && name == "bob")
    );
    assert_as!(
        "REVOKE ALL ON public.users, audit.events FROM GROUP analysts",
        Revoke,
        r if r.all && r.object_kind == Obj::Table && r.objects.len() == 2 && matches!(&r.principals[0], Pr::Group(gr) if gr == "analysts")
    );
    assert_as!(
        "ALTER USER bob ENABLE SET search_path TO 'public'",
        AlterUser,
        s if s.tenant.is_none() && s.username == "bob" && matches!(s.attributes.as_slice(), [Attr::Enable, Attr::SetSearchPath(sp)] if sp == "public")
    );
}

#[test]
fn test_parse_iam_policy_forms() {
    use crate::ast::PolicyPrincipalRef as Pp;
    assert_parse!("CREATE POLICY 'readonly' AS '{\"Statement\":[]}'", QueryExpr::CreateIamPolicy { id, json } if id == "readonly" && json == "{\"Statement\":[]}");
    assert_parse!("DROP POLICY 'readonly'", QueryExpr::DropIamPolicy { id } if id == "readonly");
    assert_parse!("ATTACH POLICY 'readonly' TO USER tenant1.alice", QueryExpr::AttachPolicy { policy_id, principal: Pp::User(u) } if policy_id == "readonly" && u.tenant.as_deref() == Some("tenant1") && u.username == "alice");
    assert_parse!("DETACH POLICY 'readonly' FROM GROUP analysts", QueryExpr::DetachPolicy { policy_id, principal: Pp::Group(g) } if policy_id == "readonly" && g == "analysts");
    assert_parse!("SHOW POLICIES FOR GROUP analysts", QueryExpr::ShowPolicies { filter: Some(Pp::Group(g)) } if g == "analysts");
    assert_parse!("SHOW EFFECTIVE PERMISSIONS FOR tenant1.alice ON table:public.orders", QueryExpr::ShowEffectivePermissions { user, resource: Some(r) } if user.tenant.as_deref() == Some("tenant1") && user.username == "alice" && r.kind == "table" && r.name == "public.orders");
    assert_parse!("SIMULATE tenant1.alice ACTION SELECT ON 'table:public.orders'", QueryExpr::SimulatePolicy { user, action, resource } if user.tenant.as_deref() == Some("tenant1") && user.username == "alice" && action == "select" && resource.kind == "table" && resource.name == "public.orders");
    assert_eq!(parse_as!("SHOW POLICIES", Table).table, "red.policies");
    assert_parse!("SHOW POLICIES FOR USER alice", QueryExpr::ShowPolicies { filter: Some(Pp::User(u)) } if u.tenant.is_none() && u.username == "alice");
    assert_parse!("SHOW EFFECTIVE PERMISSIONS FOR alice", QueryExpr::ShowEffectivePermissions { user, resource: None } if user.tenant.is_none() && user.username == "alice");
    assert_parse!("SIMULATE alice ACTION 'iam:PassRole' ON TABLE:public.orders", QueryExpr::SimulatePolicy { user, action, resource } if user.tenant.is_none() && user.username == "alice" && action == "iam:PassRole" && resource.kind == "table" && resource.name == "public.orders");
    assert_parse_errs(&[
        "ATTACH ROLE 'readonly' TO USER alice",
        "DETACH POLICY 'readonly' TO USER alice",
        "SHOW EFFECTIVE ACTIONS FOR alice",
        "SIMULATE alice ON SELECT ON table:public.orders",
        "SIMULATE alice ACTION SELECT ON 'missing-colon'",
    ]);
}

#[test]
fn test_parse_auth_error_forms() {
    assert_parse_errs(&[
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
}

#[test]
fn test_parse_migration_forms() {
    use crate::ast::ApplyMigrationTarget;
    assert_as!(
        "CREATE MIGRATION m2 DEPENDS ON m0, m1 BATCH 500 ROWS NO ROLLBACK AS CREATE TABLE accounts (id INTEGER)",
        CreateMigration,
        m if m.name == "m2" && m.depends_on == ["m0", "m1"] && m.batch_size == Some(500) && m.no_rollback && m.body == "CREATE TABLE accounts (id INTEGER)"
    );
    assert_as!("CREATE MIGRATION m AS  UPDATE t SET a = 'it''s; b', n = 2.0 -- last'", CreateMigration, m if m.body == "UPDATE t SET a = 'it''s; b', n = 2.0");
    assert_as!("APPLY MIGRATION * FOR TENANT tenant1", ApplyMigration, a if matches!(a.target, ApplyMigrationTarget::All) && a.for_tenant.as_deref() == Some("tenant1"));
    assert_as!("ROLLBACK MIGRATION m2", RollbackMigration, r if r.name == "m2");
    assert_as!("EXPLAIN MIGRATION m2", ExplainMigration, e if e.name == "m2");
    assert_as!("EXPLAIN MIGRATION *", ExplainMigration, e if e.name == "*");
    assert_as!("APPLY MIGRATION m2 FOR TENANT 'tenant-string'", ApplyMigration, a if matches!(&a.target, ApplyMigrationTarget::Named(n) if n == "m2") && a.for_tenant.as_deref() == Some("tenant-string"));
    assert_as!("CREATE MIGRATION m3 CREATE INDEX idx ON accounts (id)", CreateMigration, m if m.name == "m3" && m.depends_on.is_empty() && m.batch_size.is_none() && !m.no_rollback && m.body == "CREATE INDEX idx ON accounts (id)");
    assert_err_contains(
        "CREATE MIGRATION m4 BATCH 0 ROWS AS UPDATE accounts SET done = true",
        "positive BATCH size",
    );
    assert_parse_errs(&[
        "APPLY m2",
        "APPLY MIGRATION * FOR m2",
        "APPLY MIGRATION * FOR TENANT 42",
        "CREATE MIGRATION m4 DEPENDS m3 AS SELECT 1",
    ]);
}

#[test]
fn test_parse_probabilistic_command_matrix() {
    use ProbabilisticCommand as P;
    macro_rules! pc {
        ($sql:expr, $p:pat if $g:expr) => {
            assert_as!($sql, ProbabilisticCommand, $p if $g);
        };
    }
    pc!("CREATE HLL IF NOT EXISTS visitors", P::CreateHll { name, if_not_exists: true, .. } if name == "visitors");
    pc!("HLL COUNT visitors signups", P::HllCount { names } if names == ["visitors", "signups"]);
    pc!("HLL MERGE all_visitors visitors signups", P::HllMerge { dest, sources } if dest == "all_visitors" && sources == ["visitors", "signups"]);
    pc!("HLL INFO visitors", P::HllInfo { name } if name == "visitors");
    pc!("DROP HLL IF EXISTS visitors", P::DropHll { name, if_exists: true } if name == "visitors");
    pc!("CREATE SKETCH IF NOT EXISTS freqs WIDTH 2048 DEPTH 7", P::CreateSketch { name, width: 2048, depth: 7, if_not_exists: true } if name == "freqs");
    pc!("SKETCH ADD freqs 'red' 3", P::SketchAdd { name, element, count: 3 } if name == "freqs" && element == "red");
    pc!("SKETCH ADD freqs 'blue'", P::SketchAdd { name, element, count: 1 } if name == "freqs" && element == "blue");
    pc!("SKETCH COUNT freqs 'red'", P::SketchCount { name, element } if name == "freqs" && element == "red");
    pc!("SKETCH MERGE total freqs other_freqs", P::SketchMerge { dest, sources } if dest == "total" && sources == ["freqs", "other_freqs"]);
    pc!("SKETCH INFO freqs", P::SketchInfo { name } if name == "freqs");
    pc!("DROP SKETCH IF EXISTS freqs", P::DropSketch { name, if_exists: true } if name == "freqs");
    pc!("CREATE FILTER IF NOT EXISTS seen CAPACITY 4096", P::CreateFilter { name, capacity: 4096, if_not_exists: true } if name == "seen");
    pc!("FILTER ADD seen 'a'", P::FilterAdd { name, element } if name == "seen" && element == "a");
    pc!("FILTER CHECK seen 'a'", P::FilterCheck { name, element } if name == "seen" && element == "a");
    pc!("FILTER DELETE seen 'a'", P::FilterDelete { name, element } if name == "seen" && element == "a");
    pc!("FILTER COUNT seen", P::FilterCount { name } if name == "seen");
    pc!("FILTER INFO seen", P::FilterInfo { name } if name == "seen");
    pc!("DROP FILTER IF EXISTS seen", P::DropFilter { name, if_exists: true } if name == "seen");
    pc!("CREATE HLL visitors2", P::CreateHll { name, if_not_exists: false, .. } if name == "visitors2");
    pc!("CREATE SKETCH freqs2 DEPTH 3 WIDTH 512", P::CreateSketch { name, width: 512, depth: 3, if_not_exists: false } if name == "freqs2");
    pc!("CREATE FILTER seen2", P::CreateFilter { name, capacity: 100_000, if_not_exists: false } if name == "seen2");
    pc!("DROP FILTER seen2", P::DropFilter { name, if_exists: false } if name == "seen2");
    assert_parse_errs(&[
        "HLL DESCRIBE visitors",
        "SKETCH DESCRIBE freqs",
        "FILTER DESCRIBE seen",
        "CREATE BLOOM seen",
        "DROP BLOOM seen",
    ]);
}

#[test]
fn test_parse_transaction_control() {
    use TxnControl as T;
    for (sql, expected) in [
        ("BEGIN", T::Begin(None)),
        ("BEGIN WORK", T::Begin(None)),
        ("BEGIN TRANSACTION", T::Begin(None)),
        ("START TRANSACTION", T::Begin(None)),
        ("COMMIT", T::Commit),
        ("COMMIT WORK", T::Commit),
        ("COMMIT TRANSACTION", T::Commit),
        ("ROLLBACK", T::Rollback),
        ("ROLLBACK WORK", T::Rollback),
        ("ROLLBACK TRANSACTION", T::Rollback),
        ("SAVEPOINT sp1", T::Savepoint("sp1".into())),
        ("RELEASE SAVEPOINT sp1", T::ReleaseSavepoint("sp1".into())),
        ("RELEASE sp2", T::ReleaseSavepoint("sp2".into())),
        (
            "ROLLBACK TO SAVEPOINT sp1",
            T::RollbackToSavepoint("sp1".into()),
        ),
        ("ROLLBACK TO sp3", T::RollbackToSavepoint("sp3".into())),
    ] {
        assert_eq!(parse_as!(sql, TransactionControl), expected);
    }
}

#[test]
fn test_parse_maintenance_commands() {
    use MaintenanceCommand as Mc;
    assert_as!(
        "VACUUM",
        MaintenanceCommand,
        Mc::Vacuum {
            target: None,
            full: false
        }
    );
    assert_as!("VACUUM users", MaintenanceCommand, Mc::Vacuum { target: Some(t), full: false } if t == "users");
    assert_as!(
        "VACUUM FULL",
        MaintenanceCommand,
        Mc::Vacuum {
            target: None,
            full: true
        }
    );
    assert_as!("VACUUM FULL users", MaintenanceCommand, Mc::Vacuum { target: Some(t), full: true } if t == "users");
    assert_as!("ANALYZE", MaintenanceCommand, Mc::Analyze { target: None });
    assert_as!("ANALYZE users", MaintenanceCommand, Mc::Analyze { target: Some(t) } if t == "users");
}

#[test]
fn test_parse_schema_and_sequence_ddl() {
    assert_as!("CREATE SCHEMA app", CreateSchema, q if q.name == "app" && !q.if_not_exists);
    assert_as!("CREATE SCHEMA IF NOT EXISTS app", CreateSchema, q if q.name == "app" && q.if_not_exists);
    assert_as!("DROP SCHEMA app", DropSchema, q if q.name == "app" && !q.if_exists && !q.cascade);
    assert_as!("DROP SCHEMA IF EXISTS app CASCADE", DropSchema, q if q.name == "app" && q.if_exists && q.cascade);
    assert_as!("CREATE SEQUENCE s1", CreateSequence, q if q.name == "s1" && q.start == 1 && q.increment == 1 && !q.if_not_exists);
    assert_as!("CREATE SEQUENCE s1 START WITH 100 INCREMENT BY 5", CreateSequence, q if q.name == "s1" && q.start == 100 && q.increment == 5);
    assert_as!("CREATE SEQUENCE s1 INCREMENT 3 START 10", CreateSequence, q if q.start == 10 && q.increment == 3);
    assert_as!("CREATE SEQUENCE IF NOT EXISTS s1", CreateSequence, q if q.if_not_exists);
    assert_as!("DROP SEQUENCE s1", DropSequence, q if q.name == "s1" && !q.if_exists);
    assert_as!("DROP SEQUENCE IF EXISTS s1", DropSequence, q if q.if_exists);
}

#[test]
fn test_parse_copy_from_csv() {
    assert_as!("COPY users FROM '/tmp/u.csv'", CopyFrom, q if q.table == "users" && q.path == "/tmp/u.csv" && !q.has_header && q.delimiter.is_none());
    assert_as!("COPY users FROM '/tmp/u.csv' DELIMITER ';' HEADER", CopyFrom, q if q.table == "users" && q.delimiter == Some(';') && q.has_header);
    assert_as!("COPY users FROM '/tmp/u.csv' WITH (FORMAT = csv, HEADER = true, DELIMITER = ',')", CopyFrom, q if q.delimiter == Some(',') && q.has_header);
}

#[test]
fn test_parse_view_ddl() {
    assert_as!("CREATE VIEW active_users AS SELECT * FROM users", CreateView, q if q.name == "active_users" && !q.materialized && !q.if_not_exists && !q.or_replace && matches!(&*q.query, QueryExpr::Table(t) if t.table == "users"));
    assert_as!("CREATE OR REPLACE VIEW v AS SELECT id FROM t", CreateView, q if q.or_replace && !q.materialized);
    assert_as!("CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS SELECT id FROM t", CreateView, q if q.materialized && q.if_not_exists);
    assert_as!("DROP VIEW v", DropView, q if q.name == "v" && !q.materialized && !q.if_exists);
    assert_as!("DROP MATERIALIZED VIEW IF EXISTS mv", DropView, q if q.materialized && q.if_exists);
    assert_as!("REFRESH MATERIALIZED VIEW mv", RefreshMaterializedView, q if q.name == "mv");
}

#[test]
fn test_parse_create_materialized_view_refresh_every() {
    for (sql, expected) in [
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
        let q = parse_as!(sql, CreateView);
        assert!(q.materialized && q.refresh_every_ms == expected);
    }
    assert_parse_errs(&[
        "CREATE VIEW v AS SELECT id FROM t REFRESH EVERY 5 s",
        "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY",
        "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH 5 s",
    ]);
}

#[test]
fn test_parse_partitioning_ddl() {
    use crate::ast::PartitionKind;
    for (sql, name, kind, col) in [
        (
            "CREATE TABLE events (id INT, ts INT) PARTITION BY RANGE (ts)",
            "events",
            PartitionKind::Range,
            "ts",
        ),
        (
            "CREATE TABLE logs (region TEXT) PARTITION BY LIST (region)",
            "logs",
            PartitionKind::List,
            "region",
        ),
        (
            "CREATE TABLE shards (uid INT) PARTITION BY HASH (uid)",
            "shards",
            PartitionKind::Hash,
            "uid",
        ),
    ] {
        let t = parse_as!(sql, CreateTable);
        let spec = t.partition_by.expect("");
        assert!(t.name == name && spec.kind == kind && spec.column == col);
    }
    assert!(
        matches!(parse_alter_op("ALTER TABLE events ATTACH PARTITION events_2024 FOR VALUES FROM (2024) TO (2025)", "events"), AlterOperation::AttachPartition { child, bound } if child == "events_2024" && bound.contains("FROM") && bound.contains("TO"))
    );
    assert!(
        matches!(parse_alter_op("ALTER TABLE events DETACH PARTITION events_2024", "events"), AlterOperation::DetachPartition { child } if child == "events_2024")
    );
}

#[test]
fn test_parse_row_level_security_ddl() {
    use crate::ast::PolicyAction;
    assert_as!("CREATE POLICY owner_only ON users USING (owner_id = 1)", CreatePolicy, q if q.name == "owner_only" && q.table == "users" && q.action.is_none() && q.role.is_none());
    assert_as!("CREATE POLICY readonly ON t FOR SELECT TO analytics USING (public = 1)", CreatePolicy, q if q.action == Some(PolicyAction::Select) && q.role.as_deref() == Some("analytics"));
    assert_as!("DROP POLICY owner_only ON users", DropPolicy, q if q.name == "owner_only" && q.table == "users" && !q.if_exists);
    assert_as!("DROP POLICY IF EXISTS p ON t", DropPolicy, q if q.if_exists);
    assert!(matches!(
        parse_alter_op("ALTER TABLE users ENABLE ROW LEVEL SECURITY", "users"),
        AlterOperation::EnableRowLevelSecurity
    ));
    assert!(matches!(
        parse_alter_op("ALTER TABLE users DISABLE ROW LEVEL SECURITY", "users"),
        AlterOperation::DisableRowLevelSecurity
    ));
}

#[test]
fn test_parse_fdw_ddl() {
    assert_as!("CREATE SERVER mycsv FOREIGN DATA WRAPPER csv OPTIONS (base_path '/data')", CreateServer, q if q.name == "mycsv" && q.wrapper == "csv" && q.options == [("base_path".into(), "/data".into())]);
    assert_as!("CREATE SERVER IF NOT EXISTS s2 FOREIGN DATA WRAPPER csv OPTIONS (a 'x', b 'y')", CreateServer, q if q.if_not_exists && q.options.len() == 2);
    let q = parse_as!("DROP SERVER mycsv", DropServer);
    assert_eq!(
        (q.name.as_str(), q.if_exists, q.cascade),
        ("mycsv", false, false)
    );
    let q = parse_as!("DROP SERVER IF EXISTS mycsv CASCADE", DropServer);
    assert_eq!((q.if_exists, q.cascade), (true, true));
    let q = parse_as!(
        "CREATE FOREIGN TABLE users (id INT, name TEXT) SERVER mycsv OPTIONS (path 'users.csv')",
        CreateForeignTable
    );
    assert_eq!(
        (
            q.name.as_str(),
            q.server.as_str(),
            q.columns.len(),
            q.options.len(),
            q.options[0].0.as_str()
        ),
        ("users", "mycsv", 2, 1, "path")
    );
    assert_eq!(
        (q.columns[0].name.as_str(), q.columns[1].name.as_str()),
        ("id", "name")
    );
    let q = parse_as!("DROP FOREIGN TABLE IF EXISTS users", DropForeignTable);
    assert_eq!((q.name.as_str(), q.if_exists), ("users", true));
}

#[test]
fn cte_no_with_clause_produces_simple_shape() {
    let parsed = super::parse("SELECT * FROM users").unwrap();
    assert!(parsed.with_clause.is_none() && matches!(parsed.query, QueryExpr::Table(_)));
}

#[test]
fn cte_single_with_single_reference() {
    let parsed = super::parse(
        "WITH active AS (SELECT * FROM users WHERE status = 'active') SELECT count(*) FROM active",
    )
    .unwrap();
    let with = parsed.with_clause.as_ref().expect("");
    assert_eq!(
        (
            with.ctes.len(),
            with.ctes[0].name.as_str(),
            with.has_recursive
        ),
        (1, "active", false)
    );
    assert!(with.ctes[0].columns.is_empty() && matches!(parsed.query, QueryExpr::Table(_)));
}

#[test]
fn cte_chained_definitions() {
    let with = super::parse("WITH a AS (SELECT * FROM t1), b AS (SELECT * FROM a) SELECT * FROM b")
        .unwrap()
        .with_clause
        .expect("");
    assert_eq!(
        (
            with.ctes.len(),
            with.ctes[0].name.as_str(),
            with.ctes[1].name.as_str()
        ),
        (2, "a", "b")
    );
}

#[test]
fn cte_with_column_aliases() {
    let with = super::parse("WITH x(a, b) AS (SELECT id, name FROM users) SELECT * FROM x")
        .unwrap()
        .with_clause
        .expect("");
    assert_eq!((with.ctes.len(), with.ctes[0].name.as_str()), (1, "x"));
    assert_eq!(with.ctes[0].columns, ["a", "b"]);
}

#[test]
fn cte_recursive_marker_propagates() {
    let with = super::parse("WITH RECURSIVE walk AS (SELECT * FROM nodes) SELECT * FROM walk")
        .unwrap()
        .with_clause
        .expect("");
    assert!(with.has_recursive && with.ctes[0].recursive);
}

#[test]
fn dos_limit_input_too_large_is_structured() {
    let limits = ParserLimits {
        max_input_bytes: 16,
        ..ParserLimits::default()
    };
    let err = Parser::with_limits("SELECT * FROM users WHERE x = 1", limits)
        .err()
        .expect("");
    assert!(matches!(
        err.kind,
        ParseErrorKind::InputTooLarge {
            limit_name: "max_input_bytes",
            value: 16
        }
    ));
}

#[test]
fn dos_limit_identifier_too_long_is_structured() {
    let limits = ParserLimits {
        max_identifier_chars: 8,
        ..ParserLimits::default()
    };
    let err = Parser::with_limits("SELECT * FROM userstable_long_identifier_name", limits)
        .and_then(|mut p| p.parse())
        .err()
        .expect("");
    assert!(matches!(
        err.kind,
        ParseErrorKind::IdentifierTooLong {
            limit_name: "max_identifier_chars",
            ..
        }
    ));
}

#[test]
fn dos_limit_recursion_depth_is_structured() {
    let limits = ParserLimits {
        max_depth: 8,
        ..ParserLimits::default()
    };
    let nested = format!("SELECT {}1{} FROM t", "(".repeat(50), ")".repeat(50));
    let err = Parser::with_limits(&nested, limits)
        .expect("")
        .parse()
        .err()
        .expect("");
    assert!(matches!(
        err.kind,
        ParseErrorKind::DepthLimit {
            limit_name: "max_depth",
            value: 8
        }
    ));
}

#[test]
fn dos_limit_token_budget_is_structured() {
    let limits = ParserLimits {
        max_tokens: 8,
        ..ParserLimits::default()
    };
    let input = format!("SELECT a{} FROM t", " + a".repeat(16));
    let err = Parser::with_limits(&input, limits)
        .expect("")
        .parse()
        .err()
        .expect("");
    assert!(matches!(
        err.kind,
        ParseErrorKind::TokenLimit {
            limit_name: "max_tokens",
            value: 8
        }
    ));
}

#[test]
fn dos_limit_token_budget_counts_rows_and_list_items_one_at_a_time() {
    let limits = ParserLimits {
        max_tokens: 24,
        ..ParserLimits::default()
    };
    let parse = |sql: &str| {
        Parser::with_limits(sql, limits)
            .expect("")
            .parse_with_cte()
            .map_err(|e| e.kind)
    };
    let many = |item: &str| vec![item; 100].join(", ");
    for sql in [
        format!("INSERT INTO t (a, b) VALUES {}", many("(1, $1)")),
        format!(
            "INSERT INTO v VECTOR (dense) VALUES {}",
            many("([1, 2, 3])")
        ),
        format!("SELECT a FROM t WHERE a IN ({})", many("1")),
        format!("SELECT a FROM t WHERE a NOT IN ({})", many("1 + $1")),
        format!("SELECT a IN ({}) FROM t", many("1")),
        format!("DELETE FROM t WHERE a IN ({})", many("'x'")),
        format!("WITH v AS (VALUES {}) SELECT * FROM v", many("(1, 2)")),
    ] {
        assert!(parse(&sql).is_ok(), "{sql}: {:?}", parse(&sql).err());
    }
    let long = many("1");
    let sum = vec!["1"; 100].join(" + ");
    for sql in [
        format!("INSERT INTO t (a) VALUES (1), ({long})"),
        format!("INSERT INTO v VECTOR (dense) VALUES ([1]), ([{long}])"),
        format!("SELECT a FROM t WHERE a IN (1, {sum})"),
        format!("SELECT a FROM t WHERE a IN (1, coalesce({long}))"),
        format!("SELECT a FROM t WHERE a IN (1, 2) AND b = f({long})"),
        format!("SELECT {long} FROM t"),
    ] {
        assert_eq!(
            parse(&sql).err(),
            Some(ParseErrorKind::TokenLimit {
                limit_name: "max_tokens",
                value: 24
            })
        );
    }
}

#[test]
fn repeated_values_and_in_lists_share_statement_limits() {
    let parse = |sql: &str| {
        Parser::new(sql)
            .unwrap()
            .parse_with_cte()
            .map(|_| ())
            .map_err(|e| e.kind)
    };
    let rows = vec!["(1,2)"; MAX_VALUES_CELLS / 2].join(",");
    let insert = format!("INSERT INTO t (a,b) VALUES {rows}");
    assert_eq!(parse(&insert), Ok(()));
    for sql in [
        format!("{insert},(3,4)"),
        format!("WITH v AS (VALUES {rows}), w AS (VALUES (3)) SELECT * FROM v"),
    ] {
        assert_eq!(
            parse(&sql),
            Err(ParseErrorKind::TokenLimit {
                limit_name: "max_values_cells",
                value: MAX_VALUES_CELLS
            })
        );
    }
    let items = "1+1,".repeat(MAX_EXTRA_IN_TOKENS / 4);
    let predicate = format!("a IN ({items}0)");
    assert_eq!(parse(&format!("SELECT * FROM t WHERE {predicate}")), Ok(()));
    for sql in [
        format!("SELECT * FROM t WHERE a IN ({items}0,1)"),
        format!("SELECT a IN ({items}0,1) FROM t"),
        format!("SELECT {predicate} FROM t WHERE b NOT IN (0,1)"),
        format!("SELECT a IN (0, {predicate}) FROM t"),
    ] {
        assert_eq!(
            parse(&sql),
            Err(ParseErrorKind::TokenLimit {
                limit_name: "max_extra_in_tokens",
                value: MAX_EXTRA_IN_TOKENS
            })
        );
    }
}

#[test]
fn dos_limit_flat_operator_chain_hits_default_token_budget() {
    let input = format!(
        "SELECT a{} FROM t",
        " + a".repeat(ParserLimits::default().max_tokens)
    );
    assert!(matches!(
        super::parse(&input).err().expect("").kind,
        ParseErrorKind::TokenLimit {
            limit_name: "max_tokens",
            ..
        }
    ));
}

#[test]
fn fuzz_regression_sql_oom_shape_hits_default_token_budget() {
    let input = format!(
        "SELECT secreany.pay5{} FROM t",
        " / tmpa + r".repeat(ParserLimits::default().max_tokens)
    );
    assert!(matches!(
        super::parse(&input).err().expect("").kind,
        ParseErrorKind::TokenLimit {
            limit_name: "max_tokens",
            ..
        }
    ));
}

#[test]
fn fuzz_regression_migration_body_token_budget_is_not_swallowed() {
    let body = "SELECT\nKV(INSERTCATESE, ApTLTEttt, ETOPOLOGICALSORT, "
        .repeat(ParserLimits::default().max_tokens);
    let input = format!("CREATE MIGRATION m AS {body}");
    assert!(matches!(
        super::parse(&input).err().expect("").kind,
        ParseErrorKind::TokenLimit {
            limit_name: "max_tokens",
            ..
        }
    ));
}

fn decode_hex_fixture(hex: &str) -> Vec<u8> {
    let hex = hex.trim();
    assert_eq!(hex.len() % 2, 0);
    hex.as_bytes()
        .chunks_exact(2)
        .map(|c| {
            (((c[0] as char).to_digit(16).expect("") << 4) | (c[1] as char).to_digit(16).expect(""))
                as u8
        })
        .collect()
}

fn prefixed_migration_seed(bytes: &[u8]) -> (String, &str) {
    let raw = std::str::from_utf8(bytes).expect("");
    let (prefix_byte, tail) = bytes.split_first().expect("");
    const PREFIXES: [&str; 4] = [
        "CREATE MIGRATION ",
        "APPLY MIGRATION ",
        "ROLLBACK MIGRATION ",
        "EXPLAIN MIGRATION ",
    ];
    (
        format!(
            "{}{}",
            PREFIXES[usize::from(*prefix_byte) % PREFIXES.len()],
            std::str::from_utf8(tail).expect("")
        ),
        raw,
    )
}

#[test]
fn fuzz_regression_issue_2099_migration_seeds_terminate() {
    for seed in [
        include_str!("fuzz_seeds/issue_2099_migration_1.hex"),
        include_str!("fuzz_seeds/issue_2099_migration_2.hex"),
    ] {
        let bytes = decode_hex_fixture(seed);
        let (prefixed, raw) = prefixed_migration_seed(&bytes);
        assert!(super::parse(&prefixed).is_err() && super::parse(raw).is_err());
    }
}

#[test]
fn fuzz_regression_issue_1479_migration_seed_terminates() {
    let bytes = decode_hex_fixture(include_str!("fuzz_seeds/issue_1479_migration_parser.hex"));
    let (prefixed, raw) = prefixed_migration_seed(&bytes);
    let _ = super::parse(&prefixed);
    let _ = super::parse(raw);
}

#[test]
fn fuzz_regression_issue_1479_sql_seed_terminates() {
    let bytes = decode_hex_fixture(include_str!("fuzz_seeds/issue_1479_sql_parser.hex"));
    let err = super::parse(std::str::from_utf8(&bytes).expect(""))
        .err()
        .expect("");
    assert!(matches!(
        err.kind,
        ParseErrorKind::DepthLimit {
            limit_name: "max_depth",
            value: 16
        }
    ));
}

#[test]
fn fuzz_regression_nested_select_kv_shape_hits_default_depth_limit() {
    let levels = ParserLimits::default().max_depth + 8;
    let input = format!(
        "SELECT {}1{}",
        "KV(INSERTCATESE, ApTLTEttt, ETOPOLOGICALSORT, (SELECT ".repeat(levels),
        "))".repeat(levels)
    );
    assert!(matches!(
        super::parse(&input).err().expect("").kind,
        ParseErrorKind::DepthLimit {
            limit_name: "max_depth",
            ..
        }
    ));
}

#[test]
fn dos_limit_no_panic_on_pathological_input() {
    let _ = super::parse(&format!(
        "{}SELECT 1{}",
        "(".repeat(2_000),
        ")".repeat(2_000)
    ));
    let _ = super::parse(&format!("SELECT {} FROM t", "x".repeat(10_000)));
    let err = super::parse(&"a".repeat(2 * 1024 * 1024)).err().expect("");
    assert!(matches!(err.kind, ParseErrorKind::InputTooLarge { .. }));
}

fn parse_on_large_stack(sql: String) -> Result<(), String> {
    std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(move || super::parse(&sql).map(drop).map_err(|e| e.message))
        .expect("")
        .join()
        .expect("")
}

#[test]
fn joins_are_limited_along_one_way_through_the_query() {
    const MAX: usize = crate::limits::MAX_CHAINED_JOINS;
    let joins = |count: usize, join: &str| -> String {
        (0..count)
            .map(|n| join.replace("{n}", &n.to_string()))
            .collect()
    };
    let on = " JOIN t j{n} ON t.id = j{n}.id";
    let cross = " CROSS JOIN t j{n}";
    let unions = |count: usize, first: &str| {
        format!("{first}{}", " UNION ALL SELECT id FROM t".repeat(count))
    };
    let select = |count: usize| format!("SELECT * FROM t{}", joins(count, cross));
    let half = MAX / 2;
    for (name, allowed, refused) in [
        (
            "ON",
            format!("SELECT * FROM t{}", joins(MAX, on)),
            format!("SELECT * FROM t{}", joins(MAX + 1, on)),
        ),
        ("CROSS", select(MAX), select(MAX + 1)),
        (
            "below a subquery in FROM",
            format!("SELECT * FROM ({}) s{}", select(half), joins(half, cross)),
            format!(
                "SELECT * FROM ({}) s{}",
                select(half),
                joins(half + 1, cross)
            ),
        ),
        (
            "in LATERAL",
            format!(
                "SELECT * FROM t{} CROSS JOIN LATERAL ({}) s",
                joins(half - 1, cross),
                select(half)
            ),
            format!(
                "SELECT * FROM t{} CROSS JOIN LATERAL ({}) s",
                joins(half, cross),
                select(half)
            ),
        ),
        (
            "around set operations",
            format!(
                "SELECT * FROM ({}) s{}",
                unions(32, "SELECT id FROM t"),
                joins(MAX - 64, cross)
            ),
            format!(
                "SELECT * FROM ({}) s{}",
                unions(32, "SELECT id FROM t"),
                joins(MAX - 63, cross)
            ),
        ),
        (
            "nested set operations",
            unions(
                64,
                &format!("SELECT * FROM ({}) s", unions(64, "SELECT id FROM t")),
            ),
            unions(
                64,
                &format!(
                    "SELECT * FROM ({}) s CROSS JOIN t",
                    unions(64, "SELECT id FROM t")
                ),
            ),
        ),
    ] {
        parse_on_large_stack(allowed).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert!(parse_on_large_stack(refused)
            .expect_err(name)
            .contains("at most 256 joins"));
    }
    let wide = select(200);
    for sql in [
        format!("{wide} UNION ALL {wide} UNION ALL {wide}"),
        format!("WITH a AS ({wide}), b AS ({wide}) {wide}"),
    ] {
        parse_on_large_stack(sql).expect("");
    }
}

#[test]
fn dos_limit_chained_not_in_where_does_not_overflow_stack() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let sql = format!("SELECT * FROM t WHERE {}x", "NOT ".repeat(10_000));
            let err = super::parse(&sql).err().expect("");
            assert!(matches!(
                err.kind,
                ParseErrorKind::DepthLimit {
                    limit_name: "max_depth",
                    ..
                }
            ));
        })
        .expect("")
        .join()
        .expect("");
}

#[test]
fn doc_form_queue_push_raw_json_literal() {
    let QueueCommand::Push { queue, value, .. } = parse_as!(
        r#"QUEUE PUSH tasks {"job":"process","id":123}"#,
        QueueCommand
    ) else {
        panic!()
    };
    let v = parse_json_val(&value);
    assert!(
        queue == "tasks"
            && v.get("job").and_then(|x| x.as_str()) == Some("process")
            && v.get("id").and_then(|x| x.as_i64()) == Some(123)
    );
}

cmd_tests! { QueueCommand =>
    doc_form_queue_rpush_raw_json_literal(r#"QUEUE RPUSH tasks {"job":"process","id":456}"#) => QueueCommand::Push { .. },
    doc_form_queue_lpush_raw_json_literal(r#"QUEUE LPUSH tasks {"urgent":true}"#) => QueueCommand::Push { .. },
    doc_form_queue_push_raw_json_with_priority_suffix(r#"QUEUE PUSH urgent_tasks {"job":"deploy"} PRIORITY 10"#) =>
        QueueCommand::Push { priority: Some(10), value: Value::Json(_), .. },
    queue_push_accepts_ordering_key_suffix("QUEUE PUSH tasks 'job-1' KEY 'customer-42'") =>
        QueueCommand::Push { key, .. } if key.as_deref() == Some("customer-42"),
}

#[test]
fn queue_push_accepts_dedup_suffix_and_queue_window_ddl() {
    assert_as!("QUEUE PUSH tasks 'job-1' DEDUP 'retry-42'", QueueCommand, QueueCommand::Push { dedup_key, .. } if dedup_key.as_deref() == Some("retry-42"));
    assert_as!("CREATE QUEUE tasks DEDUP_WINDOW 5 min", CreateQueue, q if q.dedup_window_ms == Some(300_000));
    assert_as!("ALTER QUEUE tasks SET DEDUP_WINDOW 30 s", AlterQueue, q if q.dedup_window_ms == Some(30_000));
}

#[test]
fn queue_push_rejects_key_with_delayed_availability() {
    for sql in [
        "QUEUE PUSH tasks 'job-1' KEY 'customer-42' DELAY 1s",
        "QUEUE PUSH tasks 'job-1' AVAILABLE AT 1735689600000 KEY 'customer-42'",
    ] {
        assert_err_contains(
            sql,
            "QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT",
        );
    }
}

parse_tests! {
    doc_form_insert_document_with_raw_json_literal_in_values(r#"INSERT INTO logs DOCUMENT VALUES ({"level":"warn","ip":"10.0.0.1"})"#) => QueryExpr::Insert(_),
    doc_form_timeseries_insert_with_raw_json_tags_3_tuple(r#"INSERT INTO cpu_metrics (metric, value, tags) VALUES ('cpu.idle', 95.2, {"host":"srv1"})"#) => QueryExpr::Insert(_),
    doc_form_timeseries_insert_with_raw_json_tags_4_tuple(r#"INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 94.8, {"host":"srv1"}, 1704067200000000000)"#) => QueryExpr::Insert(_),
    doc_form_timeseries_multi_row_insert_with_raw_json_tags(r#"INSERT INTO cpu_metrics (metric, value, tags) VALUES ('cpu.idle', 95.2, {"host":"srv1"}), ('cpu.busy', 4.8, {"host":"srv1"})"#) => QueryExpr::Insert(_),
}

cmd_tests! { KvCommand =>
    test_parse_kv_put_bare_key("KV PUT name = 'alice'") =>
        KvCommand::Put { collection, key, value, ttl_ms: None, if_not_exists: false, .. } if collection == "kv_default" && key == "name" && value == Value::text("alice"),
    test_parse_kv_put_dotted_key("KV PUT sessions.abc123 = 'data'") =>
        KvCommand::Put { collection, key, .. } if collection == "sessions" && key == "abc123",
    test_parse_kv_put_with_expire("KV PUT token = 'jwt-xyz' EXPIRE 30 s") => KvCommand::Put { ttl_ms: Some(30_000), .. },
    test_parse_kv_put_if_not_exists("KV PUT lock.deploy = 'free' IF NOT EXISTS") => KvCommand::Put { if_not_exists: true, .. },
    test_parse_kv_put_with_tags("KV PUT sessions.blob = 'data' TAGS [user:42, org:7]") =>
        KvCommand::Put { collection, key, tags, .. } if collection == "sessions" && key == "blob" && tags == ["user:42", "org:7"],
    test_parse_kv_invalidate_tags("INVALIDATE TAGS [user:42, org:7] FROM sessions") =>
        KvCommand::InvalidateTags { collection, tags } if collection == "sessions" && tags == ["user:42", "org:7"],
    test_parse_kv_get_bare_key("KV GET name") => KvCommand::Get { collection, key, .. } if collection == "kv_default" && key == "name",
    test_parse_kv_get_dotted_key("KV GET sessions.abc123") => KvCommand::Get { collection, key, .. } if collection == "sessions" && key == "abc123",
    test_parse_watch_bare_key("WATCH feature_flag") =>
        KvCommand::Watch { collection, key, prefix: false, from_lsn: None, .. } if collection == "kv_default" && key == "feature_flag",
    test_parse_kv_watch_dotted_key("KV WATCH sessions.abc123") =>
        KvCommand::Watch { collection, key, prefix: false, from_lsn: None, .. } if collection == "sessions" && key == "abc123",
    test_parse_kv_watch_prefix("WATCH account.*") =>
        KvCommand::Watch { collection, key, prefix: true, from_lsn: None, .. } if collection == "kv_default" && key == "account",
    test_parse_kv_watch_collection_prefix_from_lsn("KV WATCH sessions.account.* FROM LSN 42") =>
        KvCommand::Watch { collection, key, prefix: true, from_lsn: Some(42), .. } if collection == "sessions" && key == "account",
    test_parse_kv_delete_bare_key("KV DELETE name") => KvCommand::Delete { collection, key, .. } if collection == "kv_default" && key == "name",
    test_parse_kv_delete_dotted_key("KV DELETE sessions.abc123") => KvCommand::Delete { collection, key, .. } if collection == "sessions" && key == "abc123",
    test_parse_kv_put_expire_and_if_not_exists("KV PUT slot = 'v1' EXPIRE 5 s IF NOT EXISTS") => KvCommand::Put { ttl_ms: Some(5_000), if_not_exists: true, .. },
    test_parse_kv_incr_bare_key_default_by("KV INCR hits") =>
        KvCommand::Incr { collection, key, by: 1, ttl_ms: None, .. } if collection == "kv_default" && key == "hits",
    test_parse_kv_incr_dotted_key_with_by("KV INCR counters.page_views BY 5") =>
        KvCommand::Incr { collection, key, by: 5, .. } if collection == "counters" && key == "page_views",
    test_parse_kv_incr_with_expire("KV INCR counters.rate BY 1 EXPIRE 60 s") => KvCommand::Incr { by: 1, ttl_ms: Some(60_000), .. },
    test_parse_kv_decr_bare_key("KV DECR stock") => KvCommand::Incr { by: -1, .. },
    test_parse_kv_decr_with_by("KV DECR inventory.item BY 3") => KvCommand::Incr { by: -3, .. },
    test_parse_vault_put_uses_vault_model("VAULT PUT secrets.api_key = 'sk-test'") =>
        KvCommand::Put { model: CollectionModel::VAULT, collection, key, .. } if collection == "secrets" && key == "api_key",
    test_parse_unseal_vault_command("UNSEAL VAULT secrets.api_key") =>
        KvCommand::Reveal { collection, key, version: None } if collection == "secrets" && key == "api_key",
    test_parse_vault_unseal_command("VAULT UNSEAL secrets.api_key") =>
        KvCommand::Reveal { collection, key, version: None } if collection == "secrets" && key == "api_key",
}

#[test]
fn test_parse_kv_unquoted_colon_key_suggests_quoting() {
    let msg = parse("KV GET characters:hansel").unwrap_err().to_string();
    assert!(msg.contains("quote") && msg.contains("'characters:hansel'"));
}

#[test]
fn test_parse_kv_put_expire_units() {
    for (sql, expected_ms) in [
        ("KV PUT mykey = 1 EXPIRE 100 ms", 100u64),
        ("KV PUT mykey = 1 EXPIRE 2 s", 2_000),
        ("KV PUT mykey = 1 EXPIRE 1 min", 60_000),
        ("KV PUT mykey = 1 EXPIRE 1 hr", 3_600_000),
        ("KV PUT mykey = 1 EXPIRE 1 day", 86_400_000),
    ] {
        assert_as!(sql, KvCommand, KvCommand::Put { ttl_ms: Some(ms), .. } if ms == expected_ms);
    }
}

#[test]
fn test_parse_kv_unknown_verb_errors() {
    let msg = parse("KV SCAN prefix").unwrap_err().to_string();
    assert!(msg.contains("PUT") || msg.contains("GET"));
}

#[test]
fn test_kv_counter_step_preserves_integer_precision() {
    for (verb, sign) in [("INCR", 1), ("DECR", -1)] {
        for (literal, magnitude) in [
            ("9007199254740993", 9_007_199_254_740_993_i64),
            ("9223372036854775806", i64::MAX - 1),
            ("2.5", 3),
            ("0", 1),
            ("-2", 1),
        ] {
            assert_as!(&format!("KV {verb} hits BY {literal}"), KvCommand, KvCommand::Incr { by, .. } if by == sign * magnitude);
        }
    }
}

cmd_tests! { ConfigCommand =>
    test_parse_put_config("PUT CONFIG app feature_flag = true") =>
        ConfigCommand::Put { collection, key, value: Value::Boolean(true), value_type: None, .. } if collection == "app" && key == "feature_flag",
    test_parse_rotate_config("ROTATE CONFIG app api_key = 'v2' TYPE string") =>
        ConfigCommand::Rotate { collection, key, value, value_type: Some(ConfigValueType::String), .. } if collection == "app" && key == "api_key" && value == Value::text("v2"),
    test_parse_put_config_with_schema_type("PUT CONFIG app feature_flag = true WITH TYPE bool") =>
        ConfigCommand::Put { collection, key, value: Value::Boolean(true), value_type: Some(ConfigValueType::Bool), .. } if collection == "app" && key == "feature_flag",
}

#[test]
fn test_parse_config_secret_ref_and_resolve() {
    let ConfigCommand::Put {
        value: Value::Json(bytes),
        ..
    } = parse_as!(
        "PUT CONFIG app api_key = SECRET_REF(vault, secrets.api_key)",
        ConfigCommand
    )
    else {
        panic!();
    };
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(
        json["type"] == "secret_ref"
            && json["store"] == "vault"
            && json["collection"] == "secrets"
            && json["key"] == "api_key"
    );
    assert_as!(
        "RESOLVE CONFIG app api_key",
        ConfigCommand,
        ConfigCommand::Resolve { .. }
    );
}

#[test]
fn test_parse_config_list_watch_and_tags() {
    assert_as!("LIST CONFIG app PREFIX feature LIMIT 10 OFFSET 2", ConfigCommand, ConfigCommand::List { collection, prefix: Some(p), limit: Some(10), offset: 2 } if collection == "app" && p == "feature");
    assert_as!("WATCH CONFIG app PREFIX feature FROM LSN 7", ConfigCommand, ConfigCommand::Watch { collection, key, prefix: true, from_lsn: Some(7) } if collection == "app" && key == "feature");
    assert_as!("PUT CONFIG app feature = 'on' TAGS [scope:prod]", ConfigCommand, ConfigCommand::Put { tags, .. } if tags == ["scope:prod"]);
}

#[test]
fn test_parse_get_delete_history_config() {
    assert_as!(
        "GET CONFIG app feature_flag",
        ConfigCommand,
        ConfigCommand::Get { .. }
    );
    assert_as!(
        "DELETE CONFIG app feature_flag",
        ConfigCommand,
        ConfigCommand::Delete { .. }
    );
    assert_as!(
        "HISTORY CONFIG app feature_flag",
        ConfigCommand,
        ConfigCommand::History { .. }
    );
}

#[test]
fn test_parse_config_kv_only_operations_as_invalid_operation() {
    for sql in [
        "PUT CONFIG app ttl_key = 'v' EXPIRE 1 s",
        "ROTATE CONFIG app ttl_key = 'v2' TTL 10",
        "INCR CONFIG app counter",
        "DECR CONFIG app counter",
        "ADD CONFIG app member",
        "INVALIDATE CONFIG app feature_flag",
    ] {
        assert_as!(
            sql,
            ConfigCommand,
            ConfigCommand::InvalidVolatileOperation { .. }
        );
    }
}

#[test]
fn test_parse_vault_lifecycle_commands() {
    assert_as!("ROTATE VAULT secrets.api_key = 'v2'", KvCommand, KvCommand::Rotate { collection, key, .. } if collection == "secrets" && key == "api_key");
    assert_as!("HISTORY VAULT secrets.api_key", KvCommand, KvCommand::History { collection, key } if collection == "secrets" && key == "api_key");
    assert_as!("PURGE VAULT secrets.api_key", KvCommand, KvCommand::Purge { collection, key } if collection == "secrets" && key == "api_key");
    assert_as!("UNSEAL VAULT secrets.api_key VERSION 1", KvCommand, KvCommand::Reveal { collection, key, version: Some(1) } if collection == "secrets" && key == "api_key");
}

#[test]
fn test_parse_vault_list_and_watch() {
    for (sql, exp_model, exp_col, exp_prefix) in [
        (
            "KV LIST settings PREFIX 'feature.' LIMIT 10 OFFSET 2",
            CollectionModel::KV,
            "settings",
            "feature.",
        ),
        (
            "LIST KV settings PREFIX feature LIMIT 10 OFFSET 2",
            CollectionModel::KV,
            "settings",
            "feature",
        ),
        (
            "LIST VAULT secrets PREFIX api LIMIT 10 OFFSET 2",
            CollectionModel::VAULT,
            "secrets",
            "api",
        ),
        (
            "VAULT LIST secrets PREFIX api LIMIT 10 OFFSET 2",
            CollectionModel::VAULT,
            "secrets",
            "api",
        ),
    ] {
        assert_as!(sql, KvCommand, KvCommand::List { model, collection, prefix: Some(p), limit: Some(10), offset: 2, as_json: false } if model == exp_model && collection == exp_col && p == exp_prefix);
    }
    assert_as!("KV LIST settings PREFIX feature AS JSON", KvCommand, KvCommand::List { model: CollectionModel::KV, collection, prefix: Some(p), as_json: true, .. } if collection == "settings" && p == "feature");
    assert_as!("WATCH VAULT secrets PREFIX api FROM LSN 7", KvCommand, KvCommand::Watch { model: CollectionModel::VAULT, collection, key, prefix: true, from_lsn: Some(7) } if collection == "secrets" && key == "api");
}

#[test]
fn dos_expr_paren_nesting_depth_exceeded() {
    assert_err_contains(
        &format!(
            "SELECT * FROM t WHERE x = {}1{}",
            "(".repeat(200),
            ")".repeat(200)
        ),
        "max_depth",
    );
}

#[test]
fn dos_expr_paren_nesting_at_cap_passes() {
    parse(&format!(
        "SELECT * FROM t WHERE x = {}1{}",
        "(".repeat(10),
        ")".repeat(10)
    ))
    .expect("");
}

#[test]
fn dos_filter_not_nesting_depth_exceeded() {
    assert_err_contains(
        &format!("SELECT * FROM t WHERE {}x = 1", "NOT ".repeat(200)),
        "max_depth",
    );
}

#[test]
fn dos_filter_not_nesting_at_cap_passes() {
    parse(&format!("SELECT * FROM t WHERE {}x = 1", "NOT ".repeat(5))).expect("");
}

#[test]
fn dos_subquery_nesting_depth_exceeded() {
    let inner = (0..200).fold("SELECT 1 FROM t".to_string(), |acc, _| {
        format!("SELECT ({acc}) FROM t")
    });
    assert_err_contains(&format!("SELECT ({inner}) FROM t"), "max_depth");
}

#[test]
fn dos_subquery_nesting_at_cap_passes() {
    parse("SELECT (SELECT (SELECT 1 FROM t) FROM t) FROM t").expect("");
}

#[test]
fn test_parse_canonical_vault_reveal_and_secret_namespaces() {
    for sql in [
        "VAULT REVEAL app.api.token VERSION 2",
        "REVEAL VAULT app.api.token VERSION 2",
    ] {
        assert_as!(sql, KvCommand, KvCommand::Reveal { collection, key, version: Some(2) } if collection == "app" && key == "api.token");
    }
    for (reference, expected_path) in [
        ("$secrets.app.api.token", "app/api.token"),
        ("$secrets.default.api.token", "red.vault/api.token"),
        ("$secrets.red.vault.api.token", "red.vault/api.token"),
        ("$secrets.platform.app.api.token", "platform/app.api.token"),
        ("$secret.api.token", "red.vault/api.token"),
    ] {
        let tq = parse_as!(&format!("SELECT {reference} AS value"), Table);
        let args = assert_first_fn(&tq, "__SECRET_REF:value");
        assert!(
            matches!(&args[0], Projection::Column(path) if path == &format!("LIT:{expected_path}"))
        );
    }
}

#[test]
fn queue_ack_batch_is_bounded_and_keeps_single_ack_syntax() {
    assert_as!(
        "QUEUE ACK tasks BATCH GROUP workers ('one', 'two')",
        QueueCommand,
        QueueCommand::AckBatch { queue, group, message_ids }
            if queue == "tasks" && group == "workers" && message_ids == ["one", "two"]
    );
    let ids = vec!["'one'"; 256].join(",");
    assert!(parse(&format!("QUEUE ACK tasks BATCH GROUP workers ({ids})")).is_ok());
    assert_parse_errs(&[
        "QUEUE ACK tasks BATCH GROUP workers ()",
        "QUEUE ACK tasks BATCH GROUP workers ('one',)",
        &format!("QUEUE ACK tasks BATCH GROUP workers ({ids}, 'extra')"),
    ]);
    assert_as!(
        "QUEUE ACK tasks GROUP workers 'one'",
        QueueCommand,
        QueueCommand::Ack { .. }
    );
}

#[test]
fn queue_push_batch_is_bounded_and_keeps_single_push_syntax() {
    assert_as!(
        "QUEUE PUSH tasks BATCH ('one', 'two', 'three')",
        QueueCommand,
        QueueCommand::PushBatch { queue, values, side: QueueSide::Right, .. }
            if queue == "tasks" && values == [Value::text("one"), Value::text("two"), Value::text("three")]
    );
    assert_as!(
        "QUEUE LPUSH tasks BATCH ('a', 'b') KEY 'k1'",
        QueueCommand,
        QueueCommand::PushBatch { side: QueueSide::Left, key, .. } if key.as_deref() == Some("k1")
    );
    let vals = vec!["'x'"; 256].join(",");
    assert!(parse(&format!("QUEUE PUSH tasks BATCH ({vals})")).is_ok());
    assert_parse_errs(&[
        "QUEUE PUSH tasks BATCH ()",
        "QUEUE PUSH tasks BATCH ('one',)",
        "QUEUE PUSH tasks BATCH ('one', 'two') DEDUP 'dup1'",
        &format!("QUEUE PUSH tasks BATCH ({vals}, 'extra')"),
    ]);
    assert_as!("QUEUE PUSH tasks 'BATCH'", QueueCommand, QueueCommand::Push { value, .. } if value == Value::text("BATCH"));
}

#[test]
fn queue_lease_durability_ddl_parses_for_create_and_alter() {
    use crate::ast::QueueLeaseDurability;
    assert_eq!(
        parse_as!("CREATE QUEUE q_default", CreateQueue).lease_durability,
        QueueLeaseDurability::Durable
    );
    let vol = parse_as!(
        "CREATE QUEUE q_fast LEASE_DURABILITY VOLATILE MAX_ATTEMPTS 5",
        CreateQueue
    );
    assert_eq!(
        (vol.name.as_str(), vol.lease_durability, vol.max_attempts),
        ("q_fast", QueueLeaseDurability::Volatile, 5)
    );
    let alt = parse_as!(
        "ALTER QUEUE q_fast SET LEASE_DURABILITY DURABLE",
        AlterQueue
    );
    assert_eq!(
        (alt.name.as_str(), alt.lease_durability),
        ("q_fast", Some(QueueLeaseDurability::Durable))
    );
    assert_parse_errs(&[
        "CREATE QUEUE q_bad LEASE_DURABILITY MAGIC",
        "ALTER QUEUE q_bad SET LEASE_DURABILITY MAGIC",
    ]);
}

#[test]
fn queue_group_seek_ddl_parses_all_targets() {
    use crate::ast::QueueGroupSeekTarget as T;
    for (sql, expected) in [
        ("QUEUE GROUP SEEK events analytics TO EARLIEST", T::Earliest),
        (
            "QUEUE GROUP SEEK events analytics TO BEGINNING",
            T::Earliest,
        ),
        ("QUEUE GROUP SEEK events analytics EARLIEST", T::Earliest),
        ("QUEUE GROUP SEEK events analytics TO LATEST", T::Latest),
        ("QUEUE GROUP SEEK events analytics TO END", T::Latest),
        (
            "QUEUE GROUP SEEK events analytics TO OFFSET 0",
            T::Offset(0),
        ),
        (
            "QUEUE GROUP SEEK events analytics TO OFFSET 42",
            T::Offset(42),
        ),
        (
            "QUEUE GROUP SEEK events analytics TO POSITION 4294967300",
            T::Position(4_294_967_300),
        ),
        (
            "QUEUE GROUP SEEK events analytics TO POSITION '9223372036854775817'",
            T::Position(9_223_372_036_854_775_817),
        ),
    ] {
        assert_as!(sql, QueueCommand, QueueCommand::GroupSeek { queue, group, target } if queue == "events" && group == "analytics" && target == expected);
    }
    assert_parse_errs(&[
        "QUEUE GROUP SEEK events analytics TO OFFSET -1",
        "QUEUE GROUP SEEK events analytics TO POSITION -5",
        "QUEUE GROUP SEEK events analytics TO NOWHERE",
    ]);
}

#[test]
fn hash_is_a_column_in_dex_migrations_and_queries() {
    let table = parse_as!(
        "CREATE TABLE password (email TEXT NOT NULL PRIMARY KEY, hash BYTEA NOT NULL, username TEXT NOT NULL, user_id TEXT NOT NULL)",
        CreateTable
    );
    assert_eq!(
        (table.columns[1].name.as_str(), table.columns[1].not_null),
        ("hash", true)
    );
    assert_eq!(
        parse_as!(
            "INSERT INTO password (email, hash) VALUES ('a', 'b')",
            Insert
        )
        .columns,
        ["email", "hash"]
    );
    assert_first_col(
        &parse_as!("SELECT hash FROM password WHERE hash IS NOT NULL", Table),
        "",
        "hash",
    );
    for sql in [
        "UPDATE password SET hash = 'v' WHERE email = 'a'",
        "SELECT p.hash FROM password AS p",
        "CREATE INDEX by_digest ON password (hash) USING HASH",
        "CREATE TABLE digests (hash INT) PARTITION BY HASH (hash)",
    ] {
        parse(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
    }
}

#[test]
fn dex_migration_insert_defers_now_to_transaction_time() {
    let query = parse_as!(
        "INSERT INTO migrations (num, at) VALUES ($1, now())",
        Insert
    );
    assert_eq!(query.values, [vec![Value::Null, Value::Null]]);
    let clock = &query.value_exprs[0][1];
    assert!(crate::sql_lowering::is_insert_current_timestamp(clock));
    assert!(crate::sql_lowering::fold_expr_to_value(clock.clone()).is_err());
    assert!(parse("INSERT INTO migrations (num, at) VALUES (1, now(1))").is_err());
}

#[test]
fn dex_refresh_column_and_statement_do_not_conflict() {
    for sql in [
        "CREATE TABLE offline_session (refresh BYTEA NOT NULL)",
        "SELECT refresh FROM offline_session",
        "UPDATE offline_session SET refresh = $1",
    ] {
        parse(sql).unwrap();
    }
    assert_parse!(
        "REFRESH MATERIALIZED VIEW sessions",
        QueryExpr::RefreshMaterializedView(_)
    );
}

#[test]
fn dex_utf8_bytea_default_is_a_literal() {
    let AlterOperation::AddColumn(col) = parse_alter_op(
        "ALTER TABLE password ADD COLUMN groups BYTEA NOT NULL DEFAULT convert_to('[]','UTF8')",
        "password",
    ) else {
        panic!();
    };
    assert_eq!(
        (col.default.as_deref(), col.default_current_timestamp),
        (Some("[]"), false)
    );
    assert_parse_errs(&[
        "CREATE TABLE t (col BYTEA DEFAULT convert_to('[]','LATIN1'))",
        "CREATE TABLE t (col BYTEA DEFAULT convert_to(data,'UTF8'))",
        "CREATE TABLE t (col INT DEFAULT convert_to('1','UTF8'))",
    ]);
}
