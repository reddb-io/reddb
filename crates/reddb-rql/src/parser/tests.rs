//! Parser tests

use super::*;
use crate::ast::{
    CompareOp, ConfigCommand, ConfigValueType, DistanceMetric, EdgeDirection, Expr, FieldRef,
    Filter, FusionStrategy, JoinType, KvCommand, MetadataFilter, Projection, QueueCommand,
    TableQuery, TreeCommand, TreePosition, VectorSource,
};
use reddb_types::catalog::SubscriptionOperation;
use reddb_types::vector_metadata::MetadataValue;

/// Test helper that returns the legacy `QueryExpr` shape. The
/// top-level `parser::parse` returns `QueryWithCte` since #40; these
/// tests pre-date that change and don't exercise CTEs, so unwrap the
/// inner query for assertion ergonomics. CTE-specific tests should
/// call [`super::parse`] directly and inspect `with_clause`.
fn parse(input: &str) -> Result<QueryExpr, error::ParseError> {
    super::parse(input).map(|q| q.query)
}

#[test]
fn test_parse_simple_select() {
    let query = parse("SELECT ip, hostname FROM hosts").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "hosts");
        assert_eq!(tq.columns.len(), 2);
    } else {
        panic!("Expected TableQuery");
    }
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
fn test_parse_create_unsupported_recognized_tokens_use_clear_error() {
    for (input, token) in [("CREATE SELECT vt", "SELECT")] {
        assert_unsupported_token(input, token);
    }
}

#[test]
fn test_parse_create_graph_document_and_collection_forms() {
    let graph = parse("CREATE GRAPH g").unwrap();
    let QueryExpr::CreateTable(graph) = graph else {
        panic!("Expected CreateTableQuery");
    };
    assert_eq!(graph.name, "g");
    assert_eq!(
        graph.collection_model,
        reddb_types::catalog::CollectionModel::GRAPH
    );

    let document = parse("CREATE DOCUMENT docs").unwrap();
    let QueryExpr::CreateTable(document) = document else {
        panic!("Expected CreateTableQuery");
    };
    assert_eq!(document.name, "docs");
    assert_eq!(
        document.collection_model,
        reddb_types::catalog::CollectionModel::Document
    );

    let collection = parse("CREATE COLLECTION c KIND graph").unwrap();
    let QueryExpr::CreateCollection(collection) = collection else {
        panic!("Expected CreateCollectionQuery");
    };
    assert_eq!(collection.name, "c");
    assert_eq!(collection.kind, "graph");
    assert!(!collection.if_not_exists);
    assert!(collection.allowed_signers.is_empty());

    let unknown = parse("CREATE COLLECTION c KIND mystery").unwrap();
    let QueryExpr::CreateCollection(unknown) = unknown else {
        panic!("Expected CreateCollectionQuery");
    };
    assert_eq!(unknown.kind, "mystery");

    let turbo =
        parse("CREATE COLLECTION turbo_embeddings KIND vector.turbo DIM 1536 METRIC IP").unwrap();
    let QueryExpr::CreateCollection(turbo) = turbo else {
        panic!("Expected CreateCollectionQuery");
    };
    assert_eq!(turbo.name, "turbo_embeddings");
    assert_eq!(turbo.kind, "vector.turbo");
    assert_eq!(turbo.vector_dimension, Some(1536));
    assert_eq!(
        turbo.vector_metric,
        Some(reddb_types::distance::DistanceMetric::InnerProduct)
    );

    // Signed Writes (issue #520): CREATE COLLECTION ... SIGNED_BY (...)
    let pk_a = "11".repeat(32);
    let pk_b = "22".repeat(32);
    let sql = format!("CREATE COLLECTION sc KIND graph SIGNED_BY ('{pk_a}', '{pk_b}')");
    let signed = parse(&sql).unwrap();
    let QueryExpr::CreateCollection(signed) = signed else {
        panic!("Expected CreateCollectionQuery");
    };
    assert_eq!(signed.name, "sc");
    assert_eq!(signed.allowed_signers.len(), 2);
    assert_eq!(signed.allowed_signers[0], [0x11u8; 32]);
    assert_eq!(signed.allowed_signers[1], [0x22u8; 32]);

    // Empty SIGNED_BY list is rejected
    assert!(parse("CREATE COLLECTION sc KIND graph SIGNED_BY ()").is_err());

    // Bad hex (wrong length) is rejected at parse-time
    assert!(parse("CREATE COLLECTION sc KIND graph SIGNED_BY ('deadbeef')").is_err());

    // Non-hex char is rejected at parse-time
    let bad = format!(
        "CREATE COLLECTION sc KIND graph SIGNED_BY ('{}')",
        "g".repeat(64)
    );
    assert!(parse(&bad).is_err());

    // Issue #522: ALTER COLLECTION ... ADD|REVOKE SIGNER '<hex>' rides
    // the AlterTable AST. Both spellings (TABLE and COLLECTION) are
    // accepted by the alter-statement entry point.
    let pk_add = "44".repeat(32);
    let add = parse(&format!("ALTER COLLECTION sc ADD SIGNER '{pk_add}'")).unwrap();
    let QueryExpr::AlterTable(alter) = add else {
        panic!("Expected AlterTable for ALTER COLLECTION ADD SIGNER");
    };
    assert_eq!(alter.name, "sc");
    assert_eq!(alter.operations.len(), 1);
    match &alter.operations[0] {
        crate::ast::AlterOperation::AddSigner { pubkey } => {
            assert_eq!(*pubkey, [0x44u8; 32]);
        }
        other => panic!("expected AddSigner, got {other:?}"),
    }
    let pk_rev = "55".repeat(32);
    let rev = parse(&format!("ALTER COLLECTION sc REVOKE SIGNER '{pk_rev}'")).unwrap();
    let QueryExpr::AlterTable(alter) = rev else {
        panic!("Expected AlterTable for ALTER COLLECTION REVOKE SIGNER");
    };
    match &alter.operations[0] {
        crate::ast::AlterOperation::RevokeSigner { pubkey } => {
            assert_eq!(*pubkey, [0x55u8; 32]);
        }
        other => panic!("expected RevokeSigner, got {other:?}"),
    }
    // Bad hex on ALTER is rejected at parse-time too.
    assert!(parse("ALTER COLLECTION sc ADD SIGNER 'deadbeef'").is_err());

    // Blockchain collection kind (issue #521) — parser accepts the kind
    // verbatim; runtime semantics ship in a later iteration. The DDL must
    // compose with SIGNED_BY from #520.
    let chain = parse("CREATE COLLECTION audit_log KIND blockchain").unwrap();
    let QueryExpr::CreateCollection(chain) = chain else {
        panic!("Expected CreateCollectionQuery");
    };
    assert_eq!(chain.name, "audit_log");
    assert_eq!(chain.kind, "blockchain");
    assert!(chain.allowed_signers.is_empty());

    let pk = "33".repeat(32);
    let sql = format!("CREATE COLLECTION audit_log KIND blockchain SIGNED_BY ('{pk}')");
    let chain_signed = parse(&sql).unwrap();
    let QueryExpr::CreateCollection(chain_signed) = chain_signed else {
        panic!("Expected CreateCollectionQuery");
    };
    assert_eq!(chain_signed.kind, "blockchain");
    assert_eq!(chain_signed.allowed_signers.len(), 1);
    assert_eq!(chain_signed.allowed_signers[0], [0x33u8; 32]);

    let hll = parse("CREATE HLL h PRECISION 14").unwrap();
    let QueryExpr::ProbabilisticCommand(crate::ast::ProbabilisticCommand::CreateHll {
        name,
        precision,
        ..
    }) = hll
    else {
        panic!("Expected CreateHll");
    };
    assert_eq!(name, "h");
    assert_eq!(precision, 14);
}

#[test]
fn test_parse_alter_collection_set_unset_retention() {
    // Issue #580 — DeclarativeRetention slice 1. `SET RETENTION
    // <duration>` and `UNSET RETENTION` ride the shared AlterTable
    // AST. The duration grammar mirrors `CREATE TIMESERIES
    // RETENTION`: `<float> <unit>` with unit ∈ {ms, s, m, h, d}.
    let q = parse("ALTER COLLECTION events SET RETENTION 7 DAYS").unwrap();
    let QueryExpr::AlterTable(alter) = q else {
        panic!("Expected AlterTable for SET RETENTION");
    };
    assert_eq!(alter.name, "events");
    assert_eq!(alter.operations.len(), 1);
    match &alter.operations[0] {
        crate::ast::AlterOperation::SetRetention {
            duration_ms,
            column: None,
        } => {
            assert_eq!(*duration_ms, 7 * 86_400_000);
        }
        other => panic!("expected SetRetention, got {other:?}"),
    }

    let q = parse("ALTER COLLECTION events SET RETENTION 30 m").unwrap();
    let QueryExpr::AlterTable(alter) = q else {
        panic!("Expected AlterTable for SET RETENTION minutes");
    };
    match &alter.operations[0] {
        crate::ast::AlterOperation::SetRetention {
            duration_ms,
            column: None,
        } => {
            assert_eq!(*duration_ms, 30 * 60_000);
        }
        other => panic!("expected SetRetention, got {other:?}"),
    }

    let q = parse("ALTER COLLECTION events UNSET RETENTION").unwrap();
    let QueryExpr::AlterTable(alter) = q else {
        panic!("Expected AlterTable for UNSET RETENTION");
    };
    assert!(matches!(
        alter.operations[0],
        crate::ast::AlterOperation::UnsetRetention
    ));

    // `ALTER TABLE` spelling also accepted on the same AST.
    let q = parse("ALTER TABLE events SET RETENTION 1 h").unwrap();
    let QueryExpr::AlterTable(alter) = q else {
        panic!("Expected AlterTable for ALTER TABLE SET RETENTION");
    };
    assert!(matches!(
        alter.operations[0],
        crate::ast::AlterOperation::SetRetention { duration_ms, column: None } if duration_ms == 3_600_000
    ));

    let QueryExpr::AlterTable(alter) =
        parse(r#"ALTER TABLE events SET RETENTION 7 DAYS ON "Event Time""#).unwrap()
    else {
        panic!("expected ALTER TABLE with explicit retention");
    };
    assert!(matches!(
        &alter.operations[0],
        crate::ast::AlterOperation::SetRetention {
            duration_ms: 604_800_000, column: Some(column)
        } if column == "Event Time"
    ));
    assert!(parse("ALTER TABLE events SET RETENTION 7 DAYS ON").is_err());

    // SET RETENTION without a duration is a parse error.
    assert!(parse("ALTER COLLECTION events SET RETENTION").is_err());
    // UNSET requires the RETENTION keyword.
    assert!(parse("ALTER COLLECTION events UNSET").is_err());
}

#[test]
fn test_parse_create_vector_forms() {
    let vector = parse("CREATE VECTOR embeddings DIM 4").unwrap();
    let QueryExpr::CreateVector(vector) = vector else {
        panic!("Expected CreateVectorQuery");
    };
    assert_eq!(vector.name, "embeddings");
    assert_eq!(vector.dimension, 4);
    assert_eq!(vector.metric, reddb_types::distance::DistanceMetric::Cosine);

    let vector = parse("CREATE VECTOR embeddings DIM 4 METRIC cosine").unwrap();
    let QueryExpr::CreateVector(vector) = vector else {
        panic!("Expected CreateVectorQuery");
    };
    assert_eq!(vector.metric, reddb_types::distance::DistanceMetric::Cosine);

    let err = parse("CREATE VECTOR embeddings DIM 4 METRIC unknown").unwrap_err();
    assert!(err.to_string().contains("Unknown distance metric: unknown"));
    assert!(err.to_string().contains("L2, COSINE, INNER_PRODUCT"));

    let err = parse("CREATE VECTOR embeddings").unwrap_err();
    assert!(err.to_string().contains("DIM"));
}

#[test]
fn test_parse_unsupported_recognized_tokens_in_other_statement_positions() {
    assert_unsupported_token("DROP SELECT vt", "SELECT");
    assert_unsupported_token("ALTER VECTOR vt ADD COLUMN x INTEGER", "VECTOR");
}

#[test]
fn qualified_keyword_columns_preserve_quoted_case() {
    let query = parse(r#"SELECT p.KEY, p."KEY" FROM peers p WHERE p.key = 'peer'"#)
        .expect("qualified keyword columns parse");
    let QueryExpr::Table(table) = query else {
        panic!("expected a table query");
    };
    assert!(matches!(
        table.columns.as_slice(),
        [
            Projection::Field(FieldRef::TableColumn { table: first_table, column: first }, _),
            Projection::Field(FieldRef::TableColumn { table: second_table, column: second }, _)
        ] if first_table == "p" && first == "key" && second_table == "p" && second == "KEY"
    ));
    assert!(matches!(
        table.filter,
        Some(Filter::Compare { field: FieldRef::TableColumn { table, column }, .. })
            if table == "p" && column == "key"
    ));
}

#[test]
fn test_parse_aggregate_keywords_as_column_identifiers() {
    let create = parse("CREATE TABLE tw (word TEXT, count INTEGER, sum INTEGER, avg INTEGER, min INTEGER, max INTEGER)").unwrap();
    let QueryExpr::CreateTable(table) = create else {
        panic!("Expected CreateTableQuery");
    };
    let column_names = table
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        column_names,
        vec!["word", "count", "sum", "avg", "min", "max"]
    );

    let insert =
        parse("INSERT INTO tw (word, count, sum, avg, min, max) VALUES ('wolf', 5, 6, 7, 8, 9)")
            .unwrap();
    let QueryExpr::Insert(insert) = insert else {
        panic!("Expected InsertQuery");
    };
    assert_eq!(
        insert.columns,
        vec!["word", "count", "sum", "avg", "min", "max"]
    );

    let select =
        parse("SELECT count, sum, avg, min, max, SUM(count), AVG(avg), MIN(min), MAX(max) FROM tw")
            .unwrap();
    let QueryExpr::Table(table) = select else {
        panic!("Expected TableQuery");
    };
    assert!(matches!(
        &table.columns[0],
        Projection::Field(FieldRef::TableColumn { column, .. }, _) if column == "count"
    ));
    assert!(matches!(
        &table.columns[5],
        Projection::Function(name, args)
            if name == "SUM"
                && matches!(
                    args.first(),
                    Some(Projection::Field(FieldRef::TableColumn { column, .. }, _))
                        if column == "count"
                )
    ));
}

#[test]
fn insert_on_conflict_do_select_round_trips() {
    let sql = "INSERT INTO users (email) VALUES ('ada@example.com') ON CONFLICT (email) DO SELECT RETURNING rid, email";
    let query = parse(sql).expect("parse DO SELECT");
    let QueryExpr::Insert(insert) = &query else {
        panic!("expected INSERT");
    };
    assert_eq!(
        insert.on_conflict.as_ref().expect("conflict clause").action,
        crate::ast::OnConflictAction::DoSelect
    );
    let rendered = crate::renderer::render(&query);
    assert_eq!(rendered, sql);
    parse(&rendered).expect("reparse DO SELECT");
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
        let error = parse(sql).expect_err("invalid DO SELECT");
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[test]
fn insert_on_conflict_do_nothing_is_preserved_in_the_ast() {
    let query = parse("INSERT INTO users (email) VALUES ('a@example.com') ON CONFLICT DO NOTHING")
        .expect("ON CONFLICT DO NOTHING should parse");
    let QueryExpr::Insert(insert) = query else {
        panic!("expected insert query");
    };

    assert!(matches!(
        insert.on_conflict,
        Some(crate::ast::OnConflictClause {
            target: None,
            action: crate::ast::OnConflictAction::DoNothing,
        })
    ));
}

#[test]
fn insert_on_conflict_column_target_is_preserved_in_the_ast() {
    let query = parse(
        "INSERT INTO users (tenant_id, email) VALUES (7, 'a@example.com') \
         ON CONFLICT (tenant_id, email) DO NOTHING",
    )
    .expect("ON CONFLICT column target should parse");
    let QueryExpr::Insert(insert) = query else {
        panic!("expected insert query");
    };

    assert!(matches!(
        insert.on_conflict,
        Some(crate::ast::OnConflictClause {
            target: Some(columns),
            action: crate::ast::OnConflictAction::DoNothing,
        }) if columns == ["tenant_id", "email"]
    ));
}

#[test]
fn insert_on_conflict_do_update_preserves_excluded_assignments() {
    let query = parse(
        "INSERT INTO users (email, name) VALUES ('a@example.com', 'Ada') \
         ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name",
    )
    .expect("ON CONFLICT DO UPDATE should parse");
    let QueryExpr::Insert(insert) = query else {
        panic!("expected insert query");
    };
    let Some(crate::ast::OnConflictClause {
        target: Some(target),
        action: crate::ast::OnConflictAction::DoUpdate { assignments, .. },
    }) = insert.on_conflict
    else {
        panic!("expected DO UPDATE conflict clause");
    };

    assert_eq!(target, ["email"]);
    assert!(matches!(
        assignments.as_slice(),
        [(column, Expr::Column {
            field: FieldRef::TableColumn { table, column: source },
            ..
        })] if column == "name" && table.eq_ignore_ascii_case("excluded") && source == "name"
    ));
}

#[test]
fn insert_on_conflict_do_update_accepts_a_bound_parameter() {
    // A client that generates SQL binds the new value rather than naming
    // EXCLUDED: `... DO UPDATE SET payload = ?`. The assignment is a general
    // expression, so the placeholder has to survive into the AST for the
    // executor to fill from the statement's parameters.
    let query = parse(
        "INSERT INTO messages (id, payload) VALUES (?, ?) \
         ON CONFLICT (id) DO UPDATE SET payload = ?",
    )
    .expect("ON CONFLICT DO UPDATE with a bound parameter should parse");
    let QueryExpr::Insert(insert) = query else {
        panic!("expected insert query");
    };
    let Some(crate::ast::OnConflictClause {
        target: Some(target),
        action: crate::ast::OnConflictAction::DoUpdate { assignments, .. },
    }) = insert.on_conflict
    else {
        panic!("expected DO UPDATE conflict clause");
    };

    assert_eq!(target, ["id"]);
    assert_eq!(assignments.len(), 1);
    assert_eq!(assignments[0].0, "payload");
}

#[test]
fn insert_on_conflict_do_update_requires_a_conflict_target() {
    let error = parse(
        "INSERT INTO users (email, name) VALUES ('a@example.com', 'Ada') \
         ON CONFLICT DO UPDATE SET name = EXCLUDED.name",
    )
    .expect_err("DO UPDATE without a target must be rejected");

    assert!(error.to_string().contains("requires a column target"));
}

#[test]
fn test_parse_arithmetic_projection_sub() {
    // Regression: Fase 1.3 projection Pratt referenced Token::Minus
    // but the lexer emits Token::Dash. Subtraction silently fell
    // through to parse_field_ref and errored. Ensure `a - b` parses
    // into the nested Function("SUB", [col(a), col(b)]) form.
    let query = parse("SELECT a - b FROM t").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    assert_eq!(tq.columns.len(), 1);
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("expected arithmetic Function, got {:?}", tq.columns[0]);
    };
    assert_eq!(name, "SUB");
    assert_eq!(args.len(), 2);
}

#[test]
fn test_parse_arithmetic_projection_chain() {
    // `a - b - c` is left-associative → SUB(SUB(a,b), c).
    let query = parse("SELECT a - b - c FROM t").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("expected Function");
    };
    assert_eq!(name, "SUB");
    // lhs should itself be a SUB
    assert!(matches!(&args[0], Projection::Function(n, _) if n == "SUB"));
}

#[test]
fn test_parse_cast_column_to_text() {
    let query = parse("SELECT CAST(age AS TEXT) FROM users").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    assert_eq!(tq.columns.len(), 1);
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("Expected Function, got {:?}", tq.columns[0]);
    };
    assert_eq!(name, "CAST");
    assert_eq!(args.len(), 2);
    assert!(
        matches!(&args[0], Projection::Column(c) if c == "age")
            || matches!(&args[0], Projection::Field(f, _) if matches!(f, FieldRef::TableColumn { column, .. } if column == "age"))
    );
    assert!(
        matches!(&args[1], Projection::Column(c) if c == "TYPE:TEXT")
            || matches!(&args[1], Projection::Field(f, _) if matches!(f, FieldRef::TableColumn { column, .. } if column == "TYPE:TEXT"))
    );
}

#[test]
fn test_parse_cast_with_alias() {
    let query = parse("SELECT CAST(score AS INT) AS score_int FROM matches").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("Expected Function");
    };
    assert_eq!(name, "CAST:score_int");
    // Pratt path emits TYPE:INTEGER (DataType display); legacy path emits TYPE:INT (raw SQL name)
    assert!(
        matches!(&args[1], Projection::Column(c) if c == "TYPE:INT" || c == "TYPE:INTEGER"),
        "unexpected type arg: {:?}",
        &args[1]
    );
}

#[test]
fn test_parse_cast_literal_integer() {
    let query = parse("SELECT CAST(42 AS TEXT) FROM users").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("Expected Function");
    };
    assert_eq!(name, "CAST");
    assert!(matches!(&args[0], Projection::Column(c) if c == "LIT:42"));
    assert!(matches!(&args[1], Projection::Column(c) if c == "TYPE:TEXT"));
}

#[test]
fn test_parse_money_scalar_function() {
    let query = parse("SELECT MONEY('BTC 0.125') FROM wallets").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("Expected Function");
    };
    assert_eq!(name, "MONEY");
    assert_eq!(args.len(), 1);
}

#[test]
fn test_parse_between_with_column_bounds() {
    // BETWEEN where both bounds are columns decomposes into
    // AND(CompareFields(target, >=, low), CompareFields(target, <=, high)).
    let query = parse("SELECT * FROM sensors WHERE temp BETWEEN min_temp AND max_temp").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Some(Filter::And(left, right)) = tq.filter else {
        panic!("Expected AND of CompareFields, got {:?}", tq.filter);
    };
    let Filter::CompareFields {
        op: op_lo,
        right: lo,
        ..
    } = &*left
    else {
        panic!("Expected CompareFields on lower bound");
    };
    let Filter::CompareFields {
        op: op_hi,
        right: hi,
        ..
    } = &*right
    else {
        panic!("Expected CompareFields on upper bound");
    };
    assert_eq!(*op_lo, CompareOp::Ge);
    assert_eq!(*op_hi, CompareOp::Le);
    let FieldRef::TableColumn { column: lo_col, .. } = lo else {
        panic!("lower bound not a column ref");
    };
    let FieldRef::TableColumn { column: hi_col, .. } = hi else {
        panic!("upper bound not a column ref");
    };
    assert_eq!(lo_col, "min_temp");
    assert_eq!(hi_col, "max_temp");
}

#[test]
fn test_parse_between_literal_bounds_preserved() {
    // Literal bounds still emit the classic Filter::Between form so
    // existing planner / executor paths are untouched.
    let query = parse("SELECT * FROM sensors WHERE temp BETWEEN 10 AND 20").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    assert!(
        matches!(tq.filter, Some(Filter::Between { .. })),
        "literal BETWEEN must stay on the classic variant"
    );
}

#[test]
fn test_parse_between_mixed_bounds() {
    // Mixed: literal low + column high. Decomposes to
    // AND(Compare(field >= lit), CompareFields(field <= col)).
    let query = parse("SELECT * FROM sensors WHERE temp BETWEEN 0 AND max_temp").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Some(Filter::And(left, right)) = tq.filter else {
        panic!("Expected AND for mixed bounds");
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
    let query = parse("SELECT * FROM sensors WHERE temp = max_temp").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Some(Filter::CompareFields { op, right, .. }) = tq.filter else {
        panic!("Expected CompareFields, got {:?}", tq.filter);
    };
    assert_eq!(op, CompareOp::Eq);
    let FieldRef::TableColumn { table, column } = right else {
        panic!("Expected table column rhs");
    };
    assert!(table.is_empty());
    assert_eq!(column, "max_temp");
}

#[test]
fn test_parse_compare_rhs_column_expression_stays_compare_expr() {
    let query = parse("SELECT * FROM sensors WHERE temp = max_temp + 1").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    assert!(
        matches!(tq.filter, Some(Filter::CompareExpr { .. })),
        "column arithmetic rhs must stay on CompareExpr"
    );
}

#[test]
fn test_parse_compare_rhs_current_timestamp_expression_stays_compare_expr() {
    let query =
        parse("SELECT * FROM sensors WHERE created_at >= CURRENT_TIMESTAMP - 86400000").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Some(Filter::CompareExpr { rhs, .. }) = tq.filter else {
        panic!("Expected CompareExpr, got {:?}", tq.filter);
    };
    let Expr::BinaryOp { lhs, .. } = rhs else {
        panic!("Expected binary timestamp expression");
    };
    let Expr::FunctionCall { name, args, .. } = *lhs else {
        panic!("Expected CURRENT_TIMESTAMP function call");
    };
    assert_eq!(name, "CURRENT_TIMESTAMP");
    assert!(args.is_empty());
}

#[test]
fn test_parse_cast_lowercase_keyword() {
    // keyword should be case-insensitive
    let query = parse("SELECT cast(age as float) FROM users").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    let Projection::Function(name, args) = &tq.columns[0] else {
        panic!("Expected Function");
    };
    assert_eq!(name, "CAST");
    assert!(matches!(&args[1], Projection::Column(c) if c == "TYPE:FLOAT"));
}

#[test]
fn test_parse_select_star() {
    let query = parse("SELECT * FROM hosts").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "hosts");
        assert!(tq.columns.is_empty()); // * means all
    } else {
        panic!("Expected TableQuery");
    }
}

// --- Issue #795: table-valued function (TVF) parsing ---

#[test]
fn test_parse_table_function_single_arg() {
    use crate::ast::TableSource;
    let query = parse("SELECT * FROM components(g)").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    assert_eq!(tq.table, "components");
    match tq.source {
        Some(TableSource::Function {
            name,
            args,
            named_args,
        }) => {
            assert_eq!(name, "components");
            assert_eq!(args, vec!["g".to_string()]);
            assert!(named_args.is_empty());
        }
        other => panic!("expected TableSource::Function, got {other:?}"),
    }
}

#[test]
fn test_parse_table_function_multiple_args() {
    use crate::ast::TableSource;
    let query = parse("SELECT * FROM components(g, h)").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    match tq.source {
        Some(TableSource::Function {
            name,
            args,
            named_args,
        }) => {
            assert_eq!(name, "components");
            assert_eq!(args, vec!["g".to_string(), "h".to_string()]);
            assert!(named_args.is_empty());
        }
        other => panic!("expected TableSource::Function, got {other:?}"),
    }
}

#[test]
fn test_parse_red_diff_tvf_with_string_commitish_args() {
    use crate::ast::TableSource;
    let query = parse("SELECT * FROM red.diff('a', 'b')").unwrap();
    let QueryExpr::Table(tq) = query else {
        panic!("Expected TableQuery");
    };
    assert_eq!(tq.table, "red.diff");
    match tq.source {
        Some(TableSource::Function { name, args, .. }) => {
            assert_eq!(name, "red.diff");
            assert_eq!(args, vec!["a".to_string(), "b".to_string()]);
        }
        other => panic!("expected TableSource::Function, got {other:?}"),
    }
}

#[test]
fn test_parse_table_function_rejects_zero_args() {
    let err = parse("SELECT * FROM components()").unwrap_err();
    assert!(
        err.message.contains("requires at least one argument"),
        "unexpected message: {}",
        err.message
    );
}

#[test]
fn test_parse_table_function_rejects_unclosed_paren() {
    assert!(parse("SELECT * FROM components(g").is_err());
    assert!(parse("SELECT * FROM components(g,").is_err());
}

#[test]
fn test_parse_select_star_from_asterisk_defaults_to_any() {
    let query = parse("SELECT * FROM *").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "*");
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_without_from_defaults_to_any() {
    let query = parse("SELECT *").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "any");
        assert_eq!(tq.columns.len(), 0);
        assert!(tq.alias.is_none());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_without_from_with_where_defaults_to_any() {
    let query = parse("SELECT * WHERE passport = 'ABC123123'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "any");
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                ..
            }) if column == "passport"
        ));
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_without_from_with_trailing_identifier_errors() {
    let err = parse("SELECT * docs").unwrap_err();
    assert!(matches!(err.to_string(), s if s.contains("Unexpected token after query")));
}

#[test]
fn test_parse_select_with_alias() {
    let query = parse("SELECT h.ip FROM hosts h").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "hosts");
        assert_eq!(tq.alias, Some("h".to_string()));
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_any_with_alias() {
    let query = parse("SELECT * FROM ANY u").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "ANY");
        assert_eq!(tq.alias, Some("u".to_string()));
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_entity_with_alias() {
    let query = parse("SELECT * FROM entity e").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "entity");
        assert_eq!(tq.alias, Some("e".to_string()));
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_with_where() {
    let query = parse("SELECT ip FROM hosts WHERE os = 'Linux'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert!(tq.filter.is_some());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_any_with_where() {
    let query = parse("SELECT * FROM ANY WHERE _entity_type = 'graph_node'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "ANY");
        assert!(tq.filter.is_some());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_any_with_alias_where_order_limit() {
    let query = parse("SELECT u._entity_type FROM ANY u WHERE u._entity_type = 'vector' ORDER BY u._score DESC LIMIT 10").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "ANY");
        assert_eq!(tq.alias.as_deref(), Some("u"));
        assert!(tq.filter.is_some());
        assert_eq!(tq.order_by.len(), 1);
        assert!(!tq.order_by[0].ascending);
        assert_eq!(tq.limit, Some(10));
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_any_document_path_projection() {
    let query = parse("SELECT payload.name FROM ANY").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "ANY");
        match &tq.columns[0] {
            Projection::Field(FieldRef::TableColumn { table, column }, _) => {
                assert_eq!(table, "payload");
                assert_eq!(column, "name");
            }
            other => panic!("Expected field projection, got {other:?}"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_any_nested_document_path_projection() {
    let query = parse("SELECT payload.owner.name FROM ANY").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "ANY");
        match &tq.columns[0] {
            Projection::Field(FieldRef::TableColumn { table, column }, _) => {
                assert_eq!(table, "payload");
                assert_eq!(column, "owner.name");
            }
            other => panic!("Expected field projection, got {other:?}"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_alt_any_with_where() {
    let query = parse("SELECT * FROM _any WHERE _entity_type = 'vector'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "_any");
        assert!(tq.alias.is_none());
        assert!(tq.filter.is_some());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_all_with_where() {
    let query = parse("SELECT * FROM all WHERE _entity_type = 'vector'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "all");
        assert!(tq.alias.is_none());
        assert!(tq.filter.is_some());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_all_keyword_with_where() {
    let query = parse("SELECT * FROM ALL WHERE _entity_type = 'vector'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "all");
        assert!(tq.alias.is_none());
        assert!(tq.filter.is_some());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_any_with_capabilities_in() {
    let query =
        parse("SELECT * FROM ANY WHERE _capabilities IN ('vector', 'graph_node', 'document')")
            .unwrap();
    if let QueryExpr::Table(tq) = query {
        match tq.filter {
            Some(Filter::In { .. }) => {}
            _ => panic!("Expected IN filter"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_universal_with_where() {
    let query = parse("SELECT * FROM UNIVERSAL WHERE _entity_type = 'vector'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "UNIVERSAL");
        assert!(tq.filter.is_some());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_mixed_with_where() {
    let query = parse("SELECT * FROM mixed WHERE _entity_type = 'document'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "mixed");
        assert!(tq.filter.is_some());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_entity_with_where() {
    let query = parse("SELECT * FROM ENTITY WHERE _entity_type = 'document'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "ENTITY");
        assert!(tq.alias.is_none());
        assert!(tq.filter.is_some());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_entity_lowercase_without_from_alias() {
    let query = parse("SELECT * FROM entity e").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "entity");
        assert_eq!(tq.alias.as_deref(), Some("e"));
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_table_alias_nested_document_path_projection() {
    let query = parse("SELECT d.payload.owner.name FROM docs AS d").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "docs");
        assert_eq!(tq.alias.as_deref(), Some("d"));
        match &tq.columns[0] {
            Projection::Field(FieldRef::TableColumn { table, column }, _) => {
                assert_eq!(table, "d");
                assert_eq!(column, "payload.owner.name");
            }
            other => panic!("Expected field projection, got {other:?}"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_with_order_limit() {
    let query = parse("SELECT ip FROM hosts ORDER BY created_at DESC LIMIT 10").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.order_by.len(), 1);
        assert!(!tq.order_by[0].ascending);
        assert_eq!(tq.limit, Some(10));
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_where_and_or() {
    let query = parse("SELECT * FROM hosts WHERE os = 'Linux' AND status = 'active'").unwrap();
    if let QueryExpr::Table(tq) = query {
        match tq.filter {
            Some(Filter::And(_, _)) => {}
            _ => panic!("Expected AND filter"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_where_between() {
    let query = parse("SELECT * FROM hosts WHERE port BETWEEN 80 AND 443").unwrap();
    if let QueryExpr::Table(tq) = query {
        match tq.filter {
            Some(Filter::Between { .. }) => {}
            _ => panic!("Expected BETWEEN filter"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_where_in() {
    let query = parse("SELECT * FROM hosts WHERE os IN ('Linux', 'Windows')").unwrap();
    if let QueryExpr::Table(tq) = query {
        match tq.filter {
            Some(Filter::In { values, .. }) => {
                assert_eq!(values.len(), 2);
            }
            _ => panic!("Expected IN filter"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_where_like() {
    let query = parse("SELECT * FROM hosts WHERE hostname LIKE '%server%'").unwrap();
    if let QueryExpr::Table(tq) = query {
        match tq.filter {
            Some(Filter::Like { .. }) => {}
            _ => panic!("Expected LIKE filter"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_where_not_like() {
    let query = parse("SELECT * FROM hosts WHERE hostname NOT LIKE 'a%'").unwrap();
    if let QueryExpr::Table(tq) = query {
        match tq.filter {
            Some(Filter::Not(inner)) => match *inner {
                Filter::Like { .. } => {}
                other => panic!("Expected NOT(LIKE), got NOT({other:?})"),
            },
            other => panic!("Expected NOT(LIKE) filter, got {other:?}"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_where_not_in() {
    let query = parse("SELECT * FROM t1 WHERE a NOT IN (1, 3)").unwrap();
    if let QueryExpr::Table(tq) = query {
        match tq.filter {
            Some(Filter::Not(inner)) => match *inner {
                Filter::In { .. } => {}
                other => panic!("Expected NOT(IN), got NOT({other:?})"),
            },
            other => panic!("Expected NOT(IN) filter, got {other:?}"),
        }
    } else {
        panic!("Expected TableQuery");
    }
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
        let filter = |condition: &str| {
            let sql = format!("SELECT * FROM t1 WHERE {condition}");
            match parse(&sql).unwrap_or_else(|error| panic!("{sql}: {error}")) {
                QueryExpr::Table(table) => format!("{:?}", table.filter.expect("filter")),
                other => panic!("{sql}: {other:?}"),
            }
        };
        assert_eq!(filter(infix), filter(prefix), "{infix}");
    }
    assert!(parse("SELECT * FROM t1 WHERE a NOT 3").is_err());
    assert!(parse("SELECT * FROM t1 WHERE a NOT BETWEEN 1").is_err());
}

#[test]
fn test_parse_simple_match() {
    let query = parse("MATCH (h:Host) RETURN h").unwrap();
    if let QueryExpr::Graph(gq) = query {
        assert_eq!(gq.pattern.nodes.len(), 1);
        assert_eq!(gq.pattern.nodes[0].alias, "h");
        assert_eq!(gq.pattern.nodes[0].node_label.as_deref(), Some("host"));
    } else {
        panic!("Expected GraphQuery");
    }
}

#[test]
fn test_parse_match_with_edge() {
    let query = parse("MATCH (h:Host)-[:HAS_SERVICE]->(s:Service) RETURN h, s").unwrap();
    if let QueryExpr::Graph(gq) = query {
        assert_eq!(gq.pattern.nodes.len(), 2);
        assert_eq!(gq.pattern.edges.len(), 1);
        assert_eq!(
            gq.pattern.edges[0].edge_label.as_deref(),
            Some("has_service")
        );
        assert_eq!(gq.pattern.edges[0].direction, EdgeDirection::Outgoing);
    } else {
        panic!("Expected GraphQuery");
    }
}

#[test]
fn test_parse_match_canonicalizes_edge_label_aliases() {
    let query = parse("MATCH (a)-[:CONNECTS]->(b) RETURN a, b").unwrap();
    if let QueryExpr::Graph(gq) = query {
        assert_eq!(gq.pattern.edges.len(), 1);
        assert_eq!(
            gq.pattern.edges[0].edge_label.as_deref(),
            Some("connects_to")
        );
    } else {
        panic!("Expected GraphQuery");
    }
}

#[test]
fn test_parse_match_variable_length() {
    let query = parse("MATCH (a)-[*1..5]->(b) RETURN a, b").unwrap();
    if let QueryExpr::Graph(gq) = query {
        assert_eq!(gq.pattern.edges[0].min_hops, 1);
        assert_eq!(gq.pattern.edges[0].max_hops, 5);
    } else {
        panic!("Expected GraphQuery");
    }
}

#[test]
fn test_parse_match_incoming_edge() {
    let query = parse("MATCH (a)<-[:CONTAINS]-(b) RETURN a, b").unwrap();
    if let QueryExpr::Graph(gq) = query {
        assert_eq!(gq.pattern.edges[0].direction, EdgeDirection::Incoming);
    } else {
        panic!("Expected GraphQuery");
    }
}

#[test]
fn test_parse_match_limit() {
    let query = parse("MATCH (n) RETURN n LIMIT 1").unwrap();
    if let QueryExpr::Graph(gq) = query {
        assert_eq!(gq.limit, Some(1));
    } else {
        panic!("Expected GraphQuery");
    }
}

#[test]
fn test_parse_match_limit_zero() {
    let query = parse("MATCH (n) RETURN n LIMIT 0").unwrap();
    if let QueryExpr::Graph(gq) = query {
        assert_eq!(gq.limit, Some(0));
    } else {
        panic!("Expected GraphQuery");
    }
}

#[test]
fn test_parse_match_limit_rejects_negative_and_non_integer() {
    let negative = parse("MATCH (n) RETURN n LIMIT -1").unwrap_err();
    assert!(
        negative.to_string().contains("MATCH LIMIT"),
        "negative LIMIT error should name MATCH LIMIT, got {negative}"
    );

    let non_integer = parse("MATCH (n) RETURN n LIMIT nope").unwrap_err();
    assert!(
        non_integer.to_string().contains("integer"),
        "non-integer LIMIT error should mention integer, got {non_integer}"
    );
}

#[test]
fn test_parse_path_query() {
    let query =
        parse("PATH FROM host('192.168.1.1') TO host('10.0.0.1') VIA [:AUTH_ACCESS]").unwrap();
    if let QueryExpr::Path(pq) = query {
        assert_eq!(pq.via.len(), 1);
        assert_eq!(pq.via[0], "auth_access");
    } else {
        panic!("Expected PathQuery");
    }
}

#[test]
fn test_parse_join_query() {
    let query =
        parse("FROM hosts h JOIN GRAPH (n:Host)-[:AFFECTED_BY]->(v) AS g ON h.ip = n.id").unwrap();
    if let QueryExpr::Join(jq) = query {
        assert!(matches!(*jq.left, QueryExpr::Table(_)));
        match jq.right.as_ref() {
            QueryExpr::Graph(gq) => assert_eq!(gq.alias.as_deref(), Some("g")),
            _ => panic!("Expected GraphQuery"),
        }
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_join_with_universal_left_alias() {
    let query =
        parse("FROM ANY a JOIN GRAPH (n:Host)-[:AFFECTED_BY]->(v) ON a._entity_id = n.id").unwrap();
    if let QueryExpr::Join(jq) = query {
        match &*jq.left {
            QueryExpr::Table(tq) => assert_eq!(tq.alias.as_deref(), Some("a")),
            _ => panic!("Expected left table"),
        }
        assert!(matches!(*jq.right, QueryExpr::Graph(_)));
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_join_with_universal_right_alias() {
    let query =
        parse("FROM hosts h JOIN ANY a ON h.id = a._entity_id RETURN h.id, a._score").unwrap();
    if let QueryExpr::Join(jq) = query {
        match &*jq.right {
            QueryExpr::Table(tq) => {
                assert_eq!(tq.table, "ANY");
                assert_eq!(tq.alias.as_deref(), Some("a"));
            }
            _ => panic!("Expected right table"),
        }
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_join_with_all_keyword() {
    let query = parse(
        "FROM docs d JOIN ALL a ON d.id = a._entity_id WHERE a._entity_type = 'vector' LIMIT 2",
    )
    .unwrap();
    if let QueryExpr::Join(jq) = query {
        match &*jq.right {
            QueryExpr::Table(tq) => {
                assert_eq!(tq.table, "all");
                assert_eq!(tq.alias.as_deref(), Some("a"));
            }
            _ => panic!("Expected right table"),
        }
        assert!(jq.filter.is_some());
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_left_join() {
    let query = parse("FROM hosts h LEFT JOIN GRAPH (n:Host) ON h.ip = n.id").unwrap();
    if let QueryExpr::Join(jq) = query {
        assert_eq!(jq.join_type, JoinType::LeftOuter);
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_table_join_variants_and_from_subquery() {
    let query =
        parse("FROM users u RIGHT OUTER JOIN orders o ON u.id = o.user_id RETURN u.id, o.id")
            .unwrap();
    let QueryExpr::Join(join) = query else {
        panic!("Expected JoinQuery");
    };
    assert_eq!(join.join_type, JoinType::RightOuter);
    assert_eq!(join.return_.len(), 2);

    let query =
        parse("FROM users u FULL OUTER JOIN profiles p ON u.id = p.user_id WHERE p.id IS NOT NULL")
            .unwrap();
    let QueryExpr::Join(join) = query else {
        panic!("Expected JoinQuery");
    };
    assert_eq!(join.join_type, JoinType::FullOuter);
    assert!(join.filter.is_some());

    // B-626: a query that begins with FROM refused parameters here.
    let query = parse("FROM ANY LIMIT $1 OFFSET $2").unwrap();
    let QueryExpr::Table(table) = query else {
        panic!("Expected TableQuery");
    };
    assert_eq!((table.limit, table.limit_param), (None, Some(0)));
    assert_eq!((table.offset, table.offset_param), (None, Some(1)));

    let query = parse("FROM users u CROSS JOIN regions r LIMIT 5 OFFSET 2").unwrap();
    let QueryExpr::Join(join) = query else {
        panic!("Expected JoinQuery");
    };
    assert_eq!(join.join_type, JoinType::Cross);
    assert_eq!(join.limit, Some(5));
    assert_eq!(join.offset, Some(2));

    let query = parse("FROM (SELECT id FROM users WHERE active = true) AS u RETURN u.id").unwrap();
    let QueryExpr::Table(table) = query else {
        panic!("Expected TableQuery");
    };
    assert_eq!(table.table, "__subq_u");
    assert_eq!(table.alias.as_deref(), Some("u"));
    assert_eq!(table.columns.len(), 1);
    assert!(table.source.is_some());

    assert!(parse("FROM (MATCH (n) RETURN n) AS g").is_err());
}

#[test]
fn test_parse_select_led_table_join_variants() {
    let cases = [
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
    ];

    for (sql, expected) in cases {
        let query = parse(sql).unwrap_or_else(|err| panic!("failed to parse {sql}: {err}"));
        let QueryExpr::Join(join) = query else {
            panic!("expected SELECT-led JOIN for {sql}");
        };
        assert_eq!(join.join_type, expected, "wrong join type for {sql}");
        assert_eq!(join.return_items.len(), 2, "wrong return items for {sql}");
        assert_eq!(join.return_.len(), 2, "wrong projections for {sql}");
        let QueryExpr::Table(left) = join.left.as_ref() else {
            panic!("expected table left side for {sql}");
        };
        assert!(left.select_items.is_empty());
        assert!(left.columns.is_empty());
    }
}

#[test]
fn test_parse_select_led_multiple_table_joins() {
    let query = parse(
        "SELECT u.name, o.total, r.name \
         FROM users u JOIN orders o ON u.id = o.user_id \
         JOIN regions r ON o.region_id = r.id",
    )
    .unwrap();
    let QueryExpr::Join(join) = query else {
        panic!("expected SELECT-led JOIN");
    };
    assert_eq!(join.return_items.len(), 3);
    assert!(matches!(join.left.as_ref(), QueryExpr::Join(_)));
}

#[test]
fn test_parse_inner_join_on_keeps_every_condition() {
    let join = |on: &str| {
        let sql = format!("SELECT u.id FROM users u JOIN orders o ON {on}");
        match parse(&sql) {
            Ok(QueryExpr::Join(join)) => join,
            other => panic!("{sql}: {other:?}"),
        }
    };
    let key = |on: &str| {
        let on = join(on).on;
        match (on.left_field, on.right_field) {
            (
                FieldRef::TableColumn { table, column },
                FieldRef::TableColumn {
                    table: other,
                    column: other_column,
                },
            ) => format!("{table}.{column}={other}.{other_column}"),
            other => panic!("unexpected key {other:?}"),
        }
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
        assert_eq!(join(on).join_type, JoinType::Inner, "{on}");
        assert_eq!(key(on), "u.id=o.user_id", "{on}");
        assert_eq!(join(on).filter, total, "{on}");
    }
    assert_eq!(join("u.id = o.user_id").filter, None);

    // Two columns of one input are a condition, not the join key.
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
    // An unqualified column can still be the key.
    assert_eq!(key("id = user_id AND o.total = 50"), ".id=.user_id");

    // Without a key, the conditions are tested on every combination.
    for on in [
        "o.total = 50",
        "u.id = u.boss",
        "u.id = o.user_id OR o.total = 50",
        "1 = 1",
        "TRUE",
    ] {
        assert_eq!(join(on).join_type, JoinType::Cross, "{on}");
        assert!(join(on).filter.is_some(), "{on}");
    }

    // WHERE comes after the conditions of ON.
    let sql = "u.id = o.user_id AND o.total = 50 WHERE u.id = 1";
    let Some(Filter::And(first, _)) = join(sql).filter else {
        panic!("expected both conditions");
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
        let error = parse(sql).expect_err(sql).to_string();
        assert!(error.contains("not a value"), "{sql}: {error}");
    }
}

#[test]
fn test_parse_join_vector_query() {
    let query = parse(
        "FROM docs d JOIN VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] LIMIT 5 AS sim ON d.id = sim.entity_id RETURN d.id, sim.score",
    )
    .unwrap();
    if let QueryExpr::Join(jq) = query {
        assert!(matches!(*jq.left, QueryExpr::Table(_)));
        match jq.right.as_ref() {
            QueryExpr::Vector(vq) => assert_eq!(vq.alias.as_deref(), Some("sim")),
            _ => panic!("Expected VectorQuery"),
        }
        assert_eq!(jq.limit, None);
        assert_eq!(jq.return_.len(), 2);
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_vector_search_join_graph() {
    let query = parse(
        "FROM (VECTOR SEARCH embeddings SIMILAR TO [1, 0] LIMIT 5) AS sim \
         JOIN GRAPH (n:Person) ON sim.content = n.id RETURN sim.score, n.name",
    )
    .expect("vector-to-graph join");
    let QueryExpr::Join(join) = query else {
        panic!("expected join");
    };
    let QueryExpr::Vector(vector) = join.left.as_ref() else {
        panic!("expected vector source");
    };
    assert_eq!(vector.alias.as_deref(), Some("sim"));
    assert_eq!(vector.k, 5);
    assert!(matches!(join.right.as_ref(), QueryExpr::Graph(_)));
    assert_eq!(join.return_items.len(), 2);
    assert!(matches!(
        &join.return_[0],
        Projection::Field(FieldRef::TableColumn { table, column }, _)
            if table == "sim" && column == "score"
    ));
    assert!(matches!(
        &join.return_[1],
        Projection::Field(FieldRef::NodeProperty { alias, property }, _)
            if alias == "n" && property == "name"
    ));
}

#[test]
fn test_parse_join_vector_query_with_implicit_alias() {
    let query = parse(
        "FROM docs d JOIN VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] LIMIT 5 sim ON d.id = sim.entity_id RETURN d.id, sim.score",
    )
    .unwrap();
    if let QueryExpr::Join(jq) = query {
        match jq.right.as_ref() {
            QueryExpr::Vector(vq) => assert_eq!(vq.alias.as_deref(), Some("sim")),
            _ => panic!("Expected VectorQuery"),
        }
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_join_path_query() {
    let query = parse(
        "FROM hosts h JOIN PATH FROM host('host:a') TO host('host:b') LIMIT 4 AS p ON h.id = p.entity_id WHERE h.status = 'active' RETURN h.id, p.entity_id",
    )
    .unwrap();
    if let QueryExpr::Join(jq) = query {
        assert!(matches!(*jq.left, QueryExpr::Table(_)));
        match jq.right.as_ref() {
            QueryExpr::Path(pq) => assert_eq!(pq.alias.as_deref(), Some("p")),
            _ => panic!("Expected PathQuery"),
        }
        assert!(jq.filter.is_some());
        assert_eq!(jq.return_.len(), 2);
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_join_path_query_with_implicit_alias() {
    let query = parse(
        "FROM hosts h JOIN PATH FROM host('host:a') TO host('host:b') LIMIT 4 p ON h.id = p.entity_id RETURN h.id, p.entity_id",
    )
    .unwrap();
    if let QueryExpr::Join(jq) = query {
        match jq.right.as_ref() {
            QueryExpr::Path(pq) => assert_eq!(pq.alias.as_deref(), Some("p")),
            _ => panic!("Expected PathQuery"),
        }
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_join_hybrid_query() {
    let query = parse(
        "FROM docs d JOIN HYBRID SELECT * FROM hosts VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] FUSION RERANK AS hy ON d.id = hy.entity_id RETURN d.id, hy.score",
    )
    .unwrap();
    if let QueryExpr::Join(jq) = query {
        assert!(matches!(*jq.left, QueryExpr::Table(_)));
        match jq.right.as_ref() {
            QueryExpr::Hybrid(hq) => assert_eq!(hq.alias.as_deref(), Some("hy")),
            _ => panic!("Expected HybridQuery"),
        }
        assert_eq!(jq.return_.len(), 2);
    } else {
        panic!("Expected JoinQuery");
    }
}

#[test]
fn test_parse_join_hybrid_query_with_implicit_alias() {
    let query = parse(
        "FROM docs d JOIN HYBRID SELECT * FROM hosts VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] FUSION RERANK h ON d.id = h.entity_id RETURN d.id, h.score",
    )
    .unwrap();
    if let QueryExpr::Join(jq) = query {
        match jq.right.as_ref() {
            QueryExpr::Hybrid(hq) => assert_eq!(hq.alias.as_deref(), Some("h")),
            _ => panic!("Expected HybridQuery"),
        }
    } else {
        panic!("Expected JoinQuery");
    }
}

// ========================================================================
// Vector Query Tests
// ========================================================================

#[test]
fn test_parse_simple_vector_query() {
    let query = parse("VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2, 0.3] LIMIT 10").unwrap();
    if let QueryExpr::Vector(vq) = query {
        assert_eq!(vq.collection, "embeddings");
        assert_eq!(vq.k, 10);
        match vq.query_vector {
            VectorSource::Literal(v) => {
                assert_eq!(v.len(), 3);
                assert!((v[0] - 0.1).abs() < 0.001);
            }
            _ => panic!("Expected literal vector"),
        }
    } else {
        panic!("Expected VectorQuery");
    }
}

#[test]
fn test_parse_vector_query_with_text() {
    let query =
        parse("VECTOR SEARCH cve_embeddings SIMILAR TO 'remote code execution' LIMIT 5").unwrap();
    if let QueryExpr::Vector(vq) = query {
        assert_eq!(vq.collection, "cve_embeddings");
        assert_eq!(vq.k, 5);
        match vq.query_vector {
            VectorSource::Text(t) => assert_eq!(t, "remote code execution"),
            _ => panic!("Expected text source"),
        }
    } else {
        panic!("Expected VectorQuery");
    }
}

#[test]
fn test_parse_vector_query_with_subquery() {
    let query = parse(
        "VECTOR SEARCH embeddings \
         SIMILAR TO (VECTOR SEARCH seeds SIMILAR TO [1.0, 0.0] LIMIT 1) \
         LIMIT 3",
    )
    .unwrap();

    if let QueryExpr::Vector(vq) = query {
        assert_eq!(vq.collection, "embeddings");
        assert_eq!(vq.k, 3);
        match vq.query_vector {
            VectorSource::Subquery(expr) => match *expr {
                QueryExpr::Vector(inner) => {
                    assert_eq!(inner.collection, "seeds");
                    assert_eq!(inner.k, 1);
                    match inner.query_vector {
                        VectorSource::Literal(vector) => assert_eq!(vector, vec![1.0, 0.0]),
                        other => panic!("expected literal inner vector, got {other:?}"),
                    }
                }
                other => panic!("expected inner vector query, got {other:?}"),
            },
            other => panic!("expected subquery source, got {other:?}"),
        }
    } else {
        panic!("Expected VectorQuery");
    }
}

#[test]
fn test_parse_vector_query_with_filter() {
    let query =
        parse("VECTOR SEARCH docs SIMILAR TO [0.5, 0.5] WHERE source = 'nmap' LIMIT 20").unwrap();
    if let QueryExpr::Vector(vq) = query {
        assert_eq!(vq.collection, "docs");
        assert!(vq.filter.is_some());
        match vq.filter.unwrap() {
            MetadataFilter::Eq(field, value) => {
                assert_eq!(field, "source");
                assert_eq!(value, MetadataValue::String("nmap".to_string()));
            }
            _ => panic!("Expected Eq filter"),
        }
    } else {
        panic!("Expected VectorQuery");
    }
}

#[test]
fn test_parse_vector_query_with_metric() {
    // Use "embeddings" instead of "vectors" since "VECTORS" is a reserved keyword
    let query =
        parse("VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] METRIC COSINE LIMIT 5").unwrap();
    if let QueryExpr::Vector(vq) = query {
        assert_eq!(vq.metric, Some(DistanceMetric::Cosine));
    } else {
        panic!("Expected VectorQuery");
    }
}

#[test]
fn test_parse_vector_query_full() {
    let query = parse(
        "VECTOR SEARCH knowledge SIMILAR TO 'vulnerability scan' \
         WHERE severity >= 7 AND type = 'CVE' \
         METRIC L2 THRESHOLD 0.5 INCLUDE VECTORS INCLUDE METADATA LIMIT 100",
    )
    .unwrap();
    if let QueryExpr::Vector(vq) = query {
        assert_eq!(vq.collection, "knowledge");
        assert_eq!(vq.k, 100);
        assert!(vq.filter.is_some());
        assert_eq!(vq.metric, Some(DistanceMetric::L2));
        assert_eq!(vq.threshold, Some(0.5));
        assert!(vq.include_vectors);
        assert!(vq.include_metadata);
    } else {
        panic!("Expected VectorQuery");
    }
}

#[test]
fn test_parse_hybrid_query() {
    let query = parse(
        "HYBRID \
         SELECT * FROM hosts WHERE os = 'Linux' \
         VECTOR SEARCH embeddings SIMILAR TO [0.1, 0.2] \
         FUSION RERANK(0.7) LIMIT 50",
    )
    .unwrap();
    if let QueryExpr::Hybrid(hq) = query {
        assert!(matches!(*hq.structured, QueryExpr::Table(_)));
        assert_eq!(hq.vector.collection, "embeddings");
        assert!(
            matches!(hq.fusion, FusionStrategy::Rerank { weight } if (weight - 0.7).abs() < 0.01)
        );
        assert_eq!(hq.limit, Some(50));
    } else {
        panic!("Expected HybridQuery");
    }
}

#[test]
fn test_parse_hybrid_with_graph() {
    let query = parse(
        "HYBRID \
         MATCH (h:Host)-[:HAS_SERVICE]->(s:Service) RETURN h, s \
         VECTOR SEARCH service_vectors SIMILAR TO 'ssh vulnerable' \
         FUSION RRF(60) LIMIT 20",
    )
    .unwrap();
    if let QueryExpr::Hybrid(hq) = query {
        assert!(matches!(*hq.structured, QueryExpr::Graph(_)));
        assert_eq!(hq.vector.collection, "service_vectors");
        assert!(matches!(hq.fusion, FusionStrategy::RRF { k: 60 }));
    } else {
        panic!("Expected HybridQuery");
    }
}

#[test]
fn test_parse_fusion_strategies() {
    // RERANK
    let query =
        parse("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION RERANK LIMIT 10").unwrap();
    if let QueryExpr::Hybrid(hq) = query {
        assert!(matches!(hq.fusion, FusionStrategy::Rerank { .. }));
    }

    // RRF
    let query = parse("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION RRF(30) LIMIT 10")
        .unwrap();
    if let QueryExpr::Hybrid(hq) = query {
        assert!(matches!(hq.fusion, FusionStrategy::RRF { k: 30 }));
    }

    // INTERSECTION
    let query =
        parse("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION INTERSECTION LIMIT 10")
            .unwrap();
    if let QueryExpr::Hybrid(hq) = query {
        assert!(matches!(hq.fusion, FusionStrategy::Intersection));
    }

    // UNION
    let query =
        parse("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION UNION(0.3, 0.7) LIMIT 10")
            .unwrap();
    if let QueryExpr::Hybrid(hq) = query {
        if let FusionStrategy::Union {
            structured_weight,
            vector_weight,
        } = hq.fusion
        {
            assert!((structured_weight - 0.3).abs() < 0.01);
            assert!((vector_weight - 0.7).abs() < 0.01);
        } else {
            panic!("Expected Union fusion");
        }
    }
}

#[test]
fn test_parse_fusion_strategy_identifier_forms() {
    // The keyword tokens (RERANK/RRF/...) are covered above. These spellings
    // arrive as bare identifiers and route through the ident arm of
    // `parse_fusion_strategy`.
    let filter_then = parse(
        "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION FILTER_THEN_SEARCH LIMIT 10",
    )
    .unwrap();
    assert!(matches!(
        filter_then,
        QueryExpr::Hybrid(hq) if matches!(hq.fusion, FusionStrategy::FilterThenSearch)
    ));

    let search_then = parse(
        "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION SEARCH_THEN_FILTER LIMIT 10",
    )
    .unwrap();
    assert!(matches!(
        search_then,
        QueryExpr::Hybrid(hq) if matches!(hq.fusion, FusionStrategy::SearchThenFilter)
    ));

    // Identifier-spelled RERANK with an explicit weight.
    let rerank =
        parse("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION RERANK(0.25) LIMIT 10")
            .unwrap();
    assert!(matches!(
        rerank,
        QueryExpr::Hybrid(hq)
            if matches!(hq.fusion, FusionStrategy::Rerank { weight } if (weight - 0.25).abs() < 0.01)
    ));

    // Unknown identifier strategy is rejected.
    assert!(
        parse("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION NOPE LIMIT 10").is_err()
    );
}

// ========================================================================
// DML Tests: INSERT, UPDATE, DELETE
// ========================================================================

#[test]
fn test_parse_insert_single_row() {
    let query = parse("INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01')").unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.table, "hosts");
        assert_eq!(iq.columns, vec!["ip", "hostname"]);
        assert_eq!(iq.values.len(), 1);
        assert_eq!(iq.values[0].len(), 2);
        assert!(iq.returning.is_none());
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_multi_row() {
    let query = parse(
        "INSERT INTO hosts (ip, port) VALUES ('10.0.0.1', 22), ('10.0.0.2', 80), ('10.0.0.3', 443)",
    )
    .unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.table, "hosts");
        assert_eq!(iq.columns, vec!["ip", "port"]);
        assert_eq!(iq.values.len(), 3);
        assert_eq!(iq.values[0].len(), 2);
        assert_eq!(iq.values[1].len(), 2);
        assert_eq!(iq.values[2].len(), 2);
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_returning_star() {
    let query =
        parse("INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01') RETURNING *").unwrap();
    if let QueryExpr::Insert(iq) = query {
        let items = iq.returning.as_ref().expect("RETURNING parsed");
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0], crate::ast::ReturningItem::All));
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_returning_columns() {
    let query = parse(
        "INSERT INTO hosts (ip, hostname) VALUES ('10.0.0.1', 'web01') RETURNING ip, hostname",
    )
    .unwrap();
    if let QueryExpr::Insert(iq) = query {
        let items = iq.returning.as_ref().expect("RETURNING parsed");
        assert_eq!(items.len(), 2);
        match &items[0] {
            crate::ast::ReturningItem::Column(c) => assert_eq!(c, "ip"),
            other => panic!("expected column, got {other:?}"),
        }
        match &items[1] {
            crate::ast::ReturningItem::Column(c) => assert_eq!(c, "hostname"),
            other => panic!("expected column, got {other:?}"),
        }
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_bare_returning_errors() {
    let err = parse("INSERT INTO hosts (ip) VALUES ('10.0.0.1') RETURNING");
    assert!(err.is_err(), "bare RETURNING must require * or column list");
}

#[test]
fn test_parse_returning_expression_reports_not_yet_supported() {
    for sql in [
        "INSERT INTO hosts (id) VALUES (1) RETURNING id + 1",
        "UPDATE hosts SET id = 1 RETURNING UPPER(name)",
        "DELETE FROM hosts RETURNING name || '!'",
    ] {
        let err = parse(sql).expect_err(sql);
        assert!(
            err.to_string().contains("NOT_YET_SUPPORTED"),
            "{sql} got {err:?}"
        );
    }
}

#[test]
fn test_parse_update_returning_star() {
    let query = parse("UPDATE hosts SET hostname = 'x' WHERE ip = '10.0.0.1' RETURNING *").unwrap();
    if let QueryExpr::Update(uq) = query {
        let items = uq.returning.as_ref().expect("RETURNING parsed");
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0], crate::ast::ReturningItem::All));
    } else {
        panic!("Expected UpdateQuery");
    }
}

#[test]
fn test_parse_update_returning_columns() {
    let query =
        parse("UPDATE hosts SET hostname = 'x' WHERE id = 1 RETURNING id, hostname").unwrap();
    if let QueryExpr::Update(uq) = query {
        let items = uq.returning.as_ref().expect("RETURNING parsed");
        assert_eq!(items.len(), 2);
    } else {
        panic!("Expected UpdateQuery");
    }
}

#[test]
fn test_parse_delete_returning_star() {
    let query = parse("DELETE FROM hosts WHERE id = 1 RETURNING *").unwrap();
    if let QueryExpr::Delete(dq) = query {
        let items = dq.returning.as_ref().expect("RETURNING parsed");
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0], crate::ast::ReturningItem::All));
    } else {
        panic!("Expected DeleteQuery");
    }
}

#[test]
fn test_parse_delete_returning_columns() {
    let query = parse("DELETE FROM hosts WHERE id = 1 RETURNING id, hostname").unwrap();
    if let QueryExpr::Delete(dq) = query {
        let items = dq.returning.as_ref().expect("RETURNING parsed");
        assert_eq!(items.len(), 2);
    } else {
        panic!("Expected DeleteQuery");
    }
}

#[test]
fn test_parse_insert_mixed_types() {
    let query =
        parse("INSERT INTO metrics (name, value, active) VALUES ('cpu', 3.14, true)").unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.values[0].len(), 3);
        assert!(matches!(
            iq.values[0][0],
            reddb_types::types::Value::Text(_)
        ));
        assert!(matches!(
            iq.values[0][1],
            reddb_types::types::Value::Float(_)
        ));
        assert!(matches!(
            iq.values[0][2],
            reddb_types::types::Value::Boolean(true)
        ));
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_with_password_literal_constructor() {
    let query =
        parse("INSERT INTO accounts (username, pw) VALUES ('alice', PASSWORD('MyP@ss123'))")
            .unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(
            iq.values[0][1],
            reddb_types::types::Value::Password("@@plain@@MyP@ss123".to_string())
        );
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_with_secret_literal_constructor() {
    let query =
        parse("INSERT INTO creds (name, token) VALUES ('stripe', SECRET('sk_live_abc'))").unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(
            iq.values[0][1],
            reddb_types::types::Value::Secret(b"@@plain@@sk_live_abc".to_vec())
        );
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn quoted_gateway_providers_preserve_identity_in_ai_clauses() {
    let QueryExpr::Insert(insert) = parse(
        "INSERT INTO docs (body) VALUES ('hello') WITH AUTO EMBED (body) USING 'red-router' MODEL 'Provider/Embedding'",
    ).expect("insert") else { panic!("expected insert") };
    let auto_embed = insert.auto_embed.expect("auto embed");
    assert_eq!(auto_embed.provider, "red-router");
    assert_eq!(auto_embed.model.as_deref(), Some("Provider/Embedding"));
    let QueryExpr::SearchCommand(crate::ast::SearchCommand::Similar { provider, .. }) =
        parse("SEARCH SIMILAR TEXT 'hello' COLLECTION docs USING 'openai-compat'").expect("search")
    else {
        panic!("expected similar search")
    };
    assert_eq!(provider.as_deref(), Some("openai-compat"));
}

#[test]
fn test_parse_dml_extended_literals_auto_embed_and_ask_forms() {
    use crate::ast::{Expr, ReturningItem};
    use reddb_types::types::Value;

    let query = parse(
        "INSERT INTO docs (id, body) VALUES (1, 'hello') WITH AUTO EMBED (body) USING ollama MODEL 'nomic-embed-text'",
    )
    .unwrap();
    let QueryExpr::Insert(insert) = query else {
        panic!("Expected InsertQuery");
    };
    let auto_embed = insert.auto_embed.expect("auto embed config");
    assert_eq!(auto_embed.fields, vec!["body"]);
    assert_eq!(auto_embed.provider, "ollama");
    assert_eq!(auto_embed.model.as_deref(), Some("nomic-embed-text"));

    let query = parse("INSERT INTO docs (body) VALUES ('hello') WITH AUTO EMBED (body)").unwrap();
    let QueryExpr::Insert(insert) = query else {
        panic!("Expected InsertQuery");
    };
    let auto_embed = insert.auto_embed.expect("auto embed config");
    // No `USING` → empty provider; runtime resolves via the embeddings task
    // pointer (ADR-0068 §5) rather than a hardcoded default.
    assert_eq!(auto_embed.provider, "");
    assert_eq!(auto_embed.model, None);

    let query = parse(
        "INSERT INTO payloads (tags, body) VALUES (['a', true, null], {'kind' = 'event', count: 2})",
    )
    .unwrap();
    let QueryExpr::Insert(insert) = query else {
        panic!("Expected InsertQuery");
    };
    // Array literals parse losslessly into `Value::Array` (issue #1708); object
    // literals `{...}` remain `Value::Json`.
    assert!(matches!(insert.values[0][0], Value::Array(_)));
    assert!(matches!(insert.values[0][1], Value::Json(_)));

    let query =
        parse("INSERT INTO cache (key) VALUES ('k') WITH EXPIRES AT '1735689600000'").unwrap();
    let QueryExpr::Insert(insert) = query else {
        panic!("Expected InsertQuery");
    };
    assert_eq!(insert.expires_at_ms, Some(1_735_689_600_000));

    let query = parse(
        "INSERT INTO events (name) VALUES ('login') WITH TTL 42 WITH METADATA (empty = [], mixed = ['a', true, null, 3, 1.5], nested = {kind: 'event', attrs: {ok: true}}, raw = {\"x\":1})",
    )
    .unwrap();
    let QueryExpr::Insert(insert) = query else {
        panic!("Expected InsertQuery");
    };
    assert_eq!(insert.ttl_ms, Some(42_000));
    assert_eq!(insert.with_metadata.len(), 4);
    // Array-valued metadata (`empty`, `mixed`) parses losslessly into
    // `Value::Array` (issue #1708); object-valued metadata (`nested`, `raw`)
    // stays `Value::Json`.
    assert!(insert
        .with_metadata
        .iter()
        .all(|(_, value)| matches!(value, Value::Json(_) | Value::Array(_))));

    let query =
        parse("UPDATE counters SET value = value + 1 WHERE id = 7 LIMIT 50 RETURNING id").unwrap();
    let QueryExpr::Update(update) = query else {
        panic!("Expected UpdateQuery");
    };
    assert_eq!(update.limit, Some(50));
    assert_eq!(update.assignment_exprs.len(), 1);
    assert!(update.assignments.is_empty());
    assert!(matches!(
        update.returning.as_deref(),
        Some([ReturningItem::Column(col)]) if col == "id"
    ));
    assert!(matches!(
        update.assignment_exprs[0].1,
        Expr::BinaryOp { .. } | Expr::FunctionCall { .. }
    ));

    let query =
        parse("ASK 'why did login fail?' USING openai MODEL 'gpt-4.1-mini' DEPTH 3 LIMIT 25 MIN_SCORE 0.7 COLLECTION events")
            .unwrap();
    assert!(matches!(
        query,
        QueryExpr::Ask(ask)
            if ask.question == "why did login fail?"
                && ask.provider.as_deref() == Some("openai")
                && ask.model.as_deref() == Some("gpt-4.1-mini")
                && ask.depth == Some(3)
                && ask.limit == Some(25)
                && ask.min_score == Some(0.7)
                && ask.collection.as_deref() == Some("events")
                && ask.temperature.is_none()
                && ask.seed.is_none()
    ));

    // Issue #400: TEMPERATURE / SEED per-query overrides.
    let query = parse("ASK 'q' TEMPERATURE 0.7 SEED 42").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert_eq!(ask.temperature, Some(0.7_f32));
    assert_eq!(ask.seed, Some(42_u64));

    // Order-independent with the other clauses.
    let query = parse("ASK 'q' SEED 7 USING openai TEMPERATURE 0").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert_eq!(ask.provider.as_deref(), Some("openai"));
    assert_eq!(ask.temperature, Some(0.0_f32));
    assert_eq!(ask.seed, Some(7_u64));

    let query = parse("ASK 'q' USING 'groq,openai'").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert_eq!(ask.provider.as_deref(), Some("groq,openai"));

    let query = parse("ASK $1 USING openai LIMIT 1").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert_eq!(ask.question_param, Some(0));
    assert!(ask.question.is_empty());
    assert_eq!(ask.provider.as_deref(), Some("openai"));

    // Issue #395: strict citation validation is on by default and can
    // be disabled per ASK.
    let query = parse("ASK 'q' STRICT OFF").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert!(!ask.strict);

    let query = parse("ASK 'q' STRICT ON").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert!(ask.strict);

    let query = parse("ASK 'q' STREAM").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert!(ask.stream);
    assert!(!ask.explain);

    let query = parse("ASK 'q' CACHE TTL '5m'").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert!(matches!(
        ask.cache,
        crate::ast::AskCacheClause::CacheTtl(ref ttl) if ttl == "5m"
    ));

    let query = parse("ASK 'q' NOCACHE").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert!(matches!(ask.cache, crate::ast::AskCacheClause::NoCache));

    // Clean break (ADR 0068, #1751): `PLAN` returns the typed plan without
    // executing; `AS RQL` and `EXECUTE` were removed with didactic errors.
    let query = parse("ASK 'who owns passport FDD-12313?' PLAN").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert!(ask.plan_only);
    assert!(!ask.explain);

    let err = parse("ASK 'who owns passport FDD-12313?' AS RQL").unwrap_err();
    assert!(
        err.to_string().contains("AS RQL was removed") && err.to_string().contains("PLAN"),
        "AS RQL must reject with a didactic error naming PLAN, got: {err}"
    );
    let err = parse("ASK 'list travelers' EXECUTE").unwrap_err();
    assert!(
        err.to_string().contains("EXECUTE was removed") && err.to_string().contains("PLAN"),
        "EXECUTE must reject with a didactic error naming PLAN, got: {err}"
    );

    let query = parse("EXPLAIN ASK 'q' USING openai LIMIT 3 MIN_SCORE 0.7 DEPTH 2").unwrap();
    let QueryExpr::Ask(ask) = query else {
        panic!("Expected AskQuery");
    };
    assert!(ask.explain);
    assert_eq!(ask.provider.as_deref(), Some("openai"));
    assert_eq!(ask.limit, Some(3));
    assert_eq!(ask.min_score, Some(0.7_f32));
    assert_eq!(ask.depth, Some(2));

    for sql in [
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
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn test_parse_dml_literal_value_array_and_object_branches() {
    use reddb_types::types::Value;

    // Array literals parse losslessly into `Value::Array` (issue #1708): the
    // parser preserves element identity instead of guessing a vector-vs-JSON
    // shape, so `[1, 2.5]` keeps its `Integer`/`Float` mix.
    let mut parser = Parser::new("[1, 2.5]").unwrap();
    let value = parser.parse_literal_value().unwrap();
    assert!(
        matches!(value, Value::Array(items) if items == vec![Value::Integer(1), Value::Float(2.5)])
    );

    let mut parser = Parser::new("[]").unwrap();
    let value = parser.parse_literal_value().unwrap();
    assert!(matches!(value, Value::Array(items) if items.is_empty()));

    // Non-JSON-encodable elements (e.g. a `PASSWORD(...)` constructor) are
    // preserved verbatim rather than being flattened to JSON `null`.
    let mut parser = Parser::new("[PASSWORD('pw')]").unwrap();
    let value = parser.parse_literal_value().unwrap();
    assert!(
        matches!(value, Value::Array(items) if matches!(items.as_slice(), [Value::Password(_)]))
    );

    let mut parser = Parser::new(
        "{'quoted': 'text', ident = 1, type: true, nested: {ok: false}, raw: {\"x\":1}, secret: SECRET('s')}",
    )
    .unwrap();
    let value = parser.parse_literal_value().unwrap();
    let Value::Json(bytes) = value else {
        panic!("Expected Value::Json");
    };
    let parsed: reddb_types::json::Value = reddb_types::json::from_slice(&bytes).unwrap();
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
fn test_parse_update_with_where() {
    let query = parse("UPDATE hosts SET hostname = 'new-name' WHERE ip = '10.0.0.1'").unwrap();
    if let QueryExpr::Update(uq) = query {
        assert_eq!(uq.table, "hosts");
        assert_eq!(uq.target, crate::ast::UpdateTarget::Rows);
        assert_eq!(uq.assignments.len(), 1);
        assert_eq!(uq.assignments[0].0, "hostname");
        assert!(uq.filter.is_some());
    } else {
        panic!("Expected UpdateQuery");
    }
}

#[test]
fn test_parse_update_graph_markers_stay_others_removed() {
    // NODES/EDGES survive as parse-time markers; the document/row/KV markers
    // were removed (ADR 0067, #1711) and reject with a didactic error.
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
        let query = parse(sql).unwrap();
        let QueryExpr::Update(update) = query else {
            panic!("Expected UpdateQuery");
        };
        assert_eq!(update.target, expected, "{sql}");
    }

    for marker in ["DOCUMENTS", "ROWS", "KV"] {
        let sql = format!("UPDATE docs {marker} SET status = 'published'");
        let err = parse(&sql).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains(marker), "{msg}");
        assert!(msg.contains("has been removed"), "{msg}");
    }
}

#[test]
fn test_parse_update_dotted_path_target_round_trips_unmarked() {
    // Dotted SET targets parse for the unmarked form and render back unmarked
    // (ADR 0067, #1711); the analyzer, not the parser, gates them by model.
    let sql = "UPDATE docs SET profile.address.city = 'Lisbon' WHERE name = 'ada'";
    let query = parse(sql).unwrap();
    let QueryExpr::Update(update) = &query else {
        panic!("Expected UpdateQuery");
    };

    assert_eq!(update.target, crate::ast::UpdateTarget::Rows);
    assert_eq!(update.assignment_exprs[0].0, "profile.address.city");
    assert_eq!(update.assignments[0].0, "profile.address.city");
    assert_eq!(crate::renderer::render(&query), sql);
}

#[test]
fn explain_insert_round_trips_as_plan_only_wrapper() {
    let sql = "EXPLAIN INSERT INTO audit (id, note) VALUES (1, 'planned')";
    let query = parse(sql).unwrap();
    let QueryExpr::Explain(explain) = &query else {
        panic!("Expected Explain wrapper");
    };
    assert!(matches!(explain.inner.as_ref(), QueryExpr::Insert(_)));
    assert_eq!(crate::renderer::render(&query), sql);
}

#[test]
fn explain_update_round_trips_as_plan_only_wrapper() {
    let sql = "EXPLAIN UPDATE audit SET note = 'planned' WHERE id = 1";
    let query = parse(sql).unwrap();
    let QueryExpr::Explain(explain) = &query else {
        panic!("Expected Explain wrapper");
    };
    assert!(matches!(explain.inner.as_ref(), QueryExpr::Update(_)));
    assert_eq!(crate::renderer::render(&query), sql);
}

#[test]
fn explain_delete_round_trips_as_plan_only_wrapper() {
    let sql = "EXPLAIN DELETE FROM audit WHERE id = 1";
    let query = parse(sql).unwrap();
    let QueryExpr::Explain(explain) = &query else {
        panic!("Expected Explain wrapper");
    };
    assert!(matches!(explain.inner.as_ref(), QueryExpr::Delete(_)));
    assert_eq!(crate::renderer::render(&query), sql);
}

#[test]
fn test_parse_update_from_any_remains_rejected() {
    let err = parse("UPDATE FROM ANY SET status = 'bad'").unwrap_err();
    assert!(err.to_string().contains("expected: identifier"));
}

#[test]
fn test_parse_update_no_where() {
    let query = parse("UPDATE hosts SET status = 'inactive'").unwrap();
    if let QueryExpr::Update(uq) = query {
        assert_eq!(uq.table, "hosts");
        assert_eq!(uq.assignments.len(), 1);
        assert!(uq.filter.is_none());
    } else {
        panic!("Expected UpdateQuery");
    }
}

#[test]
fn test_parse_update_multiple_assignments() {
    let query =
        parse("UPDATE hosts SET hostname = 'web01', port = 8080, active = true WHERE id = 1")
            .unwrap();
    if let QueryExpr::Update(uq) = query {
        assert_eq!(uq.assignments.len(), 3);
        assert_eq!(uq.assignments[0].0, "hostname");
        assert_eq!(uq.assignments[1].0, "port");
        assert_eq!(uq.assignments[2].0, "active");
        assert!(uq.filter.is_some());
    } else {
        panic!("Expected UpdateQuery");
    }
}

#[test]
fn test_parse_delete_with_where() {
    let query = parse("DELETE FROM hosts WHERE status = 'inactive'").unwrap();
    if let QueryExpr::Delete(dq) = query {
        assert_eq!(dq.table, "hosts");
        assert!(dq.filter.is_some());
    } else {
        panic!("Expected DeleteQuery");
    }
}

#[test]
fn test_parse_delete_no_where() {
    let query = parse("DELETE FROM hosts").unwrap();
    if let QueryExpr::Delete(dq) = query {
        assert_eq!(dq.table, "hosts");
        assert!(dq.filter.is_none());
    } else {
        panic!("Expected DeleteQuery");
    }
}

#[test]
fn test_parse_set_secret() {
    let query = parse("SET SECRET mycompany.stripe.key = 'sk_live'").unwrap();
    if let QueryExpr::SetSecret { key, value } = query {
        assert_eq!(key, "mycompany.stripe.key");
        assert_eq!(value, reddb_types::types::Value::Text("sk_live".into()));
    } else {
        panic!("Expected SetSecret");
    }
}

#[test]
fn test_parse_delete_secret() {
    let query = parse("DELETE SECRET mycompany.stripe.key").unwrap();
    if let QueryExpr::DeleteSecret { key } = query {
        assert_eq!(key, "mycompany.stripe.key");
    } else {
        panic!("Expected DeleteSecret");
    }
}

#[test]
fn test_parse_show_secret_prefix() {
    let query = parse("SHOW SECRET mycompany.stripe").unwrap();
    if let QueryExpr::ShowSecrets { prefix } = query {
        assert_eq!(prefix.as_deref(), Some("mycompany.stripe"));
    } else {
        panic!("Expected ShowSecrets");
    }
}

#[test]
fn test_parse_show_secrets_all() {
    let query = parse("SHOW SECRETS").unwrap();
    if let QueryExpr::ShowSecrets { prefix } = query {
        assert!(prefix.is_none());
    } else {
        panic!("Expected ShowSecrets");
    }
}

#[test]
fn test_parse_show_collections_desugars_to_red_collections_select() {
    let query = parse("SHOW COLLECTIONS").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.collections");
        assert!(tq.columns.is_empty());
        assert!(tq.select_items.is_empty());
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                value: reddb_types::types::Value::Boolean(false),
            }) if column == "internal"
        ));
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_collections_including_internal_desugars_without_filter() {
    let query = parse("SHOW COLLECTIONS INCLUDING INTERNAL").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.collections");
        assert!(tq.columns.is_empty());
        assert!(tq.select_items.is_empty());
        assert!(tq.filter.is_none());
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_collections_where_desugars_with_filter() {
    let query = parse("SHOW COLLECTIONS WHERE model = 'table'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.collections");
        assert!(matches!(
            tq.filter,
            Some(Filter::And(ref left, ref right))
                if matches!(
                    left.as_ref(),
                    Filter::Compare {
                        field: FieldRef::TableColumn { column, .. },
                        op: CompareOp::Eq,
                        value: reddb_types::types::Value::Text(value),
                    } if column == "model" && value.as_ref() == "table"
                ) && matches!(
                    right.as_ref(),
                    Filter::Compare {
                        field: FieldRef::TableColumn { column, .. },
                        op: CompareOp::Eq,
                        value: reddb_types::types::Value::Boolean(false),
                    } if column == "internal"
                )
        ));
    } else {
        panic!("Expected Table");
    }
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
        let query = parse(input).unwrap();
        if let QueryExpr::Table(tq) = query {
            assert_eq!(tq.table, "red.collections");
            assert!(tq.columns.is_empty());
            assert!(tq.select_items.is_empty());
            assert!(matches!(
                tq.filter,
                Some(Filter::Compare {
                    field: FieldRef::TableColumn { ref column, .. },
                    op: CompareOp::Eq,
                    value: reddb_types::types::Value::Text(ref value),
                }) if column == "model" && value.as_ref() == model
            ));
        } else {
            panic!("Expected Table for {input}");
        }
    }
    for (input, model, profile) in [
        ("SHOW KV", "kv", "standard"),
        ("SHOW KVS", "kv", "standard"),
        ("SHOW CONFIGS", "kv", "config"),
        ("SHOW VAULTS", "kv", "vault"),
    ] {
        let query = parse(input).unwrap();
        if let QueryExpr::Table(tq) = query {
            assert_eq!(tq.table, "red.collections");
            assert!(matches!(
                tq.filter,
                Some(Filter::And(ref left, ref right))
                    if matches!(
                        left.as_ref(),
                        Filter::Compare {
                            field: FieldRef::TableColumn { ref column, .. },
                            op: CompareOp::Eq,
                            value: reddb_types::types::Value::Text(ref value),
                        } if column == "model" && value.as_ref() == model
                    ) && matches!(
                        right.as_ref(),
                        Filter::Compare {
                            field: FieldRef::TableColumn { ref column, .. },
                            op: CompareOp::Eq,
                            value: reddb_types::types::Value::Text(ref value),
                        } if column == "profile" && value.as_ref() == profile
                    )
            ));
        } else {
            panic!("Expected Table for {input}");
        }
    }
}

#[test]
fn test_parse_show_queues_desugars_to_red_queues_select() {
    // Issue #535 — `SHOW QUEUES` repoints from filtered
    // `red.collections` to the queue-shaped `red.queues` virtual
    // table. By default, internal queues (DLQ targets, auto-event
    // queues) are hidden via the `internal = false` filter.
    let query = parse("SHOW QUEUES").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.queues");
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                value: reddb_types::types::Value::Boolean(false),
            }) if column == "internal"
        ));
    } else {
        panic!("Expected Table for SHOW QUEUES");
    }
}

#[test]
fn test_parse_show_queues_including_internal_omits_internal_filter() {
    // Issue #535 — `INCLUDING INTERNAL` opt-in surfaces internal
    // queues (e.g. DLQ targets declared via `WITH DLQ`) in the
    // result set, mirroring the `SHOW COLLECTIONS INCLUDING
    // INTERNAL` contract.
    let query = parse("SHOW QUEUES INCLUDING INTERNAL").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.queues");
        assert!(
            tq.filter.is_none(),
            "INCLUDING INTERNAL must not add an internal filter, got: {:?}",
            tq.filter
        );
    } else {
        panic!("Expected Table for SHOW QUEUES INCLUDING INTERNAL");
    }
}

#[test]
fn test_parse_show_branches_and_tags_desugar_to_vcs_virtual_tables() {
    let branches = parse("SHOW BRANCHES").unwrap();
    if let QueryExpr::Table(tq) = branches {
        assert_eq!(tq.table, "red.branches");
    } else {
        panic!("Expected Table for SHOW BRANCHES");
    }

    let tags = parse("SHOW TAGS").unwrap();
    if let QueryExpr::Table(tq) = tags {
        assert_eq!(tq.table, "red.tags");
    } else {
        panic!("Expected Table for SHOW TAGS");
    }
}

#[test]
fn test_parse_show_schema_desugars_to_red_columns_select() {
    let query = parse("SHOW SCHEMA users").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.columns");
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                value: reddb_types::types::Value::Text(ref value),
            }) if column == "collection" && value.as_ref() == "users"
        ));
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_describe_desugars_to_red_describe_select() {
    for input in ["DESCRIBE users", "DESC users"] {
        let query = parse(input).unwrap();
        if let QueryExpr::Table(tq) = query {
            assert_eq!(tq.table, "red.describe");
            assert!(matches!(
                tq.filter,
                Some(Filter::Compare {
                    field: FieldRef::TableColumn { ref column, .. },
                    op: CompareOp::Eq,
                    value: reddb_types::types::Value::Text(ref value),
                }) if column == "collection" && value.as_ref() == "users"
            ));
        } else {
            panic!("Expected Table for {input}");
        }
    }
}

#[test]
fn test_parse_show_create_table_desugars_to_red_show_create_select() {
    let query = parse("SHOW CREATE TABLE users").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.show_create");
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                value: reddb_types::types::Value::Text(ref value),
            }) if column == "collection" && value.as_ref() == "users"
        ));
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_indices_desugars_to_red_indices_select() {
    for sql in ["SHOW INDICES", "SHOW INDEXES"] {
        let query = parse(sql).unwrap();
        if let QueryExpr::Table(tq) = query {
            assert_eq!(tq.table, "red.show_indexes");
            assert!(tq.columns.is_empty());
            assert!(tq.select_items.is_empty());
            assert!(tq.filter.is_none());
        } else {
            panic!("Expected Table");
        }
    }
}

#[test]
fn test_parse_show_indices_on_desugars_with_collection_filter() {
    for sql in ["SHOW INDICES ON users", "SHOW INDEXES ON users"] {
        let query = parse(sql).unwrap();
        if let QueryExpr::Table(tq) = query {
            assert_eq!(tq.table, "red.show_indexes");
            assert!(matches!(
                tq.filter,
                Some(Filter::Compare {
                    field: FieldRef::TableColumn { ref column, .. },
                    op: CompareOp::Eq,
                    value: reddb_types::types::Value::Text(ref value),
                }) if column == "table" && value.as_ref() == "users"
            ));
        } else {
            panic!("Expected Table");
        }
    }
}

#[test]
fn test_parse_show_policies_desugars_to_red_policies_select() {
    let query = parse("SHOW POLICIES").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.policies");
        assert!(tq.columns.is_empty());
        assert!(tq.select_items.is_empty());
        assert!(tq.filter.is_none());
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_policies_on_desugars_with_collection_filter() {
    let query = parse("SHOW POLICIES ON users").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.policies");
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                value: reddb_types::types::Value::Text(ref value),
            }) if column == "collection" && value.as_ref() == "users"
        ));
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_stats_desugars_to_red_stats_select() {
    let query = parse("SHOW STATS").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.stats");
        assert!(tq.columns.is_empty());
        assert!(tq.select_items.is_empty());
        assert!(tq.filter.is_none());
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_stats_name_desugars_with_collection_filter() {
    let query = parse("SHOW STATS users").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.stats");
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                value: reddb_types::types::Value::Text(ref value),
            }) if column == "collection" && value.as_ref() == "users"
        ));
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_stats_for_name_desugars_with_collection_filter() {
    let query = parse("SHOW STATS FOR users").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.stats");
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                value: reddb_types::types::Value::Text(ref value),
            }) if column == "collection" && value.as_ref() == "users"
        ));
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_events_status_desugars_to_red_subscriptions_select() {
    let query = parse("EVENTS STATUS").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.subscriptions");
        assert!(tq.columns.is_empty());
        assert!(tq.select_items.is_empty());
        assert!(tq.filter.is_none());
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_events_status_name_desugars_with_collection_filter() {
    let query = parse("EVENTS STATUS users").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "red.subscriptions");
        assert!(matches!(
            tq.filter,
            Some(Filter::Compare {
                field: FieldRef::TableColumn { ref column, .. },
                op: CompareOp::Eq,
                value: reddb_types::types::Value::Text(ref value),
            }) if column == "collection" && value.as_ref() == "users"
        ));
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_sample_desugars_to_limited_select() {
    let query = parse("SHOW SAMPLE users").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "users");
        assert!(tq.columns.is_empty());
        assert!(tq.select_items.is_empty());
        assert_eq!(tq.limit, Some(10));
        assert!(tq.filter.is_none());
        assert!(tq.order_by.is_empty());
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_sample_accepts_explicit_limit() {
    let query = parse("SHOW SAMPLE users LIMIT 5").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "users");
        assert_eq!(tq.limit, Some(5));
    } else {
        panic!("Expected Table");
    }
}

#[test]
fn test_parse_show_sample_rejects_where_and_order_by() {
    assert!(parse("SHOW SAMPLE users WHERE active = true").is_err());
    assert!(parse("SHOW SAMPLE users ORDER BY id").is_err());
}

#[test]
fn test_parse_zrank_desugars_to_rank_of() {
    let query = parse("ZRANK top_players 42").unwrap();
    match query {
        QueryExpr::RankOf(rank) => {
            assert_eq!(rank.ranking, "top_players");
            assert_eq!(rank.entity_id, 42);
        }
        other => panic!("Expected RankOf, got {other:?}"),
    }
}

#[test]
fn test_parse_zrange_withscores_desugars_to_rank_range() {
    let query = parse("ZRANGE top_players 1 3 WITHSCORES").unwrap();
    match query {
        QueryExpr::RankRange(range) => {
            assert_eq!(range.ranking, "top_players");
            assert_eq!(range.lo, 2);
            assert_eq!(range.hi, 4);
        }
        other => panic!("Expected RankRange, got {other:?}"),
    }
}

#[test]
fn test_parse_canonical_rank_reads() {
    match parse("RANK OF 7 IN top_players").unwrap() {
        QueryExpr::RankOf(rank) => {
            assert_eq!(rank.ranking, "top_players");
            assert_eq!(rank.entity_id, 7);
        }
        other => panic!("Expected RankOf, got {other:?}"),
    }
    match parse("RANK RANGE 2 TO 4 IN top_players").unwrap() {
        QueryExpr::RankRange(range) => {
            assert_eq!(range.ranking, "top_players");
            assert_eq!(range.lo, 2);
            assert_eq!(range.hi, 4);
        }
        other => panic!("Expected RankRange, got {other:?}"),
    }
}

#[test]
fn test_parse_dollar_secret_reference_projection() {
    let query = parse("SELECT $secret.mycompany.stripe.key AS secret_value FROM tokens").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "tokens");
        assert_eq!(tq.columns.len(), 1);
        match &tq.columns[0] {
            Projection::Function(name, args) => {
                assert_eq!(name, "__SECRET_REF:secret_value");
                assert_eq!(args.len(), 1);
            }
            other => panic!("Expected secret projection function, got {other:?}"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_dollar_secret_reference_filter() {
    let query = parse("SELECT id FROM tokens WHERE token = $red.secret.tokens.active").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "tokens");
        assert!(
            matches!(tq.filter, Some(Filter::CompareExpr { .. })),
            "secret reference RHS must parse as CompareExpr"
        );
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_dollar_config_reference_projection() {
    let query = parse("SELECT $red.config.ai.provider AS provider FROM tokens").unwrap();
    if let QueryExpr::Table(tq) = query {
        match &tq.columns[0] {
            Projection::Function(name, args) => {
                assert_eq!(name, "CONFIG:provider");
                assert_eq!(args.len(), 1);
            }
            other => panic!("Expected config projection function, got {other:?}"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

// ========================================================================
// DDL Tests: CREATE TABLE, DROP TABLE, ALTER TABLE
// ========================================================================

#[test]
fn test_parse_create_table_simple() {
    let query = parse("CREATE TABLE hosts (ip TEXT, hostname TEXT, port INTEGER)").unwrap();
    if let QueryExpr::CreateTable(ct) = query {
        assert_eq!(
            ct.collection_model,
            reddb_types::catalog::CollectionModel::TABLE
        );
        assert_eq!(ct.name, "hosts");
        assert_eq!(ct.columns.len(), 3);
        assert!(!ct.if_not_exists);
        assert_eq!(ct.default_ttl_ms, None);
        assert_eq!(ct.columns[0].name, "ip");
        assert_eq!(ct.columns[0].data_type, "TEXT");
        assert_eq!(ct.columns[1].name, "hostname");
        assert_eq!(ct.columns[2].name, "port");
        assert_eq!(ct.columns[2].data_type, "INTEGER");
    } else {
        panic!("Expected CreateTableQuery");
    }
}

#[test]
fn test_parse_create_keyed_models() {
    use reddb_types::catalog::CollectionModel;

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
        match parse(sql).unwrap() {
            QueryExpr::CreateTable(query) => {
                assert_eq!(query.name, name);
                assert_eq!(query.collection_model, model);
                assert_eq!(query.if_not_exists, if_not_exists);
                assert!(query.columns.is_empty());
            }
            other => panic!("unexpected parse result for {sql}: {other:?}"),
        }
    }
}

#[test]
fn test_parse_create_vault_with_own_master_key() {
    match parse("CREATE VAULT secrets WITH OWN MASTER KEY").unwrap() {
        QueryExpr::CreateTable(query) => {
            assert_eq!(query.name, "secrets");
            assert_eq!(
                query.collection_model,
                reddb_types::catalog::CollectionModel::VAULT
            );
            assert!(query.vault_own_master_key);
        }
        other => panic!("unexpected parse result: {other:?}"),
    }
}

#[test]
fn test_parse_create_table_full() {
    let query = parse(
        "CREATE TABLE IF NOT EXISTS users (\
         id INTEGER PRIMARY KEY, \
         email TEXT NOT NULL UNIQUE, \
         name TEXT DEFAULT = 'unknown', \
         bio TEXT COMPRESS:3\
         )",
    )
    .unwrap();
    if let QueryExpr::CreateTable(ct) = query {
        assert_eq!(ct.name, "users");
        assert!(ct.if_not_exists);
        assert_eq!(ct.default_ttl_ms, None);
        assert_eq!(ct.columns.len(), 4);

        // id column
        assert_eq!(ct.columns[0].name, "id");
        assert_eq!(ct.columns[0].data_type, "INTEGER");
        assert!(ct.columns[0].primary_key);

        // email column
        assert_eq!(ct.columns[1].name, "email");
        assert_eq!(ct.columns[1].data_type, "TEXT");
        assert!(ct.columns[1].not_null);
        assert!(ct.columns[1].unique);

        // name column
        assert_eq!(ct.columns[2].name, "name");
        assert_eq!(ct.columns[2].default, Some("unknown".to_string()));

        // bio column
        assert_eq!(ct.columns[3].name, "bio");
        assert_eq!(ct.columns[3].compress, Some(3));
    } else {
        panic!("Expected CreateTableQuery");
    }
}

#[test]
fn test_parse_create_table_with_enum() {
    let query =
        parse("CREATE TABLE statuses (status ENUM('active','inactive','pending'))").unwrap();
    if let QueryExpr::CreateTable(ct) = query {
        assert_eq!(
            ct.columns[0].data_type,
            "ENUM('active','inactive','pending')"
        );
        assert_eq!(ct.default_ttl_ms, None);
    } else {
        panic!("Expected CreateTableQuery");
    }
}

#[test]
fn test_parse_create_table_with_ttl_clause() {
    let query = parse("CREATE TABLE sessions (token TEXT, user_id TEXT) WITH TTL 60s").unwrap();
    if let QueryExpr::CreateTable(ct) = query {
        assert_eq!(ct.name, "sessions");
        assert_eq!(ct.default_ttl_ms, Some(60_000));
        assert_eq!(ct.columns.len(), 2);
    } else {
        panic!("Expected CreateTableQuery");
    }
}

#[test]
fn test_parse_create_table_with_events_default_queue() {
    let query = parse("CREATE TABLE users (id INT) WITH EVENTS").unwrap();
    let QueryExpr::CreateTable(ct) = query else {
        panic!("Expected CreateTableQuery");
    };
    assert_eq!(ct.subscriptions.len(), 1);
    let subscription = &ct.subscriptions[0];
    assert_eq!(subscription.source, "users");
    assert_eq!(subscription.target_queue, "users_events");
    assert!(subscription.ops_filter.is_empty());
    assert!(subscription.redact_fields.is_empty());
    assert_eq!(subscription.where_filter, None);
    assert!(subscription.enabled);
}

#[test]
fn test_parse_create_table_with_events_options() {
    let query = parse(
        "CREATE TABLE users (id INT, email TEXT, phone TEXT, status TEXT) WITH EVENTS (INSERT, UPDATE) TO audit_log REDACT (email, phone) WHERE status = 'active'",
    )
    .unwrap();
    let QueryExpr::CreateTable(ct) = query else {
        panic!("Expected CreateTableQuery");
    };
    let subscription = &ct.subscriptions[0];
    assert_eq!(subscription.target_queue, "audit_log");
    assert_eq!(
        subscription.ops_filter,
        vec![SubscriptionOperation::Insert, SubscriptionOperation::Update]
    );
    assert_eq!(subscription.redact_fields, vec!["email", "phone"]);
    assert_eq!(
        subscription.where_filter.as_deref(),
        Some("status = 'active'")
    );
}

/// The text of a condition is stored as it was written, up to the next clause.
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
            let subscription = match parse(&sql).expect(&sql) {
                QueryExpr::CreateTable(table) => table.subscriptions[0].clone(),
                QueryExpr::AlterTable(table) => match &table.operations[0] {
                    crate::ast::AlterOperation::EnableEvents(subscription) => subscription.clone(),
                    other => panic!("{other:?}"),
                },
                other => panic!("{other:?}"),
            };
            assert_eq!(subscription.target_queue, "q", "{sql}");
            assert_eq!(subscription.where_filter.as_deref(), Some(filter), "{sql}");
            assert_eq!(
                subscription.all_tenants,
                clauses.contains("TENANTS"),
                "{sql}"
            );
            assert_eq!(
                subscription.redact_fields.len(),
                clauses.contains("REDACT") as usize
            );
            crate::parser::parse_event_filter(filter).expect(filter);
        }
    }
    let QueryExpr::EventsBackfill(backfill) =
        parse("EVENTS BACKFILL t WHERE a = 'it''s' AND b IN (1, 2) TO q").unwrap()
    else {
        panic!("not a backfill")
    };
    assert_eq!(
        backfill.where_filter.as_deref(),
        Some("a = 'it''s' AND b IN (1, 2)")
    );
}

#[test]
fn test_parse_events_backfill() {
    let query = parse("EVENTS BACKFILL users WHERE status = 'active' TO audit LIMIT 10").unwrap();
    let QueryExpr::EventsBackfill(backfill) = query else {
        panic!("Expected EventsBackfill");
    };
    assert_eq!(backfill.collection, "users");
    assert_eq!(backfill.where_filter.as_deref(), Some("status = 'active'"));
    assert_eq!(backfill.target_queue, "audit");
    assert_eq!(backfill.limit, Some(10));
}

#[test]
fn test_parse_events_backfill_status_stub() {
    let query = parse("EVENTS BACKFILL STATUS users").unwrap();
    let QueryExpr::EventsBackfillStatus { collection } = query else {
        panic!("Expected EventsBackfillStatus");
    };
    assert_eq!(collection, "users");
}

#[test]
fn test_parse_create_graph_with_analytics_full_grammar() {
    use reddb_types::catalog::{AnalyticsOutput, CollectionModel};

    let query = parse(
        "CREATE GRAPH g WITH ANALYTICS (communities (using = louvain, resolution = 1.5), components, centrality (using = pagerank, max_iterations = 100))",
    )
    .unwrap();
    let QueryExpr::CreateTable(ct) = query else {
        panic!("Expected CreateTableQuery for CREATE GRAPH");
    };
    assert_eq!(ct.collection_model, CollectionModel::GRAPH);
    assert_eq!(ct.analytics_config.len(), 3);

    let communities = &ct.analytics_config[0];
    assert_eq!(communities.output, AnalyticsOutput::Communities);
    assert_eq!(communities.algorithm.as_deref(), Some("louvain"));
    assert_eq!(communities.resolution, Some(1.5));

    let components = &ct.analytics_config[1];
    assert_eq!(components.output, AnalyticsOutput::Components);
    assert_eq!(components.algorithm, None);
    assert_eq!(components.resolution, None);

    let centrality = &ct.analytics_config[2];
    assert_eq!(centrality.output, AnalyticsOutput::Centrality);
    assert_eq!(centrality.algorithm.as_deref(), Some("pagerank"));
    assert_eq!(centrality.max_iterations, Some(100));
}

#[test]
fn test_parse_create_graph_with_analytics_centrality_tolerance() {
    let query = parse(
        "CREATE GRAPH g WITH ANALYTICS (centrality (using = eigenvector, tolerance = 0.0001))",
    )
    .unwrap();
    let QueryExpr::CreateTable(ct) = query else {
        panic!("Expected CreateTableQuery");
    };
    assert_eq!(ct.analytics_config.len(), 1);
    let centrality = &ct.analytics_config[0];
    assert_eq!(centrality.algorithm.as_deref(), Some("eigenvector"));
    assert_eq!(centrality.tolerance, Some(0.0001));
}

#[test]
fn test_parse_create_graph_without_analytics_has_empty_config() {
    let query = parse("CREATE GRAPH g").unwrap();
    let QueryExpr::CreateTable(ct) = query else {
        panic!("Expected CreateTableQuery");
    };
    assert!(ct.analytics_config.is_empty());
}

#[test]
fn test_parse_create_graph_with_analytics_rejects_unknown_output() {
    let err = parse("CREATE GRAPH g WITH ANALYTICS (pagerank)").unwrap_err();
    assert!(
        err.to_string().contains("unknown analytics output"),
        "expected unknown-output error, got: {err}"
    );
}

#[test]
fn test_parse_create_graph_with_analytics_rejects_unknown_option() {
    let err = parse("CREATE GRAPH g WITH ANALYTICS (communities (damping = 0.85))").unwrap_err();
    assert!(
        err.to_string().contains("unknown analytics option"),
        "expected unknown-option error, got: {err}"
    );
}

#[test]
fn test_parse_create_graph_with_analytics_rejects_duplicate_output() {
    let err = parse("CREATE GRAPH g WITH ANALYTICS (components, components)").unwrap_err();
    assert!(
        err.to_string().contains("duplicate analytics output"),
        "expected duplicate-output error, got: {err}"
    );
}

#[test]
fn test_parse_alter_graph_add_analytics() {
    use crate::ast::AlterOperation;
    use reddb_types::catalog::AnalyticsOutput;

    let query = parse(
        "ALTER GRAPH g ADD ANALYTICS (communities (using = louvain, resolution = 1.5), centrality)",
    )
    .unwrap();
    let QueryExpr::AlterTable(alter) = query else {
        panic!("Expected AlterTableQuery for ALTER GRAPH");
    };
    assert_eq!(alter.name, "g");
    assert_eq!(alter.operations.len(), 1);
    match &alter.operations[0] {
        AlterOperation::AddAnalytics(views) => {
            assert_eq!(views.len(), 2);
            assert_eq!(views[0].output, AnalyticsOutput::Communities);
            assert_eq!(views[0].algorithm.as_deref(), Some("louvain"));
            assert_eq!(views[0].resolution, Some(1.5));
            assert_eq!(views[1].output, AnalyticsOutput::Centrality);
            assert_eq!(views[1].algorithm, None);
        }
        other => panic!("expected AddAnalytics, got {other:?}"),
    }
}

#[test]
fn test_parse_alter_graph_drop_analytics() {
    use crate::ast::AlterOperation;
    use reddb_types::catalog::AnalyticsOutput;

    let query = parse("ALTER GRAPH g DROP ANALYTICS communities").unwrap();
    let QueryExpr::AlterTable(alter) = query else {
        panic!("Expected AlterTableQuery for ALTER GRAPH");
    };
    assert_eq!(alter.name, "g");
    assert_eq!(alter.operations.len(), 1);
    assert!(matches!(
        alter.operations[0],
        AlterOperation::DropAnalytics(AnalyticsOutput::Communities)
    ));
}

#[test]
fn test_parse_alter_graph_drop_analytics_keyword_output() {
    use crate::ast::AlterOperation;
    use reddb_types::catalog::AnalyticsOutput;

    // `components` / `centrality` lex as keyword tokens, not idents — the
    // DROP grammar normalises them the same way the CREATE clause does.
    let query = parse("ALTER GRAPH g DROP ANALYTICS components").unwrap();
    let QueryExpr::AlterTable(alter) = query else {
        panic!("Expected AlterTableQuery");
    };
    assert!(matches!(
        alter.operations[0],
        AlterOperation::DropAnalytics(AnalyticsOutput::Components)
    ));
}

#[test]
fn test_parse_alter_graph_drop_analytics_rejects_unknown_output() {
    let err = parse("ALTER GRAPH g DROP ANALYTICS pagerank").unwrap_err();
    assert!(
        err.to_string().contains("unknown analytics output"),
        "expected unknown-output error, got: {err}"
    );
}

#[test]
fn test_parse_select_from_dotted_analytics_view() {
    // `<graph>.<output>` keeps its dotted name verbatim in `table`, including
    // the keyword-lexed outputs `components` / `centrality`.
    for (sql, expected) in [
        ("SELECT * FROM g.communities", "g.communities"),
        ("SELECT * FROM g.components", "g.components"),
        ("SELECT * FROM g.centrality", "g.centrality"),
    ] {
        let query = parse(sql).unwrap();
        let QueryExpr::Table(table) = query else {
            panic!("Expected Table query for {sql}");
        };
        assert_eq!(table.table, expected);
    }
}

#[test]
fn test_parse_drop_table() {
    let query = parse("DROP TABLE hosts").unwrap();
    if let QueryExpr::DropTable(dt) = query {
        assert_eq!(dt.name, "hosts");
        assert!(!dt.if_exists);
    } else {
        panic!("Expected DropTableQuery");
    }
}

#[test]
fn test_parse_drop_table_if_exists() {
    let query = parse("DROP TABLE IF EXISTS hosts").unwrap();
    if let QueryExpr::DropTable(dt) = query {
        assert_eq!(dt.name, "hosts");
        assert!(dt.if_exists);
    } else {
        panic!("Expected DropTableQuery");
    }
}

#[test]
fn test_parse_polymorphic_drop_models() {
    let cases = [
        ("DROP GRAPH identity", "identity", false, "graph"),
        ("DROP VECTOR notes", "notes", false, "vector"),
        ("DROP DOCUMENT logs", "logs", false, "document"),
        ("DROP KV settings", "settings", false, "kv"),
        ("DROP CONFIG app_settings", "app_settings", false, "config"),
        ("DROP VAULT secrets", "secrets", false, "vault"),
        (
            "DROP COLLECTION IF EXISTS users",
            "users",
            true,
            "collection",
        ),
    ];

    for (sql, name, if_exists, kind) in cases {
        match (parse(sql).unwrap(), kind) {
            (QueryExpr::DropGraph(query), "graph") => {
                assert_eq!(query.name, name);
                assert_eq!(query.if_exists, if_exists);
            }
            (QueryExpr::DropVector(query), "vector") => {
                assert_eq!(query.name, name);
                assert_eq!(query.if_exists, if_exists);
            }
            (QueryExpr::DropDocument(query), "document") => {
                assert_eq!(query.name, name);
                assert_eq!(query.if_exists, if_exists);
            }
            (QueryExpr::DropKv(query), "kv") => {
                assert_eq!(query.name, name);
                assert_eq!(query.if_exists, if_exists);
                assert_eq!(query.model, reddb_types::catalog::CollectionModel::KV);
            }
            (QueryExpr::DropKv(query), "config") => {
                assert_eq!(query.name, name);
                assert_eq!(query.if_exists, if_exists);
                assert_eq!(query.model, reddb_types::catalog::CollectionModel::CONFIG);
            }
            (QueryExpr::DropKv(query), "vault") => {
                assert_eq!(query.name, name);
                assert_eq!(query.if_exists, if_exists);
                assert_eq!(query.model, reddb_types::catalog::CollectionModel::VAULT);
            }
            (QueryExpr::DropCollection(query), "collection") => {
                assert_eq!(query.name, name);
                assert_eq!(query.if_exists, if_exists);
            }
            (other, _) => panic!("unexpected parse result for {sql}: {other:?}"),
        }
    }
}

#[test]
fn test_parse_polymorphic_truncate_models() {
    use reddb_types::catalog::CollectionModel;

    let cases = [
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
    ];

    for (sql, name, if_exists, model) in cases {
        match parse(sql).unwrap() {
            QueryExpr::Truncate(query) => {
                assert_eq!(query.name, name);
                assert_eq!(query.if_exists, if_exists);
                assert_eq!(query.model, model);
            }
            other => panic!("unexpected parse result for {sql}: {other:?}"),
        }
    }
}

#[test]
fn test_parse_alter_table_add_column() {
    let query = parse("ALTER TABLE hosts ADD COLUMN status TEXT NOT NULL").unwrap();
    if let QueryExpr::AlterTable(at) = query {
        assert_eq!(at.name, "hosts");
        assert_eq!(at.operations.len(), 1);
        match &at.operations[0] {
            crate::ast::AlterOperation::AddColumn(col) => {
                assert_eq!(col.name, "status");
                assert_eq!(col.data_type, "TEXT");
                assert!(col.not_null);
            }
            _ => panic!("Expected AddColumn"),
        }
    } else {
        panic!("Expected AlterTableQuery");
    }
}

#[test]
fn test_parse_alter_table_drop_column() {
    let query = parse("ALTER TABLE hosts DROP COLUMN old_field").unwrap();
    if let QueryExpr::AlterTable(at) = query {
        assert_eq!(at.name, "hosts");
        assert_eq!(at.operations.len(), 1);
        match &at.operations[0] {
            crate::ast::AlterOperation::DropColumn(name) => {
                assert_eq!(name, "old_field");
            }
            _ => panic!("Expected DropColumn"),
        }
    } else {
        panic!("Expected AlterTableQuery");
    }
}

#[test]
fn test_parse_alter_table_rename_column() {
    let query = parse("ALTER TABLE hosts RENAME COLUMN old_name TO new_name").unwrap();
    if let QueryExpr::AlterTable(at) = query {
        assert_eq!(at.name, "hosts");
        assert_eq!(at.operations.len(), 1);
        match &at.operations[0] {
            crate::ast::AlterOperation::RenameColumn { from, to } => {
                assert_eq!(from, "old_name");
                assert_eq!(to, "new_name");
            }
            _ => panic!("Expected RenameColumn"),
        }
    } else {
        panic!("Expected AlterTableQuery");
    }
}

#[test]
fn test_parse_ddl_table_options_types_and_alter_forms() {
    use crate::ast::{AlterOperation, ExplainFormat, PartitionKind};

    let mut legacy_parser = Parser::new(
        "CREATE TABLE legacy (id INT, body TEXT) WITH CONTEXT INDEX ON (body) WITH TIMESTAMPS = true WITH TTL 2 h",
    )
    .unwrap();
    let legacy = legacy_parser.parse_create_table_query().unwrap();
    let QueryExpr::CreateTable(table) = legacy else {
        panic!("Expected CreateTableQuery");
    };
    assert_eq!(table.name, "legacy");
    assert_eq!(table.context_index_fields, vec!["body"]);
    assert!(table.context_index_enabled);
    assert!(table.timestamps);
    assert_eq!(table.default_ttl_ms, Some(7_200_000));

    let mut legacy_parser = Parser::new("DROP TABLE IF EXISTS legacy").unwrap();
    let legacy = legacy_parser.parse_drop_table_query().unwrap();
    assert!(matches!(
        legacy,
        QueryExpr::DropTable(drop) if drop.name == "legacy" && drop.if_exists
    ));

    let query = parse(
        "CREATE TABLE IF NOT EXISTS audit (\
         id DECIMAL(10) PRIMARY KEY, \
         tags ARRAY(TEXT), \
         active BOOLEAN DEFAULT = true, \
         score FLOAT DEFAULT = 1.5, \
         deleted_at TEXT DEFAULT = null\
         ) WITH (tenant_by = 'tenant_id', append_only = true, timestamps = true, context_index = false)",
    )
    .unwrap();
    let QueryExpr::CreateTable(table) = query else {
        panic!("Expected CreateTableQuery");
    };
    assert_eq!(table.name, "audit");
    assert!(table.if_not_exists);
    assert_eq!(table.tenant_by.as_deref(), Some("tenant_id"));
    assert!(table.append_only);
    assert!(table.timestamps);
    assert!(!table.context_index_enabled);
    assert_eq!(table.columns[0].decimal_precision, Some(10));
    assert_eq!(table.columns[1].array_element.as_deref(), Some("TEXT"));
    assert_eq!(table.columns[2].default.as_deref(), Some("true"));
    assert_eq!(table.columns[3].default.as_deref(), Some("1.5"));
    assert_eq!(table.columns[4].default.as_deref(), Some("null"));

    let query =
        parse("CREATE TABLE events (id INT) PARTITION BY HASH (id) APPEND ONLY TENANT BY (metadata.tenant)")
            .unwrap();
    let QueryExpr::CreateTable(table) = query else {
        panic!("Expected CreateTableQuery");
    };
    assert_eq!(
        table.partition_by.expect("partition").kind,
        PartitionKind::Hash
    );
    assert!(table.append_only);
    assert_eq!(table.tenant_by.as_deref(), Some("METADATA.tenant"));

    let query =
        parse("EXPLAIN ALTER FOR CREATE TABLE users (id INT, email TEXT NOT NULL) FORMAT JSON")
            .unwrap();
    assert!(matches!(
        query,
        QueryExpr::ExplainAlter(explain) if matches!(explain.format, ExplainFormat::Json)
            && explain.target.name == "users"
    ));

    let query = parse(
        "ALTER TABLE users ADD nickname TEXT DEFAULT = 'n/a', DROP old_name, RENAME nickname TO display_name",
    )
    .unwrap();
    let QueryExpr::AlterTable(alter) = query else {
        panic!("Expected AlterTableQuery");
    };
    assert_eq!(alter.operations.len(), 3);
    assert!(matches!(alter.operations[0], AlterOperation::AddColumn(_)));
    assert!(matches!(alter.operations[1], AlterOperation::DropColumn(_)));
    assert!(matches!(
        alter.operations[2],
        AlterOperation::RenameColumn { .. }
    ));

    let query = parse("ALTER TABLE users ENABLE TENANCY ON (metadata.tenant)").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AlterTable(alter)
            if matches!(&alter.operations[0], AlterOperation::EnableTenancy { column } if column == "METADATA.tenant")
    ));

    let query = parse("ALTER TABLE users DISABLE TENANCY").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AlterTable(alter)
            if matches!(alter.operations[0], AlterOperation::DisableTenancy)
    ));

    let query = parse("ALTER TABLE users ENABLE EVENTS (DELETE) TO audit_log").unwrap();
    let QueryExpr::AlterTable(alter) = query else {
        panic!("Expected AlterTableQuery");
    };
    match &alter.operations[0] {
        AlterOperation::EnableEvents(subscription) => {
            assert_eq!(subscription.source, "users");
            assert_eq!(subscription.target_queue, "audit_log");
            assert_eq!(subscription.ops_filter, vec![SubscriptionOperation::Delete]);
        }
        other => panic!("expected EnableEvents, got {other:?}"),
    }

    let query = parse("ALTER TABLE users DISABLE EVENTS").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AlterTable(alter)
            if matches!(alter.operations[0], AlterOperation::DisableEvents)
    ));

    let query = parse("ALTER TABLE users SET APPEND_ONLY = false").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AlterTable(alter)
            if matches!(alter.operations[0], AlterOperation::SetAppendOnly(false))
    ));

    let query = parse("ALTER TABLE users SET VERSIONED = true").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AlterTable(alter)
            if matches!(alter.operations[0], AlterOperation::SetVersioned(true))
    ));

    for sql in [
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
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

// ========================================================================
// INSERT with entity types: NODE, EDGE, VECTOR, DOCUMENT, KV
// ========================================================================

#[test]
fn test_parse_insert_row_default() {
    let query = parse("INSERT INTO hosts (ip, port) VALUES ('10.0.0.1', 22)").unwrap();
    if let QueryExpr::Insert(ins) = query {
        assert_eq!(ins.table, "hosts");
        assert_eq!(ins.entity_type, crate::ast::InsertEntityType::Row);
        assert_eq!(ins.columns, vec!["ip", "port"]);
        assert_eq!(ins.values.len(), 1);
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_node() {
    let query = parse(
        "INSERT INTO network NODE (label, node_type, ip) VALUES ('router', 'device', '10.0.0.1')",
    )
    .unwrap();
    if let QueryExpr::Insert(ins) = query {
        assert_eq!(ins.table, "network");
        assert_eq!(ins.entity_type, crate::ast::InsertEntityType::Node);
        assert_eq!(ins.columns, vec!["label", "node_type", "ip"]);
        assert_eq!(ins.values.len(), 1);
        assert_eq!(ins.values[0].len(), 3);
    } else {
        panic!("Expected InsertQuery with Node entity type");
    }
}

#[test]
fn test_parse_insert_edge() {
    let query =
        parse("INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 1, 2, 0.5)")
            .unwrap();
    if let QueryExpr::Insert(ins) = query {
        assert_eq!(ins.table, "network");
        assert_eq!(ins.entity_type, crate::ast::InsertEntityType::Edge);
        // Keywords as column names are returned uppercase
        assert_eq!(ins.columns.len(), 4);
        assert!(ins.columns[0].eq_ignore_ascii_case("label"));
        assert!(ins.columns[1].eq_ignore_ascii_case("from"));
        assert!(ins.columns[2].eq_ignore_ascii_case("to"));
        assert!(ins.columns[3].eq_ignore_ascii_case("weight"));
    } else {
        panic!("Expected InsertQuery with Edge entity type");
    }
}

#[test]
fn test_parse_insert_vector() {
    let query = parse(
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([0.1, 0.2, 0.3], 'hello world')",
    )
    .unwrap();
    if let QueryExpr::Insert(ins) = query {
        assert_eq!(ins.table, "embeddings");
        assert_eq!(ins.entity_type, crate::ast::InsertEntityType::Vector);
        assert_eq!(ins.columns, vec!["dense", "content"]);
        assert_eq!(ins.values.len(), 1);
        // The array literal parses losslessly into `Value::Array` (issue
        // #1708); the runtime coerces it to a `Value::Vector` at the
        // vector-typed column position.
        match &ins.values[0][0] {
            reddb_types::types::Value::Array(items) => {
                assert_eq!(
                    items,
                    &vec![
                        reddb_types::types::Value::Float(0.1),
                        reddb_types::types::Value::Float(0.2),
                        reddb_types::types::Value::Float(0.3),
                    ]
                );
            }
            other => panic!("Expected Array value, got {other:?}"),
        }
    } else {
        panic!("Expected InsertQuery with Vector entity type");
    }
}

#[test]
fn test_parse_insert_document() {
    let query = parse(r#"INSERT INTO docs DOCUMENT VALUES ({"name":"test","value":42})"#).unwrap();
    if let QueryExpr::Insert(ins) = query {
        assert_eq!(ins.table, "docs");
        assert_eq!(ins.entity_type, crate::ast::InsertEntityType::Document);
        assert_eq!(ins.columns, vec!["body"]);
    } else {
        panic!("Expected InsertQuery with Document entity type");
    }
}

#[test]
fn test_parse_insert_kv() {
    let query =
        parse("INSERT INTO cache KV (key, value) VALUES ('session:123', 'token-abc')").unwrap();
    if let QueryExpr::Insert(ins) = query {
        assert_eq!(ins.table, "cache");
        assert_eq!(ins.entity_type, crate::ast::InsertEntityType::Kv);
        assert_eq!(ins.columns.len(), 2);
        assert!(ins.columns[0].eq_ignore_ascii_case("key"));
        assert!(ins.columns[1].eq_ignore_ascii_case("value"));
    } else {
        panic!("Expected InsertQuery with Kv entity type");
    }
}

#[test]
fn test_parse_insert_vector_array_literal() {
    // Integer array literals also parse losslessly into `Value::Array`; the
    // integer identity of each element is preserved (issue #1708) and the
    // runtime coerces to `Vec<f32>` only at the vector column.
    let query = parse("INSERT INTO emb VECTOR (dense) VALUES ([1, 2, 3])").unwrap();
    if let QueryExpr::Insert(ins) = query {
        match &ins.values[0][0] {
            reddb_types::types::Value::Array(items) => {
                assert_eq!(
                    items,
                    &vec![
                        reddb_types::types::Value::Integer(1),
                        reddb_types::types::Value::Integer(2),
                        reddb_types::types::Value::Integer(3),
                    ]
                );
            }
            other => panic!("Expected Array value, got {other:?}"),
        }
    } else {
        panic!("Expected InsertQuery");
    }
}

// ========================================================================
// GRAPH Command Tests
// ========================================================================

#[test]
fn test_parse_graph_neighborhood_defaults() {
    let query = parse("GRAPH NEIGHBORHOOD 'node_1'").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Neighborhood {
        source,
        depth,
        direction,
        edge_labels,
    }) = query
    {
        assert_eq!(source, "node_1");
        assert_eq!(depth, 3);
        assert_eq!(direction, "outgoing");
        assert_eq!(edge_labels, None);
    } else {
        panic!("Expected GraphCommand::Neighborhood");
    }
}

#[test]
fn test_parse_graph_neighborhood_with_options() {
    let query = parse("GRAPH NEIGHBORHOOD 'node_a' DEPTH 5 DIRECTION both").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Neighborhood {
        source,
        depth,
        direction,
        edge_labels,
    }) = query
    {
        assert_eq!(source, "node_a");
        assert_eq!(depth, 5);
        assert!(direction.eq_ignore_ascii_case("both"));
        assert_eq!(edge_labels, None);
    } else {
        panic!("Expected GraphCommand::Neighborhood");
    }
}

#[test]
fn test_parse_graph_neighborhood_edges_in() {
    let query = parse("GRAPH NEIGHBORHOOD 'node_a' DEPTH 5 EDGES IN ('EATS', 'KILLS')").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Neighborhood {
        source,
        depth,
        direction,
        edge_labels,
    }) = query
    {
        assert_eq!(source, "node_a");
        assert_eq!(depth, 5);
        assert_eq!(direction, "outgoing");
        assert_eq!(
            edge_labels,
            Some(vec!["EATS".to_string(), "KILLS".to_string()])
        );
    } else {
        panic!("Expected GraphCommand::Neighborhood");
    }
}

#[test]
fn test_parse_graph_shortest_path() {
    let query = parse("GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM dijkstra").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::ShortestPath {
        source,
        target,
        algorithm,
        direction,
        ..
    }) = query
    {
        assert_eq!(source, "a");
        assert_eq!(target, "b");
        assert_eq!(algorithm, "dijkstra");
        assert_eq!(direction, "outgoing");
    } else {
        panic!("Expected GraphCommand::ShortestPath");
    }
}

#[test]
fn test_parse_graph_shortest_path_astar() {
    let query = parse("GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM astar").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::ShortestPath { algorithm, .. }) = query
    {
        assert_eq!(algorithm, "astar");
    } else {
        panic!("Expected GraphCommand::ShortestPath");
    }
}

#[test]
fn test_parse_graph_shortest_path_bellman_ford() {
    let query = parse("GRAPH SHORTEST_PATH 'a' TO 'b' ALGORITHM bellman_ford").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::ShortestPath { algorithm, .. }) = query
    {
        assert_eq!(algorithm, "bellman_ford");
    } else {
        panic!("Expected GraphCommand::ShortestPath");
    }
}

#[test]
fn test_parse_graph_traverse() {
    let query = parse("GRAPH TRAVERSE 'root' STRATEGY dfs DEPTH 10 DIRECTION incoming").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Traverse {
        source,
        strategy,
        depth,
        direction,
        edge_labels,
    }) = query
    {
        assert_eq!(source, "root");
        assert_eq!(strategy, "dfs");
        assert_eq!(depth, 10);
        assert!(direction.eq_ignore_ascii_case("incoming"));
        assert_eq!(edge_labels, None);
    } else {
        panic!("Expected GraphCommand::Traverse");
    }
}

#[test]
fn test_parse_graph_traverse_docs_form() {
    // Pin the docs syntax: `GRAPH TRAVERSE FROM '...' STRATEGY ... DIRECTION ... MAX_DEPTH n`
    // (see docs/query/graph-commands.md). Regression for #417.
    let query =
        parse("GRAPH TRAVERSE FROM 'alice' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 3").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Traverse {
        source,
        strategy,
        depth,
        direction,
        edge_labels,
    }) = query
    {
        assert_eq!(source, "alice");
        assert_eq!(strategy, "bfs");
        assert_eq!(depth, 3);
        assert!(direction.eq_ignore_ascii_case("outgoing"));
        assert_eq!(edge_labels, None);
    } else {
        panic!("Expected GraphCommand::Traverse");
    }
}

#[test]
fn test_parse_graph_traverse_edges_in() {
    let query =
        parse("GRAPH TRAVERSE FROM 'alice' EDGES IN ('EATS') STRATEGY bfs MAX_DEPTH 3").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Traverse {
        source,
        strategy,
        depth,
        direction,
        edge_labels,
    }) = query
    {
        assert_eq!(source, "alice");
        assert_eq!(strategy, "bfs");
        assert_eq!(depth, 3);
        assert_eq!(direction, "outgoing");
        assert_eq!(edge_labels, Some(vec!["EATS".to_string()]));
    } else {
        panic!("Expected GraphCommand::Traverse");
    }
}

#[test]
fn test_parse_graph_shortest_path_docs_form() {
    // Pin `GRAPH SHORTEST_PATH FROM '...' TO '...' ALGORITHM ...` (docs). Regression for #417.
    let query = parse("GRAPH SHORTEST_PATH FROM 'alice' TO 'charlie' ALGORITHM dijkstra").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::ShortestPath {
        source,
        target,
        algorithm,
        ..
    }) = query
    {
        assert_eq!(source, "alice");
        assert_eq!(target, "charlie");
        assert_eq!(algorithm, "dijkstra");
    } else {
        panic!("Expected GraphCommand::ShortestPath");
    }
}

#[test]
fn test_parse_graph_centrality() {
    let query = parse("GRAPH CENTRALITY ALGORITHM pagerank").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Centrality {
        algorithm, limit, ..
    }) = query
    {
        assert_eq!(algorithm, "pagerank");
        assert_eq!(limit, None);
    } else {
        panic!("Expected GraphCommand::Centrality");
    }
}

#[test]
fn test_parse_graph_centrality_default() {
    let query = parse("GRAPH CENTRALITY").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Centrality {
        algorithm, limit, ..
    }) = query
    {
        assert_eq!(algorithm, "degree");
        assert_eq!(limit, None);
    } else {
        panic!("Expected GraphCommand::Centrality with default algorithm");
    }
}

#[test]
fn test_parse_graph_centrality_with_limit() {
    let query = parse("GRAPH CENTRALITY LIMIT 10").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Centrality {
        algorithm, limit, ..
    }) = query
    {
        assert_eq!(algorithm, "degree");
        assert_eq!(limit, Some(10));
    } else {
        panic!("Expected GraphCommand::Centrality with LIMIT");
    }

    let query = parse("GRAPH CENTRALITY ALGORITHM pagerank LIMIT 5").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Centrality {
        algorithm, limit, ..
    }) = query
    {
        assert_eq!(algorithm, "pagerank");
        assert_eq!(limit, Some(5));
    } else {
        panic!("Expected GraphCommand::Centrality with algorithm+limit");
    }
}

#[test]
fn test_parse_graph_centrality_negative_limit_errors() {
    // Negative literals never reach the guard — the lexer rejects `-` at the
    // integer slot. Pin both: a literal `-1` errors at parse time, and a
    // syntactically-valid `LIMIT 0` is accepted (zero-row semantics handled
    // in the runtime, not the parser).
    let err = parse("GRAPH CENTRALITY LIMIT -1").unwrap_err();
    let msg = format!("{}", err);
    assert!(msg.contains("expected: integer"), "unexpected error: {msg}");

    let query = parse("GRAPH CENTRALITY LIMIT 0").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Centrality { limit, .. }) = query {
        assert_eq!(limit, Some(0));
    } else {
        panic!("Expected GraphCommand::Centrality LIMIT 0");
    }
}

#[test]
fn test_parse_graph_community() {
    let query = parse("GRAPH COMMUNITY ALGORITHM louvain MAX_ITERATIONS 50").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Community {
        algorithm,
        max_iterations,
        ..
    }) = query
    {
        assert_eq!(algorithm, "louvain");
        assert_eq!(max_iterations, 50);
    } else {
        panic!("Expected GraphCommand::Community");
    }
}

#[test]
fn test_parse_graph_components() {
    let query = parse("GRAPH COMPONENTS MODE strong").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Components { mode, limit, .. }) = query
    {
        assert_eq!(mode, "strong");
        assert_eq!(limit, None);
    } else {
        panic!("Expected GraphCommand::Components");
    }
}

#[test]
fn test_parse_graph_cycles() {
    let query = parse("GRAPH CYCLES MAX_LENGTH 5").unwrap();
    if let QueryExpr::GraphCommand(crate::ast::GraphCommand::Cycles { max_length }) = query {
        assert_eq!(max_length, 5);
    } else {
        panic!("Expected GraphCommand::Cycles");
    }
}

#[test]
fn test_parse_graph_clustering() {
    let query = parse("GRAPH CLUSTERING").unwrap();
    assert!(matches!(
        query,
        QueryExpr::GraphCommand(crate::ast::GraphCommand::Clustering)
    ));
}

#[test]
fn test_parse_graph_topological_sort() {
    let query = parse("GRAPH TOPOLOGICAL_SORT").unwrap();
    assert!(matches!(
        query,
        QueryExpr::GraphCommand(crate::ast::GraphCommand::TopologicalSort)
    ));
}

#[test]
fn test_parse_graph_properties() {
    let query = parse("GRAPH PROPERTIES").unwrap();
    assert!(matches!(
        query,
        QueryExpr::GraphCommand(crate::ast::GraphCommand::Properties { source: None })
    ));
}

#[test]
fn test_parse_graph_properties_with_source() {
    // #423: GRAPH PROPERTIES '<id-or-label>' resolves per-node property bag.
    let query = parse("GRAPH PROPERTIES 'cinderella'").unwrap();
    match query {
        QueryExpr::GraphCommand(crate::ast::GraphCommand::Properties { source: Some(s) }) => {
            assert_eq!(s, "cinderella")
        }
        other => panic!("expected Properties {{ source: Some(\"cinderella\") }}, got {other:?}"),
    }

    let numeric = parse("GRAPH PROPERTIES '177'").unwrap();
    match numeric {
        QueryExpr::GraphCommand(crate::ast::GraphCommand::Properties { source: Some(s) }) => {
            assert_eq!(s, "177")
        }
        other => panic!("expected numeric source, got {other:?}"),
    }
}

// ========================================================================
// SEARCH Command Tests
// ========================================================================

#[test]
fn test_parse_search_similar() {
    let query = parse("SEARCH SIMILAR [0.1, 0.2, 0.3] COLLECTION embeddings LIMIT 5 MIN_SCORE 0.8")
        .unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Similar {
        vector,
        collection,
        limit,
        min_score,
        ..
    }) = query
    {
        assert_eq!(vector.len(), 3);
        assert!((vector[0] - 0.1).abs() < 0.01);
        assert_eq!(collection, "embeddings");
        assert_eq!(limit, 5);
        assert!((min_score - 0.8).abs() < 0.01);
    } else {
        panic!("Expected SearchCommand::Similar");
    }
}

#[test]
fn test_parse_search_similar_defaults() {
    let query = parse("SEARCH SIMILAR [1, 2, 3] COLLECTION vecs").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Similar {
        limit, min_score, ..
    }) = query
    {
        assert_eq!(limit, 10);
        assert!((min_score).abs() < 0.01);
    } else {
        panic!("Expected SearchCommand::Similar");
    }
}

#[test]
fn test_parse_search_text() {
    let query =
        parse("SEARCH TEXT 'find all vulnerabilities' COLLECTION hosts LIMIT 20 FUZZY").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Text {
        query: q,
        collection,
        limit,
        fuzzy,
        ..
    }) = query
    {
        assert_eq!(q, "find all vulnerabilities");
        assert_eq!(collection, Some("hosts".to_string()));
        assert_eq!(limit, 20);
        assert!(fuzzy);
    } else {
        panic!("Expected SearchCommand::Text");
    }
}

#[test]
fn test_parse_search_text_minimal() {
    let query = parse("SEARCH TEXT 'hello world'").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Text {
        query: q,
        collection,
        limit,
        fuzzy,
        ..
    }) = query
    {
        assert_eq!(q, "hello world");
        assert_eq!(collection, None);
        assert_eq!(limit, 10);
        assert!(!fuzzy);
    } else {
        panic!("Expected SearchCommand::Text");
    }
}

#[test]
fn test_parse_search_hybrid() {
    let query =
        parse("SEARCH HYBRID SIMILAR [0.1, 0.2] TEXT 'query string' COLLECTION data LIMIT 15")
            .unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Hybrid {
        vector,
        query: q,
        collection,
        limit,
        ..
    }) = query
    {
        assert_eq!(vector.unwrap().len(), 2);
        assert_eq!(q.unwrap(), "query string");
        assert_eq!(collection, "data");
        assert_eq!(limit, 15);
    } else {
        panic!("Expected SearchCommand::Hybrid");
    }
}

#[test]
fn test_parse_search_hybrid_text_only() {
    let query = parse("SEARCH HYBRID TEXT 'query' COLLECTION data").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Hybrid {
        vector, query: q, ..
    }) = query
    {
        assert!(vector.is_none());
        assert_eq!(q.unwrap(), "query");
    } else {
        panic!("Expected SearchCommand::Hybrid");
    }
}

#[test]
fn test_parse_search_hybrid_vector_only() {
    let query = parse("SEARCH HYBRID SIMILAR [1, 2, 3] COLLECTION data").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Hybrid {
        vector, query: q, ..
    }) = query
    {
        assert!(vector.is_some());
        assert!(q.is_none());
    } else {
        panic!("Expected SearchCommand::Hybrid");
    }
}

#[test]
fn test_parse_search_hybrid_requires_input() {
    // Must have at least SIMILAR or TEXT
    let result = parse("SEARCH HYBRID COLLECTION data");
    assert!(result.is_err());
}

#[test]
fn test_parse_search_multimodal() {
    let query =
        parse("SEARCH MULTIMODAL 'CPF: 000.000.000-00' COLLECTION people LIMIT 20").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Multimodal {
        query,
        collection,
        limit,
        ..
    }) = query
    {
        assert_eq!(query, "CPF: 000.000.000-00");
        assert_eq!(collection, Some("people".to_string()));
        assert_eq!(limit, 20);
    } else {
        panic!("Expected SearchCommand::Multimodal");
    }
}

#[test]
fn test_parse_search_multimodal_defaults() {
    let query = parse("SEARCH MULTIMODAL 'user:123'").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Multimodal {
        query,
        collection,
        limit,
        ..
    }) = query
    {
        assert_eq!(query, "user:123");
        assert_eq!(collection, None);
        assert_eq!(limit, 25);
    } else {
        panic!("Expected SearchCommand::Multimodal");
    }
}

#[test]
fn test_parse_search_index_defaults() {
    let query = parse("SEARCH INDEX cpf VALUE '000.000.000-00'").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Index {
        index,
        value,
        collection,
        limit,
        exact,
        ..
    }) = query
    {
        assert_eq!(index, "cpf");
        assert_eq!(value, "000.000.000-00");
        assert_eq!(collection, None);
        assert_eq!(limit, 25);
        assert!(exact);
    } else {
        panic!("Expected SearchCommand::Index");
    }
}

#[test]
fn test_parse_search_index_with_collection_limit_fuzzy() {
    let query =
        parse("SEARCH INDEX cpf VALUE '000.000.000-00' COLLECTION people LIMIT 20 FUZZY").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Index {
        index,
        value,
        collection,
        limit,
        exact,
        ..
    }) = query
    {
        assert_eq!(index, "cpf");
        assert_eq!(value, "000.000.000-00");
        assert_eq!(collection, Some("people".to_string()));
        assert_eq!(limit, 20);
        assert!(!exact);
    } else {
        panic!("Expected SearchCommand::Index");
    }
}

#[test]
fn test_parse_search_context_defaults() {
    let query = parse("SEARCH CONTEXT '000.000.000-00'").unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Context {
        query: q,
        field,
        collection,
        limit,
        depth,
        ..
    }) = query
    {
        assert_eq!(q, "000.000.000-00");
        assert_eq!(field, None);
        assert_eq!(collection, None);
        assert_eq!(limit, 25);
        assert_eq!(depth, 1);
    } else {
        panic!("Expected SearchCommand::Context");
    }
}

#[test]
fn test_parse_search_context_with_field_collection_limit_depth() {
    let query =
        parse("SEARCH CONTEXT '000.000.000-00' FIELD cpf COLLECTION customers LIMIT 50 DEPTH 2")
            .unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::Context {
        query: q,
        field,
        collection,
        limit,
        depth,
        ..
    }) = query
    {
        assert_eq!(q, "000.000.000-00");
        assert_eq!(field, Some("cpf".to_string()));
        assert_eq!(collection, Some("customers".to_string()));
        assert_eq!(limit, 50);
        assert_eq!(depth, 2);
    } else {
        panic!("Expected SearchCommand::Context");
    }
}

#[test]
fn test_parse_group_by() {
    let query = parse("SELECT status FROM users GROUP BY status").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "users");
        assert_eq!(tq.group_by, vec!["status".to_string()]);
        assert!(tq.having.is_none());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_group_by_multiple_fields() {
    let query = parse("SELECT dept, role FROM employees GROUP BY dept, role").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "employees");
        assert_eq!(tq.group_by, vec!["dept".to_string(), "role".to_string()]);
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_group_by_with_having() {
    let query =
        parse("SELECT dept FROM employees GROUP BY dept HAVING dept > 5 ORDER BY dept").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "employees");
        assert_eq!(tq.group_by, vec!["dept".to_string()]);
        assert!(tq.having.is_some());
        assert!(!tq.order_by.is_empty());
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_group_by_with_limit() {
    let query = parse("SELECT * FROM logs GROUP BY level LIMIT 10").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "logs");
        assert_eq!(tq.group_by, vec!["level".to_string()]);
        assert_eq!(tq.limit, Some(10));
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_group_by_time_bucket() {
    let query = parse(
        "SELECT time_bucket(5m) AS bucket, avg(value) AS avg_value FROM cpu_metrics GROUP BY time_bucket(5m)",
    )
    .unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "cpu_metrics");
        assert_eq!(tq.group_by, vec!["TIME_BUCKET(5m)".to_string()]);
        assert_eq!(tq.columns.len(), 2);
        assert_eq!(
            tq.columns[0],
            Projection::Function(
                "TIME_BUCKET:bucket".to_string(),
                vec![Projection::Column("LIT:5m".to_string())]
            )
        );
        // Parser may emit Column("value") or Field({ column: "value" }) depending on version.
        let avg_col = match &tq.columns[1] {
            Projection::Function(name, args) if name == "AVG:avg_value" && args.len() == 1 => {
                &args[0]
            }
            other => panic!("Expected AVG:avg_value function, got {:?}", other),
        };
        assert!(
            matches!(avg_col, Projection::Column(c) if c == "value")
                || matches!(avg_col, Projection::Field(f, _) if matches!(f, FieldRef::TableColumn { column, .. } if column == "value")),
            "unexpected avg arg: {:?}",
            avg_col
        );
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_keyword_field_reference_in_where() {
    let query = parse("SELECT metric FROM cpu_metrics WHERE metric = 'cpu.usage'").unwrap();
    if let QueryExpr::Table(tq) = query {
        assert_eq!(tq.table, "cpu_metrics");
        match tq.filter {
            Some(Filter::Compare { field, .. }) => match field {
                FieldRef::TableColumn { table, column } => {
                    assert!(table.is_empty());
                    assert_eq!(column, "metric");
                }
                other => panic!("expected table-column field ref, got {other:?}"),
            },
            other => panic!("expected compare filter, got {other:?}"),
        }
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_insert_with_ttl() {
    let query = parse("INSERT INTO sessions (token) VALUES ('abc') WITH TTL 60 s").unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.table, "sessions");
        assert_eq!(iq.ttl_ms, Some(60_000));
        assert!(iq.with_metadata.is_empty());
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_with_ttl_hours() {
    let query = parse("INSERT INTO cache (key, value) VALUES ('k', 'v') WITH TTL 24 h").unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.ttl_ms, Some(24 * 3_600_000));
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_with_metadata() {
    let query = parse(
        "INSERT INTO events (name) VALUES ('login') WITH METADATA (priority = 'high', level = 3)",
    )
    .unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.table, "events");
        assert_eq!(iq.with_metadata.len(), 2);
        assert_eq!(iq.with_metadata[0].0, "priority");
        assert_eq!(iq.with_metadata[1].0, "level");
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_with_ttl_and_metadata() {
    let query = parse(
        "INSERT INTO sessions (token) VALUES ('abc') WITH TTL 1 h WITH METADATA (source = 'web')",
    )
    .unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.ttl_ms, Some(3_600_000));
        assert_eq!(iq.with_metadata.len(), 1);
        assert_eq!(iq.with_metadata[0].0, "source");
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_with_expires_at() {
    let query =
        parse("INSERT INTO events (name) VALUES ('launch') WITH EXPIRES AT 1735689600000").unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.expires_at_ms, Some(1735689600000));
        assert_eq!(iq.ttl_ms, None);
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_update_with_ttl() {
    let query = parse("UPDATE sessions SET active = true WHERE id = 1 WITH TTL 2 h").unwrap();
    if let QueryExpr::Update(uq) = query {
        assert_eq!(uq.table, "sessions");
        assert_eq!(uq.ttl_ms, Some(7_200_000));
        assert!(uq.filter.is_some());
    } else {
        panic!("Expected UpdateQuery");
    }
}

#[test]
fn test_parse_update_with_metadata() {
    let query =
        parse("UPDATE users SET name = 'Alice' WHERE id = 1 WITH METADATA (role = 'admin')")
            .unwrap();
    if let QueryExpr::Update(uq) = query {
        assert_eq!(uq.with_metadata.len(), 1);
        assert_eq!(uq.with_metadata[0].0, "role");
    } else {
        panic!("Expected UpdateQuery");
    }
}

#[test]
fn test_parse_update_with_expires_at() {
    let query =
        parse("UPDATE cache SET value = 'x' WHERE name = 'k' WITH EXPIRES AT 1735689600000")
            .unwrap();
    if let QueryExpr::Update(uq) = query {
        assert_eq!(uq.expires_at_ms, Some(1735689600000));
    } else {
        panic!("Expected UpdateQuery");
    }
}

#[test]
fn test_parse_select_with_expand_graph() {
    let query =
        parse("SELECT * FROM customers WHERE cpf = '081' WITH EXPAND GRAPH DEPTH 2").unwrap();
    if let QueryExpr::Table(tq) = query {
        let expand = tq.expand.unwrap();
        assert!(expand.graph);
        assert_eq!(expand.graph_depth, 2);
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_with_expand_cross_refs() {
    let query = parse("SELECT * FROM ANY WHERE name = 'Alice' WITH EXPAND CROSS_REFS").unwrap();
    if let QueryExpr::Table(tq) = query {
        let expand = tq.expand.unwrap();
        assert!(expand.cross_refs);
        assert!(!expand.graph);
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_select_with_expand_all() {
    let query = parse("SELECT * FROM hosts WITH EXPAND ALL").unwrap();
    if let QueryExpr::Table(tq) = query {
        let expand = tq.expand.unwrap();
        assert!(expand.graph);
        assert!(expand.cross_refs);
    } else {
        panic!("Expected TableQuery");
    }
}

#[test]
fn test_parse_create_table_with_context_index() {
    let query = parse(
        "CREATE TABLE customers (name TEXT, cpf TEXT, email TEXT) WITH CONTEXT INDEX ON (cpf, email)",
    )
    .unwrap();
    if let QueryExpr::CreateTable(ct) = query {
        assert_eq!(ct.name, "customers");
        assert_eq!(
            ct.context_index_fields,
            vec!["cpf".to_string(), "email".to_string()]
        );
    } else {
        panic!("Expected CreateTableQuery");
    }
}

#[test]
fn test_parse_create_table_with_ttl_and_context_index() {
    let query =
        parse("CREATE TABLE sessions (token TEXT) WITH TTL 24 h WITH CONTEXT INDEX ON (token)")
            .unwrap();
    if let QueryExpr::CreateTable(ct) = query {
        assert_eq!(ct.default_ttl_ms, Some(86_400_000));
        assert_eq!(ct.context_index_fields, vec!["token".to_string()]);
    } else {
        panic!("Expected CreateTableQuery");
    }
}

// ========================================================================
// JSON inline literal tests
// ========================================================================

#[test]
fn test_parse_insert_with_inline_json_object() {
    let query = parse("INSERT INTO logs (data) VALUES ({level: 'info', msg: 'hello'})").unwrap();
    if let QueryExpr::Insert(iq) = query {
        assert_eq!(iq.table, "logs");
        assert_eq!(iq.values.len(), 1);
        // The JSON value should be Value::Json(...)
        match &iq.values[0][0] {
            reddb_types::types::Value::Json(bytes) => {
                let parsed: reddb_types::json::Value =
                    reddb_types::json::from_slice(bytes).unwrap();
                assert_eq!(parsed.get("level").and_then(|v| v.as_str()), Some("info"));
                assert_eq!(parsed.get("msg").and_then(|v| v.as_str()), Some("hello"));
            }
            other => panic!("Expected Value::Json, got {:?}", other),
        }
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_with_nested_json() {
    let query =
        parse("INSERT INTO events (payload) VALUES ({type: 'click', meta: {x: 100, y: 200}})")
            .unwrap();
    if let QueryExpr::Insert(iq) = query {
        match &iq.values[0][0] {
            reddb_types::types::Value::Json(bytes) => {
                let parsed: reddb_types::json::Value =
                    reddb_types::json::from_slice(bytes).unwrap();
                assert_eq!(parsed.get("type").and_then(|v| v.as_str()), Some("click"));
                let meta = parsed.get("meta").unwrap();
                assert_eq!(meta.get("x").and_then(|v| v.as_f64()), Some(100.0));
                assert_eq!(meta.get("y").and_then(|v| v.as_f64()), Some(200.0));
            }
            other => panic!("Expected Value::Json, got {:?}", other),
        }
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_insert_json_with_colon_separator() {
    // JSON-style with colons (standard JSON syntax)
    let query =
        parse(r#"INSERT INTO logs (data) VALUES ({"host": "srv1", "port": 8080})"#).unwrap();
    if let QueryExpr::Insert(iq) = query {
        match &iq.values[0][0] {
            reddb_types::types::Value::Json(bytes) => {
                let parsed: reddb_types::json::Value =
                    reddb_types::json::from_slice(bytes).unwrap();
                assert_eq!(parsed.get("host").and_then(|v| v.as_str()), Some("srv1"));
                assert_eq!(parsed.get("port").and_then(|v| v.as_f64()), Some(8080.0));
            }
            other => panic!("Expected Value::Json, got {:?}", other),
        }
    } else {
        panic!("Expected InsertQuery");
    }
}

#[test]
fn test_parse_create_timeseries() {
    let query = parse("CREATE TIMESERIES cpu_metrics RETENTION 90 d").unwrap();
    if let QueryExpr::CreateTimeSeries(ts) = query {
        assert_eq!(ts.name, "cpu_metrics");
        assert_eq!(ts.retention_ms, Some(90 * 86_400_000));
        assert!(ts.downsample_policies.is_empty());
    } else {
        panic!("Expected CreateTimeSeriesQuery");
    }
}

#[test]
fn test_parse_create_timeseries_with_downsample() {
    let query =
        parse("CREATE TIMESERIES cpu_metrics RETENTION 90 d DOWNSAMPLE 1h:5m:avg, 1d:1h:max")
            .unwrap();
    if let QueryExpr::CreateTimeSeries(ts) = query {
        assert_eq!(
            ts.downsample_policies,
            vec!["1h:5m:avg".to_string(), "1d:1h:max".to_string()]
        );
    } else {
        panic!("Expected CreateTimeSeriesQuery");
    }
}

#[test]
fn test_parse_timeseries_duration_downsample_and_hypertable_forms() {
    let query =
        parse("CREATE TIMESERIES IF NOT EXISTS metrics CHUNK_SIZE 2048 RETENTION 5 min").unwrap();
    let QueryExpr::CreateTimeSeries(ts) = query else {
        panic!("Expected CreateTimeSeriesQuery");
    };
    assert_eq!(ts.name, "metrics");
    assert!(ts.if_not_exists);
    assert_eq!(ts.chunk_size, Some(2048));
    assert_eq!(ts.retention_ms, Some(5 * 60_000));

    let query = parse("CREATE TIMESERIES metrics DOWNSAMPLE 1.5h:raw, 10m:1m:sum").unwrap();
    let QueryExpr::CreateTimeSeries(ts) = query else {
        panic!("Expected CreateTimeSeriesQuery");
    };
    assert_eq!(
        ts.downsample_policies,
        vec!["1.5h:raw:avg".to_string(), "10m:1m:sum".to_string()]
    );

    let query = parse(
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '2h' RETENTION 7 day",
    )
    .unwrap();
    let QueryExpr::CreateTimeSeries(ts) = query else {
        panic!("Expected CreateTimeSeriesQuery");
    };
    let hypertable = ts.hypertable.expect("hypertable ddl");
    assert_eq!(hypertable.time_column, "ts");
    assert_eq!(hypertable.chunk_interval_ns, 86_400_000_000_000);
    assert_eq!(hypertable.default_ttl_ns, Some(7_200_000_000_000));
    assert_eq!(ts.retention_ms, Some(7 * 86_400_000));

    let query = parse("DROP HYPERTABLE IF EXISTS metrics").unwrap();
    assert!(matches!(
        query,
        QueryExpr::DropTimeSeries(ts) if ts.name == "metrics" && ts.if_exists
    ));

    for sql in [
        "CREATE TIMESERIES metrics RETENTION 1 fortnights",
        "CREATE TIMESERIES metrics RETENTION 1 MAX",
        "CREATE TIMESERIES metrics RETENTION 1 AVG",
        "CREATE TIMESERIES metrics DOWNSAMPLE raw:",
        "CREATE HYPERTABLE metrics CHUNK_INTERVAL '1d'",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 42",
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 'nope'",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn test_parse_create_timeseries_with_session_clause() {
    // Positive: WITH SESSION_KEY <col> SESSION_GAP <duration> parses
    // and lands both fields on the AST. Combines with RETENTION to
    // exercise the in-loop ordering against the other clauses.
    let query =
        parse("CREATE TIMESERIES events RETENTION 7 d WITH SESSION_KEY user_id SESSION_GAP 30 m")
            .unwrap();
    let QueryExpr::CreateTimeSeries(ts) = query else {
        panic!("Expected CreateTimeSeriesQuery");
    };
    assert_eq!(ts.session_key.as_deref(), Some("user_id"));
    assert_eq!(ts.session_gap_ms, Some(30 * 60_000));
    assert_eq!(ts.retention_ms, Some(7 * 86_400_000));

    // Default (no WITH clause) leaves both fields None — confirms the
    // descriptor distinguishes "absent" from "zero".
    let query = parse("CREATE TIMESERIES events RETENTION 7 d").unwrap();
    let QueryExpr::CreateTimeSeries(ts) = query else {
        panic!("Expected CreateTimeSeriesQuery");
    };
    assert_eq!(ts.session_key, None);
    assert_eq!(ts.session_gap_ms, None);

    // Order-independence: WITH may appear before RETENTION.
    let query =
        parse("CREATE TIMESERIES events WITH SESSION_KEY uid SESSION_GAP 15 s RETENTION 1 d")
            .unwrap();
    let QueryExpr::CreateTimeSeries(ts) = query else {
        panic!("Expected CreateTimeSeriesQuery");
    };
    assert_eq!(ts.session_key.as_deref(), Some("uid"));
    assert_eq!(ts.session_gap_ms, Some(15_000));
    assert_eq!(ts.retention_ms, Some(86_400_000));

    // Negative parses — each malformed variant must error rather than
    // silently land a half-populated descriptor.
    for sql in [
        // Missing column ident after SESSION_KEY (i.e. "missing column").
        "CREATE TIMESERIES events WITH SESSION_KEY SESSION_GAP 30 m",
        // Missing SESSION_GAP duration (i.e. "missing duration").
        "CREATE TIMESERIES events WITH SESSION_KEY user_id",
        // SESSION_KEY without a SESSION_GAP follow-up is rejected even
        // if the user supplies something else afterwards.
        "CREATE TIMESERIES events WITH SESSION_KEY user_id RETENTION 1 d",
        // Bare WITH with no SESSION_KEY is rejected (no fallthrough).
        "CREATE TIMESERIES events WITH RETENTION 1 d",
    ] {
        assert!(parse(sql).is_err(), "{sql} should not parse");
    }

    // Non-timeseries kinds must reject the clause at parse time. The
    // CREATE TABLE / CREATE QUEUE / CREATE COLLECTION grammars do not
    // know SESSION_KEY, so the parser errors before construction.
    for sql in [
        "CREATE TABLE events (id INTEGER) WITH SESSION_KEY user_id SESSION_GAP 30 m",
        "CREATE QUEUE jobs WITH SESSION_KEY user_id SESSION_GAP 30 m",
        "CREATE COLLECTION rooms KIND blockchain WITH SESSION_KEY user_id SESSION_GAP 30 m",
    ] {
        assert!(
            parse(sql).is_err(),
            "{sql} should not parse on non-timeseries"
        );
    }
}

#[test]
fn test_parse_create_queue() {
    let query = parse("CREATE QUEUE tasks MAX_SIZE 1000 PRIORITY").unwrap();
    if let QueryExpr::CreateQueue(q) = query {
        assert_eq!(q.name, "tasks");
        assert_eq!(q.mode, reddb_types::queue_mode::QueueMode::Work);
        assert_eq!(q.max_size, Some(1000));
        assert!(q.priority);
        assert_eq!(q.max_attempts, 3);
        assert_eq!(q.dlq, None);
    } else {
        panic!("Expected CreateQueueQuery");
    }
}

#[test]
fn test_parse_queue_mode_ddl() {
    use reddb_types::queue_mode::QueueMode;

    let query = parse("CREATE QUEUE fanout_tasks FANOUT").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateQueue(q) if q.name == "fanout_tasks" && q.mode == QueueMode::Fanout
    ));

    let query = parse("CREATE QUEUE work_tasks WORK").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateQueue(q) if q.name == "work_tasks" && q.mode == QueueMode::Work
    ));

    let query = parse("CREATE QUEUE standard_tasks STANDARD").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateQueue(q) if q.name == "standard_tasks" && q.mode == QueueMode::Work
    ));

    let query = parse("CREATE QUEUE fifo_tasks FIFO").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateQueue(q) if q.name == "fifo_tasks" && q.mode == QueueMode::Work
    ));

    let query = parse("ALTER QUEUE fanout_tasks SET MODE FANOUT").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AlterQueue(q) if q.name == "fanout_tasks" && q.mode == Some(QueueMode::Fanout)
    ));

    let query = parse("ALTER QUEUE standard_tasks SET MODE STANDARD").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AlterQueue(q) if q.name == "standard_tasks" && q.mode == Some(QueueMode::Work)
    ));

    let query = parse("ALTER QUEUE fifo_tasks SET MODE FIFO").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AlterQueue(q) if q.name == "fifo_tasks" && q.mode == Some(QueueMode::Work)
    ));
}

#[test]
fn test_parse_create_queue_with_dlq_and_attempts() {
    let query = parse("CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 5").unwrap();
    if let QueryExpr::CreateQueue(q) = query {
        assert_eq!(q.name, "tasks");
        assert_eq!(q.dlq.as_deref(), Some("failed_tasks"));
        assert_eq!(q.max_attempts, 5);
    } else {
        panic!("Expected CreateQueueQuery");
    }
}

#[test]
fn test_parse_create_queue_with_events_rejected() {
    let err = parse("CREATE QUEUE tasks WITH EVENTS").expect_err("queue events must fail");
    assert!(
        err.to_string()
            .contains("queues cannot have event subscriptions"),
        "{err}"
    );
}

#[test]
fn test_parse_queue_control_and_group_command_forms() {
    use crate::ast::QueueSide;

    let query = parse("CREATE QUEUE IF NOT EXISTS tasks WITH TTL 2.5 s").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateQueue(q)
            if q.name == "tasks" && q.if_not_exists && q.ttl_ms == Some(2_500)
    ));

    for (sql, expected_ttl_ms) in [
        ("CREATE QUEUE q_ms WITH TTL 10 ms", 10),
        ("CREATE QUEUE q_min WITH TTL 2 mins", 120_000),
        ("CREATE QUEUE q_hr WITH TTL 3 hrs", 10_800_000),
        ("CREATE QUEUE q_day WITH TTL 1 day", 86_400_000),
        ("CREATE QUEUE q_default WITH TTL 4", 4_000),
    ] {
        let query = parse(sql).unwrap();
        assert!(matches!(
            query,
            QueryExpr::CreateQueue(q) if q.ttl_ms == Some(expected_ttl_ms)
        ));
    }

    let query = parse("CREATE QUEUE retries MAXATTEMPTS 0 MAXSIZE 10").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateQueue(q)
            if q.max_attempts == 1 && q.max_size == Some(10)
    ));

    let query = parse("QUEUE PEEK tasks 5").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Peek { queue, count })
            if queue == "tasks" && count == 5
    ));

    let query = parse("QUEUE PEEK tasks COUNT 5").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Peek { queue, count })
            if queue == "tasks" && count == 5
    ));

    let query = parse("QUEUE PEEK tasks").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Peek { queue, count })
            if queue == "tasks" && count == 1
    ));

    let query = parse("QUEUE LEN tasks").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Len { queue }) if queue == "tasks"
    ));

    let query = parse("QUEUE PURGE tasks").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Purge { queue }) if queue == "tasks"
    ));

    let query = parse("QUEUE MOVE FROM failed_jobs TO jobs WHERE attempts >= 3 LIMIT 100").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Move {
            source,
            destination,
            limit,
            filter: Some(_),
        }) if source == "failed_jobs" && destination == "jobs" && limit == 100
    ));

    let query = parse("QUEUE MOVE FROM failed_jobs TO jobs").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Move {
            source,
            destination,
            limit: 1,
            filter: None,
        }) if source == "failed_jobs" && destination == "jobs"
    ));

    let err = parse("QUEUE MOVE FROM failed_jobs TO jobs WHERE attempts >= 3")
        .expect_err("filtered queue move requires a limit");
    assert!(err.to_string().contains("LIMIT"), "{err}");

    let query = parse(
        "SELECT id, payload, attempts, last_error, enqueued_at FROM QUEUE failed_jobs WHERE attempts >= 3 LIMIT 50",
    )
    .unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueSelect(q)
            if q.queue == "failed_jobs"
                && q.columns == vec!["id", "payload", "attempts", "last_error", "enqueued_at"]
                && q.filter.is_some()
                && q.limit == Some(50)
    ));

    let query = parse("QUEUE GROUP CREATE tasks workers").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::GroupCreate { queue, group })
            if queue == "tasks" && group == "workers"
    ));

    let query = parse("QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 10").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::GroupRead {
            queue,
            group: Some(group),
            consumer,
            count,
            wait_ms: None,
        }) if queue == "tasks" && group == "workers" && consumer == "worker1" && count == 10
    ));

    let query = parse("QUEUE READ tasks CONSUMER worker1 COUNT 10").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::GroupRead {
            queue,
            group: None,
            consumer,
            count,
            wait_ms: None,
        }) if queue == "tasks" && consumer == "worker1" && count == 10
    ));

    let query = parse("QUEUE ACK tasks GROUP workers 'msg-1'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Ack {
            queue,
            group,
            message_id,
            delivery_id: None,
        }) if queue == "tasks" && group == "workers" && message_id == "msg-1"
    ));

    let query = parse("QUEUE NACK tasks GROUP workers 'msg-2'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Nack {
            queue,
            group,
            message_id,
            delivery_id: None,
            delay_ms: None,
        }) if queue == "tasks" && group == "workers" && message_id == "msg-2"
    ));

    let query = parse("QUEUE RPUSH tasks 'right' PRIORITY 9").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Push {
            queue,
            side: QueueSide::Right,
            priority: Some(9),
            ..
        }) if queue == "tasks"
    ));

    let query = parse("QUEUE POP tasks COUNT 3").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::Pop {
            queue,
            side: QueueSide::Left,
            count: 3,
        }) if queue == "tasks"
    ));

    let query = parse("DROP QUEUE tasks").unwrap();
    assert!(matches!(
        query,
        QueryExpr::DropQueue(q) if q.name == "tasks" && !q.if_exists
    ));

    for sql in [
        "CREATE QUEUE q WITH TTL 5 fortnights",
        "QUEUE READ tasks workers CONSUMER worker1",
        "QUEUE CLAIM tasks GROUP workers CONSUMER worker1",
        "QUEUE CLAIM tasks GROUP workers MIN_IDLE 1",
        "QUEUE ACK tasks GROUP workers",
        "QUEUE UNKNOWN tasks",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn test_parse_queue_read_wait_clause() {
    // PRD #718 slice A: `QUEUE READ … WAIT <duration>` parses with the
    // duration normalized to milliseconds; absence of WAIT keeps the
    // classic non-blocking semantics (`wait_ms = None`).
    let query = parse("QUEUE READ tasks GROUP workers CONSUMER worker1 WAIT 5s").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::GroupRead {
            queue,
            group: Some(group),
            consumer,
            count: 1,
            wait_ms: Some(5000),
        }) if queue == "tasks" && group == "workers" && consumer == "worker1"
    ));

    let query = parse("QUEUE READ tasks GROUP workers CONSUMER worker1").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::GroupRead {
            queue,
            group: Some(group),
            consumer,
            count: 1,
            wait_ms: None,
        }) if queue == "tasks" && group == "workers" && consumer == "worker1"
    ));

    // COUNT and WAIT compose without ambiguity.
    let query =
        parse("QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 3 WAIT 250ms").unwrap();
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::GroupRead {
            count: 3,
            wait_ms: Some(250),
            ..
        })
    ));

    for sql in [
        // WAIT with no duration is rejected (PRD #718 slice A acceptance).
        "QUEUE READ tasks GROUP workers CONSUMER worker1 WAIT",
        // WAIT after POP / PEEK is meaningless and must be rejected.
        "QUEUE POP tasks WAIT 5s",
        "QUEUE PEEK tasks WAIT 5s",
        "QUEUE POP tasks COUNT 2 WAIT 5s",
        "QUEUE PEEK tasks COUNT 2 WAIT 5s",
    ] {
        assert!(parse(sql).is_err(), "{sql} should not parse");
    }
}

#[test]
fn test_parse_queue_ack_nack_delivery_id_forms() {
    // ADR 0026: ACK/NACK accept the legacy tuple, the new `delivery_id`
    // handle, both (delivery_id wins downstream), and refuse neither.
    let cases: &[(&str, Option<&str>, Option<&str>, Option<&str>)] = &[
        // (rql, expected_group, expected_message_id, expected_delivery_id)
        (
            "QUEUE ACK tasks GROUP workers 'msg-1'",
            Some("workers"),
            Some("msg-1"),
            None,
        ),
        (
            "QUEUE ACK tasks WITH delivery_id = 'abc123'",
            Some(""),
            Some(""),
            Some("abc123"),
        ),
        (
            "QUEUE ACK tasks GROUP workers 'msg-1' WITH delivery_id = 'abc123'",
            Some("workers"),
            Some("msg-1"),
            Some("abc123"),
        ),
    ];
    for (rql, expected_group, expected_message, expected_delivery) in cases {
        let parsed = parse(rql).unwrap_or_else(|err| panic!("parse {rql:?}: {err:?}"));
        match parsed {
            QueryExpr::QueueCommand(QueueCommand::Ack {
                queue,
                group,
                message_id,
                delivery_id,
            }) => {
                assert_eq!(queue, "tasks", "queue mismatch for {rql:?}");
                assert_eq!(Some(group.as_str()), *expected_group, "group {rql:?}");
                assert_eq!(
                    Some(message_id.as_str()),
                    *expected_message,
                    "message_id {rql:?}",
                );
                assert_eq!(
                    delivery_id.as_deref(),
                    *expected_delivery,
                    "delivery_id {rql:?}",
                );
            }
            other => panic!("expected QueueCommand::Ack for {rql:?}, got {other:?}"),
        }
    }

    // NACK mirrors ACK — sanity-check one shape so the grammar stays in sync.
    let parsed = parse("QUEUE NACK tasks WITH delivery_id = 'xyz'").unwrap();
    assert!(matches!(
        parsed,
        QueryExpr::QueueCommand(QueueCommand::Nack {
            ref queue,
            ref group,
            ref message_id,
            delivery_id: Some(ref did),
            delay_ms: None,
        }) if queue == "tasks" && group.is_empty() && message_id.is_empty() && did == "xyz",
    ));

    // Neither handle — parse error.
    assert!(parse("QUEUE ACK tasks").is_err());
    assert!(parse("QUEUE NACK tasks").is_err());
    // Misspelled key inside WITH — parse error.
    assert!(parse("QUEUE ACK tasks WITH wrong = 'x'").is_err());
}

#[test]
fn test_parse_queue_push() {
    let query = parse("QUEUE PUSH tasks 'hello world'").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Push { queue, value, .. }) = query {
        assert_eq!(queue, "tasks");
        assert_eq!(
            value,
            reddb_types::types::Value::text("hello world".to_string())
        );
    } else {
        panic!("Expected QueueCommand::Push");
    }
}

#[test]
fn test_parse_queue_push_inline_json_literal() {
    let query = parse("QUEUE PUSH tasks {job: 'hello', retries: 3}").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Push { queue, value, .. }) = query {
        assert_eq!(queue, "tasks");
        match value {
            reddb_types::types::Value::Json(bytes) => {
                let json: reddb_types::json::Value = reddb_types::json::from_slice(&bytes)
                    .expect("queue payload json should decode");
                assert_eq!(
                    json.get("job").and_then(reddb_types::json::Value::as_str),
                    Some("hello")
                );
                assert_eq!(
                    json.get("retries")
                        .and_then(reddb_types::json::Value::as_i64),
                    Some(3)
                );
            }
            other => panic!("Expected JSON queue payload, got {other:?}"),
        }
    } else {
        panic!("Expected QueueCommand::Push");
    }
}

#[test]
fn test_parse_queue_pop() {
    let query = parse("QUEUE POP tasks").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Pop { queue, count, .. }) = query {
        assert_eq!(queue, "tasks");
        assert_eq!(count, 1);
    } else {
        panic!("Expected QueueCommand::Pop");
    }
}

#[test]
fn test_parse_queue_alias_sides() {
    let lpush = parse("QUEUE LPUSH tasks 'left'").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Push { side, .. }) = lpush {
        assert_eq!(side, crate::ast::QueueSide::Left);
    } else {
        panic!("Expected QueueCommand::Push");
    }

    let rpush = parse("QUEUE RPUSH tasks 'right'").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Push { side, .. }) = rpush {
        assert_eq!(side, crate::ast::QueueSide::Right);
    } else {
        panic!("Expected QueueCommand::Push");
    }

    let lpop = parse("QUEUE LPOP tasks").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Pop { side, .. }) = lpop {
        assert_eq!(side, crate::ast::QueueSide::Left);
    } else {
        panic!("Expected QueueCommand::Pop");
    }

    let rpop = parse("QUEUE RPOP tasks").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Pop { side, .. }) = rpop {
        assert_eq!(side, crate::ast::QueueSide::Right);
    } else {
        panic!("Expected QueueCommand::Pop");
    }
}

#[test]
fn test_parse_queue_pending() {
    let query = parse("QUEUE PENDING tasks GROUP workers").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Pending { queue, group }) = query {
        assert_eq!(queue, "tasks");
        assert_eq!(group, "workers");
    } else {
        panic!("Expected QueueCommand::Pending");
    }
}

#[test]
fn test_parse_queue_claim() {
    let query = parse("QUEUE CLAIM tasks GROUP workers CONSUMER worker2 MIN_IDLE 60000").unwrap();
    if let QueryExpr::QueueCommand(QueueCommand::Claim {
        queue,
        group,
        consumer,
        min_idle_ms,
    }) = query
    {
        assert_eq!(queue, "tasks");
        assert_eq!(group, "workers");
        assert_eq!(consumer, "worker2");
        assert_eq!(min_idle_ms, 60000);
    } else {
        panic!("Expected QueueCommand::Claim");
    }
}

#[test]
fn test_parse_create_tree() {
    let query = parse(
        "CREATE TREE org IN forest ROOT LABEL company TYPE root PROPERTIES {name: 'Acme'} MAX_CHILDREN 3",
    )
    .unwrap();
    if let QueryExpr::CreateTree(tree) = query {
        assert_eq!(tree.name, "org");
        assert_eq!(tree.collection, "forest");
        assert_eq!(tree.root.label, "company");
        assert_eq!(tree.root.node_type.as_deref(), Some("root"));
        assert_eq!(tree.default_max_children, 3);
        assert_eq!(tree.root.properties.len(), 1);
        assert_eq!(tree.root.properties[0].0, "name");
    } else {
        panic!("Expected CreateTreeQuery");
    }
}

#[test]
fn test_parse_tree_insert() {
    let query = parse(
        "TREE INSERT INTO forest.org PARENT 42 LABEL team TYPE branch PROPERTIES {name: 'A'} METADATA {owner: 'ops'} MAX_CHILDREN 5 POSITION FIRST",
    )
    .unwrap();
    if let QueryExpr::TreeCommand(TreeCommand::Insert {
        collection,
        tree_name,
        parent_id,
        node,
        position,
    }) = query
    {
        assert_eq!(collection, "forest");
        assert_eq!(tree_name, "org");
        assert_eq!(parent_id, 42);
        assert_eq!(node.label, "team");
        assert_eq!(node.node_type.as_deref(), Some("branch"));
        assert_eq!(node.max_children, Some(5));
        assert_eq!(node.properties.len(), 1);
        assert_eq!(node.metadata.len(), 1);
        assert_eq!(position, TreePosition::First);
    } else {
        panic!("Expected TreeCommand::Insert");
    }
}

#[test]
fn test_parse_tree_rebalance_dry_run() {
    let query = parse("TREE REBALANCE forest.org DRY RUN").unwrap();
    if let QueryExpr::TreeCommand(TreeCommand::Rebalance {
        collection,
        tree_name,
        dry_run,
    }) = query
    {
        assert_eq!(collection, "forest");
        assert_eq!(tree_name, "org");
        assert!(dry_run);
    } else {
        panic!("Expected TreeCommand::Rebalance");
    }
}

#[test]
fn test_parse_create_index_hash() {
    let query = parse("CREATE INDEX idx_email ON users (email) USING HASH").unwrap();
    if let QueryExpr::CreateIndex(ci) = query {
        assert_eq!(ci.name, "idx_email");
        assert_eq!(ci.table, "users");
        assert_eq!(ci.columns, vec!["email"]);
        assert_eq!(ci.method, crate::ast::IndexMethod::Hash);
        assert!(!ci.unique);
    } else {
        panic!("Expected CreateIndexQuery");
    }
}

#[test]
fn test_parse_create_unique_index() {
    let query = parse("CREATE UNIQUE INDEX idx_pk ON orders (id) USING HASH").unwrap();
    if let QueryExpr::CreateIndex(ci) = query {
        assert!(ci.unique);
        assert_eq!(ci.method, crate::ast::IndexMethod::Hash);
    } else {
        panic!("Expected CreateIndexQuery");
    }
}

#[test]
fn test_parse_search_spatial_radius() {
    let query = parse(
        "SEARCH SPATIAL RADIUS 48.8566 2.3522 10.0 COLLECTION sites COLUMN location LIMIT 50",
    )
    .unwrap();
    if let QueryExpr::SearchCommand(crate::ast::SearchCommand::SpatialRadius {
        center_lat,
        center_lon,
        radius_km,
        collection,
        limit,
        ..
    }) = query
    {
        assert!((center_lat - 48.8566).abs() < 0.001);
        assert!((center_lon - 2.3522).abs() < 0.001);
        assert!((radius_km - 10.0).abs() < 0.001);
        assert_eq!(collection, "sites");
        assert_eq!(limit, 50);
    } else {
        panic!("Expected SearchCommand::SpatialRadius");
    }
}

#[test]
fn test_parse_hll_commands() {
    let query = parse("CREATE HLL visitors").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(crate::ast::ProbabilisticCommand::CreateHll { .. })
    ));

    let query = parse("HLL ADD visitors 'user1' 'user2'").unwrap();
    if let QueryExpr::ProbabilisticCommand(crate::ast::ProbabilisticCommand::HllAdd {
        name,
        elements,
    }) = query
    {
        assert_eq!(name, "visitors");
        assert_eq!(elements, vec!["user1", "user2"]);
    } else {
        panic!("Expected HllAdd");
    }

    let query = parse("HLL COUNT visitors").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(crate::ast::ProbabilisticCommand::HllCount { .. })
    ));
}

#[test]
fn test_parse_auth_grant_revoke_and_alter_user_forms() {
    use crate::ast::{AlterUserAttribute, GrantObjectKind, GrantPrincipalRef};

    let query = parse("CREATE USER tenant1.alice WITH PASSWORD 'pw' ROLE write").unwrap();
    let QueryExpr::CreateUser(stmt) = query else {
        panic!("Expected CreateUser");
    };
    assert_eq!(stmt.tenant.as_deref(), Some("tenant1"));
    assert_eq!(stmt.username, "alice");
    assert_eq!(stmt.password, "pw");
    assert_eq!(stmt.role, "write");

    let query =
        parse("GRANT ALL PRIVILEGES ON DATABASE maindb TO PUBLIC WITH GRANT OPTION").unwrap();
    let QueryExpr::Grant(grant) = query else {
        panic!("Expected Grant");
    };
    assert!(grant.all);
    assert_eq!(grant.actions, vec!["ALL"]);
    assert_eq!(grant.object_kind, GrantObjectKind::Database);
    assert_eq!(grant.objects[0].name, "maindb");
    assert!(matches!(grant.principals[0], GrantPrincipalRef::Public));
    assert!(grant.with_grant_option);

    let query =
        parse("GRANT SELECT, UPDATE (name, email) ON TABLE public.users TO tenant1.alice").unwrap();
    let QueryExpr::Grant(grant) = query else {
        panic!("Expected Grant");
    };
    assert_eq!(grant.actions, vec!["SELECT", "UPDATE"]);
    assert_eq!(
        grant.columns.as_deref(),
        Some(&["name".to_string(), "email".to_string()][..])
    );
    assert_eq!(grant.object_kind, GrantObjectKind::Table);
    assert_eq!(grant.objects[0].schema.as_deref(), Some("public"));
    assert_eq!(grant.objects[0].name, "users");
    assert!(matches!(
        &grant.principals[0],
        GrantPrincipalRef::User { tenant: Some(t), name } if t == "tenant1" && name == "alice"
    ));

    let query = parse("REVOKE GRANT OPTION FOR USAGE ON SCHEMA analytics FROM analysts").unwrap();
    let QueryExpr::Revoke(revoke) = query else {
        panic!("Expected Revoke");
    };
    assert!(revoke.grant_option_for);
    assert_eq!(revoke.actions, vec!["USAGE"]);
    assert_eq!(revoke.object_kind, GrantObjectKind::Schema);
    assert!(matches!(
        &revoke.principals[0],
        GrantPrincipalRef::User { tenant: None, name } if name == "analysts"
    ));

    let query = parse(
        "ALTER USER tenant1.alice VALID UNTIL '2030-01-01' CONNECTION LIMIT 5 DISABLE SET search_path = 'public,analytics' ADD GROUP analysts DROP GROUP temp PASSWORD 'newpw'",
    )
    .unwrap();
    let QueryExpr::AlterUser(stmt) = query else {
        panic!("Expected AlterUser");
    };
    assert_eq!(stmt.tenant.as_deref(), Some("tenant1"));
    assert_eq!(stmt.username, "alice");
    assert!(
        matches!(stmt.attributes[0], AlterUserAttribute::ValidUntil(ref s) if s == "2030-01-01")
    );
    assert!(matches!(
        stmt.attributes[1],
        AlterUserAttribute::ConnectionLimit(5)
    ));
    assert!(matches!(stmt.attributes[2], AlterUserAttribute::Disable));
    assert!(
        matches!(stmt.attributes[3], AlterUserAttribute::SetSearchPath(ref s) if s == "public,analytics")
    );
    assert!(matches!(stmt.attributes[4], AlterUserAttribute::AddGroup(ref g) if g == "analysts"));
    assert!(matches!(stmt.attributes[5], AlterUserAttribute::DropGroup(ref g) if g == "temp"));
    assert!(matches!(stmt.attributes[6], AlterUserAttribute::Password(ref p) if p == "newpw"));

    let query = parse(
        "GRANT INSERT, DELETE, TRUNCATE, REFERENCES, EXECUTE ON FUNCTION public.recalc TO GROUP analysts, bob",
    )
    .unwrap();
    let QueryExpr::Grant(grant) = query else {
        panic!("Expected Grant");
    };
    assert_eq!(
        grant.actions,
        vec!["INSERT", "DELETE", "TRUNCATE", "REFERENCES", "EXECUTE"]
    );
    assert_eq!(grant.object_kind, GrantObjectKind::Function);
    assert_eq!(grant.objects[0].schema.as_deref(), Some("public"));
    assert!(matches!(
        &grant.principals[0],
        GrantPrincipalRef::Group(group) if group == "analysts"
    ));
    assert!(matches!(
        &grant.principals[1],
        GrantPrincipalRef::User { tenant: None, name } if name == "bob"
    ));

    let query = parse("REVOKE ALL ON public.users, audit.events FROM GROUP analysts").unwrap();
    let QueryExpr::Revoke(revoke) = query else {
        panic!("Expected Revoke");
    };
    assert!(revoke.all);
    assert_eq!(revoke.object_kind, GrantObjectKind::Table);
    assert_eq!(revoke.objects.len(), 2);
    assert!(matches!(
        &revoke.principals[0],
        GrantPrincipalRef::Group(group) if group == "analysts"
    ));

    let query = parse("ALTER USER bob ENABLE SET search_path TO 'public'").unwrap();
    let QueryExpr::AlterUser(stmt) = query else {
        panic!("Expected AlterUser");
    };
    assert_eq!(stmt.tenant, None);
    assert_eq!(stmt.username, "bob");
    assert!(matches!(stmt.attributes[0], AlterUserAttribute::Enable));
    assert!(
        matches!(stmt.attributes[1], AlterUserAttribute::SetSearchPath(ref s) if s == "public")
    );
}

#[test]
fn test_parse_iam_policy_forms() {
    use crate::ast::PolicyPrincipalRef;

    let query = parse("CREATE POLICY 'readonly' AS '{\"Statement\":[]}'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateIamPolicy { ref id, ref json }
            if id == "readonly" && json == "{\"Statement\":[]}"
    ));

    let query = parse("DROP POLICY 'readonly'").unwrap();
    assert!(matches!(query, QueryExpr::DropIamPolicy { ref id } if id == "readonly"));

    let query = parse("ATTACH POLICY 'readonly' TO USER tenant1.alice").unwrap();
    assert!(matches!(
        query,
        QueryExpr::AttachPolicy {
            ref policy_id,
            principal: PolicyPrincipalRef::User(ref user),
        } if policy_id == "readonly"
            && user.tenant.as_deref() == Some("tenant1")
            && user.username == "alice"
    ));

    let query = parse("DETACH POLICY 'readonly' FROM GROUP analysts").unwrap();
    assert!(matches!(
        query,
        QueryExpr::DetachPolicy {
            ref policy_id,
            principal: PolicyPrincipalRef::Group(ref group),
        } if policy_id == "readonly" && group == "analysts"
    ));

    let query = parse("SHOW POLICIES FOR GROUP analysts").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ShowPolicies {
            filter: Some(PolicyPrincipalRef::Group(ref group)),
        } if group == "analysts"
    ));

    let query =
        parse("SHOW EFFECTIVE PERMISSIONS FOR tenant1.alice ON table:public.orders").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ShowEffectivePermissions {
            ref user,
            resource: Some(ref resource),
        } if user.tenant.as_deref() == Some("tenant1")
            && user.username == "alice"
            && resource.kind == "table"
            && resource.name == "public.orders"
    ));

    let query = parse("SIMULATE tenant1.alice ACTION SELECT ON 'table:public.orders'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::SimulatePolicy {
            ref user,
            ref action,
            ref resource,
        } if user.tenant.as_deref() == Some("tenant1")
            && user.username == "alice"
            && action == "select"
            && resource.kind == "table"
            && resource.name == "public.orders"
    ));

    let query = parse("SHOW POLICIES").unwrap();
    assert!(matches!(query, QueryExpr::Table(ref tq) if tq.table == "red.policies"));

    let query = parse("SHOW POLICIES FOR USER alice").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ShowPolicies {
            filter: Some(PolicyPrincipalRef::User(ref user)),
        } if user.tenant.is_none() && user.username == "alice"
    ));

    let query = parse("SHOW EFFECTIVE PERMISSIONS FOR alice").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ShowEffectivePermissions {
            ref user,
            resource: None,
        } if user.tenant.is_none() && user.username == "alice"
    ));

    let query = parse("SIMULATE alice ACTION 'iam:PassRole' ON TABLE:public.orders").unwrap();
    assert!(matches!(
        query,
        QueryExpr::SimulatePolicy {
            ref user,
            ref action,
            ref resource,
        } if user.tenant.is_none()
            && user.username == "alice"
            && action == "iam:PassRole"
            && resource.kind == "table"
            && resource.name == "public.orders"
    ));

    for sql in [
        "ATTACH ROLE 'readonly' TO USER alice",
        "DETACH POLICY 'readonly' TO USER alice",
        "SHOW EFFECTIVE ACTIONS FOR alice",
        "SIMULATE alice ON SELECT ON table:public.orders",
        "SIMULATE alice ACTION SELECT ON 'missing-colon'",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn test_parse_auth_error_forms() {
    for sql in [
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
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn test_parse_migration_forms() {
    use crate::ast::ApplyMigrationTarget;

    let query = parse(
        "CREATE MIGRATION m2 DEPENDS ON m0, m1 BATCH 500 ROWS NO ROLLBACK AS CREATE TABLE accounts (id INTEGER)",
    )
    .unwrap();
    let QueryExpr::CreateMigration(migration) = query else {
        panic!("Expected CreateMigration");
    };
    assert_eq!(migration.name, "m2");
    assert_eq!(migration.depends_on, vec!["m0", "m1"]);
    assert_eq!(migration.batch_size, Some(500));
    assert!(migration.no_rollback);
    assert_eq!(migration.body, "CREATE TABLE accounts (id INTEGER)");

    let query =
        parse("CREATE MIGRATION m AS  UPDATE t SET a = 'it''s; b', n = 2.0 -- last'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateMigration(migration)
            if migration.body == "UPDATE t SET a = 'it''s; b', n = 2.0"
    ));

    let query = parse("APPLY MIGRATION * FOR TENANT tenant1").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ApplyMigration(apply)
            if matches!(apply.target, ApplyMigrationTarget::All)
                && apply.for_tenant.as_deref() == Some("tenant1")
    ));

    let query = parse("ROLLBACK MIGRATION m2").unwrap();
    assert!(matches!(query, QueryExpr::RollbackMigration(r) if r.name == "m2"));

    let query = parse("EXPLAIN MIGRATION m2").unwrap();
    assert!(matches!(query, QueryExpr::ExplainMigration(e) if e.name == "m2"));

    let query = parse("EXPLAIN MIGRATION *").unwrap();
    assert!(matches!(query, QueryExpr::ExplainMigration(e) if e.name == "*"));

    let query = parse("APPLY MIGRATION m2 FOR TENANT 'tenant-string'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ApplyMigration(apply)
            if matches!(apply.target, ApplyMigrationTarget::Named(ref name) if name == "m2")
                && apply.for_tenant.as_deref() == Some("tenant-string")
    ));

    let query = parse("CREATE MIGRATION m3 CREATE INDEX idx ON accounts (id)").unwrap();
    assert!(matches!(
        query,
        QueryExpr::CreateMigration(migration)
            if migration.name == "m3"
                && migration.depends_on.is_empty()
                && migration.batch_size.is_none()
                && !migration.no_rollback
                && migration.body == "CREATE INDEX idx ON accounts (id)"
    ));

    let err = parse("CREATE MIGRATION m4 BATCH 0 ROWS AS UPDATE accounts SET done = true")
        .expect_err("BATCH 0 ROWS must be rejected");
    assert!(
        err.to_string().contains("positive BATCH size"),
        "unexpected error: {err}"
    );

    for sql in [
        "APPLY m2",
        "APPLY MIGRATION * FOR m2",
        "APPLY MIGRATION * FOR TENANT 42",
        "CREATE MIGRATION m4 DEPENDS m3 AS SELECT 1",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn test_parse_probabilistic_command_matrix() {
    use crate::ast::ProbabilisticCommand;

    let query = parse("CREATE HLL IF NOT EXISTS visitors").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateHll {
            ref name,
            if_not_exists: true,
            ..
        }) if name == "visitors"
    ));

    let query = parse("HLL COUNT visitors signups").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllCount { ref names })
            if names == &vec!["visitors".to_string(), "signups".to_string()]
    ));

    let query = parse("HLL MERGE all_visitors visitors signups").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllMerge {
            ref dest,
            ref sources,
        }) if dest == "all_visitors"
            && sources == &vec!["visitors".to_string(), "signups".to_string()]
    ));

    let query = parse("HLL INFO visitors").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::HllInfo { ref name })
            if name == "visitors"
    ));

    let query = parse("DROP HLL IF EXISTS visitors").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::DropHll {
            ref name,
            if_exists: true,
        }) if name == "visitors"
    ));

    let query = parse("CREATE SKETCH IF NOT EXISTS freqs WIDTH 2048 DEPTH 7").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateSketch {
            ref name,
            width: 2048,
            depth: 7,
            if_not_exists: true,
        }) if name == "freqs"
    ));

    let query = parse("SKETCH ADD freqs 'red' 3").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchAdd {
            ref name,
            ref element,
            count: 3,
        }) if name == "freqs" && element == "red"
    ));

    let query = parse("SKETCH ADD freqs 'blue'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchAdd {
            ref name,
            ref element,
            count: 1,
        }) if name == "freqs" && element == "blue"
    ));

    let query = parse("SKETCH COUNT freqs 'red'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchCount {
            ref name,
            ref element,
        }) if name == "freqs" && element == "red"
    ));

    let query = parse("SKETCH MERGE total freqs other_freqs").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchMerge {
            ref dest,
            ref sources,
        }) if dest == "total" && sources == &vec!["freqs".to_string(), "other_freqs".to_string()]
    ));

    let query = parse("SKETCH INFO freqs").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::SketchInfo { ref name })
            if name == "freqs"
    ));

    let query = parse("DROP SKETCH IF EXISTS freqs").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::DropSketch {
            ref name,
            if_exists: true,
        }) if name == "freqs"
    ));

    let query = parse("CREATE FILTER IF NOT EXISTS seen CAPACITY 4096").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateFilter {
            ref name,
            capacity: 4096,
            if_not_exists: true,
        }) if name == "seen"
    ));

    let query = parse("FILTER ADD seen 'a'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterAdd {
            ref name,
            ref element,
        }) if name == "seen" && element == "a"
    ));

    let query = parse("FILTER CHECK seen 'a'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterCheck {
            ref name,
            ref element,
        }) if name == "seen" && element == "a"
    ));

    let query = parse("FILTER DELETE seen 'a'").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterDelete {
            ref name,
            ref element,
        }) if name == "seen" && element == "a"
    ));

    let query = parse("FILTER COUNT seen").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterCount { ref name })
            if name == "seen"
    ));

    let query = parse("FILTER INFO seen").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::FilterInfo { ref name })
            if name == "seen"
    ));

    let query = parse("DROP FILTER IF EXISTS seen").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::DropFilter {
            ref name,
            if_exists: true,
        }) if name == "seen"
    ));

    let query = parse("CREATE HLL visitors2").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateHll {
            ref name,
            if_not_exists: false,
            ..
        }) if name == "visitors2"
    ));

    let query = parse("CREATE SKETCH freqs2 DEPTH 3 WIDTH 512").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateSketch {
            ref name,
            width: 512,
            depth: 3,
            if_not_exists: false,
        }) if name == "freqs2"
    ));

    let query = parse("CREATE FILTER seen2").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::CreateFilter {
            ref name,
            capacity: 100_000,
            if_not_exists: false,
        }) if name == "seen2"
    ));

    let query = parse("DROP FILTER seen2").unwrap();
    assert!(matches!(
        query,
        QueryExpr::ProbabilisticCommand(ProbabilisticCommand::DropFilter {
            ref name,
            if_exists: false,
        }) if name == "seen2"
    ));

    for sql in [
        "HLL DESCRIBE visitors",
        "SKETCH DESCRIBE freqs",
        "FILTER DESCRIBE seen",
        "CREATE BLOOM seen",
        "DROP BLOOM seen",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn test_parse_transaction_control() {
    use crate::ast::TxnControl;

    // BEGIN (bare)
    assert!(matches!(
        parse("BEGIN").unwrap(),
        QueryExpr::TransactionControl(TxnControl::Begin(None))
    ));
    // BEGIN WORK
    assert!(matches!(
        parse("BEGIN WORK").unwrap(),
        QueryExpr::TransactionControl(TxnControl::Begin(None))
    ));
    // BEGIN TRANSACTION
    assert!(matches!(
        parse("BEGIN TRANSACTION").unwrap(),
        QueryExpr::TransactionControl(TxnControl::Begin(None))
    ));
    // START TRANSACTION
    assert!(matches!(
        parse("START TRANSACTION").unwrap(),
        QueryExpr::TransactionControl(TxnControl::Begin(None))
    ));

    // COMMIT + COMMIT WORK + COMMIT TRANSACTION
    for s in ["COMMIT", "COMMIT WORK", "COMMIT TRANSACTION"] {
        assert!(
            matches!(
                parse(s).unwrap(),
                QueryExpr::TransactionControl(TxnControl::Commit)
            ),
            "failed for {s}"
        );
    }

    // ROLLBACK + ROLLBACK WORK + ROLLBACK TRANSACTION
    for s in ["ROLLBACK", "ROLLBACK WORK", "ROLLBACK TRANSACTION"] {
        assert!(
            matches!(
                parse(s).unwrap(),
                QueryExpr::TransactionControl(TxnControl::Rollback)
            ),
            "failed for {s}"
        );
    }

    // SAVEPOINT name
    if let QueryExpr::TransactionControl(TxnControl::Savepoint(name)) =
        parse("SAVEPOINT sp1").unwrap()
    {
        assert_eq!(name, "sp1");
    } else {
        panic!("Expected Savepoint");
    }

    // RELEASE SAVEPOINT name
    if let QueryExpr::TransactionControl(TxnControl::ReleaseSavepoint(name)) =
        parse("RELEASE SAVEPOINT sp1").unwrap()
    {
        assert_eq!(name, "sp1");
    } else {
        panic!("Expected ReleaseSavepoint");
    }
    // RELEASE name (without SAVEPOINT keyword — PG accepts both)
    if let QueryExpr::TransactionControl(TxnControl::ReleaseSavepoint(name)) =
        parse("RELEASE sp2").unwrap()
    {
        assert_eq!(name, "sp2");
    } else {
        panic!("Expected ReleaseSavepoint");
    }

    // ROLLBACK TO SAVEPOINT name
    if let QueryExpr::TransactionControl(TxnControl::RollbackToSavepoint(name)) =
        parse("ROLLBACK TO SAVEPOINT sp1").unwrap()
    {
        assert_eq!(name, "sp1");
    } else {
        panic!("Expected RollbackToSavepoint");
    }
    // ROLLBACK TO name (without SAVEPOINT keyword)
    if let QueryExpr::TransactionControl(TxnControl::RollbackToSavepoint(name)) =
        parse("ROLLBACK TO sp3").unwrap()
    {
        assert_eq!(name, "sp3");
    } else {
        panic!("Expected RollbackToSavepoint");
    }
}

#[test]
fn test_parse_maintenance_commands() {
    use crate::ast::MaintenanceCommand as Mc;

    // VACUUM (no target)
    if let QueryExpr::MaintenanceCommand(Mc::Vacuum { target, full }) = parse("VACUUM").unwrap() {
        assert_eq!(target, None);
        assert!(!full);
    } else {
        panic!("Expected Vacuum");
    }

    // VACUUM users (table target)
    if let QueryExpr::MaintenanceCommand(Mc::Vacuum { target, full }) =
        parse("VACUUM users").unwrap()
    {
        assert_eq!(target, Some("users".to_string()));
        assert!(!full);
    } else {
        panic!("Expected Vacuum");
    }

    // VACUUM FULL
    if let QueryExpr::MaintenanceCommand(Mc::Vacuum { target, full }) =
        parse("VACUUM FULL").unwrap()
    {
        assert_eq!(target, None);
        assert!(full);
    } else {
        panic!("Expected Vacuum FULL");
    }

    // VACUUM FULL users
    if let QueryExpr::MaintenanceCommand(Mc::Vacuum { target, full }) =
        parse("VACUUM FULL users").unwrap()
    {
        assert_eq!(target, Some("users".to_string()));
        assert!(full);
    } else {
        panic!("Expected Vacuum FULL users");
    }

    // ANALYZE (no target)
    if let QueryExpr::MaintenanceCommand(Mc::Analyze { target }) = parse("ANALYZE").unwrap() {
        assert_eq!(target, None);
    } else {
        panic!("Expected Analyze");
    }

    // ANALYZE users
    if let QueryExpr::MaintenanceCommand(Mc::Analyze { target }) = parse("ANALYZE users").unwrap() {
        assert_eq!(target, Some("users".to_string()));
    } else {
        panic!("Expected Analyze users");
    }
}

#[test]
fn test_parse_schema_and_sequence_ddl() {
    // CREATE SCHEMA
    if let QueryExpr::CreateSchema(q) = parse("CREATE SCHEMA app").unwrap() {
        assert_eq!(q.name, "app");
        assert!(!q.if_not_exists);
    } else {
        panic!("Expected CreateSchema");
    }
    if let QueryExpr::CreateSchema(q) = parse("CREATE SCHEMA IF NOT EXISTS app").unwrap() {
        assert_eq!(q.name, "app");
        assert!(q.if_not_exists);
    } else {
        panic!("Expected CreateSchema IF NOT EXISTS");
    }

    // DROP SCHEMA
    if let QueryExpr::DropSchema(q) = parse("DROP SCHEMA app").unwrap() {
        assert_eq!(q.name, "app");
        assert!(!q.if_exists);
        assert!(!q.cascade);
    } else {
        panic!("Expected DropSchema");
    }
    if let QueryExpr::DropSchema(q) = parse("DROP SCHEMA IF EXISTS app CASCADE").unwrap() {
        assert_eq!(q.name, "app");
        assert!(q.if_exists);
        assert!(q.cascade);
    } else {
        panic!("Expected DropSchema IF EXISTS CASCADE");
    }

    // CREATE SEQUENCE — bare
    if let QueryExpr::CreateSequence(q) = parse("CREATE SEQUENCE s1").unwrap() {
        assert_eq!(q.name, "s1");
        assert_eq!(q.start, 1);
        assert_eq!(q.increment, 1);
        assert!(!q.if_not_exists);
    } else {
        panic!("Expected CreateSequence");
    }

    // CREATE SEQUENCE with START and INCREMENT
    if let QueryExpr::CreateSequence(q) =
        parse("CREATE SEQUENCE s1 START WITH 100 INCREMENT BY 5").unwrap()
    {
        assert_eq!(q.name, "s1");
        assert_eq!(q.start, 100);
        assert_eq!(q.increment, 5);
    } else {
        panic!("Expected CreateSequence with START/INCREMENT");
    }

    // Order agnostic (INCREMENT before START)
    if let QueryExpr::CreateSequence(q) = parse("CREATE SEQUENCE s1 INCREMENT 3 START 10").unwrap()
    {
        assert_eq!(q.start, 10);
        assert_eq!(q.increment, 3);
    } else {
        panic!("Expected CreateSequence reversed order");
    }

    // IF NOT EXISTS
    if let QueryExpr::CreateSequence(q) = parse("CREATE SEQUENCE IF NOT EXISTS s1").unwrap() {
        assert!(q.if_not_exists);
    } else {
        panic!("Expected CreateSequence IF NOT EXISTS");
    }

    // DROP SEQUENCE
    if let QueryExpr::DropSequence(q) = parse("DROP SEQUENCE s1").unwrap() {
        assert_eq!(q.name, "s1");
        assert!(!q.if_exists);
    } else {
        panic!("Expected DropSequence");
    }
    if let QueryExpr::DropSequence(q) = parse("DROP SEQUENCE IF EXISTS s1").unwrap() {
        assert!(q.if_exists);
    } else {
        panic!("Expected DropSequence IF EXISTS");
    }
}

#[test]
fn test_parse_copy_from_csv() {
    // Basic COPY: no options.
    if let QueryExpr::CopyFrom(q) = parse("COPY users FROM '/tmp/u.csv'").unwrap() {
        assert_eq!(q.table, "users");
        assert_eq!(q.path, "/tmp/u.csv");
        assert!(!q.has_header);
        assert_eq!(q.delimiter, None);
    } else {
        panic!("Expected CopyFrom");
    }

    // Short form with HEADER + DELIMITER outside WITH.
    if let QueryExpr::CopyFrom(q) =
        parse("COPY users FROM '/tmp/u.csv' DELIMITER ';' HEADER").unwrap()
    {
        assert_eq!(q.table, "users");
        assert_eq!(q.delimiter, Some(';'));
        assert!(q.has_header);
    } else {
        panic!("Expected CopyFrom with short options");
    }

    // PG-style WITH block.
    if let QueryExpr::CopyFrom(q) =
        parse("COPY users FROM '/tmp/u.csv' WITH (FORMAT = csv, HEADER = true, DELIMITER = ',')")
            .unwrap()
    {
        assert_eq!(q.delimiter, Some(','));
        assert!(q.has_header);
    } else {
        panic!("Expected CopyFrom with WITH block");
    }
}

#[test]
fn test_parse_view_ddl() {
    // CREATE VIEW
    if let QueryExpr::CreateView(q) =
        parse("CREATE VIEW active_users AS SELECT * FROM users").unwrap()
    {
        assert_eq!(q.name, "active_users");
        assert!(!q.materialized);
        assert!(!q.if_not_exists);
        assert!(!q.or_replace);
        // Body must be a Table query pointing at `users`.
        if let QueryExpr::Table(tq) = *q.query {
            assert_eq!(tq.table, "users");
        } else {
            panic!("Expected Table body");
        }
    } else {
        panic!("Expected CreateView");
    }

    // CREATE OR REPLACE VIEW
    if let QueryExpr::CreateView(q) = parse("CREATE OR REPLACE VIEW v AS SELECT id FROM t").unwrap()
    {
        assert!(q.or_replace);
        assert!(!q.materialized);
    } else {
        panic!("Expected CreateView OR REPLACE");
    }

    // CREATE MATERIALIZED VIEW IF NOT EXISTS
    if let QueryExpr::CreateView(q) =
        parse("CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS SELECT id FROM t").unwrap()
    {
        assert!(q.materialized);
        assert!(q.if_not_exists);
    } else {
        panic!("Expected CreateView MATERIALIZED IF NOT EXISTS");
    }

    // DROP VIEW
    if let QueryExpr::DropView(q) = parse("DROP VIEW v").unwrap() {
        assert_eq!(q.name, "v");
        assert!(!q.materialized);
        assert!(!q.if_exists);
    } else {
        panic!("Expected DropView");
    }

    // DROP MATERIALIZED VIEW IF EXISTS
    if let QueryExpr::DropView(q) = parse("DROP MATERIALIZED VIEW IF EXISTS mv").unwrap() {
        assert!(q.materialized);
        assert!(q.if_exists);
    } else {
        panic!("Expected DropView MATERIALIZED IF EXISTS");
    }

    // REFRESH MATERIALIZED VIEW
    if let QueryExpr::RefreshMaterializedView(q) = parse("REFRESH MATERIALIZED VIEW mv").unwrap() {
        assert_eq!(q.name, "mv");
    } else {
        panic!("Expected RefreshMaterializedView");
    }
}

/// Issue #583 slice 10 — `CREATE MATERIALIZED VIEW ... REFRESH EVERY <duration>`.
#[test]
fn test_parse_create_materialized_view_refresh_every() {
    // Seconds
    if let QueryExpr::CreateView(q) =
        parse("CREATE MATERIALIZED VIEW daily AS SELECT id FROM t REFRESH EVERY 5 s").unwrap()
    {
        assert!(q.materialized);
        assert_eq!(q.refresh_every_ms, Some(5_000));
    } else {
        panic!("Expected CreateView with REFRESH EVERY 5 s");
    }

    // Milliseconds
    if let QueryExpr::CreateView(q) =
        parse("CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY 250 ms").unwrap()
    {
        assert_eq!(q.refresh_every_ms, Some(250));
    } else {
        panic!("Expected CreateView with REFRESH EVERY 250 ms");
    }

    // Minutes
    if let QueryExpr::CreateView(q) =
        parse("CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY 2 m").unwrap()
    {
        assert_eq!(q.refresh_every_ms, Some(120_000));
    } else {
        panic!("Expected CreateView with REFRESH EVERY 2 m");
    }

    // REFRESH EVERY on a non-materialized view must error.
    let err = parse("CREATE VIEW v AS SELECT id FROM t REFRESH EVERY 5 s");
    assert!(
        err.is_err(),
        "REFRESH EVERY on non-materialized view should error: {err:?}"
    );

    // Missing duration must error.
    let err = parse("CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY");
    assert!(err.is_err(), "missing duration should error: {err:?}");

    // Bare REFRESH without EVERY must error.
    let err = parse("CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH 5 s");
    assert!(err.is_err(), "REFRESH without EVERY should error: {err:?}");

    // Omitting REFRESH EVERY keeps refresh-on-demand semantics.
    if let QueryExpr::CreateView(q) =
        parse("CREATE MATERIALIZED VIEW mv AS SELECT id FROM t").unwrap()
    {
        assert!(q.materialized);
        assert_eq!(q.refresh_every_ms, None);
    } else {
        panic!("Expected CreateView without REFRESH EVERY");
    }
}

#[test]
fn test_parse_partitioning_ddl() {
    use crate::ast::{AlterOperation, PartitionKind};

    // CREATE TABLE with PARTITION BY RANGE
    if let QueryExpr::CreateTable(t) =
        parse("CREATE TABLE events (id INT, ts INT) PARTITION BY RANGE (ts)").unwrap()
    {
        assert_eq!(t.name, "events");
        let spec = t.partition_by.expect("partition_by should be set");
        assert_eq!(spec.kind, PartitionKind::Range);
        assert_eq!(spec.column, "ts");
    } else {
        panic!("Expected CreateTable with PARTITION BY RANGE");
    }

    // CREATE TABLE with PARTITION BY LIST
    if let QueryExpr::CreateTable(t) =
        parse("CREATE TABLE logs (region TEXT) PARTITION BY LIST (region)").unwrap()
    {
        let spec = t.partition_by.unwrap();
        assert_eq!(spec.kind, PartitionKind::List);
        assert_eq!(spec.column, "region");
    } else {
        panic!("Expected LIST partition");
    }

    // CREATE TABLE with PARTITION BY HASH
    if let QueryExpr::CreateTable(t) =
        parse("CREATE TABLE shards (uid INT) PARTITION BY HASH (uid)").unwrap()
    {
        let spec = t.partition_by.unwrap();
        assert_eq!(spec.kind, PartitionKind::Hash);
    } else {
        panic!("Expected HASH partition");
    }

    // ALTER TABLE ... ATTACH PARTITION
    if let QueryExpr::AlterTable(q) =
        parse("ALTER TABLE events ATTACH PARTITION events_2024 FOR VALUES FROM (2024) TO (2025)")
            .unwrap()
    {
        assert_eq!(q.name, "events");
        match &q.operations[0] {
            AlterOperation::AttachPartition { child, bound } => {
                assert_eq!(child, "events_2024");
                assert!(bound.contains("FROM"));
                assert!(bound.contains("TO"));
            }
            other => panic!("Expected AttachPartition, got {:?}", other),
        }
    } else {
        panic!("Expected AlterTable");
    }

    // ALTER TABLE ... DETACH PARTITION
    if let QueryExpr::AlterTable(q) =
        parse("ALTER TABLE events DETACH PARTITION events_2024").unwrap()
    {
        match &q.operations[0] {
            AlterOperation::DetachPartition { child } => {
                assert_eq!(child, "events_2024");
            }
            other => panic!("Expected DetachPartition, got {:?}", other),
        }
    } else {
        panic!("Expected AlterTable");
    }
}

#[test]
fn test_parse_row_level_security_ddl() {
    use crate::ast::{AlterOperation, PolicyAction};

    // CREATE POLICY
    if let QueryExpr::CreatePolicy(q) =
        parse("CREATE POLICY owner_only ON users USING (owner_id = 1)").unwrap()
    {
        assert_eq!(q.name, "owner_only");
        assert_eq!(q.table, "users");
        assert_eq!(q.action, None);
        assert_eq!(q.role, None);
    } else {
        panic!("Expected CreatePolicy");
    }

    // CREATE POLICY with action + role
    if let QueryExpr::CreatePolicy(q) =
        parse("CREATE POLICY readonly ON t FOR SELECT TO analytics USING (public = 1)").unwrap()
    {
        assert_eq!(q.action, Some(PolicyAction::Select));
        assert_eq!(q.role.as_deref(), Some("analytics"));
    } else {
        panic!("Expected CreatePolicy with action + role");
    }

    // DROP POLICY
    if let QueryExpr::DropPolicy(q) = parse("DROP POLICY owner_only ON users").unwrap() {
        assert_eq!(q.name, "owner_only");
        assert_eq!(q.table, "users");
        assert!(!q.if_exists);
    } else {
        panic!("Expected DropPolicy");
    }

    // DROP POLICY IF EXISTS
    if let QueryExpr::DropPolicy(q) = parse("DROP POLICY IF EXISTS p ON t").unwrap() {
        assert!(q.if_exists);
    } else {
        panic!("Expected DropPolicy IF EXISTS");
    }

    // ALTER TABLE ENABLE ROW LEVEL SECURITY
    if let QueryExpr::AlterTable(q) = parse("ALTER TABLE users ENABLE ROW LEVEL SECURITY").unwrap()
    {
        assert!(matches!(
            q.operations[0],
            AlterOperation::EnableRowLevelSecurity
        ));
    } else {
        panic!("Expected ENABLE ROW LEVEL SECURITY");
    }

    // ALTER TABLE DISABLE ROW LEVEL SECURITY
    if let QueryExpr::AlterTable(q) = parse("ALTER TABLE users DISABLE ROW LEVEL SECURITY").unwrap()
    {
        assert!(matches!(
            q.operations[0],
            AlterOperation::DisableRowLevelSecurity
        ));
    } else {
        panic!("Expected DISABLE ROW LEVEL SECURITY");
    }
}

#[test]
fn test_parse_fdw_ddl() {
    // CREATE SERVER
    if let QueryExpr::CreateServer(q) =
        parse("CREATE SERVER mycsv FOREIGN DATA WRAPPER csv OPTIONS (base_path '/data')").unwrap()
    {
        assert_eq!(q.name, "mycsv");
        assert_eq!(q.wrapper, "csv");
        assert_eq!(q.options.len(), 1);
        assert_eq!(q.options[0].0, "base_path");
        assert_eq!(q.options[0].1, "/data");
    } else {
        panic!("Expected CreateServer");
    }

    // CREATE SERVER with IF NOT EXISTS + multiple options
    if let QueryExpr::CreateServer(q) =
        parse("CREATE SERVER IF NOT EXISTS s2 FOREIGN DATA WRAPPER csv OPTIONS (a 'x', b 'y')")
            .unwrap()
    {
        assert!(q.if_not_exists);
        assert_eq!(q.options.len(), 2);
    } else {
        panic!("Expected CreateServer IF NOT EXISTS");
    }

    // DROP SERVER
    if let QueryExpr::DropServer(q) = parse("DROP SERVER mycsv").unwrap() {
        assert_eq!(q.name, "mycsv");
        assert!(!q.if_exists);
        assert!(!q.cascade);
    } else {
        panic!("Expected DropServer");
    }

    // DROP SERVER IF EXISTS ... CASCADE
    if let QueryExpr::DropServer(q) = parse("DROP SERVER IF EXISTS mycsv CASCADE").unwrap() {
        assert!(q.if_exists);
        assert!(q.cascade);
    } else {
        panic!("Expected DropServer IF EXISTS CASCADE");
    }

    // CREATE FOREIGN TABLE
    if let QueryExpr::CreateForeignTable(q) = parse(
        "CREATE FOREIGN TABLE users (id INT, name TEXT) SERVER mycsv OPTIONS (path 'users.csv')",
    )
    .unwrap()
    {
        assert_eq!(q.name, "users");
        assert_eq!(q.server, "mycsv");
        assert_eq!(q.columns.len(), 2);
        assert_eq!(q.columns[0].name, "id");
        assert_eq!(q.columns[1].name, "name");
        assert_eq!(q.options.len(), 1);
        assert_eq!(q.options[0].0, "path");
    } else {
        panic!("Expected CreateForeignTable");
    }

    // DROP FOREIGN TABLE
    if let QueryExpr::DropForeignTable(q) = parse("DROP FOREIGN TABLE IF EXISTS users").unwrap() {
        assert_eq!(q.name, "users");
        assert!(q.if_exists);
    } else {
        panic!("Expected DropForeignTable");
    }
}

// ─────────────────────────────────────────────────────────────────────
// CTE / WITH clause parsing — issue #40.
//
// Top-level `parser::parse` now returns `QueryWithCte`. A leading
// `WITH` is consumed as a CTE prelude; everything else returns the
// `simple` shape with `with_clause: None`. Execution-side wiring is
// out of scope here (#41) — these tests only assert that the parser
// produces the right AST.
// ─────────────────────────────────────────────────────────────────────

#[test]
fn cte_no_with_clause_produces_simple_shape() {
    let parsed = super::parse("SELECT * FROM users").unwrap();
    assert!(parsed.with_clause.is_none());
    assert!(matches!(parsed.query, QueryExpr::Table(_)));
}

#[test]
fn cte_single_with_single_reference() {
    let parsed = super::parse(
        "WITH active AS (SELECT * FROM users WHERE status = 'active') \
         SELECT count(*) FROM active",
    )
    .unwrap();
    let with = parsed
        .with_clause
        .as_ref()
        .expect("with_clause should be Some");
    assert_eq!(with.ctes.len(), 1);
    assert_eq!(with.ctes[0].name, "active");
    assert!(with.ctes[0].columns.is_empty());
    assert!(!with.has_recursive);
    assert!(matches!(parsed.query, QueryExpr::Table(_)));
}

#[test]
fn cte_chained_definitions() {
    let parsed =
        super::parse("WITH a AS (SELECT * FROM t1), b AS (SELECT * FROM a) SELECT * FROM b")
            .unwrap();
    let with = parsed.with_clause.expect("with_clause should be Some");
    assert_eq!(with.ctes.len(), 2);
    assert_eq!(with.ctes[0].name, "a");
    assert_eq!(with.ctes[1].name, "b");
}

#[test]
fn cte_with_column_aliases() {
    let parsed =
        super::parse("WITH x(a, b) AS (SELECT id, name FROM users) SELECT * FROM x").unwrap();
    let with = parsed.with_clause.expect("with_clause should be Some");
    assert_eq!(with.ctes.len(), 1);
    assert_eq!(with.ctes[0].name, "x");
    assert_eq!(with.ctes[0].columns, vec!["a".to_string(), "b".to_string()]);
}

#[test]
fn cte_recursive_marker_propagates() {
    let parsed =
        super::parse("WITH RECURSIVE walk AS (SELECT * FROM nodes) SELECT * FROM walk").unwrap();
    let with = parsed.with_clause.expect("with_clause should be Some");
    assert!(with.has_recursive);
    assert!(with.ctes[0].recursive);
}

// --- Issue #87: hardening / DoS-limit tests --------------------

#[test]
fn dos_limit_input_too_large_is_structured() {
    use super::limits::ParserLimits;
    let limits = ParserLimits {
        max_input_bytes: 16,
        ..ParserLimits::default()
    };
    // The input is well over 16 bytes — must refuse before tokenizing.
    let err = super::Parser::with_limits("SELECT * FROM users WHERE x = 1", limits)
        .err()
        .expect("oversized input must error");
    assert!(matches!(
        err.kind,
        super::ParseErrorKind::InputTooLarge {
            limit_name: "max_input_bytes",
            value: 16,
        }
    ));
}

#[test]
fn dos_limit_identifier_too_long_is_structured() {
    use super::limits::ParserLimits;
    let limits = ParserLimits {
        max_identifier_chars: 8,
        ..ParserLimits::default()
    };
    // `userstable_long_identifier_name` is well over 8 chars; SELECT/FROM
    // are 6 and 4 chars respectively, both ≤ 8.
    let err = super::Parser::with_limits("SELECT * FROM userstable_long_identifier_name", limits)
        .and_then(|mut p| p.parse())
        .err()
        .expect("oversized ident must error");
    assert!(
        matches!(
            err.kind,
            super::ParseErrorKind::IdentifierTooLong {
                limit_name: "max_identifier_chars",
                ..
            }
        ),
        "kind: {:?}",
        err.kind
    );
}

#[test]
fn dos_limit_recursion_depth_is_structured() {
    use super::limits::ParserLimits;
    let limits = ParserLimits {
        max_depth: 8,
        ..ParserLimits::default()
    };
    // 50 nested parens = recursion depth 50, well past the cap of 8.
    let nested = format!("SELECT {}1{} FROM t", "(".repeat(50), ")".repeat(50));
    let mut parser = super::Parser::with_limits(&nested, limits).expect("ctor ok");
    let err = parser.parse().err().expect("deep nesting must error");
    assert!(matches!(
        err.kind,
        super::ParseErrorKind::DepthLimit {
            limit_name: "max_depth",
            value: 8,
        }
    ));
}

#[test]
fn dos_limit_token_budget_is_structured() {
    use super::limits::ParserLimits;
    let limits = ParserLimits {
        max_tokens: 8,
        ..ParserLimits::default()
    };
    let input = format!("SELECT a{} FROM t", " + a".repeat(16));
    let mut parser = super::Parser::with_limits(&input, limits).expect("ctor ok");
    let err = parser.parse().err().expect("token budget must error");
    assert!(matches!(
        err.kind,
        super::ParseErrorKind::TokenLimit {
            limit_name: "max_tokens",
            value: 8,
        }
    ));
}

/// Rows and list items count one at a time, wherever they stand. What follows
/// them, and everything else, still counts from the start of the statement.
#[test]
fn dos_limit_token_budget_counts_rows_and_list_items_one_at_a_time() {
    use super::limits::ParserLimits;
    let limits = ParserLimits {
        max_tokens: 24,
        ..ParserLimits::default()
    };
    let parse = |sql: &str| {
        super::Parser::with_limits(sql, limits)
            .expect("ctor ok")
            .parse_with_cte()
            .map_err(|error| error.kind)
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
            Some(super::ParseErrorKind::TokenLimit {
                limit_name: "max_tokens",
                value: 24,
            }),
            "{sql}"
        );
    }
}

#[test]
fn repeated_values_and_in_lists_share_statement_limits() {
    use crate::limits::{MAX_EXTRA_IN_TOKENS, MAX_VALUES_CELLS};
    let parse = |sql: &str| {
        super::Parser::new(sql)
            .unwrap()
            .parse_with_cte()
            .map(|_| ())
            .map_err(|err| err.kind)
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
            Err(super::ParseErrorKind::TokenLimit {
                limit_name: "max_values_cells",
                value: MAX_VALUES_CELLS,
            })
        );
    }

    // The final item stays in the ordinary token budget. Every earlier
    // expression costs three tokens plus the comma.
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
            Err(super::ParseErrorKind::TokenLimit {
                limit_name: "max_extra_in_tokens",
                value: MAX_EXTRA_IN_TOKENS,
            })
        );
    }
}

#[test]
fn dos_limit_flat_operator_chain_hits_default_token_budget() {
    let input = format!(
        "SELECT a{} FROM t",
        " + a".repeat(super::ParserLimits::default().max_tokens)
    );
    let err = super::parse(&input)
        .err()
        .expect("flat operator chain must hit token budget");
    assert!(
        matches!(
            err.kind,
            super::ParseErrorKind::TokenLimit {
                limit_name: "max_tokens",
                ..
            }
        ),
        "kind: {:?}",
        err.kind
    );
}

#[test]
fn fuzz_regression_sql_oom_shape_hits_default_token_budget() {
    let input = format!(
        "SELECT secreany.pay5{} FROM t",
        " / tmpa + r".repeat(super::ParserLimits::default().max_tokens)
    );
    let err = super::parse(&input)
        .err()
        .expect("fuzzed flat SQL shape must hit token budget");
    assert!(
        matches!(
            err.kind,
            super::ParseErrorKind::TokenLimit {
                limit_name: "max_tokens",
                ..
            }
        ),
        "kind: {:?}",
        err.kind
    );
}

#[test]
fn fuzz_regression_migration_body_token_budget_is_not_swallowed() {
    let body = "SELECT\nKV(INSERTCATESE, ApTLTEttt, ETOPOLOGICALSORT, "
        .repeat(super::ParserLimits::default().max_tokens);
    let input = format!("CREATE MIGRATION m AS {body}");
    let err = super::parse(&input)
        .err()
        .expect("long migration body must hit token budget");
    assert!(
        matches!(
            err.kind,
            super::ParseErrorKind::TokenLimit {
                limit_name: "max_tokens",
                ..
            }
        ),
        "kind: {:?}",
        err.kind
    );
}

fn decode_hex_fixture(hex: &str) -> Vec<u8> {
    let hex = hex.trim();
    assert_eq!(hex.len() % 2, 0, "hex fixture must contain whole bytes");
    hex.as_bytes()
        .chunks_exact(2)
        .map(|chunk| {
            let hi = (chunk[0] as char)
                .to_digit(16)
                .expect("hex fixture contains only hex digits");
            let lo = (chunk[1] as char)
                .to_digit(16)
                .expect("hex fixture contains only hex digits");
            ((hi << 4) | lo) as u8
        })
        .collect()
}

#[test]
fn fuzz_regression_issue_2099_migration_seeds_terminate() {
    for seed in [
        include_str!("fuzz_seeds/issue_2099_migration_1.hex"),
        include_str!("fuzz_seeds/issue_2099_migration_2.hex"),
    ] {
        let bytes = decode_hex_fixture(seed);
        let raw = std::str::from_utf8(&bytes).expect("reported fuzz seed is UTF-8");
        let (prefix_byte, tail) = bytes.split_first().expect("reported seed is nonempty");
        let prefixes = [
            "CREATE MIGRATION ",
            "APPLY MIGRATION ",
            "ROLLBACK MIGRATION ",
            "EXPLAIN MIGRATION ",
        ];
        let prefixed = format!(
            "{}{}",
            prefixes[usize::from(*prefix_byte) % prefixes.len()],
            std::str::from_utf8(tail).expect("reported seed tail is UTF-8")
        );
        // Mirror both calls made by the migration_parser fuzz target. These
        // malformed inputs must terminate with an error, without cloning an
        // exponentially growing expression tree (the fix landed in #2105).
        for input in [prefixed.as_str(), raw] {
            assert!(super::parse(input).is_err(), "malformed issue #2099 seed");
        }
    }
}

#[test]
fn fuzz_regression_issue_1479_migration_seed_terminates() {
    let bytes = decode_hex_fixture(include_str!("fuzz_seeds/issue_1479_migration_parser.hex"));
    let raw = std::str::from_utf8(&bytes).expect("fuzz seed is utf-8");

    let (prefix_byte, tail) = raw.as_bytes().split_first().expect("non-empty fuzz seed");
    let prefixes = [
        "CREATE MIGRATION ",
        "APPLY MIGRATION ",
        "ROLLBACK MIGRATION ",
        "EXPLAIN MIGRATION ",
    ];
    let tail = std::str::from_utf8(tail).expect("fuzz seed tail is utf-8");
    let prefixed = format!(
        "{}{}",
        prefixes[*prefix_byte as usize % prefixes.len()],
        tail
    );

    let _ = super::parse(&prefixed);
    let _ = super::parse(raw);
}

#[test]
fn fuzz_regression_issue_1479_sql_seed_terminates() {
    let bytes = decode_hex_fixture(include_str!("fuzz_seeds/issue_1479_sql_parser.hex"));
    let input = std::str::from_utf8(&bytes).expect("fuzz seed is utf-8");

    let err = super::parse(input)
        .err()
        .expect("fuzz seed must hit a bounded parser error");
    assert!(
        matches!(
            err.kind,
            super::ParseErrorKind::DepthLimit {
                limit_name: "max_depth",
                value: 16,
            }
        ),
        "kind: {:?}",
        err.kind
    );
}

#[test]
fn fuzz_regression_nested_select_kv_shape_hits_default_depth_limit() {
    let levels = super::ParserLimits::default().max_depth + 8;
    let mut input = String::from("SELECT ");
    for _ in 0..levels {
        input.push_str("KV(INSERTCATESE, ApTLTEttt, ETOPOLOGICALSORT, (SELECT ");
    }
    input.push('1');
    for _ in 0..levels {
        input.push_str("))");
    }

    let err = super::parse(&input)
        .err()
        .expect("nested SELECT/KV fuzz shape must hit recursion depth");
    assert!(
        matches!(
            err.kind,
            super::ParseErrorKind::DepthLimit {
                limit_name: "max_depth",
                ..
            }
        ),
        "kind: {:?}",
        err.kind
    );
}

#[test]
fn dos_limit_no_panic_on_pathological_input() {
    // Adversarial inputs return Err but never panic / OOM.
    let mut adversarial = "(".repeat(2_000);
    adversarial.push_str("SELECT 1");
    adversarial.push_str(&")".repeat(2_000));
    let _ = super::parse(&adversarial); // must return Err, not panic.

    let big = "x".repeat(10_000); // exceeds default 256 ident cap
    let _ = super::parse(&format!("SELECT {} FROM t", big));

    let huge = "a".repeat(2 * 1024 * 1024); // 2 MiB, exceeds 1 MiB cap
    let err = super::parse(&huge).err().expect("must reject");
    assert!(matches!(
        err.kind,
        super::ParseErrorKind::InputTooLarge { .. }
    ));
}

/// Parse on a thread that also holds the frames of a debug build.
fn parse_on_large_stack(sql: String) -> Result<(), String> {
    std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(move || super::parse(&sql).map(drop).map_err(|error| error.message))
        .expect("parser thread")
        .join()
        .expect("parser")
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
        parse_on_large_stack(allowed).unwrap_or_else(|error| panic!("{name}: {error}"));
        let error = parse_on_large_stack(refused).expect_err(name);
        assert!(error.contains("at most 256 joins"), "{name}: {error}");
    }

    // Parts that stand next to each other don't add up.
    let wide = select(200);
    for sql in [
        format!("{wide} UNION ALL {wide} UNION ALL {wide}"),
        format!("WITH a AS ({wide}), b AS ({wide}) {wide}"),
    ] {
        parse_on_large_stack(sql.clone()).unwrap_or_else(|error| panic!("{error}"));
    }
}

#[test]
fn dos_limit_chained_not_in_where_does_not_overflow_stack() {
    // Regression test for issue #91. Before the fix,
    // `parse_not_expr` recursed into itself for `NOT NOT NOT … x`
    // without entering the depth counter — only the leaf reached
    // `parse_expr_prec`'s `enter_depth()`, so a 10k-NOT payload
    // overflowed the Rust stack before the default depth guard could fire.
    //
    // We run on a generous-stack thread so that, in the unfixed
    // build, the test reliably reports the overflow as a panic
    // rather than aborting the whole test runner. With the fix,
    // the depth guard fires structurally and the inner thread
    // returns a `DepthLimit` error.
    let handle = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let mut sql = String::from("SELECT * FROM t WHERE ");
            for _ in 0..10_000 {
                sql.push_str("NOT ");
            }
            sql.push_str("x");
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

// ---------------------------------------------------------------------------
// Documented raw JSON literal forms (audit: cover every example we ship in
// docs and landing page so the docs cannot lie). Each test parses the exact
// string a user would copy from the doc and asserts the resulting AST.
// ---------------------------------------------------------------------------

#[test]
fn doc_form_queue_push_raw_json_literal() {
    // docs/data-models/queues.md:38, README.md:68
    let q = parse(r#"QUEUE PUSH tasks {"job":"process","id":123}"#).unwrap();
    let QueryExpr::QueueCommand(QueueCommand::Push { queue, value, .. }) = q else {
        panic!("expected Push");
    };
    assert_eq!(queue, "tasks");
    let reddb_types::types::Value::Json(bytes) = value else {
        panic!("expected Value::Json, got {value:?}");
    };
    let v: reddb_types::json::Value = reddb_types::json::from_slice(&bytes).unwrap();
    assert_eq!(v.get("job").and_then(|x| x.as_str()), Some("process"));
    assert_eq!(v.get("id").and_then(|x| x.as_i64()), Some(123));
}

#[test]
fn doc_form_queue_rpush_raw_json_literal() {
    // docs/data-models/queues.md:39
    let q = parse(r#"QUEUE RPUSH tasks {"job":"process","id":456}"#).unwrap();
    assert!(matches!(
        q,
        QueryExpr::QueueCommand(QueueCommand::Push { .. })
    ));
}

#[test]
fn doc_form_queue_lpush_raw_json_literal() {
    // docs/data-models/queues.md:42
    let q = parse(r#"QUEUE LPUSH tasks {"urgent":true}"#).unwrap();
    assert!(matches!(
        q,
        QueryExpr::QueueCommand(QueueCommand::Push { .. })
    ));
}

#[test]
fn doc_form_queue_push_raw_json_with_priority_suffix() {
    // docs/data-models/queues.md:45
    let q = parse(r#"QUEUE PUSH urgent_tasks {"job":"deploy"} PRIORITY 10"#).unwrap();
    let QueryExpr::QueueCommand(QueueCommand::Push {
        priority, value, ..
    }) = q
    else {
        panic!("expected Push");
    };
    assert_eq!(priority, Some(10));
    assert!(matches!(value, reddb_types::types::Value::Json(_)));
}

#[test]
fn queue_push_accepts_ordering_key_suffix() {
    let q = parse("QUEUE PUSH tasks 'job-1' KEY 'customer-42'").unwrap();
    let QueryExpr::QueueCommand(QueueCommand::Push { key, .. }) = q else {
        panic!("expected Push");
    };
    assert_eq!(key.as_deref(), Some("customer-42"));
}

#[test]
fn queue_push_accepts_dedup_suffix_and_queue_window_ddl() {
    let q = parse("QUEUE PUSH tasks 'job-1' DEDUP 'retry-42'").unwrap();
    let QueryExpr::QueueCommand(QueueCommand::Push { dedup_key, .. }) = q else {
        panic!("expected Push");
    };
    assert_eq!(dedup_key.as_deref(), Some("retry-42"));

    let create = parse("CREATE QUEUE tasks DEDUP_WINDOW 5 min").unwrap();
    let QueryExpr::CreateQueue(create) = create else {
        panic!("expected CreateQueue");
    };
    assert_eq!(create.dedup_window_ms, Some(300_000));

    let alter = parse("ALTER QUEUE tasks SET DEDUP_WINDOW 30 s").unwrap();
    let QueryExpr::AlterQueue(alter) = alter else {
        panic!("expected AlterQueue");
    };
    assert_eq!(alter.dedup_window_ms, Some(30_000));
}

#[test]
fn queue_push_rejects_key_with_delayed_availability() {
    for sql in [
        "QUEUE PUSH tasks 'job-1' KEY 'customer-42' DELAY 1s",
        "QUEUE PUSH tasks 'job-1' AVAILABLE AT 1735689600000 KEY 'customer-42'",
    ] {
        let err = parse(sql).expect_err("KEY plus delayed availability must fail");
        assert!(
            err.to_string()
                .contains("QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT"),
            "{sql}: {err}"
        );
    }
}

#[test]
fn doc_form_insert_document_with_raw_json_literal_in_values() {
    // README.md:44, landing +page.svelte:54/150/492
    let q =
        parse(r#"INSERT INTO logs DOCUMENT VALUES ({"level":"warn","ip":"10.0.0.1"})"#).unwrap();
    // We don't pin the exact AST shape — just prove it parses to *some* insert.
    match q {
        QueryExpr::Insert(_) => {}
        other => panic!(
            "expected Insert/InsertDocument, got: {:?}",
            std::mem::discriminant(&other)
        ),
    }
}

#[test]
fn doc_form_timeseries_insert_with_raw_json_tags_3_tuple() {
    // landing +page.svelte:59/497, data-types.ts:604, README.md:57
    let q = parse(
        r#"INSERT INTO cpu_metrics (metric, value, tags) VALUES ('cpu.idle', 95.2, {"host":"srv1"})"#,
    )
    .unwrap();
    assert!(matches!(q, QueryExpr::Insert(_)));
}

#[test]
fn doc_form_timeseries_insert_with_raw_json_tags_4_tuple() {
    // docs/data-models/timeseries.md:62
    let q = parse(
        r#"INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 94.8, {"host":"srv1"}, 1704067200000000000)"#,
    )
    .unwrap();
    assert!(matches!(q, QueryExpr::Insert(_)));
}

#[test]
fn doc_form_timeseries_multi_row_insert_with_raw_json_tags() {
    // docs/data-models/timeseries.md:69 — multi-row VALUES with raw JSON
    let q = parse(
        r#"INSERT INTO cpu_metrics (metric, value, tags) VALUES ('cpu.idle', 95.2, {"host":"srv1"}), ('cpu.busy', 4.8, {"host":"srv1"})"#,
    )
    .unwrap();
    assert!(matches!(q, QueryExpr::Insert(_)));
}

// ============================================================================
// KV DSL parser tests
// ============================================================================

#[test]
fn test_parse_kv_put_bare_key() {
    let q = parse("KV PUT name = 'alice'").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Put {
        collection,
        key,
        value,
        ttl_ms,
        if_not_exists,
        ..
    }) = q
    {
        assert_eq!(collection, "kv_default");
        assert_eq!(key, "name");
        assert_eq!(value, reddb_types::types::Value::text("alice"));
        assert_eq!(ttl_ms, None);
        assert!(!if_not_exists);
    } else {
        panic!("expected KvCommand::Put");
    }
}

#[test]
fn test_parse_kv_put_dotted_key() {
    let q = parse("KV PUT sessions.abc123 = 'data'").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Put {
        collection, key, ..
    }) = q
    {
        assert_eq!(collection, "sessions");
        assert_eq!(key, "abc123");
    } else {
        panic!("expected KvCommand::Put");
    }
}

#[test]
fn test_parse_kv_unquoted_colon_key_suggests_quoting() {
    let err = parse("KV GET characters:hansel").expect_err("unquoted colon key should fail");
    let message = err.to_string();
    assert!(
        message.contains("quote"),
        "expected quoting guidance, got {message}"
    );
    assert!(
        message.contains("'characters:hansel'"),
        "expected exact quoted key suggestion, got {message}"
    );
}

#[test]
fn test_parse_kv_put_with_expire() {
    let q = parse("KV PUT token = 'jwt-xyz' EXPIRE 30 s").unwrap();
    assert!(matches!(
        q,
        QueryExpr::KvCommand(KvCommand::Put {
            ttl_ms: Some(30_000),
            ..
        })
    ));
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
        let q = parse(sql).unwrap();
        assert!(
            matches!(q, QueryExpr::KvCommand(KvCommand::Put { ttl_ms: Some(ms), .. }) if ms == expected_ms),
            "failed for {sql}: expected {expected_ms} ms"
        );
    }
}

#[test]
fn test_parse_kv_put_if_not_exists() {
    let q = parse("KV PUT lock.deploy = 'free' IF NOT EXISTS").unwrap();
    assert!(matches!(
        q,
        QueryExpr::KvCommand(KvCommand::Put {
            if_not_exists: true,
            ..
        })
    ));
}

#[test]
fn test_parse_kv_put_with_tags() {
    let q = parse("KV PUT sessions.blob = 'data' TAGS [user:42, org:7]").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Put {
        collection,
        key,
        tags,
        ..
    }) = q
    {
        assert_eq!(collection, "sessions");
        assert_eq!(key, "blob");
        assert_eq!(tags, vec!["user:42".to_string(), "org:7".to_string()]);
    } else {
        panic!("expected KvCommand::Put");
    }
}

#[test]
fn test_parse_kv_invalidate_tags() {
    let q = parse("INVALIDATE TAGS [user:42, org:7] FROM sessions").unwrap();
    if let QueryExpr::KvCommand(KvCommand::InvalidateTags { collection, tags }) = q {
        assert_eq!(collection, "sessions");
        assert_eq!(tags, vec!["user:42".to_string(), "org:7".to_string()]);
    } else {
        panic!("expected KvCommand::InvalidateTags");
    }
}

#[test]
fn test_parse_kv_get_bare_key() {
    let q = parse("KV GET name").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Get {
        collection, key, ..
    }) = q
    {
        assert_eq!(collection, "kv_default");
        assert_eq!(key, "name");
    } else {
        panic!("expected KvCommand::Get");
    }
}

#[test]
fn test_parse_kv_get_dotted_key() {
    let q = parse("KV GET sessions.abc123").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Get {
        collection, key, ..
    }) = q
    {
        assert_eq!(collection, "sessions");
        assert_eq!(key, "abc123");
    } else {
        panic!("expected KvCommand::Get");
    }
}

#[test]
fn test_parse_watch_bare_key() {
    let q = parse("WATCH feature_flag").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Watch {
        collection,
        key,
        prefix,
        from_lsn,
        ..
    }) = q
    {
        assert_eq!(collection, "kv_default");
        assert_eq!(key, "feature_flag");
        assert!(!prefix);
        assert_eq!(from_lsn, None);
    } else {
        panic!("expected KvCommand::Watch");
    }
}

#[test]
fn test_parse_kv_watch_dotted_key() {
    let q = parse("KV WATCH sessions.abc123").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Watch {
        collection,
        key,
        prefix,
        from_lsn,
        ..
    }) = q
    {
        assert_eq!(collection, "sessions");
        assert_eq!(key, "abc123");
        assert!(!prefix);
        assert_eq!(from_lsn, None);
    } else {
        panic!("expected KvCommand::Watch");
    }
}

#[test]
fn test_parse_kv_watch_prefix() {
    let q = parse("WATCH account.*").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Watch {
        collection,
        key,
        prefix,
        from_lsn,
        ..
    }) = q
    {
        assert_eq!(collection, "kv_default");
        assert_eq!(key, "account");
        assert!(prefix);
        assert_eq!(from_lsn, None);
    } else {
        panic!("expected KvCommand::Watch");
    }
}

#[test]
fn test_parse_kv_watch_collection_prefix_from_lsn() {
    let q = parse("KV WATCH sessions.account.* FROM LSN 42").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Watch {
        collection,
        key,
        prefix,
        from_lsn,
        ..
    }) = q
    {
        assert_eq!(collection, "sessions");
        assert_eq!(key, "account");
        assert!(prefix);
        assert_eq!(from_lsn, Some(42));
    } else {
        panic!("expected KvCommand::Watch");
    }
}

#[test]
fn test_parse_kv_delete_bare_key() {
    let q = parse("KV DELETE name").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Delete {
        collection, key, ..
    }) = q
    {
        assert_eq!(collection, "kv_default");
        assert_eq!(key, "name");
    } else {
        panic!("expected KvCommand::Delete");
    }
}

#[test]
fn test_parse_kv_delete_dotted_key() {
    let q = parse("KV DELETE sessions.abc123").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Delete {
        collection, key, ..
    }) = q
    {
        assert_eq!(collection, "sessions");
        assert_eq!(key, "abc123");
    } else {
        panic!("expected KvCommand::Delete");
    }
}

#[test]
fn test_parse_kv_put_expire_and_if_not_exists() {
    let q = parse("KV PUT slot = 'v1' EXPIRE 5 s IF NOT EXISTS").unwrap();
    assert!(matches!(
        q,
        QueryExpr::KvCommand(KvCommand::Put {
            ttl_ms: Some(5_000),
            if_not_exists: true,
            ..
        })
    ));
}

#[test]
fn test_parse_kv_unknown_verb_errors() {
    let err = parse("KV SCAN prefix").expect_err("should fail");
    assert!(err.to_string().contains("PUT") || err.to_string().contains("GET"));
}

#[test]
fn test_parse_kv_incr_bare_key_default_by() {
    let q = parse("KV INCR hits").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Incr {
        collection,
        key,
        by,
        ttl_ms,
        ..
    }) = q
    {
        assert_eq!(collection, "kv_default");
        assert_eq!(key, "hits");
        assert_eq!(by, 1);
        assert_eq!(ttl_ms, None);
    } else {
        panic!("expected KvCommand::Incr");
    }
}

#[test]
fn test_parse_kv_incr_dotted_key_with_by() {
    let q = parse("KV INCR counters.page_views BY 5").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Incr {
        collection,
        key,
        by,
        ..
    }) = q
    {
        assert_eq!(collection, "counters");
        assert_eq!(key, "page_views");
        assert_eq!(by, 5);
    } else {
        panic!("expected KvCommand::Incr");
    }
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
            let query = parse(&format!("KV {verb} hits BY {literal}")).expect("valid step");
            assert!(
                matches!(query, QueryExpr::KvCommand(KvCommand::Incr { by, .. }) if by == sign * magnitude)
            );
        }
    }
}

#[test]
fn test_parse_kv_incr_with_expire() {
    let q = parse("KV INCR counters.rate BY 1 EXPIRE 60 s").unwrap();
    assert!(matches!(
        q,
        QueryExpr::KvCommand(KvCommand::Incr {
            by: 1,
            ttl_ms: Some(60_000),
            ..
        })
    ));
}

#[test]
fn test_parse_kv_decr_bare_key() {
    let q = parse("KV DECR stock").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Incr { by, .. }) = q {
        assert_eq!(by, -1);
    } else {
        panic!("expected KvCommand::Incr (DECR sugar)");
    }
}

#[test]
fn test_parse_kv_decr_with_by() {
    let q = parse("KV DECR inventory.item BY 3").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Incr { by, .. }) = q {
        assert_eq!(by, -3);
    } else {
        panic!("expected KvCommand::Incr with by=-3");
    }
}

#[test]
fn test_parse_put_config() {
    let q = parse("PUT CONFIG app feature_flag = true").unwrap();
    if let QueryExpr::ConfigCommand(ConfigCommand::Put {
        collection,
        key,
        value,
        value_type,
        ..
    }) = q
    {
        assert_eq!(collection, "app");
        assert_eq!(key, "feature_flag");
        assert_eq!(value, Value::Boolean(true));
        assert_eq!(value_type, None);
    } else {
        panic!("expected ConfigCommand::Put");
    }
}

#[test]
fn test_parse_rotate_config() {
    let q = parse("ROTATE CONFIG app api_key = 'v2' TYPE string").unwrap();
    if let QueryExpr::ConfigCommand(ConfigCommand::Rotate {
        collection,
        key,
        value,
        value_type,
        ..
    }) = q
    {
        assert_eq!(collection, "app");
        assert_eq!(key, "api_key");
        assert_eq!(value, Value::text("v2"));
        assert_eq!(value_type, Some(ConfigValueType::String));
    } else {
        panic!("expected ConfigCommand::Rotate");
    }
}

#[test]
fn test_parse_put_config_with_schema_type() {
    let q = parse("PUT CONFIG app feature_flag = true WITH TYPE bool").unwrap();
    if let QueryExpr::ConfigCommand(ConfigCommand::Put {
        collection,
        key,
        value,
        value_type,
        ..
    }) = q
    {
        assert_eq!(collection, "app");
        assert_eq!(key, "feature_flag");
        assert_eq!(value, Value::Boolean(true));
        assert_eq!(value_type, Some(ConfigValueType::Bool));
    } else {
        panic!("expected ConfigCommand::Put");
    }
}

#[test]
fn test_parse_config_secret_ref_and_resolve() {
    let q = parse("PUT CONFIG app api_key = SECRET_REF(vault, secrets.api_key)").unwrap();
    if let QueryExpr::ConfigCommand(ConfigCommand::Put { value, .. }) = q {
        let Value::Json(bytes) = value else {
            panic!("expected secret ref to parse as structured JSON");
        };
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["type"], "secret_ref");
        assert_eq!(json["store"], "vault");
        assert_eq!(json["collection"], "secrets");
        assert_eq!(json["key"], "api_key");
    } else {
        panic!("expected ConfigCommand::Put");
    }

    assert!(matches!(
        parse("RESOLVE CONFIG app api_key").unwrap(),
        QueryExpr::ConfigCommand(ConfigCommand::Resolve { .. })
    ));
}

#[test]
fn test_parse_config_list_watch_and_tags() {
    assert!(matches!(
        parse("LIST CONFIG app PREFIX feature LIMIT 10 OFFSET 2").unwrap(),
        QueryExpr::ConfigCommand(ConfigCommand::List {
            collection,
            prefix: Some(prefix),
            limit: Some(10),
            offset: 2,
        }) if collection == "app" && prefix == "feature"
    ));
    assert!(matches!(
        parse("WATCH CONFIG app PREFIX feature FROM LSN 7").unwrap(),
        QueryExpr::ConfigCommand(ConfigCommand::Watch {
            collection,
            key,
            prefix: true,
            from_lsn: Some(7),
        }) if collection == "app" && key == "feature"
    ));
    let q = parse("PUT CONFIG app feature = 'on' TAGS [scope:prod]").unwrap();
    assert!(matches!(
        q,
        QueryExpr::ConfigCommand(ConfigCommand::Put { tags, .. })
            if tags == vec!["scope:prod".to_string()]
    ));
}

#[test]
fn test_parse_get_delete_history_config() {
    assert!(matches!(
        parse("GET CONFIG app feature_flag").unwrap(),
        QueryExpr::ConfigCommand(ConfigCommand::Get { .. })
    ));
    assert!(matches!(
        parse("DELETE CONFIG app feature_flag").unwrap(),
        QueryExpr::ConfigCommand(ConfigCommand::Delete { .. })
    ));
    assert!(matches!(
        parse("HISTORY CONFIG app feature_flag").unwrap(),
        QueryExpr::ConfigCommand(ConfigCommand::History { .. })
    ));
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
        assert!(
            matches!(
                parse(sql).unwrap(),
                QueryExpr::ConfigCommand(ConfigCommand::InvalidVolatileOperation { .. })
            ),
            "{sql}"
        );
    }
}

#[test]
fn test_parse_vault_put_uses_vault_model() {
    let q = parse("VAULT PUT secrets.api_key = 'sk-test'").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Put {
        model,
        collection,
        key,
        ..
    }) = q
    {
        assert_eq!(model, reddb_types::catalog::CollectionModel::VAULT);
        assert_eq!(collection, "secrets");
        assert_eq!(key, "api_key");
    } else {
        panic!("expected Vault KvCommand::Put");
    }
}

#[test]
fn test_parse_unseal_vault_command() {
    let q = parse("UNSEAL VAULT secrets.api_key").unwrap();
    if let QueryExpr::KvCommand(KvCommand::Reveal {
        collection,
        key,
        version,
    }) = q
    {
        assert_eq!(collection, "secrets");
        assert_eq!(key, "api_key");
        assert_eq!(version, None);
    } else {
        panic!("expected Vault KvCommand::Reveal");
    }
}

#[test]
fn test_parse_vault_unseal_command() {
    let q = parse("VAULT UNSEAL secrets.api_key").unwrap();
    assert!(matches!(
        q,
        QueryExpr::KvCommand(KvCommand::Reveal { collection, key, version })
            if collection == "secrets" && key == "api_key" && version.is_none()
    ));
}

#[test]
fn test_parse_vault_lifecycle_commands() {
    assert!(matches!(
        parse("ROTATE VAULT secrets.api_key = 'v2'").unwrap(),
        QueryExpr::KvCommand(KvCommand::Rotate { collection, key, .. })
            if collection == "secrets" && key == "api_key"
    ));
    assert!(matches!(
        parse("HISTORY VAULT secrets.api_key").unwrap(),
        QueryExpr::KvCommand(KvCommand::History { collection, key })
            if collection == "secrets" && key == "api_key"
    ));
    assert!(matches!(
        parse("PURGE VAULT secrets.api_key").unwrap(),
        QueryExpr::KvCommand(KvCommand::Purge { collection, key })
            if collection == "secrets" && key == "api_key"
    ));
    assert!(matches!(
        parse("UNSEAL VAULT secrets.api_key VERSION 1").unwrap(),
        QueryExpr::KvCommand(KvCommand::Reveal { collection, key, version: Some(1) })
            if collection == "secrets" && key == "api_key"
    ));
}

#[test]
fn test_parse_vault_list_and_watch() {
    assert!(matches!(
        parse("KV LIST settings PREFIX 'feature.' LIMIT 10 OFFSET 2").unwrap(),
        QueryExpr::KvCommand(KvCommand::List {
            model: reddb_types::catalog::CollectionModel::KV,
            collection,
            prefix: Some(prefix),
            limit: Some(10),
            offset: 2,
            as_json: false,
        }) if collection == "settings" && prefix == "feature."
    ));
    assert!(matches!(
        parse("LIST KV settings PREFIX feature LIMIT 10 OFFSET 2").unwrap(),
        QueryExpr::KvCommand(KvCommand::List {
            model: reddb_types::catalog::CollectionModel::KV,
            collection,
            prefix: Some(prefix),
            limit: Some(10),
            offset: 2,
            as_json: false,
        }) if collection == "settings" && prefix == "feature"
    ));
    assert!(matches!(
        parse("KV LIST settings PREFIX feature AS JSON").unwrap(),
        QueryExpr::KvCommand(KvCommand::List {
            model: reddb_types::catalog::CollectionModel::KV,
            collection,
            prefix: Some(prefix),
            as_json: true,
            ..
        }) if collection == "settings" && prefix == "feature"
    ));
    assert!(matches!(
        parse("LIST VAULT secrets PREFIX api LIMIT 10 OFFSET 2").unwrap(),
        QueryExpr::KvCommand(KvCommand::List {
            model: reddb_types::catalog::CollectionModel::VAULT,
            collection,
            prefix: Some(prefix),
            limit: Some(10),
            offset: 2,
            as_json: false,
        }) if collection == "secrets" && prefix == "api"
    ));
    assert!(matches!(
        parse("VAULT LIST secrets PREFIX api LIMIT 10 OFFSET 2").unwrap(),
        QueryExpr::KvCommand(KvCommand::List {
            model: reddb_types::catalog::CollectionModel::VAULT,
            collection,
            prefix: Some(prefix),
            limit: Some(10),
            offset: 2,
            as_json: false,
        }) if collection == "secrets" && prefix == "api"
    ));
    assert!(matches!(
        parse("WATCH VAULT secrets PREFIX api FROM LSN 7").unwrap(),
        QueryExpr::KvCommand(KvCommand::Watch {
            model: reddb_types::catalog::CollectionModel::VAULT,
            collection,
            key,
            prefix: true,
            from_lsn: Some(7),
        }) if collection == "secrets" && key == "api"
    ));
}

// ============================================================================
// Depth-cap conformance — issue #1255
//
// Expression and subquery nesting paths are depth-bounded through the
// shared `Parser::enter_depth` / `Parser::exit_depth` mechanism and
// `ParserLimits::max_depth` (default 16).  Feeding input nested past
// that cap must return a bounded `ParseError` mentioning "max_depth" —
// never a panic or stack overflow.  Mirrors the `json_literal_table`
// DoS tests as prior art.
// ============================================================================

#[test]
fn dos_expr_paren_nesting_depth_exceeded() {
    // 200 layers of parentheses — exceeds the default max_depth (16).
    let open: String = "(".repeat(200);
    let close: String = ")".repeat(200);
    let sql = format!("SELECT * FROM t WHERE x = {}1{}", open, close);
    let err = parse(&sql).expect_err("expected depth-limit error for expression nesting");
    assert!(
        err.to_string().contains("max_depth"),
        "expected depth error mentioning 'max_depth', got: {}",
        err
    );
}

#[test]
fn dos_expr_paren_nesting_at_cap_passes() {
    // 10 layers — well under the default max_depth cap of 16.
    let open: String = "(".repeat(10);
    let close: String = ")".repeat(10);
    let sql = format!("SELECT * FROM t WHERE x = {}1{}", open, close);
    parse(&sql).expect("10 levels of paren nesting must parse");
}

#[test]
fn dos_filter_not_nesting_depth_exceeded() {
    // 200 chained NOTs — each recurse through `parse_not_expr` which
    // calls `enter_depth`, so this hits the default max_depth (16) cap.
    let nots: String = "NOT ".repeat(200);
    let sql = format!("SELECT * FROM t WHERE {}x = 1", nots);
    let err = parse(&sql).expect_err("expected depth-limit error for NOT nesting");
    assert!(
        err.to_string().contains("max_depth"),
        "expected depth error mentioning 'max_depth', got: {}",
        err
    );
}

#[test]
fn dos_filter_not_nesting_at_cap_passes() {
    // 5 levels of NOT — well under the default max_depth cap of 16.
    let nots: String = "NOT ".repeat(5);
    let sql = format!("SELECT * FROM t WHERE {}x = 1", nots);
    parse(&sql).expect("5 levels of NOT nesting must parse");
}

#[test]
fn dos_subquery_nesting_depth_exceeded() {
    // Build `SELECT (SELECT (SELECT … FROM t) FROM t) FROM t` × 200.
    // Each SELECT level enters `parse_select_query` (→ enter_depth)
    // and the wrapping expression enters `parse_expr_prec`
    // (→ enter_depth again), so depth accumulates quickly.
    let mut inner = "SELECT 1 FROM t".to_string();
    for _ in 0..200 {
        inner = format!("SELECT ({}) FROM t", inner);
    }
    let sql = format!("SELECT ({}) FROM t", inner);
    let err = parse(&sql).expect_err("expected depth-limit error for subquery nesting");
    assert!(
        err.to_string().contains("max_depth"),
        "expected depth error mentioning 'max_depth', got: {}",
        err
    );
}

#[test]
fn dos_subquery_nesting_at_cap_passes() {
    // 3 levels — well under the default max_depth cap.
    let sql = "SELECT (SELECT (SELECT 1 FROM t) FROM t) FROM t";
    parse(sql).expect("3 levels of subquery nesting must parse");
}

#[test]
fn test_parse_canonical_vault_reveal_and_secret_namespaces() {
    for sql in [
        "VAULT REVEAL app.api.token VERSION 2",
        "REVEAL VAULT app.api.token VERSION 2",
    ] {
        assert!(
            matches!(parse(sql).expect("reveal"), QueryExpr::KvCommand(KvCommand::Reveal { collection, key, version: Some(2) }) if collection == "app" && key == "api.token")
        );
    }
    for (reference, expected_path) in [
        ("$secrets.app.api.token", "app/api.token"),
        ("$secrets.default.api.token", "red.vault/api.token"),
        ("$secrets.red.vault.api.token", "red.vault/api.token"),
        ("$secrets.platform.app.api.token", "platform/app.api.token"),
        ("$secret.api.token", "red.vault/api.token"),
    ] {
        let QueryExpr::Table(query) =
            parse(&format!("SELECT {reference} AS value")).expect("reference")
        else {
            panic!("table query");
        };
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
fn queue_ack_batch_is_bounded_and_keeps_single_ack_syntax() {
    let query = parse("QUEUE ACK tasks BATCH GROUP workers ('one', 'two')").expect("batch");
    assert!(
        matches!(query, QueryExpr::QueueCommand(QueueCommand::AckBatch { queue, group, message_ids })
        if queue == "tasks" && group == "workers" && message_ids == ["one", "two"])
    );
    for bad in [
        "QUEUE ACK tasks BATCH GROUP workers ()",
        "QUEUE ACK tasks BATCH GROUP workers ('one',)",
    ] {
        assert!(parse(bad).is_err());
    }
    let ids = vec!["'one'"; 256].join(",");
    assert!(parse(&format!("QUEUE ACK tasks BATCH GROUP workers ({ids})")).is_ok());
    assert!(parse(&format!(
        "QUEUE ACK tasks BATCH GROUP workers ({ids}, 'extra')"
    ))
    .is_err());
    assert!(matches!(
        parse("QUEUE ACK tasks GROUP workers 'one'").expect("legacy"),
        QueryExpr::QueueCommand(QueueCommand::Ack { .. })
    ));
}

#[test]
fn queue_push_batch_is_bounded_and_keeps_single_push_syntax() {
    let query = parse("QUEUE PUSH tasks BATCH ('one', 'two', 'three')").expect("batch");
    assert!(matches!(
        query,
        QueryExpr::QueueCommand(QueueCommand::PushBatch { queue, values, side, .. })
        if queue == "tasks"
            && side == crate::ast::QueueSide::Right
            && values == [Value::text("one"), Value::text("two"), Value::text("three")]
    ));
    let lbatch = parse("QUEUE LPUSH tasks BATCH ('a', 'b') KEY 'k1'").expect("lpush batch");
    assert!(matches!(
        lbatch,
        QueryExpr::QueueCommand(QueueCommand::PushBatch { side, key, .. })
        if side == crate::ast::QueueSide::Left && key.as_deref() == Some("k1")
    ));
    for bad in [
        "QUEUE PUSH tasks BATCH ()",
        "QUEUE PUSH tasks BATCH ('one',)",
        "QUEUE PUSH tasks BATCH ('one', 'two') DEDUP 'dup1'",
    ] {
        assert!(parse(bad).is_err(), "expected parse error for: {bad}");
    }
    let vals = vec!["'x'"; 256].join(",");
    assert!(parse(&format!("QUEUE PUSH tasks BATCH ({vals})")).is_ok());
    assert!(parse(&format!("QUEUE PUSH tasks BATCH ({vals}, 'extra')")).is_err());
    // Single literal string 'BATCH' still parses as regular single Push.
    assert!(matches!(
        parse("QUEUE PUSH tasks 'BATCH'").expect("single literal BATCH"),
        QueryExpr::QueueCommand(QueueCommand::Push { value, .. }) if value == Value::text("BATCH")
    ));
}

#[test]
fn queue_lease_durability_ddl_parses_for_create_and_alter() {
    use crate::ast::QueueLeaseDurability;
    let def = parse("CREATE QUEUE q_default").expect("default");
    assert!(matches!(
        def,
        QueryExpr::CreateQueue(cq) if cq.lease_durability == QueueLeaseDurability::Durable
    ));
    let vol = parse("CREATE QUEUE q_fast LEASE_DURABILITY VOLATILE MAX_ATTEMPTS 5")
        .expect("volatile create");
    assert!(matches!(
        vol,
        QueryExpr::CreateQueue(cq)
        if cq.name == "q_fast"
            && cq.lease_durability == QueueLeaseDurability::Volatile
            && cq.max_attempts == 5
    ));
    let alt = parse("ALTER QUEUE q_fast SET LEASE_DURABILITY DURABLE").expect("alter durable");
    assert!(matches!(
        alt,
        QueryExpr::AlterQueue(aq)
        if aq.name == "q_fast" && aq.lease_durability == Some(QueueLeaseDurability::Durable)
    ));
    assert!(parse("CREATE QUEUE q_bad LEASE_DURABILITY MAGIC").is_err());
    assert!(parse("ALTER QUEUE q_bad SET LEASE_DURABILITY MAGIC").is_err());
}

#[test]
fn queue_group_seek_ddl_parses_all_targets() {
    use crate::ast::QueueGroupSeekTarget;
    for (sql, expected) in [
        (
            "QUEUE GROUP SEEK events analytics TO EARLIEST",
            QueueGroupSeekTarget::Earliest,
        ),
        (
            "QUEUE GROUP SEEK events analytics TO BEGINNING",
            QueueGroupSeekTarget::Earliest,
        ),
        (
            "QUEUE GROUP SEEK events analytics EARLIEST",
            QueueGroupSeekTarget::Earliest,
        ),
        (
            "QUEUE GROUP SEEK events analytics TO LATEST",
            QueueGroupSeekTarget::Latest,
        ),
        (
            "QUEUE GROUP SEEK events analytics TO END",
            QueueGroupSeekTarget::Latest,
        ),
        (
            "QUEUE GROUP SEEK events analytics TO OFFSET 0",
            QueueGroupSeekTarget::Offset(0),
        ),
        (
            "QUEUE GROUP SEEK events analytics TO OFFSET 42",
            QueueGroupSeekTarget::Offset(42),
        ),
        (
            "QUEUE GROUP SEEK events analytics TO POSITION 4294967300",
            QueueGroupSeekTarget::Position(4_294_967_300),
        ),
        (
            "QUEUE GROUP SEEK events analytics TO POSITION '9223372036854775817'",
            QueueGroupSeekTarget::Position(9_223_372_036_854_775_817),
        ),
    ] {
        let parsed = parse(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
        assert!(
            matches!(
                parsed,
                QueryExpr::QueueCommand(QueueCommand::GroupSeek {
                    ref queue,
                    ref group,
                    target,
                }) if queue == "events" && group == "analytics" && target == expected
            ),
            "unexpected AST for `{sql}`: {parsed:?}"
        );
    }
    assert!(parse("QUEUE GROUP SEEK events analytics TO OFFSET -1").is_err());
    assert!(parse("QUEUE GROUP SEEK events analytics TO POSITION -5").is_err());
    assert!(parse("QUEUE GROUP SEEK events analytics TO NOWHERE").is_err());
}

#[test]
fn hash_is_a_column_in_dex_migrations_and_queries() {
    let QueryExpr::CreateTable(table) = parse(
        "CREATE TABLE password (email TEXT NOT NULL PRIMARY KEY, \
         hash BYTEA NOT NULL, username TEXT NOT NULL, user_id TEXT NOT NULL)",
    )
    .unwrap() else {
        panic!("expected password table");
    };
    assert_eq!(table.columns[1].name, "hash");
    assert!(table.columns[1].not_null);

    let QueryExpr::Insert(row) =
        parse("INSERT INTO password (email, hash) VALUES ('a', 'b')").unwrap()
    else {
        panic!("expected insert");
    };
    assert_eq!(row.columns, ["email", "hash"]);

    let QueryExpr::Table(query) =
        parse("SELECT hash FROM password WHERE hash IS NOT NULL").unwrap()
    else {
        panic!("expected select");
    };
    assert!(
        matches!(
            &query.columns[0],
            Projection::Field(FieldRef::TableColumn { table, column }, _)
                if table.is_empty() && column == "hash"
        ),
        "{:?}",
        query.columns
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
    let QueryExpr::Insert(query) =
        parse("INSERT INTO migrations (num, at) VALUES ($1, now())").unwrap()
    else {
        panic!("expected migration insert");
    };
    assert_eq!(query.values, [vec![Value::Null, Value::Null]]);
    let clock = &query.value_exprs[0][1];
    assert!(crate::sql_lowering::is_insert_current_timestamp(clock));
    assert!(crate::sql_lowering::fold_expr_to_value(clock.clone()).is_err());
    assert!(parse("INSERT INTO migrations (num, at) VALUES (1, now(1))").is_err());
}

#[test]
fn dex_refresh_column_and_statement_do_not_conflict() {
    parse("CREATE TABLE offline_session (refresh BYTEA NOT NULL)").unwrap();
    parse("SELECT refresh FROM offline_session").unwrap();
    parse("UPDATE offline_session SET refresh = $1").unwrap();
    assert!(matches!(
        parse("REFRESH MATERIALIZED VIEW sessions").unwrap(),
        QueryExpr::RefreshMaterializedView(_)
    ));
}

#[test]
fn dex_utf8_bytea_default_is_a_literal() {
    let converted = parse(
        "ALTER TABLE password ADD COLUMN groups BYTEA NOT NULL DEFAULT convert_to('[]','UTF8')",
    )
    .unwrap();
    let QueryExpr::AlterTable(alter) = converted else {
        panic!("expected alter")
    };
    let [crate::ast::AlterOperation::AddColumn(column)] = alter.operations.as_slice() else {
        panic!("expected column")
    };
    assert_eq!(column.default.as_deref(), Some("[]"));
    assert!(!column.default_current_timestamp);
    for sql in [
        "CREATE TABLE t (col BYTEA DEFAULT convert_to('[]','LATIN1'))",
        "CREATE TABLE t (col BYTEA DEFAULT convert_to(data,'UTF8'))",
        "CREATE TABLE t (col INT DEFAULT convert_to('1','UTF8'))",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}
