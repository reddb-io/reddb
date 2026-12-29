use proptest::prelude::*;

use crate::ast::{
    CompareOp, FieldRef, Filter, InsertEntityType, InsertQuery, Projection, QueryExpr,
    QueueCommand, QueueSide, TableQuery,
};
use crate::renderer::render;
use reddb_types::types::Value;

fn arb_ident() -> impl Strategy<Value = String> {
    "[a-z]{2,4}[1-9][0-9]?"
}

fn arb_sql_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        (0i64..=1_000_000i64).prop_map(Value::Integer),
        any::<bool>().prop_map(Value::Boolean),
        Just(Value::Null),
        "[a-z0-9]{1,16}".prop_map(|s| Value::text(s)),
    ]
}

fn arb_json_value() -> impl Strategy<Value = Value> {
    ("[a-z]{1,4}", 0i64..1000i64).prop_map(|(key, val)| {
        let json = format!("{{\"{}\":{}}}", key, val);
        let bytes = json.into_bytes();
        Value::Json(bytes)
    })
}

fn arb_table_query_no_filter() -> impl Strategy<Value = QueryExpr> {
    (
        arb_ident(),
        proptest::collection::vec(arb_ident(), 1..4usize),
    )
        .prop_map(|(table, cols)| {
            let columns = cols.into_iter().map(Projection::Column).collect();
            QueryExpr::Table(TableQuery {
                table,
                columns,
                ..Default::default()
            })
        })
}

fn arb_table_query_with_filter() -> impl Strategy<Value = QueryExpr> {
    (
        arb_ident(),
        proptest::collection::vec(arb_ident(), 1..4usize),
        arb_ident(),
        arb_sql_value(),
    )
        .prop_map(|(table, cols, filter_col, filter_val)| {
            let columns = cols.into_iter().map(Projection::Column).collect();
            let filter = Some(Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: filter_col,
                },
                op: CompareOp::Eq,
                value: filter_val,
            });
            QueryExpr::Table(TableQuery {
                table,
                columns,
                filter,
                ..Default::default()
            })
        })
}

fn arb_insert_query() -> impl Strategy<Value = QueryExpr> {
    (
        arb_ident(),
        proptest::collection::vec(arb_ident(), 1..4usize),
        proptest::collection::vec(arb_sql_value(), 1..4usize),
    )
        .prop_filter("col count == val count", |(_, cols, vals)| {
            cols.len() == vals.len()
        })
        .prop_map(|(table, columns, values)| {
            QueryExpr::Insert(InsertQuery {
                table,
                entity_type: InsertEntityType::Row,
                columns,
                values: vec![values],
                ..Default::default()
            })
        })
}

fn arb_queue_push() -> impl Strategy<Value = QueryExpr> {
    (arb_ident(), arb_json_value()).prop_map(|(queue, value)| {
        QueryExpr::QueueCommand(QueueCommand::Push {
            queue,
            value,
            side: QueueSide::Right,
            priority: None,
            key: None,
            available: None,
            dedup_key: None,
        })
    })
}

fn parse_q(sql: &str) -> Result<QueryExpr, crate::parser::ParseError> {
    crate::parser::parse(sql).map(|q| q.query)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        ..ProptestConfig::default()
    })]

    #[test]
    fn property_round_trip_select_no_filter(ast in arb_table_query_no_filter()) {
        let sql1 = render(&ast);
        prop_assume!(!sql1.is_empty());
        let ast2 = parse_q(&sql1).expect(&format!("failed to re-parse: {sql1}"));
        let sql2 = render(&ast2);
        prop_assert_eq!(sql1, sql2, "render(parse(render(ast))) != render(ast)");
    }

    #[test]
    fn property_round_trip_select_with_filter(ast in arb_table_query_with_filter()) {
        let sql1 = render(&ast);
        prop_assume!(!sql1.is_empty());
        let ast2 = parse_q(&sql1).expect(&format!("failed to re-parse: {sql1}"));
        let sql2 = render(&ast2);
        prop_assert_eq!(sql1, sql2, "render(parse(render(ast))) != render(ast)");
    }

    #[test]
    fn property_round_trip_insert(ast in arb_insert_query()) {
        let sql1 = render(&ast);
        prop_assume!(!sql1.is_empty());
        let ast2 = parse_q(&sql1).expect(&format!("failed to re-parse: {sql1}"));
        let sql2 = render(&ast2);
        prop_assert_eq!(sql1, sql2, "render(parse(render(ast))) != render(ast)");
    }

    #[test]
    fn property_round_trip_queue_push_json(ast in arb_queue_push()) {
        let sql1 = render(&ast);
        prop_assume!(!sql1.is_empty());
        let ast2 = parse_q(&sql1).expect(&format!("failed to re-parse: {sql1}"));
        let sql2 = render(&ast2);
        prop_assert_eq!(sql1, sql2, "render(parse(render(ast))) != render(ast)");
    }
}
