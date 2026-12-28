use reddb_rql::ast::{AsOfClause, Expr, FieldRef, JoinType, QueryExpr, SelectItem, TableSource};
use reddb_rql::parse;

#[test]
fn asof_can_still_be_an_implicit_alias_before_an_ordinary_join() {
    for (sql, kind) in [
        (
            "SELECT asof.value FROM ticks asof JOIN quotes q ON asof.metric = q.metric",
            JoinType::Inner,
        ),
        (
            "SELECT * FROM ticks asof LEFT JOIN quotes q ON q.metric = asof.metric",
            JoinType::LeftOuter,
        ),
    ] {
        let QueryExpr::Join(join) = parse(sql).unwrap().query else {
            panic!("expected an ordinary join");
        };
        assert_eq!(join.join_type, kind);
        assert!(!join.lateral);
        let QueryExpr::Table(left) = *join.left else {
            panic!("expected left table")
        };
        assert_eq!(left.alias.as_deref(), Some("asof"));
    }
}

#[test]
fn asof_keeps_the_lookup_separate_from_snapshot_and_output_clauses() {
    let snapshot = parse("SELECT * FROM ticks AS OF SNAPSHOT 42")
        .unwrap()
        .query;
    let QueryExpr::Table(table) = snapshot else {
        panic!("expected table")
    };
    assert!(matches!(table.as_of, Some(AsOfClause::Snapshot(42))));
    assert!(parse("SELECT asof.value FROM ticks AS asof").is_ok());
    assert!(parse("SELECT asof.value FROM ticks asof WHERE value > 1").is_ok());

    let parsed = parse(
        "SELECT t.value, q.value FROM ticks t ASOF LEFT JOIN quotes q
        ON q.metric = t.metric AND q.timestamp <= t.timestamp
        WHERE q.zone = 1 ORDER BY q.priority, t.timestamp LIMIT 3 OFFSET 2",
    )
    .unwrap()
    .query;
    let QueryExpr::Join(join) = parsed else {
        panic!("expected join")
    };
    assert_eq!(join.join_type, JoinType::LeftOuter);
    assert!(join.lateral && join.filter.is_some());
    assert_eq!((join.limit, join.offset), (Some(3), Some(2)));
    let QueryExpr::Table(right) = *join.right else {
        panic!("expected right input")
    };
    let Some(TableSource::Subquery(lookup)) = right.source else {
        panic!("expected lookup")
    };
    let QueryExpr::Table(lookup) = *lookup else {
        panic!("expected table lookup")
    };
    assert_eq!(lookup.table, "quotes");
    assert!(lookup.where_expr.is_some() && lookup.as_of.is_none());
    assert_eq!(lookup.limit, Some(1));
    let selected: Vec<_> = lookup
        .select_items
        .iter()
        .map(|item| match item {
            SelectItem::Expr {
                expr:
                    Expr::Column {
                        field: FieldRef::TableColumn { table, column },
                        ..
                    },
                ..
            } if table == "q" => column.as_str(),
            other => panic!("expected qualified lookup column, got {other:?}"),
        })
        .collect();
    assert_eq!(
        selected,
        ["metric", "priority", "rid", "timestamp", "value", "zone"]
    );
    assert_eq!(lookup.order_by.len(), 2);
    for (order, name) in lookup.order_by.iter().zip(["timestamp", "rid"]) {
        assert_eq!(order.field, FieldRef::column("q", name));
        assert!(!order.ascending);
    }
}

#[test]
fn asof_requires_a_backward_time_comparison_across_two_inputs() {
    for predicate in [
        "t.timestamp = q.timestamp",
        "t.timestamp <= q.timestamp",
        "t.timestamp > q.timestamp",
        "t.timestamp >= t.timestamp",
        "t.timestamp >= other.timestamp",
        "timestamp >= q.timestamp",
        "t.timestamp >= 1",
        "t.metric = q.metric",
        "t.timestamp >= q.timestamp OR t.metric = q.metric",
        "t.timestamp >= q.timestamp AND t.timestamp >= q.timestamp",
        "t.timestamp >= q.timestamp AND t.metric = q.metric AND t.value = q.value",
        "t.timestamp >= q.timestamp AND t.tags.host = q.tags.host",
    ] {
        let sql = format!("SELECT * FROM ticks t ASOF JOIN quotes q ON {predicate}");
        assert!(parse(&sql).is_err(), "{sql}");
    }
}
