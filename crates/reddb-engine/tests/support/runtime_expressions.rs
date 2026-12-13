//! The native optional-value Expr evaluator, exercised in native and WASM.
use reddb_engine::query::runtime::expression::{
    evaluate_runtime_expr_with_host, try_evaluate_runtime_expr_with_host,
    FallibleRuntimeExpressionHost, RuntimeExpressionHost,
};
use reddb_rql::ast::{BinOp, Expr, ExprSubquery, FieldRef, QueryExpr, Span, UnaryOp, WindowSpec};
use reddb_types::{DataType, Value};
use std::cell::{Cell, RefCell};

pub const CASES: &[(&str, fn())] = &[
    (
        "runtime_expression_native_values_and_casts",
        native_values_and_casts,
    ),
    (
        "runtime_expression_lazy_boolean_and_case",
        lazy_boolean_and_case,
    ),
    (
        "runtime_expression_eager_functions_and_raw_specials",
        eager_functions_and_raw_specials,
    ),
    (
        "runtime_expression_predicates_and_unsupported",
        predicates_and_unsupported,
    ),
    (
        "runtime_expression_secret_policy_and_depth",
        secret_policy_and_depth,
    ),
    (
        "fallible_runtime_expression_error_propagation",
        fallible_error_propagation,
    ),
    (
        "fallible_runtime_expression_lazy_branches",
        fallible_lazy_branches,
    ),
    (
        "fallible_runtime_expression_missing_values",
        fallible_missing_values,
    ),
];

#[derive(Default)]
struct Host {
    events: RefCell<Vec<String>>,
    calls: RefCell<Vec<(String, Vec<Value>)>>,
    admit_secret: bool,
    special_hit: bool,
}
impl RuntimeExpressionHost for Host {
    fn secret_query_input(&self, value: Value) -> Option<Value> {
        self.events.borrow_mut().push("input".into());
        if matches!(value, Value::Secret(_)) {
            self.admit_secret.then_some(Value::Integer(7))
        } else {
            Some(value)
        }
    }
    fn resolve_field(&self, field: &FieldRef) -> Option<Value> {
        let FieldRef::TableColumn { column, .. } = field else {
            return None;
        };
        self.events.borrow_mut().push(format!("field:{column}"));
        match column.as_str() {
            "quantity" => Some(Value::Integer(3)),
            "secret" => Some(Value::Secret(vec![1, 2, 3])),
            _ => None,
        }
    }
    fn evaluate_special_function(
        &self,
        name: &str,
        arguments: &[Expr],
        evaluate: &dyn Fn(&Expr) -> Option<Value>,
    ) -> Option<Value> {
        self.events.borrow_mut().push(format!("special:{name}"));
        if self.special_hit {
            return Some(Value::Integer(42));
        }
        // Test-only special resolver. The production native host retains its
        // context/authorization/key semantics; this verifies callback traversal.
        match name {
            "CONFIG" => arguments.get(1).and_then(evaluate).or(Some(Value::Null)),
            "KV" => arguments.get(2).and_then(evaluate).or(Some(Value::Null)),
            "__SECRET_REF" | "__KV_REF" => Some(Value::Null),
            _ => panic!("only canonical special functions may reach this callback"),
        }
    }
    fn evaluate_function(&self, name: &str, arguments: &[Value]) -> Option<Value> {
        self.events.borrow_mut().push(format!("function:{name}"));
        self.calls
            .borrow_mut()
            .push((name.into(), arguments.to_vec()));
        match name {
            "COLLECT" => Some(Value::Array(arguments.to_vec())),
            "TRUE" => Some(Value::Boolean(true)),
            _ => None,
        }
    }
}

fn evaluate(host: &Host, expression: &Expr) -> Option<Value> {
    evaluate_runtime_expr_with_host(host, expression)
}
fn lit(value: Value) -> Expr {
    Expr::lit(value)
}
fn int(value: i64) -> Expr {
    lit(Value::Integer(value))
}
fn field(column: &str) -> Expr {
    Expr::Column {
        field: FieldRef::TableColumn {
            table: "orders".into(),
            column: column.into(),
        },
        span: Span::synthetic(),
    }
}
fn binary(op: BinOp, lhs: Expr, rhs: Expr) -> Expr {
    Expr::BinaryOp {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        span: Span::synthetic(),
    }
}
fn unary(op: UnaryOp, operand: Expr) -> Expr {
    Expr::UnaryOp {
        op,
        operand: Box::new(operand),
        span: Span::synthetic(),
    }
}
fn func(name: &str, args: Vec<Expr>) -> Expr {
    Expr::FunctionCall {
        name: name.into(),
        args,
        span: Span::synthetic(),
    }
}
fn cast(inner: Expr, target: DataType) -> Expr {
    Expr::Cast {
        inner: Box::new(inner),
        target,
        span: Span::synthetic(),
    }
}
fn is_null(operand: Expr, negated: bool) -> Expr {
    Expr::IsNull {
        operand: Box::new(operand),
        negated,
        span: Span::synthetic(),
    }
}
fn case_expr(branches: Vec<(Expr, Expr)>, else_: Option<Expr>) -> Expr {
    Expr::Case {
        branches,
        else_: else_.map(Box::new),
        span: Span::synthetic(),
    }
}
fn in_list(target: Expr, values: Vec<Expr>, negated: bool) -> Expr {
    Expr::InList {
        target: Box::new(target),
        values,
        negated,
        span: Span::synthetic(),
    }
}
fn between(target: Expr, low: Expr, high: Expr, negated: bool) -> Expr {
    Expr::Between {
        target: Box::new(target),
        low: Box::new(low),
        high: Box::new(high),
        negated,
        span: Span::synthetic(),
    }
}

fn native_values_and_casts() {
    let host = Host::default();
    for (expression, expected) in [
        (
            binary(BinOp::Add, lit(Value::text("2")), field("quantity")),
            Some(Value::Integer(5)),
        ),
        (binary(BinOp::Div, int(3), int(2)), Some(Value::Integer(1))),
        (binary(BinOp::Mod, int(7), int(3)), Some(Value::Integer(1))),
        (binary(BinOp::Div, int(3), int(0)), None),
        (binary(BinOp::Add, lit(Value::Null), int(1)), None),
        (
            binary(BinOp::Eq, lit(Value::Null), lit(Value::Null)),
            Some(Value::Boolean(true)),
        ),
        (
            binary(
                BinOp::Gt,
                lit(Value::UnsignedInteger(9_007_199_254_740_993)),
                lit(Value::UnsignedInteger(9_007_199_254_740_992)),
            ),
            Some(Value::Boolean(true)),
        ),
        (
            binary(BinOp::Concat, lit(Value::text("a")), lit(Value::text("b"))),
            Some(Value::text("ab")),
        ),
        (
            binary(
                BinOp::Add,
                lit(Value::TimestampMs(10)),
                lit(Value::Duration(5)),
            ),
            Some(Value::TimestampMs(15)),
        ),
        (
            binary(BinOp::Sub, lit(Value::TimestampMs(10)), int(5)),
            Some(Value::TimestampMs(5)),
        ),
        (
            binary(BinOp::Add, lit(Value::TimestampMs(i64::MAX)), int(1)),
            None,
        ),
        (
            cast(lit(Value::text("bad")), DataType::Integer),
            Some(Value::Null),
        ),
        (
            cast(lit(Value::Boolean(true)), DataType::Integer),
            Some(Value::Integer(1)),
        ),
        (unary(UnaryOp::Neg, int(i64::MIN)), None),
        (unary(UnaryOp::Neg, lit(Value::BigInt(i64::MIN))), None),
        (unary(UnaryOp::Neg, int(3)), Some(Value::Integer(-3))),
    ] {
        assert_eq!(evaluate(&host, &expression), expected, "{expression:?}");
    }
}

fn lazy_boolean_and_case() {
    let host = Host::default();
    for (op, value) in [(BinOp::And, false), (BinOp::Or, true)] {
        assert_eq!(
            evaluate(
                &host,
                &binary(op, lit(Value::Boolean(value)), func("unvisited", vec![]))
            ),
            Some(Value::Boolean(value))
        );
    }
    let expr = case_expr(
        vec![
            (lit(Value::Boolean(false)), func("unvisited", vec![])),
            (func("true", vec![]), int(7)),
            (func("unvisited", vec![]), int(8)),
        ],
        Some(func("unvisited", vec![])),
    );
    assert_eq!(evaluate(&host, &expr), Some(Value::Integer(7)));
    assert_eq!(host.calls.borrow().as_slice(), [("TRUE".into(), vec![])]);
    assert_eq!(
        evaluate(
            &host,
            &binary(BinOp::And, lit(Value::Null), lit(Value::Boolean(false)))
        ),
        None,
        "preserve native optional-value logic rather than typed three-valued logic"
    );
    assert_eq!(evaluate(&host, &case_expr(vec![], None)), Some(Value::Null));
}

fn eager_functions_and_raw_specials() {
    let host = Host::default();
    let expr = func(
        "collect",
        vec![field("missing"), func("true", vec![]), field("quantity")],
    );
    assert_eq!(
        evaluate(&host, &expr),
        Some(Value::Array(vec![
            Value::Null,
            Value::Boolean(true),
            Value::Integer(3)
        ]))
    );
    assert_eq!(
        *host.events.borrow(),
        [
            "field:missing",
            "function:TRUE",
            "field:quantity",
            "input",
            "function:COLLECT"
        ]
    );
    for (name, arguments) in [
        ("config", vec![func("unvisited", vec![]), int(5)]),
        (
            "kv",
            vec![field("unvisited"), func("unvisited", vec![]), int(5)],
        ),
        ("__secret_ref", vec![func("unvisited", vec![])]),
        ("__kv_ref", vec![func("unvisited", vec![])]),
    ] {
        let host = Host {
            special_hit: true,
            ..Default::default()
        };
        assert_eq!(
            evaluate(&host, &func(name, arguments)),
            Some(Value::Integer(42))
        );
        assert_eq!(
            *host.events.borrow(),
            [format!("special:{}", name.to_uppercase())]
        );
        assert!(
            host.calls.borrow().is_empty(),
            "special raw arguments must not be pre-evaluated"
        );
    }
    let host = Host::default();
    assert_eq!(
        evaluate(
            &host,
            &func(
                "CONFIG",
                vec![field("unvisited"), binary(BinOp::Add, int(2), int(3))]
            )
        ),
        Some(Value::Integer(5))
    );
    assert_eq!(*host.events.borrow(), ["special:CONFIG", "input", "input"]);
}

fn predicates_and_unsupported() {
    let host = Host::default();
    let expr = in_list(
        int(3),
        vec![field("missing"), int(3), func("unvisited", vec![])],
        false,
    );
    assert_eq!(evaluate(&host, &expr), Some(Value::Boolean(true)));
    assert!(host.calls.borrow().is_empty());
    assert_eq!(
        evaluate(&host, &between(field("quantity"), int(1), int(4), true)),
        Some(Value::Boolean(false))
    );
    for (operand, negated, expected) in [
        (field("missing"), false, true),
        (lit(Value::Null), true, false),
    ] {
        assert_eq!(
            evaluate(&host, &is_null(operand, negated)),
            Some(Value::Boolean(expected))
        );
    }
    let host = Host::default();
    let table = super::record_filters::table_query("SELECT * FROM orders");
    for expr in [
        Expr::Parameter {
            index: 1,
            span: Span::synthetic(),
        },
        Expr::Subquery {
            query: ExprSubquery {
                query: Box::new(QueryExpr::Table(table)),
            },
            span: Span::synthetic(),
        },
        Expr::WindowFunctionCall {
            name: "ROW_NUMBER".into(),
            args: vec![func("unvisited", vec![])],
            window: WindowSpec::default(),
            span: Span::synthetic(),
        },
    ] {
        assert_eq!(evaluate(&host, &expr), None);
    }
    assert!(host.events.borrow().is_empty());
}

fn secret_policy_and_depth() {
    assert_eq!(evaluate(&Host::default(), &field("secret")), None);
    let host = Host {
        admit_secret: true,
        ..Default::default()
    };
    assert_eq!(
        evaluate(&host, &binary(BinOp::Add, field("secret"), int(1))),
        Some(Value::Integer(8))
    );
    let mut expr = lit(Value::Boolean(true));
    for _ in 0..reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        expr = unary(UnaryOp::Not, expr);
    }
    assert_eq!(
        evaluate(&Host::default(), &expr),
        Some(Value::Boolean(true))
    );
    let host = Host::default();
    let too_deep = unary(UnaryOp::Not, expr);
    assert_eq!(evaluate(&host, &too_deep), None);
    assert!(
        host.events.borrow().is_empty(),
        "depth rejection precedes host effects"
    );
    assert_eq!(
        evaluate(
            &host,
            &binary(BinOp::And, lit(Value::Boolean(false)), too_deep)
        ),
        Some(Value::Boolean(false)),
        "unvisited branches stay lazy"
    );
    // A special default cannot reset the recursion counter on each callback.
    let mut expr = func("unvisited", vec![]);
    for _ in 0..=reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        expr = func("CONFIG", vec![field("unvisited"), expr]);
    }
    let host = Host::default();
    assert_eq!(evaluate(&host, &expr), Some(Value::Null));
    assert!(host.calls.borrow().is_empty());
    assert_eq!(
        host.events.borrow().len(),
        reddb_rql::limits::JSON_LITERAL_MAX_DEPTH as usize + 1
    );
}

#[derive(Default)]
struct FallibleProbe {
    reads: Cell<usize>,
    functions: Cell<usize>,
}
impl FallibleRuntimeExpressionHost for FallibleProbe {
    type Error = &'static str;
    fn secret_query_input(&self, value: Value) -> Result<Option<Value>, Self::Error> {
        if matches!(value, Value::Secret(_)) {
            Err("secret read failed")
        } else {
            Ok(Some(value))
        }
    }
    fn resolve_field(&self, field: &FieldRef) -> Result<Option<Value>, Self::Error> {
        if matches!(field, FieldRef::TableColumn { column, .. } if column == "fault") {
            Err("field read failed")
        } else {
            Ok(None)
        }
    }
    fn evaluate_special_function(
        &self,
        _name: &str,
        arguments: &[Expr],
        evaluate: &dyn Fn(&Expr) -> Result<Option<Value>, Self::Error>,
    ) -> Result<Option<Value>, Self::Error> {
        self.reads.set(self.reads.get() + 1);
        match arguments.first() {
            Some(Expr::Literal {
                value: Value::Text(key),
                ..
            }) if key.as_ref() == "unreadable" => Err("read failed"),
            Some(Expr::Literal {
                value: Value::Text(key),
                ..
            }) if key.as_ref() == "present" => Ok(Some(Value::Integer(7))),
            _ => match arguments.get(1) {
                Some(default) => evaluate(default),
                None => Ok(Some(Value::Null)),
            },
        }
    }
    fn evaluate_function(
        &self,
        _name: &str,
        arguments: &[Value],
    ) -> Result<Option<Value>, Self::Error> {
        self.functions.set(self.functions.get() + 1);
        Ok(arguments.first().cloned())
    }
}
fn try_eval(host: &FallibleProbe, expr: &Expr) -> Result<Option<Value>, &'static str> {
    try_evaluate_runtime_expr_with_host(host, expr)
}
fn unreadable() -> Expr {
    func("CONFIG", vec![lit(Value::text("unreadable"))])
}
fn fallible_error_propagation() {
    for expr in [
        unary(UnaryOp::Not, unreadable()),
        binary(BinOp::Add, int(1), unreadable()),
        func("EFFECT", vec![unreadable(), int(1)]),
        is_null(unreadable(), false),
        cast(unreadable(), DataType::Text),
        case_expr(vec![(unreadable(), int(1))], Some(int(2))),
        in_list(int(1), vec![unreadable()], false),
        between(int(1), unreadable(), int(2), false),
        func("CONFIG", vec![lit(Value::text("missing")), unreadable()]),
    ] {
        let host = FallibleProbe::default();
        assert_eq!(try_eval(&host, &expr), Err("read failed"));
        assert_eq!(
            host.functions.get(),
            0,
            "no scalar effect after an argument read failure"
        );
    }
    assert_eq!(
        try_eval(&FallibleProbe::default(), &field("fault")),
        Err("field read failed")
    );
    assert_eq!(
        try_eval(&FallibleProbe::default(), &lit(Value::Secret(vec![1]))),
        Err("secret read failed")
    );
}
fn fallible_lazy_branches() {
    for (expr, expected) in [
        (
            binary(BinOp::And, lit(Value::Boolean(false)), unreadable()),
            Value::Boolean(false),
        ),
        (
            binary(BinOp::Or, lit(Value::Boolean(true)), unreadable()),
            Value::Boolean(true),
        ),
        (
            case_expr(
                vec![(lit(Value::Boolean(false)), unreadable())],
                Some(int(3)),
            ),
            Value::Integer(3),
        ),
    ] {
        let host = FallibleProbe::default();
        assert_eq!(try_eval(&host, &expr), Ok(Some(expected)));
        assert_eq!(
            host.reads.get(),
            0,
            "an unselected branch must perform no read"
        );
    }
    let host = FallibleProbe::default();
    assert_eq!(
        try_eval(
            &host,
            &func("CONFIG", vec![lit(Value::text("present")), unreadable()])
        ),
        Ok(Some(Value::Integer(7)))
    );
    assert_eq!(
        host.reads.get(),
        1,
        "an existing value must not evaluate its default"
    );
}
fn fallible_missing_values() {
    let host = FallibleProbe::default();
    assert_eq!(try_eval(&host, &field("missing")), Ok(None));
    assert_eq!(
        try_eval(
            &host,
            &func("CONFIG", vec![lit(Value::text("missing")), int(9)])
        ),
        Ok(Some(Value::Integer(9)))
    );
    assert_eq!(
        try_eval(&host, &func("IDENTITY", vec![field("missing")])),
        Ok(Some(Value::Null))
    );
    assert_eq!(host.functions.get(), 1);
}
