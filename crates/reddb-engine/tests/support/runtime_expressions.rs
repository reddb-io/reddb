//! The native optional-value Expr evaluator, exercised in native and WASM.
use reddb_engine::query::runtime::expression::{
    evaluate_runtime_expr_with_host, RuntimeExpressionHost,
};
use reddb_rql::ast::{BinOp, Expr, ExprSubquery, FieldRef, QueryExpr, Span, UnaryOp, WindowSpec};
use reddb_types::{DataType, Value};
use std::cell::RefCell;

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
fn literal(value: Value) -> Expr {
    Expr::lit(value)
}
fn integer(value: i64) -> Expr {
    literal(Value::Integer(value))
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
fn function(name: &str, args: Vec<Expr>) -> Expr {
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

fn native_values_and_casts() {
    let host = Host::default();
    for (expression, expected) in [
        (
            binary(BinOp::Add, literal(Value::text("2")), field("quantity")),
            Some(Value::Integer(5)),
        ),
        (
            binary(BinOp::Div, integer(3), integer(2)),
            Some(Value::Integer(1)),
        ),
        (
            binary(BinOp::Mod, integer(7), integer(3)),
            Some(Value::Integer(1)),
        ),
        (binary(BinOp::Div, integer(3), integer(0)), None),
        (binary(BinOp::Add, literal(Value::Null), integer(1)), None),
        (
            binary(BinOp::Eq, literal(Value::Null), literal(Value::Null)),
            Some(Value::Boolean(true)),
        ),
        (
            binary(
                BinOp::Gt,
                literal(Value::UnsignedInteger(9_007_199_254_740_993)),
                literal(Value::UnsignedInteger(9_007_199_254_740_992)),
            ),
            Some(Value::Boolean(true)),
        ),
        (
            binary(
                BinOp::Concat,
                literal(Value::text("a")),
                literal(Value::text("b")),
            ),
            Some(Value::text("ab")),
        ),
        (
            binary(
                BinOp::Add,
                literal(Value::TimestampMs(10)),
                literal(Value::Duration(5)),
            ),
            Some(Value::TimestampMs(15)),
        ),
        (
            binary(BinOp::Sub, literal(Value::TimestampMs(10)), integer(5)),
            Some(Value::TimestampMs(5)),
        ),
        (
            binary(
                BinOp::Add,
                literal(Value::TimestampMs(i64::MAX)),
                integer(1),
            ),
            None,
        ),
        (
            cast(literal(Value::text("bad")), DataType::Integer),
            Some(Value::Null),
        ),
        (
            cast(literal(Value::Boolean(true)), DataType::Integer),
            Some(Value::Integer(1)),
        ),
        (unary(UnaryOp::Neg, integer(i64::MIN)), None),
        (unary(UnaryOp::Neg, literal(Value::BigInt(i64::MIN))), None),
        (unary(UnaryOp::Neg, integer(3)), Some(Value::Integer(-3))),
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
                &binary(
                    op,
                    literal(Value::Boolean(value)),
                    function("unvisited", vec![])
                )
            ),
            Some(Value::Boolean(value))
        );
    }
    let expression = Expr::Case {
        branches: vec![
            (
                literal(Value::Boolean(false)),
                function("unvisited", vec![]),
            ),
            (function("true", vec![]), integer(7)),
            (function("unvisited", vec![]), integer(8)),
        ],
        else_: Some(Box::new(function("unvisited", vec![]))),
        span: Span::synthetic(),
    };
    assert_eq!(evaluate(&host, &expression), Some(Value::Integer(7)));
    assert_eq!(host.calls.borrow().as_slice(), [("TRUE".into(), vec![])]);
    assert_eq!(
        evaluate(
            &host,
            &binary(
                BinOp::And,
                literal(Value::Null),
                literal(Value::Boolean(false))
            )
        ),
        None,
        "preserve native optional-value logic rather than typed three-valued logic"
    );
    let expression = Expr::Case {
        branches: vec![],
        else_: None,
        span: Span::synthetic(),
    };
    assert_eq!(evaluate(&host, &expression), Some(Value::Null));
}

fn eager_functions_and_raw_specials() {
    let host = Host::default();
    let expression = function(
        "collect",
        vec![
            field("missing"),
            function("true", vec![]),
            field("quantity"),
        ],
    );
    assert_eq!(
        evaluate(&host, &expression),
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
        ("config", vec![function("unvisited", vec![]), integer(5)]),
        (
            "kv",
            vec![
                field("unvisited"),
                function("unvisited", vec![]),
                integer(5),
            ],
        ),
        ("__secret_ref", vec![function("unvisited", vec![])]),
        ("__kv_ref", vec![function("unvisited", vec![])]),
    ] {
        let host = Host {
            special_hit: true,
            ..Default::default()
        };
        assert_eq!(
            evaluate(&host, &function(name, arguments)),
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
            &function(
                "CONFIG",
                vec![
                    field("unvisited"),
                    binary(BinOp::Add, integer(2), integer(3))
                ]
            )
        ),
        Some(Value::Integer(5))
    );
    assert_eq!(*host.events.borrow(), ["special:CONFIG", "input", "input"]);
}

fn predicates_and_unsupported() {
    let host = Host::default();
    let expression = Expr::InList {
        target: Box::new(integer(3)),
        values: vec![field("missing"), integer(3), function("unvisited", vec![])],
        negated: false,
        span: Span::synthetic(),
    };
    assert_eq!(evaluate(&host, &expression), Some(Value::Boolean(true)));
    assert!(host.calls.borrow().is_empty());
    let expression = Expr::Between {
        target: Box::new(field("quantity")),
        low: Box::new(integer(1)),
        high: Box::new(integer(4)),
        negated: true,
        span: Span::synthetic(),
    };
    assert_eq!(evaluate(&host, &expression), Some(Value::Boolean(false)));
    for (operand, negated, expected) in [
        (field("missing"), false, true),
        (literal(Value::Null), true, false),
    ] {
        assert_eq!(
            evaluate(
                &host,
                &Expr::IsNull {
                    operand: Box::new(operand),
                    negated,
                    span: Span::synthetic()
                }
            ),
            Some(Value::Boolean(expected))
        );
    }
    let host = Host::default();
    let table = super::record_filters::table_query("SELECT * FROM orders");
    for expression in [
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
            args: vec![function("unvisited", vec![])],
            window: WindowSpec::default(),
            span: Span::synthetic(),
        },
    ] {
        assert_eq!(evaluate(&host, &expression), None);
    }
    assert!(host.events.borrow().is_empty());
}

fn secret_policy_and_depth() {
    let host = Host::default();
    assert_eq!(evaluate(&host, &field("secret")), None);
    let host = Host {
        admit_secret: true,
        ..Default::default()
    };
    assert_eq!(
        evaluate(&host, &binary(BinOp::Add, field("secret"), integer(1))),
        Some(Value::Integer(8))
    );
    let mut expression = literal(Value::Boolean(true));
    for _ in 0..reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        expression = unary(UnaryOp::Not, expression);
    }
    assert_eq!(
        evaluate(&Host::default(), &expression),
        Some(Value::Boolean(true))
    );
    let host = Host::default();
    let too_deep = unary(UnaryOp::Not, expression);
    assert_eq!(evaluate(&host, &too_deep), None);
    assert!(
        host.events.borrow().is_empty(),
        "depth rejection precedes host effects"
    );
    assert_eq!(
        evaluate(
            &host,
            &binary(BinOp::And, literal(Value::Boolean(false)), too_deep)
        ),
        Some(Value::Boolean(false)),
        "unvisited branches stay lazy"
    );
    // A special default cannot reset the recursion counter on each callback.
    let mut expression = function("unvisited", vec![]);
    for _ in 0..=reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        expression = function("CONFIG", vec![field("unvisited"), expression]);
    }
    let host = Host::default();
    assert_eq!(evaluate(&host, &expression), Some(Value::Null));
    assert!(host.calls.borrow().is_empty());
    assert_eq!(
        host.events.borrow().len(),
        reddb_rql::limits::JSON_LITERAL_MAX_DEPTH as usize + 1
    );
}

#[derive(Default)]
struct FallibleProbe {
    reads: std::cell::Cell<usize>,
    functions: std::cell::Cell<usize>,
}
impl reddb_engine::query::runtime::expression::FallibleRuntimeExpressionHost for FallibleProbe {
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
    fn numeric_overflow(&self, _operation: &str) -> Result<Option<Value>, Self::Error> {
        Err("numeric overflow")
    }
}
fn try_evaluate(host: &FallibleProbe, expression: &Expr) -> Result<Option<Value>, &'static str> {
    reddb_engine::query::runtime::expression::try_evaluate_runtime_expr_with_host(host, expression)
}
fn unreadable() -> Expr {
    function("CONFIG", vec![literal(Value::text("unreadable"))])
}
fn fallible_error_propagation() {
    let host = FallibleProbe::default();
    let cast = |value, target| Expr::Cast {
        inner: Box::new(literal(value)),
        target,
        span: Span::synthetic(),
    };
    let big = || literal(Value::Integer(i64::MAX));
    let small = || literal(Value::BigInt(i64::MIN));
    for expression in [
        binary(BinOp::Add, big(), integer(1)),
        binary(BinOp::Sub, small(), integer(1)),
        binary(BinOp::Mul, big(), integer(2)),
        binary(BinOp::Div, small(), integer(-1)),
        binary(
            BinOp::Mul,
            literal(Value::Float(1e300)),
            literal(Value::Float(1e300)),
        ),
        binary(
            BinOp::Add,
            literal(Value::UnsignedInteger(u64::MAX)),
            integer(1),
        ),
        unary(UnaryOp::Neg, small()),
        cast(Value::Float(9_223_372_036_854_775_808.0), DataType::Integer),
        cast(Value::Float(-1e300), DataType::BigInt),
        cast(Value::Float(f64::NAN), DataType::Integer),
        cast(
            Value::Float(18_446_744_073_709_551_616.0),
            DataType::UnsignedInteger,
        ),
    ] {
        assert_eq!(try_evaluate(&host, &expression), Err("numeric overflow"));
    }
    for (expression, expected) in [
        (binary(BinOp::Mod, small(), integer(-1)), Value::Integer(0)),
        (
            binary(BinOp::Sub, big(), integer(1)),
            Value::Integer(i64::MAX - 1),
        ),
        (
            binary(
                BinOp::Add,
                literal(Value::UnsignedInteger(1 << 63)),
                integer(1),
            ),
            Value::UnsignedInteger((1 << 63) + 1),
        ),
        (
            binary(
                BinOp::Sub,
                literal(Value::UnsignedInteger(1 << 63)),
                integer(1),
            ),
            Value::Integer(i64::MAX),
        ),
        (
            cast(Value::Float(-9_223_372_036_854_775_808.0), DataType::BigInt),
            Value::BigInt(i64::MIN),
        ),
        (
            cast(Value::Float(-2.9), DataType::Integer),
            Value::Integer(-2),
        ),
    ] {
        assert_eq!(try_evaluate(&host, &expression), Ok(Some(expected)));
    }
    for expression in [
        unary(UnaryOp::Not, unreadable()),
        binary(BinOp::Add, integer(1), unreadable()),
        function("EFFECT", vec![unreadable(), integer(1)]),
        Expr::IsNull {
            operand: Box::new(unreadable()),
            negated: false,
            span: Span::synthetic(),
        },
        Expr::Cast {
            inner: Box::new(unreadable()),
            target: DataType::Text,
            span: Span::synthetic(),
        },
        Expr::Case {
            branches: vec![(unreadable(), integer(1))],
            else_: Some(Box::new(integer(2))),
            span: Span::synthetic(),
        },
        Expr::InList {
            target: Box::new(integer(1)),
            values: vec![unreadable()],
            negated: false,
            span: Span::synthetic(),
        },
        Expr::Between {
            target: Box::new(integer(1)),
            low: Box::new(unreadable()),
            high: Box::new(integer(2)),
            negated: false,
            span: Span::synthetic(),
        },
        function(
            "CONFIG",
            vec![literal(Value::text("missing")), unreadable()],
        ),
    ] {
        let host = FallibleProbe::default();
        assert_eq!(try_evaluate(&host, &expression), Err("read failed"));
        assert_eq!(
            host.functions.get(),
            0,
            "no scalar effect after an argument read failure"
        );
    }
    assert_eq!(
        try_evaluate(&FallibleProbe::default(), &field("fault")),
        Err("field read failed")
    );
    assert_eq!(
        try_evaluate(&FallibleProbe::default(), &literal(Value::Secret(vec![1]))),
        Err("secret read failed")
    );
}
fn fallible_lazy_branches() {
    for (expression, expected) in [
        (
            binary(BinOp::And, literal(Value::Boolean(false)), unreadable()),
            Value::Boolean(false),
        ),
        (
            binary(BinOp::Or, literal(Value::Boolean(true)), unreadable()),
            Value::Boolean(true),
        ),
        (
            Expr::Case {
                branches: vec![(literal(Value::Boolean(false)), unreadable())],
                else_: Some(Box::new(integer(3))),
                span: Span::synthetic(),
            },
            Value::Integer(3),
        ),
    ] {
        let host = FallibleProbe::default();
        assert_eq!(try_evaluate(&host, &expression), Ok(Some(expected)));
        assert_eq!(
            host.reads.get(),
            0,
            "an unselected branch must perform no read"
        );
    }
    let host = FallibleProbe::default();
    assert_eq!(
        try_evaluate(
            &host,
            &function(
                "CONFIG",
                vec![literal(Value::text("present")), unreadable()]
            )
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
    assert_eq!(try_evaluate(&host, &field("missing")), Ok(None));
    assert_eq!(
        try_evaluate(
            &host,
            &function("CONFIG", vec![literal(Value::text("missing")), integer(9)])
        ),
        Ok(Some(Value::Integer(9)))
    );
    assert_eq!(
        try_evaluate(&host, &function("IDENTITY", vec![field("missing")])),
        Ok(Some(Value::Null))
    );
    assert_eq!(host.functions.get(), 1);
}
