#[path = "builders.rs"]
mod builders;
#[path = "core.rs"]
mod core;
#[path = "geo_predicate.rs"]
pub mod geo_predicate;

pub use builders::*;
pub use core::*;

#[cfg(test)]
#[path = "ast_tests.rs"]
mod tests;

use crate::lexer::Position;
use reddb_types::types::{DataType, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Span {
    pub start: Position,
    pub end: Position,
}

impl Span {
    pub fn new(start: Position, end: Position) -> Self {
        Self { start, end }
    }
    pub fn synthetic() -> Self {
        Self::default()
    }
    pub fn is_synthetic(&self) -> bool {
        self.start == Position::default() && self.end == Position::default()
    }
}

pub use reddb_types::operator::BinOp;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Neg,
    Not,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Literal {
        value: Value,
        span: Span,
    },
    Column {
        field: FieldRef,
        span: Span,
    },
    Parameter {
        index: usize,
        span: Span,
    },
    BinaryOp {
        op: BinOp,
        lhs: Box<Expr>,
        rhs: Box<Expr>,
        span: Span,
    },
    UnaryOp {
        op: UnaryOp,
        operand: Box<Expr>,
        span: Span,
    },
    Cast {
        inner: Box<Expr>,
        target: DataType,
        span: Span,
    },
    FunctionCall {
        name: String,
        args: Vec<Expr>,
        span: Span,
    },
    Case {
        branches: Vec<(Expr, Expr)>,
        else_: Option<Box<Expr>>,
        span: Span,
    },
    IsNull {
        operand: Box<Expr>,
        negated: bool,
        span: Span,
    },
    InList {
        target: Box<Expr>,
        values: Vec<Expr>,
        negated: bool,
        span: Span,
    },
    Between {
        target: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
        span: Span,
    },
    Subquery {
        query: ExprSubquery,
        span: Span,
    },
    WindowFunctionCall {
        name: String,
        args: Vec<Expr>,
        window: WindowSpec,
        span: Span,
    },
}

#[derive(Debug, Clone)]
pub struct ExprSubquery {
    pub query: Box<QueryExpr>,
}

pub const EXISTS_EXPR: &str = "__SQL_EXISTS";
pub const MASKED_EXPR: &str = "__SQL_MASKED";
pub const DOCUMENT_FIELD_EXPR: &str = "__SQL_DOCUMENT_FIELD";

pub fn expr_depth_exceeds(expr: &Expr, max_depth: usize) -> bool {
    let mut stack = vec![(expr, 1usize)];
    while let Some((node, depth)) = stack.pop() {
        if depth > max_depth {
            return true;
        }
        let next = depth + 1;
        match node {
            Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => {}
            Expr::BinaryOp { lhs, rhs, .. } => {
                stack.push((lhs, next));
                stack.push((rhs, next));
            }
            Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
                stack.push((operand, next));
            }
            Expr::Cast { inner, .. } => stack.push((inner, next)),
            Expr::FunctionCall { args, .. } => {
                for arg in args {
                    stack.push((arg, next));
                }
            }
            Expr::Case {
                branches, else_, ..
            } => {
                for (cond, val) in branches {
                    stack.push((cond, next));
                    stack.push((val, next));
                }
                if let Some(other) = else_ {
                    stack.push((other, next));
                }
            }
            Expr::InList { target, values, .. } => {
                stack.push((target, next));
                for value in values {
                    stack.push((value, next));
                }
            }
            Expr::Between {
                target, low, high, ..
            } => {
                stack.push((target, next));
                stack.push((low, next));
                stack.push((high, next));
            }
            Expr::Subquery { .. } => {}
            Expr::WindowFunctionCall { args, window, .. } => {
                for arg in args {
                    stack.push((arg, next));
                }
                for e in &window.partition_by {
                    stack.push((e, next));
                }
                for o in &window.order_by {
                    stack.push((&o.expr, next));
                }
            }
        }
    }
    false
}

pub fn visit_expr<'a, F: FnMut(&'a Expr)>(expr: &'a Expr, visit: &mut F) {
    visit(expr);
    match expr {
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => {}
        Expr::BinaryOp { lhs, rhs, .. } => {
            visit_expr(lhs, visit);
            visit_expr(rhs, visit);
        }
        Expr::UnaryOp { operand, .. } => visit_expr(operand, visit),
        Expr::Cast { inner, .. } => visit_expr(inner, visit),
        Expr::FunctionCall { args, .. } => {
            for a in args {
                visit_expr(a, visit);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (c, v) in branches {
                visit_expr(c, visit);
                visit_expr(v, visit);
            }
            if let Some(e) = else_ {
                visit_expr(e, visit);
            }
        }
        Expr::IsNull { operand, .. } => visit_expr(operand, visit),
        Expr::InList { target, values, .. } => {
            visit_expr(target, visit);
            for v in values {
                visit_expr(v, visit);
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            visit_expr(target, visit);
            visit_expr(low, visit);
            visit_expr(high, visit);
        }
        Expr::Subquery { .. } => {}
        Expr::WindowFunctionCall { args, window, .. } => {
            for a in args {
                visit_expr(a, visit);
            }
            for e in &window.partition_by {
                visit_expr(e, visit);
            }
            for o in &window.order_by {
                visit_expr(&o.expr, visit);
            }
        }
    }
}

impl PartialEq for ExprSubquery {
    fn eq(&self, other: &Self) -> bool {
        format!("{:?}", self.query) == format!("{:?}", other.query)
    }
}

impl Expr {
    pub fn any_array_operand(&self) -> Option<&Expr> {
        if let Self::FunctionCall { name, args, .. } = self {
            if name.eq_ignore_ascii_case("ANY") {
                if let [array] = args.as_slice() {
                    return Some(array);
                }
            }
        }
        None
    }
    pub fn span(&self) -> Span {
        match self {
            Expr::Literal { span, .. }
            | Expr::Column { span, .. }
            | Expr::Parameter { span, .. }
            | Expr::BinaryOp { span, .. }
            | Expr::UnaryOp { span, .. }
            | Expr::Cast { span, .. }
            | Expr::FunctionCall { span, .. }
            | Expr::Case { span, .. }
            | Expr::IsNull { span, .. }
            | Expr::InList { span, .. }
            | Expr::Between { span, .. }
            | Expr::Subquery { span, .. }
            | Expr::WindowFunctionCall { span, .. } => *span,
        }
    }
    pub fn lit(value: Value) -> Self {
        Expr::Literal {
            value,
            span: Span::synthetic(),
        }
    }
    pub fn col(field: FieldRef) -> Self {
        Expr::Column {
            field,
            span: Span::synthetic(),
        }
    }
    pub fn binop(op: BinOp, lhs: Expr, rhs: Expr) -> Self {
        Expr::BinaryOp {
            op,
            lhs: Box::new(lhs),
            rhs: Box::new(rhs),
            span: Span::synthetic(),
        }
    }
}

#[cfg(test)]
mod expr_tests {
    use super::*;
    #[test]
    fn precedence_orders_mul_over_add_and_and_over_or() {
        assert!(BinOp::Mul.precedence() > BinOp::Add.precedence());
        assert!(BinOp::Add.precedence() > BinOp::Eq.precedence());
        assert!(BinOp::Eq.precedence() > BinOp::And.precedence());
        assert!(BinOp::And.precedence() > BinOp::Or.precedence());
    }
    #[test]
    fn span_synthetic_round_trip() {
        let s = Span::synthetic();
        assert!(s.is_synthetic());
        let real = Span::new(Position::new(1, 1, 0), Position::new(1, 5, 4));
        assert!(!real.is_synthetic());
    }
    #[test]
    fn expr_constructors_carry_synthetic_span() {
        let lit = Expr::lit(Value::Integer(42));
        assert!(lit.span().is_synthetic());
        assert_eq!(
            lit,
            Expr::Literal {
                value: Value::Integer(42),
                span: Span::synthetic(),
            }
        );
    }
    #[test]
    fn binop_shortcut_nests() {
        let expr = Expr::binop(
            BinOp::Add,
            Expr::col(FieldRef::column("", "a")),
            Expr::binop(
                BinOp::Mul,
                Expr::col(FieldRef::column("", "b")),
                Expr::col(FieldRef::column("", "c")),
            ),
        );
        match expr {
            Expr::BinaryOp {
                op: BinOp::Add,
                rhs,
                ..
            } => match *rhs {
                Expr::BinaryOp { op: BinOp::Mul, .. } => {}
                other => panic!("{:?}", other),
            },
            other => panic!("{:?}", other),
        }
    }
}
