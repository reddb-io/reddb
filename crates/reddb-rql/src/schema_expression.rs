//! Persisted row expressions. Parse once at DDL/reopen, share the AST on writes.
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::ast::{Expr, FieldRef};
use crate::lexer::Token;
use crate::parser::{Parser, ParserLimits};

const VIRTUAL_PERSISTED_PREFIX: &str = "VIRTUAL:";

/// Deterministic pure scalar functions allowed inside persisted schema
/// expressions (`GENERATED ALWAYS AS (...) STORED|VIRTUAL` and `CHECK (...)`).
/// Every name in this whitelist is verified `FunctionKind::Scalar` in
/// `reddb_types::function_catalog` and implemented in `reddb_engine::query::evaluator`.
pub fn is_schema_expression_pure_scalar(name: &str) -> bool {
    matches!(
        name.to_ascii_uppercase().as_str(),
        "UPPER"
            | "LOWER"
            | "TRIM"
            | "LTRIM"
            | "RTRIM"
            | "LENGTH"
            | "CHAR_LENGTH"
            | "CHARACTER_LENGTH"
            | "OCTET_LENGTH"
            | "STARTS_WITH"
            | "STRPOS"
            | "ASCII"
            | "CHR"
            | "TRANSLATE"
            | "SPLIT_PART"
            | "CONCAT"
            | "COALESCE"
            | "JSON_PARSE"
            | "JSON_EXTRACT"
            | "JSON_EXTRACT_TEXT"
            | "CONTAINS"
            | "ABS"
            | "ROUND"
            | "FLOOR"
            | "CEIL"
            | "SQRT"
            | "POWER"
            | "POW"
            | "EXP"
            | "LN"
            | "LOG"
            | "LOG10"
            | "SIN"
            | "COS"
            | "TAN"
            | "ASIN"
            | "ARCSIN"
            | "ACOS"
            | "ARCCOS"
            | "ATAN"
            | "ARCTAN"
            | "ATAN2"
            | "COT"
            | "DEGREES"
            | "RADIANS"
            | "PI"
            | "GEO_DISTANCE"
            | "HAVERSINE"
            | "CRON"
            | "CRON_NEXT"
            | "CRON_OVERLAPS"
            | "TEMPERATURE"
            | "TEMPERATURE_UNIT"
            | "TEMPERATURE_VALUE"
    )
}

#[derive(Debug, Clone)]
pub struct SchemaExpression {
    source: Arc<str>,
    expression: Arc<Expr>,
    dependencies: Arc<[String]>,
    is_virtual: bool,
}

/// The rest follows from the source.
impl PartialEq for SchemaExpression {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source && self.is_virtual == other.is_virtual
    }
}

impl SchemaExpression {
    pub fn parse(source: String) -> Result<Self, String> {
        Self::parse_with_storage(source, false)
    }

    /// Parse a zero-storage `GENERATED ALWAYS AS (...) VIRTUAL` expression.
    pub fn parse_virtual(source: String) -> Result<Self, String> {
        Self::parse_with_storage(source, true)
    }

    /// Decode a persisted contract string (`"VIRTUAL:<sql>"` or legacy `"<sql>"`).
    pub fn parse_persisted(raw: String) -> Result<Self, String> {
        if let Some(rest) = raw.strip_prefix(VIRTUAL_PERSISTED_PREFIX) {
            Self::parse_virtual(rest.to_string())
        } else {
            Self::parse(raw)
        }
    }

    fn parse_with_storage(source: String, is_virtual: bool) -> Result<Self, String> {
        let limits = ParserLimits {
            max_tokens: 1024,
            max_input_bytes: 65_536,
            ..ParserLimits::default()
        };
        let mut parser = Parser::with_limits(&source, limits).map_err(|error| error.to_string())?;
        let expression = parser.parse_expr().map_err(|error| error.to_string())?;
        if !matches!(parser.peek(), Token::Eof) {
            return Err("unexpected trailing input in schema expression".to_string());
        }
        // Iterative validation also bounds left-deep trees: parser nesting limits
        // alone do not bound a long chain of left-associative binary operators.
        let mut pending = vec![(&expression, 1usize)];
        let mut dependencies = BTreeSet::new();
        while let Some((node, depth)) = pending.pop() {
            if depth > 64 {
                return Err("schema expression exceeds depth limit 64".to_string());
            }
            let mut push = |child| pending.push((child, depth + 1));
            match node {
                Expr::Literal { .. } => {}
                Expr::Column { field: FieldRef::TableColumn { table, column }, .. } if table.is_empty() => {
                    dependencies.insert(column.clone());
                }
                Expr::BinaryOp { lhs, rhs, .. } => { push(lhs); push(rhs); }
                Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => push(operand),
                Expr::Cast { inner, .. } => push(inner),
                Expr::Between { target, low, high, .. } => { push(target); push(low); push(high); }
                Expr::InList { target, values, .. } => { push(target); for value in values { push(value); } }
                Expr::Case { branches, else_, .. } => {
                    for (condition, value) in branches { push(condition); push(value); }
                    if let Some(value) = else_ { push(value); }
                }
                Expr::FunctionCall { name, args, .. } if is_schema_expression_pure_scalar(name) => {
                    for arg in args {
                        push(arg);
                    }
                }
                _ => return Err("schema expressions require local fields and deterministic pure scalar operators/functions; volatile functions, parameters and subqueries are unsupported".to_string()),
            }
        }
        Ok(Self {
            source: source.into(),
            expression: Arc::new(expression),
            dependencies: dependencies.into_iter().collect::<Vec<_>>().into(),
            is_virtual,
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }
    pub fn to_persisted(&self) -> String {
        if self.is_virtual {
            format!("{VIRTUAL_PERSISTED_PREFIX}{}", self.source)
        } else {
            self.source.to_string()
        }
    }
    pub fn is_virtual(&self) -> bool {
        self.is_virtual
    }
    pub fn expression(&self) -> &Expr {
        &self.expression
    }
    pub fn dependencies(&self) -> &[String] {
        &self.dependencies
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_source_and_dependencies_and_rejects_external_effects() {
        let expression =
            SchemaExpression::parse("price * quantity + tax".into()).expect("valid scalar");
        assert_eq!(expression.dependencies(), ["price", "quantity", "tax"]);
        assert!(!expression.is_virtual());

        let pure_fn = SchemaExpression::parse_virtual("LOWER(SPLIT_PART(email, '@', 2))".into())
            .expect("pure scalar functions allowed");
        assert_eq!(pure_fn.dependencies(), ["email"]);
        assert!(pure_fn.is_virtual());
        let rt = SchemaExpression::parse_persisted(pure_fn.to_persisted())
            .expect("persisted virtual roundtrip");
        assert!(rt.is_virtual());
        assert_eq!(rt.source(), "LOWER(SPLIT_PART(email, '@', 2))");

        for source in [
            "random()",
            "uuidv7()",
            "now()",
            "$1",
            "other.price",
            "price; DELETE FROM orders",
            "(SELECT price FROM orders)",
        ] {
            assert!(SchemaExpression::parse(source.into()).is_err(), "{source}");
        }
    }

    #[test]
    fn bounds_left_deep_expression_trees() {
        let source = vec!["1"; 66].join(" + ");
        assert!(SchemaExpression::parse(source).is_err());
    }

    #[test]
    fn parses_stored_virtual_and_check_and_preserves_quoted_source() {
        for sql in [
            "CREATE TABLE orders (price INTEGER, quantity INTEGER CHECK (quantity > 0), total INTEGER GENERATED ALWAYS AS (price * quantity) STORED)",
            "CREATE TABLE orders_v (price INTEGER, quantity INTEGER, total INTEGER GENERATED ALWAYS AS (price * quantity) VIRTUAL)",
            "CREATE TABLE orders_default_v (price INTEGER, quantity INTEGER, total INTEGER GENERATED ALWAYS AS (price * quantity))",
            "CREATE TABLE names (label TEXT GENERATED ALWAYS AS ('it''s (ready)') STORED CHECK (label <> ''))",
        ] {
            crate::parser::parse(sql).expect(sql);
        }
        for sql in
            ["CREATE TABLE orders (quantity INTEGER CHECK (quantity > 0) CHECK (quantity < 9))"]
        {
            assert!(crate::parser::parse(sql).is_err(), "{sql}");
        }
    }
}
