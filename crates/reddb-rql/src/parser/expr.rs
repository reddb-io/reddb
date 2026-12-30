//! Pratt-style parser for the Fase 2 `Expr` AST.
//!
//! This module is the Week 2 deliverable of the parser v2 refactor
//! tracked in `/home/cyber/.claude/plans/squishy-mixing-honey.md`.
//! It produces `ast::Expr` trees with proper operator precedence,
//! `Span` tracking from the lexer, and support for the full set of
//! unary / binary / postfix operators the existing hand-rolled
//! projection climb covers in Fase 1.3 — plus the missing pieces
//! (CASE, CAST, parenthesised subexprs, IS NULL, IN, BETWEEN).
//!
//! # Design notes
//!
//! The parser is now the canonical entry point for SQL expression
//! parsing in the table-query flow:
//! - `SELECT` projections parse through `Parser::parse_expr`
//! - `WHERE` / `HAVING` operands parse through `Parser::parse_expr`
//! - `ORDER BY` expressions parse through `Parser::parse_expr`
//!
//! Some legacy AST slots are still adapter-based (`Projection`,
//! `Filter`, `GROUP BY` strings), so statement parsing still lowers
//! `Expr` trees into those older shapes at the boundary.
//!
//! # Precedence table (matches PG gram.y modulo features we don't have)
//!
//! ```text
//! prec  operators
//! ----  ----------------------------------
//!  10   OR
//!  20   AND
//!  25   NOT                      (prefix)
//!  28   IS [NOT] DISTINCT FROM
//!  30   = <> < <= > >=           (comparison)
//!  32   IS NULL / IS NOT NULL    (postfix)
//!  33   BETWEEN … AND …          (postfix)
//!  34   IN (…)                   (postfix)
//!  40   ||                       (string concat)
//!  50   + -                      (additive)
//!  60   * / %                    (multiplicative)
//!  70   -                        (unary negation)
//!  80   ::type  CAST(…AS type)   (explicit type coercion)
//! ```
//!
//! Higher precedence binds tighter. The climb uses the classic
//! "min-precedence" algorithm — `parse_expr_prec(min)` loops consuming
//! any infix operator whose precedence is ≥ `min`, recursing with
//! `prec + 1` on the right-hand side for left-associativity.

use super::error::ParseError;
use super::Parser;
use super::PlaceholderMode;
use crate::ast::{BinOp, Expr, ExprSubquery, FieldRef, QueryExpr, Span, TableSource, UnaryOp};
use crate::lexer::Token;
use reddb_types::types::{DataType, Value};

fn is_duration_unit(unit: &str) -> bool {
    matches!(
        unit.to_ascii_lowercase().as_str(),
        "ms" | "msec"
            | "millisecond"
            | "milliseconds"
            | "s"
            | "sec"
            | "secs"
            | "second"
            | "seconds"
            | "m"
            | "min"
            | "mins"
            | "minute"
            | "minutes"
            | "h"
            | "hr"
            | "hrs"
            | "hour"
            | "hours"
            | "d"
            | "day"
            | "days"
    )
}

// The array-backed projection is equivalent to quantified membership as
// long as it has no clauses that change the generated rows.
fn json_text_array_subquery(query: &QueryExpr) -> Option<Expr> {
    let QueryExpr::Table(table) = query else {
        return None;
    };
    let Some(TableSource::Unnest { array, .. }) = &table.source else {
        return None;
    };
    (table.table == super::table::JSON_ARRAY_TEXT_TABLE).then(|| (**array).clone())
}

pub(super) fn in_select_expr(left: Expr, query: QueryExpr, negated: bool, span: Span) -> Expr {
    if let Some(array) = json_text_array_subquery(&query) {
        let equality = Expr::BinaryOp {
            op: BinOp::Eq,
            lhs: Box::new(left),
            rhs: Box::new(Expr::FunctionCall {
                name: "ANY".into(),
                args: vec![array],
                span,
            }),
            span,
        };
        return if negated {
            Expr::UnaryOp {
                op: UnaryOp::Not,
                operand: Box::new(equality),
                span,
            }
        } else {
            equality
        };
    }
    Expr::InList {
        target: Box::new(left),
        values: vec![Expr::Subquery {
            query: ExprSubquery {
                query: Box::new(query),
            },
            span,
        }],
        negated,
        span,
    }
}

fn keyword_function_name(token: &Token) -> Option<&'static str> {
    match token {
        Token::Count => Some("COUNT"),
        Token::Sum => Some("SUM"),
        Token::Avg => Some("AVG"),
        Token::Min => Some("MIN"),
        Token::Max => Some("MAX"),
        Token::First => Some("FIRST"),
        Token::Last => Some("LAST"),
        Token::Left => Some("LEFT"),
        Token::Right => Some("RIGHT"),
        Token::Contains => Some("CONTAINS"),
        Token::Kv => Some("KV"),
        _ => None,
    }
}

/// Whether `name` may appear as the function in `fn(...) OVER (...)`.
/// Window-only functions plus the standard aggregates (which behave as
/// window aggregates when an OVER clause is attached). Mirrored loosely
/// from PG's pg_proc catalog — slice 7a only validates lexical eligibility,
/// runtime support arrives with the analytics executor.
fn is_window_eligible_function(name: &str) -> bool {
    matches!(
        name.to_ascii_uppercase().as_str(),
        // Window-only.
        "LAG"
            | "LEAD"
            | "ROW_NUMBER"
            | "RANK"
            | "DENSE_RANK"
            | "PERCENT_RANK"
            | "CUME_DIST"
            | "NTILE"
            | "FIRST_VALUE"
            | "LAST_VALUE"
            | "NTH_VALUE"
            // Aggregates valid in window position.
            | "COUNT"
            | "SUM"
            | "AVG"
            | "MIN"
            | "MAX"
            | "STDDEV"
            | "VARIANCE"
            | "MEDIAN"
            | "PERCENTILE"
            | "GROUP_CONCAT"
            | "STRING_AGG"
            | "FIRST"
            | "LAST"
            | "ARRAY_AGG"
            | "COUNT_DISTINCT"
            | "APPROX_COUNT_DISTINCT"
            | "APPROX_PERCENTILE"
            | "APPROX_TOP_K"
            | "HLL_STATE"
            | "HLL_MERGE"
            | "TDIGEST_STATE"
            | "TDIGEST_MERGE"
            | "HISTOGRAM_STATE"
            | "HISTOGRAM_MERGE"
    )
}

pub(super) fn bare_zero_arg_function_name(name: &str) -> Option<&'static str> {
    ["CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME"]
        .into_iter()
        .find(|candidate| name.eq_ignore_ascii_case(candidate))
}

fn sql_local_timestamp_result(expression: &Expr) -> bool {
    let Expr::FunctionCall { name, args, .. } = expression else {
        return false;
    };
    matches!(
        name.as_str(),
        "__SQL_LOCAL_TIMESTAMP" | "__SQL_ZONED_TO_LOCAL"
    ) || (name.eq_ignore_ascii_case("date_trunc")
        && matches!(args.as_slice(), [_, value] if sql_local_timestamp_result(value)))
        || (name.eq_ignore_ascii_case("date_bin")
            && matches!(args.as_slice(), [_, value, _] if sql_local_timestamp_result(value)))
}

impl<'a> Parser<'a> {
    /// Parse a complete expression at the lowest precedence level.
    /// Entry point for every caller that wants an `Expr` tree.
    pub fn parse_expr(&mut self) -> Result<Expr, ParseError> {
        self.parse_expr_prec(0)
    }

    pub(crate) fn parse_expr_with_min_precedence(
        &mut self,
        min_prec: u8,
    ) -> Result<Expr, ParseError> {
        self.parse_expr_prec(min_prec)
    }

    pub(super) fn parse_comparison_rhs(
        &mut self,
        min_prec: u8,
        equality: bool,
    ) -> Result<Expr, ParseError> {
        let some_quantifier = equality
            && matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("SOME"));
        let mut expression = self.parse_expr_prec(min_prec)?;
        if some_quantifier {
            if let Expr::FunctionCall { name, .. } = &mut expression {
                if name.eq_ignore_ascii_case("SOME") {
                    *name = "ANY".into();
                }
            }
        }
        Ok(expression)
    }

    /// Continue parsing an expression after the caller has already
    /// materialized the left-hand side atom.
    #[inline]
    pub(crate) fn continue_expr(&mut self, left: Expr, min_prec: u8) -> Result<Expr, ParseError> {
        // A complete atom at a list, projection or statement boundary
        // needs no suffix parsing. Keep this check at the caller.
        if matches!(
            self.peek(),
            Token::Comma | Token::RParen | Token::From | Token::Semi | Token::Eof
        ) {
            return Ok(left);
        }
        self.parse_expr_suffix(left, min_prec)
    }

    /// Pratt climb: parse a unary atom then consume any infix operators
    /// whose precedence meets or exceeds `min_prec`.
    fn parse_expr_prec(&mut self, min_prec: u8) -> Result<Expr, ParseError> {
        // Depth guard: every recursive descent point in the expr
        // grammar bottoms out here, so checking once is enough to
        // catch deeply nested literals like `((((((1))))))` and
        // boolean chains like `NOT NOT NOT NOT … x`.
        self.enter_depth()?;
        let result = (|| {
            let left = self.parse_expr_unary()?;
            self.continue_expr(left, min_prec)
        })();
        self.exit_depth();
        result
    }

    fn parse_expr_suffix(&mut self, mut left: Expr, min_prec: u8) -> Result<Expr, ParseError> {
        let max_infix_chain = self.depth.max_depth.saturating_mul(8).max(1);
        let mut infix_chain = 0usize;
        loop {
            // PostgreSQL casts bind tighter than unary operators. Regex uses
            // the same generic operator precedence as concatenation.
            let regex_precedence = BinOp::Concat.precedence();
            const AT_TIME_ZONE_PRECEDENCE: u8 = 65;
            let is_cast = self.check(&Token::DoubleColon);
            let is_subscript = self.check(&Token::LBracket);
            let is_time_zone = min_prec <= AT_TIME_ZONE_PRECEDENCE
                && matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("AT"))
                && matches!(self.peek_next()?, Token::Ident(name) if name.eq_ignore_ascii_case("TIME"));
            let is_collation =
                matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("COLLATE"));
            let is_regex = min_prec <= regex_precedence && self.check(&Token::Tilde);
            let sql_operator = if min_prec <= regex_precedence {
                match self.peek() {
                    Token::Arrow => Some("__SQL_JSON_GET"),
                    Token::ArrowText => Some("__SQL_JSON_GET_TEXT"),
                    Token::JsonContains => Some("__SQL_JSONB_CONTAINS"),
                    Token::ContainedBy => Some("__SQL_CONTAINED_BY"),
                    Token::ArrayOverlap => Some("__SQL_ARRAY_OVERLAP"),
                    Token::JsonTextPath => Some("__SQL_JSONB_TEXT_PATH"),
                    _ => None,
                }
            } else {
                None
            };
            if is_cast
                || is_subscript
                || is_time_zone
                || is_collation
                || is_regex
                || sql_operator.is_some()
            {
                infix_chain += 1;
                if infix_chain > max_infix_chain {
                    return Err(ParseError::token_limit(
                        "max_tokens",
                        self.max_tokens,
                        self.position(),
                    ));
                }
                let start = self.span_start_of(&left);
                self.advance()?;
                left = if is_cast {
                    self.parse_cast_expression(left, start)?
                } else if is_subscript {
                    let index = self.parse_expr_prec(0)?;
                    self.expect(Token::RBracket)?;
                    if self.consume(&Token::Dot)? {
                        let Expr::Column {
                            field: FieldRef::TableColumn { table, column },
                            ..
                        } = left
                        else {
                            return Err(ParseError::new(
                                "expected a document field before subscript",
                                start,
                            ));
                        };
                        let Expr::Literal {
                            value: Value::Integer(index @ 0..),
                            ..
                        } = index
                        else {
                            return Err(ParseError::new(
                                "expected a nonnegative integer document index",
                                start,
                            ));
                        };
                        let tail_start = self.position();
                        let tail = self.parse_field_ref_tail()?;
                        if tail.contains(['[', ']']) {
                            return Err(ParseError::new(
                                "literal brackets in indexed document field names are not supported",
                                tail_start,
                            ));
                        }
                        Expr::Column {
                            field: FieldRef::TableColumn {
                                table,
                                column: format!("{column}[{index}].{tail}"),
                            },
                            span: Span::new(start, self.position()),
                        }
                    } else {
                        Expr::FunctionCall {
                            name: reddb_types::sql_array::ARRAY_SUBSCRIPT.into(),
                            args: vec![left, index],
                            span: Span::new(start, self.position()),
                        }
                    }
                } else if is_time_zone {
                    self.advance()?; // TIME
                    if !self.consume_ident_ci("ZONE")? {
                        return Err(ParseError::new(
                            "expected ZONE after AT TIME",
                            self.position(),
                        ));
                    }
                    let name = if sql_local_timestamp_result(&left)
                        || matches!(
                            left,
                            Expr::Cast {
                                target: DataType::Timestamp,
                                ..
                            }
                        ) {
                        "__SQL_LOCAL_TO_ZONED"
                    } else {
                        "__SQL_ZONED_TO_LOCAL"
                    };
                    let zone = self.parse_expr_prec(AT_TIME_ZONE_PRECEDENCE + 1)?;
                    let end = self.span_end_of(&zone);
                    Expr::FunctionCall {
                        name: name.into(),
                        args: vec![left, zone],
                        span: Span::new(start, end),
                    }
                } else if is_collation {
                    let name = self.parse_collation_name()?;
                    if name != "C" {
                        return Err(ParseError::new(
                            format!("unsupported collation {name:?}"),
                            self.position(),
                        ));
                    }
                    Expr::FunctionCall {
                        name: "__COLLATE_C".into(),
                        args: vec![left],
                        span: Span::new(start, self.position()),
                    }
                } else {
                    let right = self.parse_expr_prec(regex_precedence + 1)?;
                    let end = self.span_end_of(&right);
                    Expr::FunctionCall {
                        name: sql_operator.unwrap_or("REGEXP_LIKE").into(),
                        args: vec![left, right],
                        span: Span::new(start, end),
                    }
                };
                continue;
            }
            let operator = self
                .peek_distinctness_comparison()?
                .map(|op| (op, op.precedence()))
                .or_else(|| self.peek_binop());
            let Some((op, prec)) = operator else {
                // Not a standard infix op — check for postfix forms.
                if min_prec <= 32 {
                    let (node, consumed_postfix) = self.try_parse_postfix(left)?;
                    left = node;
                    if consumed_postfix {
                        continue;
                    }
                }
                break;
            };
            if prec < min_prec {
                break;
            }
            infix_chain += 1;
            if infix_chain > max_infix_chain {
                return Err(ParseError::token_limit(
                    "max_tokens",
                    self.max_tokens,
                    self.position(),
                ));
            }
            if op.is_distinctness_comparison() {
                left = self.parse_is_predicate(left)?;
                continue;
            }
            self.advance()?; // consume the operator token
            let start_span = self.span_start_of(&left);
            let rhs = self.parse_comparison_rhs(prec + 1, op == BinOp::Eq)?;
            let end_span = self.span_end_of(&rhs);
            left = Expr::BinaryOp {
                op,
                lhs: Box::new(left),
                rhs: Box::new(rhs),
                span: Span::new(start_span, end_span),
            };
        }
        Ok(left)
    }

    /// Parse a unary-prefix expression or drop through to the atomic
    /// factor. Handles `NOT`, unary `-`, and `+` (no-op sign).
    fn parse_expr_unary(&mut self) -> Result<Expr, ParseError> {
        match self.peek() {
            Token::Not => {
                let start = self.position();
                self.advance()?;
                let operand = self.parse_expr_prec(25)?;
                let end = self.span_end_of(&operand);
                Ok(Expr::UnaryOp {
                    op: UnaryOp::Not,
                    operand: Box::new(operand),
                    span: Span::new(start, end),
                })
            }
            Token::Dash => {
                let start = self.position();
                self.advance()?;
                let operand = self.parse_expr_prec(70)?;
                let end = self.span_end_of(&operand);
                Ok(Expr::UnaryOp {
                    op: UnaryOp::Neg,
                    operand: Box::new(operand),
                    span: Span::new(start, end),
                })
            }
            Token::Plus => {
                // Unary plus is a no-op. Consume and recurse.
                self.advance()?;
                self.parse_expr_prec(70)
            }
            _ => self.parse_expr_factor(),
        }
    }

    /// Parse a single atomic expression factor: literal, column ref,
    /// parenthesised subexpression, CAST, CASE, or function call.
    fn parse_expr_factor(&mut self) -> Result<Expr, ParseError> {
        let start = self.position();

        if self.allow_exists && self.consume(&Token::Exists)? {
            self.expect(Token::LParen)?;
            self.allow_exists = false;
            let query = self.parse_select_query();
            self.allow_exists = true;
            let query = query?;
            self.expect(Token::RParen)?;
            let span = Span::new(start, self.position());
            return Ok(Expr::FunctionCall {
                name: crate::ast::EXISTS_EXPR.into(),
                args: vec![Expr::Subquery {
                    query: ExprSubquery {
                        query: Box::new(query),
                    },
                    span,
                }],
                span,
            });
        }

        // Parenthesised subexpression: `( expr )`
        if self.consume(&Token::LParen)? {
            if self.check(&Token::Select) {
                let query = self.parse_select_query()?;
                self.expect(Token::RParen)?;
                return Ok(Expr::Subquery {
                    query: ExprSubquery {
                        query: Box::new(query),
                    },
                    span: Span::new(start, self.position()),
                });
            }
            let inner = self.parse_expr_prec(0)?;
            self.expect(Token::RParen)?;
            return Ok(inner);
        }

        // Literal: true / false / null
        if self.consume(&Token::True)? {
            return Ok(Expr::Literal {
                value: Value::Boolean(true),
                span: Span::new(start, self.position()),
            });
        }
        if self.consume(&Token::False)? {
            return Ok(Expr::Literal {
                value: Value::Boolean(false),
                span: Span::new(start, self.position()),
            });
        }
        if self.consume(&Token::Null)? {
            return Ok(Expr::Literal {
                value: Value::Null,
                span: Span::new(start, self.position()),
            });
        }

        // Numeric literals — with optional duration-unit suffix (e.g. `5m`, `10s`, `2h`).
        // Duration literals are emitted as Value::Text so downstream code sees "5m" verbatim
        // (matching the legacy Projection::Column("LIT:5m") path used by time_bucket).
        if let Token::Integer(n) = *self.peek() {
            self.advance()?;
            if let Token::Ident(ref unit) = *self.peek() {
                if is_duration_unit(unit) {
                    let duration = format!("{n}{}", unit.to_ascii_lowercase());
                    self.advance()?;
                    return Ok(Expr::Literal {
                        value: Value::text(duration),
                        span: Span::new(start, self.position()),
                    });
                }
            }
            return Ok(Expr::Literal {
                value: Value::Integer(n),
                span: Span::new(start, self.position()),
            });
        }
        if let Token::Float(n) = *self.peek() {
            self.advance()?;
            return Ok(Expr::Literal {
                value: Value::Float(n),
                span: Span::new(start, self.position()),
            });
        }
        if let Token::String(ref s) = *self.peek() {
            let value = Value::text_str(s);
            self.advance()?;
            return Ok(Expr::Literal {
                value,
                span: Span::new(start, self.position()),
            });
        }

        if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("ARRAY"))
            && matches!(self.peek_next()?, Token::LBracket)
        {
            self.advance()?;
            self.expect(Token::LBracket)?;
            let mut arguments = vec![Expr::lit(Value::Null)];
            if !self.check(&Token::RBracket) {
                loop {
                    arguments.push(self.parse_expr_prec(0)?);
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
            }
            self.expect(Token::RBracket)?;
            return Ok(Expr::FunctionCall {
                name: reddb_types::sql_array::ARRAY_CONSTRUCTOR.into(),
                args: arguments,
                span: Span::new(start, self.position()),
            });
        }

        // JSON object `{…}` and array `[…]` literals — delegate to the DML literal parser
        // which already handles the full JSON value grammar including nested objects.
        // `JsonLiteral` is the strict-JSON variant emitted by the lexer's sub-mode
        // when `{` is followed by `"`; both shapes route through `parse_literal_value`.
        if matches!(
            self.peek(),
            Token::LBrace | Token::LBracket | Token::JsonLiteral(_)
        ) {
            let value = self.parse_literal_value()?;
            return Ok(Expr::Literal {
                value,
                span: Span::new(start, self.position()),
            });
        }

        // `?` positional placeholder — auto-numbered left-to-right.
        // Immediate `?N` uses an explicit 1-based index. Mixing with
        // `$N` in one statement is rejected.
        if self.check(&Token::Question) {
            let (index, span) = self.parse_question_param_index()?;
            return Ok(Expr::Parameter { index, span });
        }

        if self.consume(&Token::Dollar)? {
            // `$N` positional parameter placeholder (1-based in source,
            // 0-based in the AST so it matches `Vec<Value>` indexing).
            // Rejected at parse time when N < 1; gaps and arity are
            // validated by the binder once the full statement is parsed.
            if let Token::Integer(n) = *self.peek() {
                if n < 1 {
                    return Err(ParseError::new(
                        "placeholder index must be >= 1".to_string(),
                        self.position(),
                    ));
                }
                if self.placeholder_mode == PlaceholderMode::Question {
                    return Err(ParseError::new(
                        "cannot mix `?` and `$N` placeholders in one statement".to_string(),
                        self.position(),
                    ));
                }
                self.placeholder_mode = PlaceholderMode::Dollar;
                self.advance()?;
                return Ok(Expr::Parameter {
                    index: (n - 1) as usize,
                    span: Span::new(start, self.position()),
                });
            }
            let path = self.parse_dollar_ref_path()?;
            let path_lc = path.to_ascii_lowercase();
            let (name, key) = if let Some(rest) = path_lc.strip_prefix("secrets.") {
                let (collection, key) = if let Some(key) = rest.strip_prefix("red.vault.") {
                    ("red.vault", key)
                } else {
                    rest.split_once('.').ok_or_else(|| ParseError::new(
                        "$secrets expects $secrets.<vault>.<path> (use default for the default vault)",
                        self.position(),
                    ))?
                };
                let collection = if collection == "default" {
                    "red.vault"
                } else {
                    collection
                };
                ("__SECRET_REF", format!("{collection}/{key}"))
            } else if let Some(rest) = path_lc.strip_prefix("secret.") {
                ("__SECRET_REF", format!("red.vault/{rest}"))
            } else if let Some(rest) = path_lc
                .strip_prefix("red.secret.")
                .or_else(|| path_lc.strip_prefix("red.secrets."))
            {
                ("__SECRET_REF", format!("red.vault/{rest}"))
            } else if let Some(rest) = path_lc.strip_prefix("config.") {
                ("CONFIG", format!("red.config/{rest}"))
            } else if path_lc.starts_with("red.config.") {
                let rest = path_lc.trim_start_matches("red.config.");
                ("CONFIG", format!("red.config/{rest}"))
            } else if let Some(rest) = path_lc
                .strip_prefix("kv.")
                .or_else(|| path_lc.strip_prefix("red.kv."))
            {
                // `$kv.<path>` resolves a plain (non-encrypted) user KV
                // entry — sibling to `$secret.*`, distinct backing store
                // (#1602). Desugars to `__KV_REF("red.kv/<path>")`.
                ("__KV_REF", format!("red.kv/{rest}"))
            } else {
                return Err(ParseError::new(
                    format!(
                        "unknown $ reference `${path}`; expected $secrets.<vault>.<path>, $secret.*, $red.secret.*, $red.secrets.*, $config.*, $red.config.*, $kv.*, or $red.kv.*"
                    ),
                    self.position(),
                ));
            };
            return Ok(Expr::FunctionCall {
                name: name.to_string(),
                args: vec![Expr::Literal {
                    value: Value::text(key),
                    span: Span::new(start, self.position()),
                }],
                span: Span::new(start, self.position()),
            });
        }

        if let Some(name) = keyword_function_name(self.peek()) {
            if matches!(self.peek_next()?, Token::LParen) {
                self.advance()?; // consume the keyword token
                return self.parse_function_call_expr_with_name(start, name.to_string());
            }
        }

        // Identifier-led constructs: function call, CAST, CASE, column.
        //
        // We commit to consuming the identifier immediately and then
        // inspect the NEXT token to decide shape. This avoids needing
        // two-token lookahead on the parser. If the next token is `(`
        // it's a function call; if `.` it's a qualified column ref;
        // otherwise it's a bare column ref.
        if let Token::Ident(ref name) | Token::QuotedIdent(ref name) = *self.peek() {
            let quoted = matches!(self.peek(), Token::QuotedIdent(_));
            // Preserve Unicode case mappings for unquoted keywords without
            // allocating uppercase copies of ordinary ASCII column names.
            let folded = (!quoted && !name.is_ascii()).then(|| name.to_uppercase());
            let keyword = folded.as_deref().unwrap_or(name);
            if !quoted && keyword.eq_ignore_ascii_case("CASE") {
                return self.parse_case_expr(start);
            }

            let saved_name = self.expect_ident()?;

            if let Token::String(text) = self.peek() {
                let keyword = folded.as_deref().unwrap_or(&saved_name);
                if !quoted
                    && (keyword.eq_ignore_ascii_case("TIMESTAMP")
                        || keyword.eq_ignore_ascii_case("TIMESTAMPTZ")
                        || keyword.eq_ignore_ascii_case("INTERVAL"))
                {
                    let literal = Expr::lit(Value::text_str(text));
                    self.advance()?;
                    if keyword.eq_ignore_ascii_case("TIMESTAMPTZ") {
                        return Ok(self.cast_expr(start, literal, DataType::TimestampMs));
                    }
                    return Ok(Expr::FunctionCall {
                        name: if keyword.eq_ignore_ascii_case("INTERVAL") {
                            "__SQL_FIXED_INTERVAL"
                        } else {
                            "__SQL_LOCAL_TIMESTAMP"
                        }
                        .into(),
                        args: vec![literal],
                        span: Span::new(start, self.position()),
                    });
                }
            }

            // Function call / CAST: IDENT (
            if matches!(self.peek(), Token::LParen) {
                return self.parse_function_call_expr_with_name(start, saved_name);
            }

            if let Some(function_name) = (!quoted)
                .then(|| bare_zero_arg_function_name(&saved_name))
                .flatten()
            {
                let end = self.position();
                return Ok(Expr::FunctionCall {
                    name: function_name.to_string(),
                    args: Vec::new(),
                    span: Span::new(start, end),
                });
            }

            // Qualified column or dotted function: IDENT.IDENT[.IDENT …]
            if self.consume(&Token::Dot)? {
                let column = self.parse_field_ref_tail()?;
                if matches!(self.peek(), Token::LParen) {
                    return self.parse_function_call_expr_with_name(
                        start,
                        format!("{saved_name}.{column}"),
                    );
                }
                let field = FieldRef::TableColumn {
                    table: saved_name,
                    column,
                };
                let end = self.position();
                return Ok(Expr::Column {
                    field,
                    span: Span::new(start, end),
                });
            }

            // Bare column reference with empty table name.
            let field = FieldRef::TableColumn {
                table: String::new(),
                column: saved_name,
            };
            let end = self.position();
            return Ok(Expr::Column {
                field,
                span: Span::new(start, end),
            });
        }

        // Default: column reference (optionally qualified: table.column).
        // Reached only when the leading token is not an Ident. Falls
        // through to parse_field_ref which handles keyword-shaped
        // column names.
        let field = self.parse_field_ref()?;
        let end = self.position();
        Ok(Expr::Column {
            field,
            span: Span::new(start, end),
        })
    }

    fn parse_dollar_ref_path(&mut self) -> Result<String, ParseError> {
        let mut path = self.expect_ident_or_keyword()?;
        while self.consume(&Token::Dot)? {
            let next = self.expect_ident_or_keyword()?;
            path = format!("{path}.{next}");
        }
        Ok(path)
    }

    fn parse_function_call_expr_with_name(
        &mut self,
        start: crate::lexer::Position,
        function_name: String,
    ) -> Result<Expr, ParseError> {
        if function_name.eq_ignore_ascii_case(crate::sql_lowering::AGGREGATE_FILTER)
            || function_name
                .to_ascii_uppercase()
                .starts_with("__ARRAY_AGG_")
        {
            return Err(ParseError::new("invalid SQL function name", start));
        }
        let mut call = self.parse_function_call_expr_with_name_inner(start, function_name)?;
        if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("FILTER")) {
            let Expr::FunctionCall { name, args, span } = &mut call else {
                return Err(ParseError::new(
                    "FILTER requires an aggregate function",
                    self.position(),
                ));
            };
            if !super::table::is_aggregate_function(&name.to_ascii_uppercase()) {
                return Err(ParseError::new(
                    "FILTER requires an aggregate function",
                    self.position(),
                ));
            }
            let filter_start = self.position();
            self.advance()?;
            self.expect(Token::LParen)?;
            self.expect(Token::Where)?;
            let predicate = self.parse_expr_prec(0)?;
            self.expect(Token::RParen)?;
            if super::table::contains_nested_aggregate(&predicate) {
                return Err(ParseError::new(
                    "aggregate functions are not allowed in FILTER",
                    filter_start,
                ));
            }
            if matches!(&predicate, Expr::Literal { value, .. } if !matches!(value, Value::Boolean(_) | Value::Null | Value::Secret(_)))
            {
                return Err(ParseError::new(
                    "FILTER requires a boolean expression",
                    filter_start,
                ));
            }
            if self.check(&Token::Over) {
                return Err(ParseError::new(
                    "FILTER on window functions is not supported",
                    self.position(),
                ));
            }
            *span = Span::new(start, self.position());
            args.push(Expr::FunctionCall {
                name: crate::sql_lowering::AGGREGATE_FILTER.into(),
                args: vec![predicate],
                span: Span::new(filter_start, self.position()),
            });
        }
        // Issue #589 slice 7a: `fn(args) OVER (...)` lifts a plain
        // FunctionCall into a WindowFunctionCall carrying the OVER
        // clause. CAST and other shapes that don't return a
        // FunctionCall are rejected by `parse_over_clause_for` so the
        // user gets a clear error rather than silent acceptance.
        if matches!(self.peek(), Token::Over) {
            if matches!(&call, Expr::FunctionCall { name, args, .. }
                if name.eq_ignore_ascii_case("ARRAY_AGG") && args.len() > 1)
            {
                return Err(ParseError::new(
                    "aggregate DISTINCT and ORDER BY are not supported with OVER",
                    self.position(),
                ));
            }
            return self.lift_to_window_call(start, call);
        }
        if let Expr::FunctionCall { name, args, .. } = &call {
            if let Some(refusal) = crate::known_functions::refusal(name, args.len()) {
                if !self.stored {
                    return Err(ParseError::function_call(refusal, start));
                }
                self.refused_call.get_or_insert(refusal);
            }
        }
        Ok(call)
    }

    fn parse_function_call_expr_with_name_inner(
        &mut self,
        start: crate::lexer::Position,
        function_name: String,
    ) -> Result<Expr, ParseError> {
        self.expect(Token::LParen)?;

        if function_name.eq_ignore_ascii_case("ARRAY") && self.check(&Token::Select) {
            let query = self.parse_select_query()?;
            self.expect(Token::RParen)?;
            return json_text_array_subquery(&query)
                .ok_or_else(|| ParseError::new("unsupported ARRAY SELECT projection", start));
        }

        if function_name.eq_ignore_ascii_case("EXTRACT")
            && matches!(self.peek(), Token::Ident(_) | Token::String(_))
            && matches!(self.peek_next()?, Token::From)
        {
            let field = match self.peek() {
                Token::Ident(field) | Token::String(field) => field.clone(),
                _ => unreachable!("EXTRACT field checked"),
            };
            self.advance()?;
            self.expect(Token::From)?;
            let source = self.parse_expr_prec(0)?;
            self.expect(Token::RParen)?;
            return Ok(Expr::FunctionCall {
                name: "EXTRACT".into(),
                args: vec![Expr::lit(Value::text(field)), source],
                span: Span::new(start, self.position()),
            });
        }

        // Keep the field name: the first positional argument of PostgreSQL
        // make_interval is years, whereas secs measures elapsed time.
        if function_name.eq_ignore_ascii_case("make_interval")
            && matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("secs"))
            && matches!(self.peek_next()?, Token::FatArrow)
        {
            self.advance()?;
            self.expect(Token::FatArrow)?;
            let seconds = self.parse_expr_prec(0)?;
            self.expect(Token::RParen)?;
            return Ok(Expr::FunctionCall {
                name: "MAKE_INTERVAL_SECS".into(),
                args: vec![seconds],
                span: Span::new(start, self.position()),
            });
        }

        if function_name.eq_ignore_ascii_case("CAST") {
            let inner = self.parse_expr_prec(0)?;
            self.expect(Token::As)?;
            let mut expression = self.parse_cast_expression(inner, start)?;
            self.expect(Token::RParen)?;
            if let Expr::Cast { span, .. } | Expr::FunctionCall { span, .. } = &mut expression {
                *span = Span::new(start, self.position());
            }
            return Ok(expression);
        }

        // `GEO_WITHIN(<geo-column>, POLYGON(...))` — the composable form
        // of the `SEARCH SPATIAL WITHIN POLYGON` verb. The first argument
        // names a geo column and is captured through the spatial-column
        // segment reader so a document field spelled `current` survives
        // the window-frame keyword token instead of folding to `CURRENT`.
        if function_name.eq_ignore_ascii_case("GEO_WITHIN") {
            let column = self.parse_geo_column_expr()?;
            self.expect(Token::Comma)?;
            let polygon = self.parse_expr_prec(0)?;
            self.expect(Token::RParen)?;
            let end = self.position();
            return Ok(Expr::FunctionCall {
                name: function_name,
                args: vec![column, polygon],
                span: Span::new(start, end),
            });
        }

        // `POLYGON((lat lon), (lat lon), …)` — vertices are space-separated
        // pairs, matching the verb's spelling. The generic expression
        // grammar would read `(38.70 -77.20)` as the subtraction
        // `38.70 - 77.20`, so each coordinate parses at a precedence above
        // the additive operators: an atom, optionally sign-prefixed, and
        // nothing more.
        if function_name.eq_ignore_ascii_case("POLYGON") {
            let args = self.parse_polygon_vertex_args()?;
            self.expect(Token::RParen)?;
            let end = self.position();
            return Ok(Expr::FunctionCall {
                name: function_name,
                args,
                span: Span::new(start, end),
            });
        }

        if function_name.eq_ignore_ascii_case("TRIM") {
            let (name, args) = self.parse_trim_expr_args()?;
            self.expect(Token::RParen)?;
            let end = self.position();
            return Ok(Expr::FunctionCall {
                name,
                args,
                span: Span::new(start, end),
            });
        }

        if function_name.eq_ignore_ascii_case("POSITION") {
            let args = self.parse_position_expr_args()?;
            self.expect(Token::RParen)?;
            let end = self.position();
            return Ok(Expr::FunctionCall {
                name: function_name,
                args,
                span: Span::new(start, end),
            });
        }

        if function_name.eq_ignore_ascii_case("SUBSTRING") {
            let args = self.parse_substring_expr_args()?;
            self.expect(Token::RParen)?;
            let end = self.position();
            return Ok(Expr::FunctionCall {
                name: function_name,
                args,
                span: Span::new(start, end),
            });
        }

        if function_name.eq_ignore_ascii_case("ARRAY_AGG") {
            let distinct = self.consume(&Token::Distinct)?;
            let input = self.parse_expr_prec(0)?;
            let mut args = vec![input];
            if distinct {
                args.push(Expr::FunctionCall {
                    name: crate::sql_lowering::ARRAY_AGG_DISTINCT.into(),
                    args: Vec::new(),
                    span: Span::synthetic(),
                });
            }
            if self.consume(&Token::Order)? {
                self.expect(Token::By)?;
                for order in self.parse_order_by_list()? {
                    let key = order.expr.unwrap_or_else(|| Expr::Column {
                        field: order.field,
                        span: Span::synthetic(),
                    });
                    if distinct
                        && crate::sql_lowering::render_expr_label(&key)
                            != crate::sql_lowering::render_expr_label(&args[0])
                    {
                        return Err(ParseError::new(
                            "ORDER BY expressions must appear in the DISTINCT aggregate arguments",
                            self.position(),
                        ));
                    }
                    args.push(Expr::FunctionCall {
                        name: crate::sql_lowering::array_agg_order_marker(
                            order.ascending,
                            order.nulls_first,
                        )
                        .into(),
                        args: vec![key],
                        span: Span::synthetic(),
                    });
                }
            }
            self.expect(Token::RParen)?;
            return Ok(Expr::FunctionCall {
                name: function_name,
                args,
                span: Span::new(start, self.position()),
            });
        }

        if matches!(function_name.to_ascii_uppercase().as_str(), "COUNT" | "SUM")
            && self.consume(&Token::Distinct)?
        {
            let arg = self.parse_expr_prec(0)?;
            self.expect(Token::RParen)?;
            return Ok(Expr::FunctionCall {
                name: format!("{}_DISTINCT", function_name.to_ascii_uppercase()),
                args: vec![arg],
                span: Span::new(start, self.position()),
            });
        }

        if function_name.eq_ignore_ascii_case("COUNT") && self.consume(&Token::Star)? {
            self.expect(Token::RParen)?;
            let end = self.position();
            return Ok(Expr::FunctionCall {
                name: function_name,
                args: vec![Expr::Column {
                    field: FieldRef::TableColumn {
                        table: String::new(),
                        column: "*".to_string(),
                    },
                    span: Span::synthetic(),
                }],
                span: Span::new(start, end),
            });
        }

        // CONFIG()/KV() take bare dotted config paths as arguments
        // (e.g. `CONFIG(ai.default.provider, openai)`,
        // `KV(cfg, default.role, guest)`). Parsed through the generic
        // expression grammar these become column references — and a
        // keyword segment like `default` would be folded to `DEFAULT`,
        // breaking the case-sensitive config-key lookup, while a
        // source-free `SELECT CONFIG(...)` would fail with "unknown
        // column". Capture each path-shaped argument as a lowercased
        // string literal instead so it matches stored keys (which
        // `SET CONFIG` also lowercases) and never resolves as a column.
        if function_name.eq_ignore_ascii_case("CONFIG") || function_name.eq_ignore_ascii_case("KV")
        {
            let mut args = Vec::new();
            if !self.check(&Token::RParen) {
                loop {
                    args.push(self.parse_config_kv_arg(start)?);
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
            }
            self.expect(Token::RParen)?;
            let end = self.position();
            return Ok(Expr::FunctionCall {
                name: function_name,
                args,
                span: Span::new(start, end),
            });
        }

        let mut args = Vec::new();
        if !self.check(&Token::RParen) {
            loop {
                args.push(self.parse_expr_prec(0)?);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
        }
        self.expect(Token::RParen)?;
        let end = self.position();
        if reddb_types::conditional::ConditionalFunction::from_name(&function_name)
            .is_some_and(|function| !function.accepts_arity(args.len()))
        {
            return Err(ParseError::new(
                format!("invalid number of arguments to {function_name}"),
                end,
            ));
        }
        Ok(Expr::FunctionCall {
            name: function_name,
            args,
            span: Span::new(start, end),
        })
    }

    fn cast_expr(&self, start: crate::lexer::Position, inner: Expr, target: DataType) -> Expr {
        let span = Span::new(start, self.position());
        if target == DataType::Text && sql_local_timestamp_result(&inner) {
            return Expr::FunctionCall {
                name: "__SQL_LOCAL_TIMESTAMP_TEXT".into(),
                args: vec![inner],
                span,
            };
        }
        if target == DataType::Text
            && matches!(&inner, Expr::FunctionCall { name, .. }
                if name == "__SQL_JSON_GET" || name.eq_ignore_ascii_case("JSONB_SET"))
        {
            return Expr::FunctionCall {
                name: "__SQL_JSONB_TEXT".into(),
                args: vec![inner],
                span,
            };
        }
        Expr::Cast {
            inner: Box::new(inner),
            target,
            span,
        }
    }

    fn parse_cast_expression(
        &mut self,
        mut inner: Expr,
        start: crate::lexer::Position,
    ) -> Result<Expr, ParseError> {
        use reddb_types::sql_array::{ARRAY_CAST, ARRAY_CONSTRUCTOR};

        let sql_type = self.parse_sql_base_type_name()?;
        let target = DataType::from_sql_type_name(&sql_type).ok_or_else(|| {
            // Quote caller-controlled type names in wire and log diagnostics.
            let type_name = sql_type.to_string();
            ParseError::new(
                format!("unknown type name {type_name:?} in CAST"),
                self.position(),
            )
        })?;
        if self.consume(&Token::LBracket)? {
            self.expect(Token::RBracket)?;
            let span = Span::new(start, self.position());
            let element_type = Expr::lit(Value::Integer(i64::from(target.to_byte())));
            // A target type resolves the otherwise ambiguous empty constructor.
            if let Expr::FunctionCall {
                name,
                args,
                span: constructor_span,
            } = &mut inner
            {
                if name == ARRAY_CONSTRUCTOR
                    && matches!(
                        args.as_slice(),
                        [Expr::Literal {
                            value: Value::Null,
                            ..
                        }]
                    )
                {
                    args[0] = element_type;
                    *constructor_span = span;
                    return Ok(inner);
                }
            }
            return Ok(Expr::FunctionCall {
                name: ARRAY_CAST.into(),
                args: vec![element_type, inner],
                span,
            });
        }
        Ok(self.cast_expr(start, inner, target))
    }

    fn parse_collation_name(&mut self) -> Result<String, ParseError> {
        let quoted = matches!(self.peek(), Token::QuotedIdent(_));
        let mut name = self.expect_ident()?;
        if !quoted {
            name.make_ascii_lowercase();
        }
        if name == "pg_catalog" && self.consume(&Token::Dot)? {
            let quoted = matches!(self.peek(), Token::QuotedIdent(_));
            name = self.expect_ident()?;
            if !quoted {
                name.make_ascii_lowercase();
            }
        }
        Ok(name)
    }

    /// Parse the geo-column argument of `GEO_WITHIN`: one or more
    /// dot-separated word-shaped segments, each captured in the spelling
    /// the user typed. The leading segment becomes the qualifier so
    /// `body.location.gps` resolves the same way it does for
    /// `GEO_DISTANCE`.
    fn parse_geo_column_expr(&mut self) -> Result<Expr, ParseError> {
        let start = self.position();
        let mut segments = vec![self.expect_spatial_column_segment()?];
        while self.consume(&Token::Dot)? {
            segments.push(self.expect_spatial_column_segment()?);
        }
        let table = if segments.len() > 1 {
            segments.remove(0)
        } else {
            String::new()
        };
        Ok(Expr::Column {
            field: FieldRef::TableColumn {
                table,
                column: segments.join("."),
            },
            span: Span::new(start, self.position()),
        })
    }

    /// Parse `POLYGON`'s vertex list into a flat `[lat0, lon0, lat1, lon1, …]`
    /// argument vector. When every coordinate is a numeric literal the
    /// polygon is validated here against the same input rules the
    /// `SEARCH SPATIAL WITHIN POLYGON` verb enforces; a polygon built
    /// from columns or other runtime expressions is left to the executor.
    fn parse_polygon_vertex_args(&mut self) -> Result<Vec<Expr>, ParseError> {
        let pos = self.position();
        let mut args = Vec::new();
        loop {
            self.expect(Token::LParen)?;
            args.push(self.parse_polygon_coordinate()?);
            args.push(self.parse_polygon_coordinate()?);
            self.expect(Token::RParen)?;
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        if let Some(vertices) = crate::ast::geo_predicate::literal_polygon_vertices(&args) {
            super::search_commands::validate_polygon_vertices(&vertices, "POLYGON", pos)?;
        } else if args.len() < 6 || !args.len().is_multiple_of(2) {
            return Err(ParseError::new(
                "POLYGON requires at least 3 vertices".to_string(),
                pos,
            ));
        }
        Ok(args)
    }

    /// One `POLYGON` coordinate.
    ///
    /// A number-shaped coordinate — with or without a leading sign — is
    /// read as a single `f64` literal, exactly as the `SEARCH SPATIAL
    /// WITHIN POLYGON` verb reads it. That matters beyond spelling: left
    /// to the generic grammar, `-77.20` would become a negation *node*
    /// wrapping a literal, and the planner's constant-polygon test would
    /// reject every western-hemisphere polygon as non-constant.
    ///
    /// Anything else is a runtime expression (a column, a parameter). It
    /// parses above the additive precedence so the space-separated
    /// `(lat lon)` pair cannot collapse into one subtraction node.
    fn parse_polygon_coordinate(&mut self) -> Result<Expr, ParseError> {
        const ABOVE_ADDITIVE: u8 = 70;
        let start = self.position();
        if self.polygon_coordinate_is_numeric()? {
            let value = self.parse_float()?;
            return Ok(Expr::Literal {
                value: Value::Float(value),
                span: Span::new(start, self.position()),
            });
        }
        self.parse_expr_prec(ABOVE_ADDITIVE)
    }

    fn polygon_coordinate_is_numeric(&mut self) -> Result<bool, ParseError> {
        if matches!(self.peek(), Token::Float(_) | Token::Integer(_)) {
            return Ok(true);
        }
        if matches!(self.peek(), Token::Minus | Token::Dash) {
            return Ok(matches!(
                self.peek_next()?,
                Token::Float(_) | Token::Integer(_)
            ));
        }
        Ok(false)
    }

    /// Parse a single CONFIG()/KV() argument. A bare identifier or
    /// dotted path (including keyword-shaped segments) becomes a
    /// lowercased string literal — the config-key form. Anything else
    /// (quoted string, number, `?`/`$N` placeholder, parenthesised
    /// expression) falls through to the normal expression grammar so
    /// dynamic defaults still work.
    fn parse_config_kv_arg(&mut self, start: crate::lexer::Position) -> Result<Expr, ParseError> {
        // Literals, placeholders and parenthesised sub-expressions are
        // real expressions (dynamic defaults); everything else that can
        // open an argument here is an identifier or keyword that forms a
        // bare config path.
        let mut is_expression_start = matches!(
            self.peek(),
            Token::String(_)
                | Token::Integer(_)
                | Token::Float(_)
                | Token::Dollar
                | Token::Question
                | Token::LParen
        );
        // A bare identifier immediately followed by `(` is a nested
        // function call (e.g. a dynamic default), not a config path.
        if matches!(self.peek(), Token::Ident(_)) && matches!(self.peek_next()?, Token::LParen) {
            is_expression_start = true;
        }
        if !is_expression_start && !self.check(&Token::RParen) {
            let mut path = self.expect_ident_or_keyword()?;
            while self.consume(&Token::Dot)? {
                let next = self.expect_ident_or_keyword()?;
                path = format!("{path}.{next}");
            }
            let end = self.position();
            return Ok(Expr::Literal {
                value: Value::text(path.to_ascii_lowercase()),
                span: Span::new(start, end),
            });
        }
        self.parse_expr_prec(0)
    }

    /// Wrap a freshly-parsed `Expr::FunctionCall` in
    /// `Expr::WindowFunctionCall` by consuming the trailing `OVER (...)`
    /// clause. The caller has already confirmed the next token is
    /// `OVER`. Rejects:
    /// - CAST(...) OVER (...) and other non-FunctionCall shapes.
    /// - Function names that are neither window-only nor aggregates.
    fn lift_to_window_call(
        &mut self,
        start: crate::lexer::Position,
        call: Expr,
    ) -> Result<Expr, ParseError> {
        let (name, args) = match call {
            Expr::FunctionCall { name, args, .. } => (name, args),
            other => {
                return Err(ParseError::new(
                    format!(
                        "OVER may only follow a function call, got {:?}",
                        std::mem::discriminant(&other)
                    ),
                    self.position(),
                ));
            }
        };
        if !is_window_eligible_function(&name) {
            return Err(ParseError::new(
                format!(
                    "function `{}` cannot be used with an OVER clause; \
                     expected a window function (LAG, LEAD, ROW_NUMBER, \
                     RANK, DENSE_RANK) or an aggregate",
                    name.to_uppercase()
                ),
                self.position(),
            ));
        }
        let window = self.parse_over_clause()?;
        let end = self.position();
        Ok(Expr::WindowFunctionCall {
            name,
            args,
            window,
            span: Span::new(start, end),
        })
    }

    /// Parse the `OVER ( [PARTITION BY ...] [ORDER BY ...] [frame] )`
    /// clause. The leading `OVER` keyword is consumed here.
    fn parse_over_clause(&mut self) -> Result<crate::ast::WindowSpec, ParseError> {
        self.expect(Token::Over)?;
        self.expect(Token::LParen)?;

        let mut spec = crate::ast::WindowSpec::default();

        if self.consume(&Token::Partition)? {
            self.expect(Token::By)?;
            loop {
                spec.partition_by.push(self.parse_expr_prec(0)?);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
        }

        if self.consume(&Token::Order)? {
            self.expect(Token::By)?;
            loop {
                let expr = self.parse_expr_prec(0)?;
                let ascending = if self.consume(&Token::Desc)? {
                    false
                } else {
                    self.consume(&Token::Asc)?;
                    true
                };
                // NULLS FIRST / LAST defaults mirror PG: nulls last for
                // ASC, nulls first for DESC. Explicit clause overrides.
                let mut nulls_first = !ascending;
                if self.consume(&Token::Nulls)? {
                    if self.consume(&Token::First)? {
                        nulls_first = true;
                    } else if self.consume(&Token::Last)? {
                        nulls_first = false;
                    } else {
                        return Err(ParseError::new(
                            "expected FIRST or LAST after NULLS".to_string(),
                            self.position(),
                        ));
                    }
                }
                spec.order_by.push(crate::ast::WindowOrderItem {
                    expr,
                    ascending,
                    nulls_first,
                });
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
        }

        if matches!(self.peek(), Token::Rows | Token::Range) {
            spec.frame = Some(self.parse_window_frame()?);
        }

        self.expect(Token::RParen)?;
        Ok(spec)
    }

    fn parse_window_frame(&mut self) -> Result<crate::ast::WindowFrame, ParseError> {
        let unit = if self.consume(&Token::Rows)? {
            crate::ast::WindowFrameUnit::Rows
        } else if self.consume(&Token::Range)? {
            crate::ast::WindowFrameUnit::Range
        } else {
            return Err(ParseError::new(
                "expected ROWS or RANGE in window frame".to_string(),
                self.position(),
            ));
        };

        if self.consume(&Token::Between)? {
            let start = self.parse_window_frame_bound()?;
            self.expect(Token::And)?;
            let end = self.parse_window_frame_bound()?;
            Ok(crate::ast::WindowFrame {
                unit,
                start,
                end: Some(end),
            })
        } else {
            let start = self.parse_window_frame_bound()?;
            Ok(crate::ast::WindowFrame {
                unit,
                start,
                end: None,
            })
        }
    }

    fn parse_window_frame_bound(&mut self) -> Result<crate::ast::WindowFrameBound, ParseError> {
        use crate::ast::WindowFrameBound;
        if self.consume(&Token::Unbounded)? {
            if self.consume(&Token::Preceding)? {
                return Ok(WindowFrameBound::UnboundedPreceding);
            }
            if self.consume(&Token::Following)? {
                return Ok(WindowFrameBound::UnboundedFollowing);
            }
            return Err(ParseError::new(
                "expected PRECEDING or FOLLOWING after UNBOUNDED".to_string(),
                self.position(),
            ));
        }
        if self.consume(&Token::Current)? {
            self.expect(Token::Row)?;
            return Ok(WindowFrameBound::CurrentRow);
        }
        // Numeric / expression offset: `N PRECEDING` / `N FOLLOWING`.
        let offset = self.parse_expr_prec(0)?;
        if self.consume(&Token::Preceding)? {
            return Ok(WindowFrameBound::Preceding(Box::new(offset)));
        }
        if self.consume(&Token::Following)? {
            return Ok(WindowFrameBound::Following(Box::new(offset)));
        }
        Err(ParseError::new(
            "expected PRECEDING or FOLLOWING after frame offset".to_string(),
            self.position(),
        ))
    }

    /// Parse both CASE forms:
    /// - searched: `CASE WHEN cond THEN val [WHEN …] [ELSE val] END`
    /// - simple:   `CASE expr WHEN val THEN val [WHEN …] [ELSE val] END`
    ///
    /// The simple form is desugared into the searched form: each
    /// `WHEN <value>` becomes the equality condition `<selector> = <value>`,
    /// which preserves SQL's three-valued comparison semantics (a NULL
    /// selector never matches a WHEN value) without growing the `Expr::Case`
    /// AST or the executor.
    ///
    /// Assumes the caller has already peeked `CASE`.
    fn parse_case_expr(&mut self, start: crate::lexer::Position) -> Result<Expr, ParseError> {
        self.advance()?; // consume CASE
                         // Simple CASE: a selector expression precedes the first WHEN.
        let selector = if matches!(self.peek(), Token::Ident(id) if id.eq_ignore_ascii_case("WHEN"))
        {
            None
        } else {
            Some(self.parse_expr_prec(0)?)
        };
        let mut branches: Vec<(Expr, Expr)> = Vec::new();
        loop {
            if !self.consume_ident_ci("WHEN")? {
                break;
            }
            let when_val = self.parse_expr_prec(0)?;
            // Searched form keeps the WHEN expression as the condition;
            // simple form rewrites it to `selector = when_val`.
            let cond = match &selector {
                None => when_val,
                Some(sel) => {
                    let span = Span::new(sel.span().start, when_val.span().end);
                    Expr::BinaryOp {
                        op: BinOp::Eq,
                        lhs: Box::new(sel.clone()),
                        rhs: Box::new(when_val),
                        span,
                    }
                }
            };
            if !self.consume_ident_ci("THEN")? {
                return Err(ParseError::new(
                    "expected THEN after CASE WHEN condition".to_string(),
                    self.position(),
                ));
            }
            let then_val = self.parse_expr_prec(0)?;
            branches.push((cond, then_val));
        }
        if branches.is_empty() {
            return Err(ParseError::new(
                "CASE must have at least one WHEN branch".to_string(),
                self.position(),
            ));
        }
        let else_ = if self.consume_ident_ci("ELSE")? {
            Some(Box::new(self.parse_expr_prec(0)?))
        } else {
            None
        };
        if !self.consume_ident_ci("END")? {
            return Err(ParseError::new(
                "expected END to close CASE expression".to_string(),
                self.position(),
            ));
        }
        let end = self.position();
        Ok(Expr::Case {
            branches,
            else_,
            span: Span::new(start, end),
        })
    }

    fn parse_trim_expr_args(&mut self) -> Result<(String, Vec<Expr>), ParseError> {
        let mut function_name = "TRIM".to_string();

        if self.consume_ident_ci("LEADING")? {
            function_name = "LTRIM".to_string();
        } else if self.consume_ident_ci("TRAILING")? {
            function_name = "RTRIM".to_string();
        } else if self.consume_ident_ci("BOTH")? {
            function_name = "TRIM".to_string();
        }

        if self.consume(&Token::From)? {
            let source = self.parse_expr_prec(0)?;
            return Ok((function_name, vec![source]));
        }

        let first = self.parse_expr_prec(0)?;

        if self.consume(&Token::Comma)? {
            let second = self.parse_expr_prec(0)?;
            return Ok((function_name, vec![first, second]));
        }

        if self.consume(&Token::From)? {
            let source = self.parse_expr_prec(0)?;
            return Ok((function_name, vec![source, first]));
        }

        Ok((function_name, vec![first]))
    }

    /// PostgreSQL-style `POSITION(substr IN string)` or plain
    /// `POSITION(substr, string)` lowered to the ordinary two-argument
    /// function form.
    fn parse_position_expr_args(&mut self) -> Result<Vec<Expr>, ParseError> {
        // `IN` is also a postfix operator in the main expression grammar, so
        // parse the first operand above postfix-IN precedence and then consume
        // the function's `IN` keyword explicitly.
        let needle = self.parse_expr_prec(35)?;
        if !self.consume(&Token::Comma)? {
            self.expect(Token::In)?;
        }
        let haystack = self.parse_expr_prec(0)?;
        Ok(vec![needle, haystack])
    }

    /// PostgreSQL-style `SUBSTRING` syntax:
    /// - `SUBSTRING(expr FROM start [FOR count])`
    /// - `SUBSTRING(expr FOR count [FROM start])`
    /// - plain function-call form `SUBSTRING(expr, start[, count])`
    ///
    /// The SQL-syntax variants are desugared to the comma-arg form so the
    /// rest of the stack sees the same `Expr::FunctionCall` shape.
    fn parse_substring_expr_args(&mut self) -> Result<Vec<Expr>, ParseError> {
        let source = self.parse_expr_prec(0)?;

        if self.consume(&Token::Comma)? {
            let mut args = vec![source];
            loop {
                args.push(self.parse_expr_prec(0)?);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            return Ok(args);
        }

        if self.consume(&Token::From)? {
            let start = self.parse_expr_prec(0)?;
            if self.consume(&Token::For)? {
                let count = self.parse_expr_prec(0)?;
                return Ok(vec![source, start, count]);
            }
            return Ok(vec![source, start]);
        }

        if self.consume(&Token::For)? {
            let count = self.parse_expr_prec(0)?;
            if self.consume(&Token::From)? {
                let start = self.parse_expr_prec(0)?;
                return Ok(vec![source, start, count]);
            }
            return Ok(vec![source, Expr::lit(Value::Integer(1)), count]);
        }

        Ok(vec![source])
    }

    /// Try to consume a postfix operator on top of the already-parsed
    /// `left` expression: `IS [NOT] NULL`, `[NOT] BETWEEN … AND …`,
    /// `[NOT] IN (…)`, or `[NOT] LIKE …`. Returns whether a postfix was consumed.
    ///
    /// NOT at this position is unambiguous — prefix `NOT` is always
    /// consumed at `parse_expr_unary` level before reaching postfix.
    /// So seeing `NOT` here means the user wrote `x NOT BETWEEN …`
    /// or `x NOT IN …`; we consume it eagerly and require BETWEEN,
    /// IN, LIKE or ILIKE to follow.
    fn try_parse_postfix(&mut self, left: Expr) -> Result<(Expr, bool), ParseError> {
        let start = self.span_start_of(&left);

        if self.check(&Token::Is) {
            return self.parse_is_predicate(left).map(|expr| (expr, true));
        }

        let not_like = self.check(&Token::Not)
            && match self.peek_next()? {
                Token::Like => true,
                Token::Ident(name) => name.eq_ignore_ascii_case("ILIKE"),
                _ => false,
            };
        if not_like {
            self.advance()?;
        }
        if self.consume(&Token::Like)? {
            return self
                .parse_like_predicate("LIKE", left, not_like)
                .map(|expr| (expr, true));
        }
        if self.consume_ident_ci("ILIKE")? {
            return self
                .parse_like_predicate("ILIKE", left, not_like)
                .map(|expr| (expr, true));
        }

        if matches!(self.peek(), Token::Not) {
            self.advance()?;
            if !matches!(self.peek(), Token::Between | Token::In) {
                return Err(ParseError::new(
                    "expected BETWEEN or IN after postfix NOT".to_string(),
                    self.position(),
                ));
            }
            return self.parse_between_or_in_postfix(left, start, true);
        }

        self.parse_between_or_in_postfix(left, start, false)
    }

    pub(super) fn parse_like_predicate(
        &mut self,
        name: &str,
        left: Expr,
        negated: bool,
    ) -> Result<Expr, ParseError> {
        let pattern = self.parse_expr_prec(35)?;
        let span = Span::new(self.span_start_of(&left), self.span_end_of(&pattern));
        let predicate = Expr::FunctionCall {
            name: name.into(),
            args: vec![left, pattern],
            span,
        };
        Ok(if negated {
            Expr::UnaryOp {
                op: UnaryOp::Not,
                operand: Box::new(predicate),
                span,
            }
        } else {
            predicate
        })
    }

    pub(super) fn peek_distinctness_comparison(&mut self) -> Result<Option<BinOp>, ParseError> {
        if !self.check(&Token::Is) {
            return Ok(None);
        }
        match self.peek_next()? {
            Token::Distinct => Ok(Some(BinOp::IsDistinctFrom)),
            Token::Not => {
                let mut lookahead = self.lexer.clone();
                lookahead.next_token()?;
                Ok(matches!(lookahead.next_token()?.token, Token::Distinct)
                    .then_some(BinOp::IsNotDistinctFrom))
            }
            _ => Ok(None),
        }
    }

    pub(super) fn parse_is_predicate(&mut self, left: Expr) -> Result<Expr, ParseError> {
        let start = self.span_start_of(&left);
        self.expect(Token::Is)?;
        let negated = self.consume(&Token::Not)?;
        if self.consume(&Token::Distinct)? {
            self.expect(Token::From)?;
            let op = if negated {
                BinOp::IsNotDistinctFrom
            } else {
                BinOp::IsDistinctFrom
            };
            let right = self.parse_expr_prec(op.precedence() + 1)?;
            let span = Span::new(start, self.span_end_of(&right));
            return Ok(Expr::BinaryOp {
                op,
                lhs: Box::new(left),
                rhs: Box::new(right),
                span,
            });
        }
        if let Some(target) = if self.consume(&Token::True)? {
            Some(true)
        } else if self.consume(&Token::False)? {
            Some(false)
        } else {
            None
        } {
            let op = if negated {
                BinOp::IsDistinctFrom
            } else {
                BinOp::IsNotDistinctFrom
            };
            let span = Span::new(start, self.position());
            return Ok(Expr::BinaryOp {
                op,
                lhs: Box::new(left),
                rhs: Box::new(Expr::Literal {
                    value: Value::Boolean(target),
                    span,
                }),
                span,
            });
        }
        if self.consume_ident_ci("UNKNOWN")? {
            return Ok(Expr::IsNull {
                operand: Box::new(left),
                negated,
                span: Span::new(start, self.position()),
            });
        }
        self.expect(Token::Null)?;
        Ok(Expr::IsNull {
            operand: Box::new(left),
            negated,
            span: Span::new(start, self.position()),
        })
    }

    fn parse_between_or_in_postfix(
        &mut self,
        left: Expr,
        start: crate::lexer::Position,
        negated: bool,
    ) -> Result<(Expr, bool), ParseError> {
        // BETWEEN low AND high
        if self.consume(&Token::Between)? {
            let low = self.parse_expr_prec(34)?;
            self.expect(Token::And)?;
            let high = self.parse_expr_prec(34)?;
            let end = self.position();
            return Ok((
                Expr::Between {
                    target: Box::new(left),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated,
                    span: Span::new(start, end),
                },
                true,
            ));
        }

        // IN (v1, v2, …)
        if self.consume(&Token::In)? {
            self.expect(Token::LParen)?;
            let mut values = Vec::new();
            if self.check(&Token::Select) {
                let query = self.parse_select_query()?;
                self.expect(Token::RParen)?;
                let span = Span::new(start, self.position());
                return Ok((in_select_expr(left, query, negated, span), true));
            } else if !self.check(&Token::RParen) {
                let words = self.tokens_consumed;
                loop {
                    values.push(self.parse_expr_prec(0)?);
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                    self.next_in_item(words)?;
                }
            }
            self.expect(Token::RParen)?;
            let end = self.position();
            return Ok((
                Expr::InList {
                    target: Box::new(left),
                    values,
                    negated,
                    span: Span::new(start, end),
                },
                true,
            ));
        }

        if negated {
            // Unreachable because the caller already validated NOT is followed
            // by BETWEEN or IN. Guarded to keep callers loud if the grammar
            // grows later.
            return Err(ParseError::new(
                "internal: NOT consumed without BETWEEN/IN follow".to_string(),
                self.position(),
            ));
        }
        Ok((left, false))
    }

    /// Peek the current token and translate it into a `BinOp` plus
    /// its precedence. Returns `None` if the token is not a recognised
    /// infix operator — the caller then tries postfix handling.
    fn peek_binop(&self) -> Option<(BinOp, u8)> {
        let op = match self.peek() {
            Token::Or => BinOp::Or,
            Token::And => BinOp::And,
            Token::Eq => BinOp::Eq,
            Token::Ne => BinOp::Ne,
            Token::Lt => BinOp::Lt,
            Token::Le => BinOp::Le,
            Token::Gt => BinOp::Gt,
            Token::Ge => BinOp::Ge,
            Token::DoublePipe => BinOp::Concat,
            Token::Plus => BinOp::Add,
            Token::Dash => BinOp::Sub,
            Token::Star => BinOp::Mul,
            Token::Slash => BinOp::Div,
            Token::Percent => BinOp::Mod,
            _ => return None,
        };
        Some((op, op.precedence()))
    }

    /// Return the start position of an expression's span. Handles the
    /// synthetic case by falling back to the current parser cursor,
    /// which is good enough for the Pratt climb since the caller just
    /// parsed the atom.
    fn span_start_of(&self, expr: &Expr) -> crate::lexer::Position {
        let s = expr.span();
        if s.is_synthetic() {
            self.position()
        } else {
            s.start
        }
    }

    /// Return the end position of an expression's span — same
    /// synthetic fallback as `span_start_of`.
    fn span_end_of(&self, expr: &Expr) -> crate::lexer::Position {
        let s = expr.span();
        if s.is_synthetic() {
            self.position()
        } else {
            s.end
        }
    }
}

// Avoid `unused` lints in partial-migration builds where the analyzer
// still does not consume every expression shape directly.
#[allow(dead_code)]
fn _expr_module_used(_: Expr) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::FieldRef;

    fn parse(input: &str) -> Expr {
        let mut parser = Parser::new(input).expect("lexer init");
        let expr = parser.parse_expr().expect("parse_expr");
        expr
    }

    #[test]
    fn literal_integer() {
        let e = parse("42");
        match e {
            Expr::Literal {
                value: Value::Integer(42),
                ..
            } => {}
            other => panic!("expected Integer(42), got {other:?}"),
        }
    }

    #[test]
    fn literal_float() {
        let e = parse("3.14");
        match e {
            Expr::Literal {
                value: Value::Float(f),
                ..
            } => assert!((f - 3.14).abs() < 1e-9),
            other => panic!("expected float literal, got {other:?}"),
        }
    }

    #[test]
    fn literal_string() {
        let e = parse("'hello'");
        match e {
            Expr::Literal {
                value: Value::Text(ref s),
                ..
            } if s.as_ref() == "hello" => {}
            other => panic!("expected Text(hello), got {other:?}"),
        }
    }

    #[test]
    fn literal_booleans_and_null() {
        assert!(matches!(
            parse("TRUE"),
            Expr::Literal {
                value: Value::Boolean(true),
                ..
            }
        ));
        assert!(matches!(
            parse("FALSE"),
            Expr::Literal {
                value: Value::Boolean(false),
                ..
            }
        ));
        assert!(matches!(
            parse("NULL"),
            Expr::Literal {
                value: Value::Null,
                ..
            }
        ));
    }

    #[test]
    fn bare_column() {
        let e = parse("user_id");
        match e {
            Expr::Column {
                field: FieldRef::TableColumn { column, .. },
                ..
            } => {
                assert_eq!(column, "user_id");
            }
            other => panic!("expected column, got {other:?}"),
        }
    }

    #[test]
    fn arithmetic_precedence_mul_over_add() {
        // a + b * c  →  Add(a, Mul(b, c))
        let e = parse("a + b * c");
        let Expr::BinaryOp {
            op: BinOp::Add,
            rhs,
            ..
        } = e
        else {
            panic!("root must be Add");
        };
        let Expr::BinaryOp { op: BinOp::Mul, .. } = *rhs else {
            panic!("rhs must be Mul");
        };
    }

    #[test]
    fn arithmetic_left_associativity() {
        // a - b - c  →  Sub(Sub(a, b), c)
        let e = parse("a - b - c");
        let Expr::BinaryOp {
            op: BinOp::Sub,
            lhs,
            ..
        } = e
        else {
            panic!("root must be Sub");
        };
        let Expr::BinaryOp { op: BinOp::Sub, .. } = *lhs else {
            panic!("lhs must be Sub (left-assoc)");
        };
    }

    #[test]
    fn parenthesised_override() {
        // (a + b) * c  →  Mul(Add(a, b), c)
        let e = parse("(a + b) * c");
        let Expr::BinaryOp {
            op: BinOp::Mul,
            lhs,
            ..
        } = e
        else {
            panic!("root must be Mul");
        };
        let Expr::BinaryOp { op: BinOp::Add, .. } = *lhs else {
            panic!("lhs must be Add");
        };
    }

    #[test]
    fn comparison_binds_weaker_than_arith() {
        // a + 1 = b - 2
        //   →  Eq(Add(a, 1), Sub(b, 2))
        let e = parse("a + 1 = b - 2");
        let Expr::BinaryOp {
            op: BinOp::Eq,
            lhs,
            rhs,
            ..
        } = e
        else {
            panic!("root must be Eq");
        };
        assert!(matches!(*lhs, Expr::BinaryOp { op: BinOp::Add, .. }));
        assert!(matches!(*rhs, Expr::BinaryOp { op: BinOp::Sub, .. }));
    }

    #[test]
    fn and_binds_tighter_than_or() {
        // a OR b AND c  →  Or(a, And(b, c))
        let e = parse("a OR b AND c");
        let Expr::BinaryOp {
            op: BinOp::Or, rhs, ..
        } = e
        else {
            panic!("root must be Or");
        };
        assert!(matches!(*rhs, Expr::BinaryOp { op: BinOp::And, .. }));
    }

    #[test]
    fn unary_negation() {
        let e = parse("-a");
        let Expr::UnaryOp {
            op: UnaryOp::Neg, ..
        } = e
        else {
            panic!("expected unary Neg");
        };
    }

    #[test]
    fn unary_not() {
        let e = parse("NOT a");
        let Expr::UnaryOp {
            op: UnaryOp::Not, ..
        } = e
        else {
            panic!("expected unary Not");
        };
    }

    #[test]
    fn concat_operator() {
        let e = parse("'hello' || name");
        let Expr::BinaryOp {
            op: BinOp::Concat, ..
        } = e
        else {
            panic!("expected Concat");
        };
    }

    #[test]
    fn cast_expr() {
        let e = parse("CAST(age AS TEXT)");
        let Expr::Cast { target, .. } = e else {
            panic!("expected Cast");
        };
        assert_eq!(target, DataType::Text);
    }

    #[test]
    fn case_expr() {
        let e = parse("CASE WHEN a = 1 THEN 'one' WHEN a = 2 THEN 'two' ELSE 'other' END");
        let Expr::Case {
            branches, else_, ..
        } = e
        else {
            panic!("expected Case");
        };
        assert_eq!(branches.len(), 2);
        assert!(else_.is_some());
    }

    #[test]
    fn simple_case_desugars_to_equality() {
        let e = parse("CASE id WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'many' END");
        let Expr::Case {
            branches, else_, ..
        } = e
        else {
            panic!("expected Case");
        };
        assert_eq!(branches.len(), 2);
        assert!(else_.is_some());
        // Each WHEN value is rewritten to `selector = value`.
        for (cond, _) in &branches {
            let Expr::BinaryOp { op, lhs, .. } = cond else {
                panic!("expected desugared equality condition");
            };
            assert_eq!(*op, BinOp::Eq);
            assert!(matches!(**lhs, Expr::Column { .. }));
        }
    }

    #[test]
    fn is_null_postfix() {
        let e = parse("name IS NULL");
        assert!(matches!(e, Expr::IsNull { negated: false, .. }));
    }

    #[test]
    fn is_not_null_postfix() {
        let e = parse("name IS NOT NULL");
        assert!(matches!(e, Expr::IsNull { negated: true, .. }));
    }

    #[test]
    fn between_with_columns() {
        let e = parse("temp BETWEEN min_t AND max_t");
        let Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } = e
        else {
            panic!("expected Between");
        };
        assert!(!negated);
        assert!(matches!(*target, Expr::Column { .. }));
        assert!(matches!(*low, Expr::Column { .. }));
        assert!(matches!(*high, Expr::Column { .. }));
    }

    #[test]
    fn not_between_negates() {
        let e = parse("temp NOT BETWEEN 0 AND 100");
        let Expr::Between { negated: true, .. } = e else {
            panic!("expected negated Between");
        };
    }

    #[test]
    fn in_list_literal() {
        let e = parse("status IN (1, 2, 3)");
        let Expr::InList {
            values, negated, ..
        } = e
        else {
            panic!("expected InList");
        };
        assert!(!negated);
        assert_eq!(values.len(), 3);
    }

    #[test]
    fn not_in_list() {
        let e = parse("status NOT IN (1, 2)");
        let Expr::InList { negated: true, .. } = e else {
            panic!("expected negated InList");
        };
    }

    #[test]
    fn function_call_with_args() {
        let e = parse("UPPER(name)");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected FunctionCall");
        };
        assert_eq!(name, "UPPER");
        assert_eq!(args.len(), 1);
    }

    #[test]
    fn nested_function_call() {
        let e = parse("COALESCE(a, UPPER(b))");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected FunctionCall");
        };
        assert_eq!(name, "COALESCE");
        assert_eq!(args.len(), 2);
        assert!(matches!(&args[1], Expr::FunctionCall { .. }));
    }

    #[test]
    fn duration_literal_parses_as_text() {
        let e = parse("time_bucket(5m)");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected FunctionCall, got {e:?}");
        };
        assert_eq!(name.to_uppercase(), "TIME_BUCKET");
        assert_eq!(args.len(), 1);
        assert!(
            matches!(&args[0], Expr::Literal { value: Value::Text(s), .. } if s.as_ref() == "5m"),
            "expected Text(\"5m\"), got {:?}",
            args[0]
        );
    }

    #[test]
    fn placeholder_dollar_one() {
        let e = parse("$1");
        match e {
            Expr::Parameter { index: 0, .. } => {}
            other => panic!("expected Parameter(0), got {other:?}"),
        }
    }

    #[test]
    fn placeholder_dollar_n() {
        let e = parse("$7");
        match e {
            Expr::Parameter { index: 6, .. } => {}
            other => panic!("expected Parameter(6), got {other:?}"),
        }
    }

    #[test]
    fn placeholder_in_string_literal_is_text() {
        // `$1` inside a string literal must NOT parse as a placeholder.
        let e = parse("'$1'");
        match e {
            Expr::Literal {
                value: Value::Text(s),
                ..
            } if s.as_ref() == "$1" => {}
            other => panic!("expected text literal '$1', got {other:?}"),
        }
    }

    #[test]
    fn placeholder_in_comparison() {
        // SELECT-WHERE shape: `id = $1`
        let e = parse("id = $1");
        let Expr::BinaryOp {
            op: BinOp::Eq, rhs, ..
        } = e
        else {
            panic!("root must be Eq");
        };
        assert!(matches!(*rhs, Expr::Parameter { index: 0, .. }));
    }

    #[test]
    fn some_quantifier_keeps_quoted_function_calls() {
        for (sql, quantified) in [("id = SOME($1)", true), (r#"id = "SOME"($1)"#, false)] {
            let Expr::BinaryOp { rhs, .. } = parse(sql) else {
                panic!("expected comparison expression");
            };
            assert_eq!(rhs.any_array_operand().is_some(), quantified);

            let mut parser = Parser::new(sql).expect("lexer");
            let crate::ast::Filter::CompareExpr { rhs, .. } =
                parser.parse_filter().expect("comparison filter")
            else {
                panic!("expected comparison filter");
            };
            assert_eq!(rhs.any_array_operand().is_some(), quantified);
        }
    }

    #[test]
    fn placeholder_zero_rejected() {
        let mut parser = Parser::new("$0").expect("lexer");
        let err = parser.parse_expr().unwrap_err();
        assert!(err.to_string().contains("placeholder"));
    }

    #[test]
    fn placeholder_question_single() {
        // Lone `?` numbered as parameter 1 (index 0).
        let e = parse("?");
        match e {
            Expr::Parameter { index: 0, .. } => {}
            other => panic!("expected Parameter(0), got {other:?}"),
        }
    }

    #[test]
    fn placeholder_question_numbered() {
        let e = parse("?7");
        match e {
            Expr::Parameter { index: 6, .. } => {}
            other => panic!("expected Parameter(6), got {other:?}"),
        }
    }

    #[test]
    fn placeholder_question_numbered_zero_rejected() {
        let mut parser = Parser::new("?0").expect("lexer");
        let err = parser.parse_expr().unwrap_err();
        assert!(err.to_string().contains("placeholder"));
    }

    #[test]
    fn placeholder_question_left_to_right() {
        // `id = ? AND name = ?` → params 0 and 1
        let e = parse("id = ? AND name = ?");
        let Expr::BinaryOp {
            op: BinOp::And,
            lhs,
            rhs,
            ..
        } = e
        else {
            panic!("root must be And");
        };
        let Expr::BinaryOp {
            op: BinOp::Eq,
            rhs: r1,
            ..
        } = *lhs
        else {
            panic!("lhs must be Eq");
        };
        assert!(matches!(*r1, Expr::Parameter { index: 0, .. }));
        let Expr::BinaryOp {
            op: BinOp::Eq,
            rhs: r2,
            ..
        } = *rhs
        else {
            panic!("rhs must be Eq");
        };
        assert!(matches!(*r2, Expr::Parameter { index: 1, .. }));
    }

    #[test]
    fn placeholder_question_in_string_literal_is_text() {
        let e = parse("'?'");
        match e {
            Expr::Literal {
                value: Value::Text(s),
                ..
            } if s.as_ref() == "?" => {}
            other => panic!("expected text literal '?', got {other:?}"),
        }
    }

    #[test]
    fn placeholder_mixing_question_then_dollar_rejected() {
        let mut parser = Parser::new("id = ? AND x = $2").expect("lexer");
        let err = parser.parse_expr().err().expect("should fail");
        assert!(
            err.to_string().contains("mix"),
            "expected mixing error, got: {err}"
        );
    }

    #[test]
    fn placeholder_mixing_dollar_then_question_rejected() {
        let mut parser = Parser::new("id = $1 AND x = ?").expect("lexer");
        let err = parser.parse_expr().err().expect("should fail");
        assert!(
            err.to_string().contains("mix"),
            "expected mixing error, got: {err}"
        );
    }

    #[test]
    fn placeholder_question_in_comment_ignored() {
        // `?` inside an SQL line comment must not bump the counter.
        // The expression after the comment is the only param.
        let mut parser = Parser::new("-- ? ignored\n  ?").expect("lexer");
        let e = parser.parse_expr().expect("parse_expr");
        match e {
            Expr::Parameter { index: 0, .. } => {}
            other => panic!("expected Parameter(0), got {other:?}"),
        }
    }

    #[test]
    fn unary_plus_is_noop() {
        let e = parse("+42");
        assert!(matches!(
            e,
            Expr::Literal {
                value: Value::Integer(42),
                ..
            }
        ));
    }

    #[test]
    fn parenthesised_select_becomes_subquery_expr() {
        let e = parse("(SELECT 1)");
        assert!(matches!(e, Expr::Subquery { .. }));
    }

    #[test]
    fn qualified_columns_keep_the_first_segment_and_preserve_case() {
        for (input, table, column) in [
            (r#""CURRENT_DATE""#, "", "CURRENT_DATE"),
            (r#""Case""#, "", "Case"),
            ("Orders.Total", "Orders", "Total"),
            (r#"o."preço".Bruto"#, "o", "preço.Bruto"),
        ] {
            let mut parser = Parser::new(input).unwrap();
            let Expr::Column { field, .. } = parser.parse_expr().unwrap() else {
                panic!("expected column for {input}");
            };
            assert_eq!(
                field,
                FieldRef::TableColumn {
                    table: table.into(),
                    column: column.into()
                }
            );
            assert_eq!(parser.peek(), &Token::Eof);
            assert_eq!(
                Parser::new(input).unwrap().parse_field_ref().unwrap(),
                field
            );
        }
        assert!(matches!(parse("red.lca(name, name)"),
            Expr::FunctionCall { name, .. } if name == "red.lca"));
        for invalid in ["a.", "a..b", "a.b.", r#"a."b.c""#] {
            assert!(
                crate::parse(&format!("SELECT {invalid}")).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn indexed_document_paths_keep_qualifiers_and_sql_subscripts() {
        for (input, table, column) in [
            ("items[0].sku", "", "items[0].sku"),
            ("body.items[1].price", "body", "items[1].price"),
            (
                "o.body.items[0].lots[2].name",
                "o",
                "body.items[0].lots[2].name",
            ),
            (r#"items[0]."Unit Price""#, "", "items[0].Unit Price"),
        ] {
            let mut parser = Parser::new(input).unwrap();
            assert!(
                matches!(
                    parser.parse_expr().unwrap(),
                    Expr::Column { field: FieldRef::TableColumn { table: t, column: c }, .. }
                        if t == table && c == column
                ),
                "{input}"
            );
            assert_eq!(parser.peek(), &Token::Eof);
        }
        for input in [
            "tags[1]",
            "body.tags[0]",
            "nums[n + 1]",
            "(ARRAY[7,8]::integer[])[1]",
        ] {
            assert!(
                matches!(
                    parse(input),
                    Expr::FunctionCall { name, .. } if name == reddb_types::sql_array::ARRAY_SUBSCRIPT
                ),
                "{input}"
            );
        }
        for input in [
            "items[-1].sku",
            "items[n].sku",
            "items[0].",
            "items[1.5].sku",
            r#"items[0]."sku[0]""#,
            r#"items[0]."a.b""#,
            r#"items[0].details."sku[0]""#,
        ] {
            assert!(crate::parse(&format!("SELECT {input}")).is_err(), "{input}");
        }
    }

    #[test]
    fn indexed_document_paths_in_queries() {
        for prefix in ["", "body."] {
            let sql = format!(
                "SELECT {prefix}customer.name, {prefix}items[0].sku, {prefix}shipping.address.city \
                 FROM orders WHERE {prefix}items[0].price > 100 AND 'premium' = ANY({prefix}tags) \
                 ORDER BY {prefix}items[0].sku"
            );
            crate::parse(&sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
        }
    }

    #[test]
    fn unquoted_keywords_keep_unicode_uppercase_mappings() {
        assert!(matches!(
            parse("caſe WHEN true THEN 1 END"),
            Expr::Case { .. }
        ));
        assert!(matches!(parse("timeſtamp '2026-01-01'"),
            Expr::FunctionCall { name, .. } if name == "__SQL_LOCAL_TIMESTAMP"));
    }

    #[test]
    fn bare_zero_arg_current_functions_parse_as_calls() {
        for (input, expected) in [
            ("CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP"),
            ("CURRENT_DATE", "CURRENT_DATE"),
            ("CURRENT_TIME", "CURRENT_TIME"),
            ("Current_tIMe", "CURRENT_TIME"),
        ] {
            let e = parse(input);
            let Expr::FunctionCall { name, args, .. } = e else {
                panic!("expected FunctionCall for {input}");
            };
            assert_eq!(name, expected);
            assert!(args.is_empty());
        }
    }

    #[test]
    fn keyword_function_names_parse_as_calls() {
        for (input, expected_len) in [
            ("COUNT(*)", 1),
            ("SUM(amount)", 1),
            ("LEFT(name, 2)", 2),
            ("RIGHT(name, 2)", 2),
            ("CONTAINS(body, 'red')", 2),
            ("KV(cfg, path)", 2),
        ] {
            let e = parse(input);
            let Expr::FunctionCall { args, .. } = e else {
                panic!("expected FunctionCall for {input}");
            };
            assert_eq!(args.len(), expected_len, "{input}");
        }
    }

    #[test]
    fn count_distinct_lowers_to_count_distinct_function() {
        let e = parse("COUNT(DISTINCT user_id)");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected FunctionCall");
        };
        assert_eq!(name, "COUNT_DISTINCT");
        assert_eq!(args.len(), 1);
    }

    #[test]
    fn dollar_secret_and_config_refs_become_function_calls() {
        for (input, expected_name, expected_key) in [
            ("$secret.api_key", "__SECRET_REF", "red.vault/api_key"),
            ("$red.secret.api_key", "__SECRET_REF", "red.vault/api_key"),
            ("$red.secrets.api_key", "__SECRET_REF", "red.vault/api_key"),
            ("$config.ai.provider", "CONFIG", "red.config/ai.provider"),
            (
                "$red.config.ai.provider",
                "CONFIG",
                "red.config/ai.provider",
            ),
        ] {
            let e = parse(input);
            let Expr::FunctionCall { name, args, .. } = e else {
                panic!("expected FunctionCall for {input}");
            };
            assert_eq!(name, expected_name);
            assert!(matches!(
                &args[..],
                [Expr::Literal { value: Value::Text(key), .. }] if key.as_ref() == expected_key
            ));
        }
    }

    #[test]
    fn dollar_ref_rejects_unknown_namespace() {
        let mut parser = Parser::new("$tenant.id").expect("lexer");
        let err = parser
            .parse_expr()
            .expect_err("unknown namespace should fail");
        assert!(err.to_string().contains("unknown $ reference"));
    }

    #[test]
    fn config_and_kv_bare_path_args_lowercase_to_text() {
        let e = parse("CONFIG(AI.Default.Provider, 'openai')");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected FunctionCall");
        };
        assert_eq!(name, "CONFIG");
        assert_eq!(args.len(), 2);
        assert!(matches!(
            &args[0],
            Expr::Literal { value: Value::Text(path), .. }
                if path.as_ref() == "ai.default.provider"
        ));
        assert!(matches!(
            &args[1],
            Expr::Literal { value: Value::Text(provider), .. } if provider.as_ref() == "openai"
        ));

        let e = parse("KV(cfg, default.role, LOWER(name))");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected FunctionCall");
        };
        assert_eq!(name, "KV");
        assert!(matches!(
            &args[0],
            Expr::Literal { value: Value::Text(path), .. } if path.as_ref() == "cfg"
        ));
        assert!(matches!(
            &args[1],
            Expr::Literal { value: Value::Text(path), .. } if path.as_ref() == "default.role"
        ));
        assert!(matches!(&args[2], Expr::FunctionCall { name, .. } if name == "LOWER"));
    }

    #[test]
    fn cast_rejects_unknown_type_name() {
        let mut parser = Parser::new("CAST(age AS BOGUS_TYPE)").expect("lexer");
        let err = parser
            .parse_expr()
            .expect_err("unknown cast target should fail");
        assert!(err.to_string().contains("unknown type name"));
    }

    #[test]
    fn trim_position_and_substring_sql_forms_lower_to_function_args() {
        let e = parse("TRIM(LEADING 'x' FROM name)");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected trim function");
        };
        assert_eq!(name, "LTRIM");
        assert_eq!(args.len(), 2);

        let e = parse("TRIM(TRAILING FROM name)");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected trim function");
        };
        assert_eq!(name, "RTRIM");
        assert_eq!(args.len(), 1);

        let e = parse("POSITION('x' IN name)");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected position function");
        };
        assert_eq!(name, "POSITION");
        assert_eq!(args.len(), 2);

        let e = parse("POSITION('x', name)");
        let Expr::FunctionCall { args, .. } = e else {
            panic!("expected position function");
        };
        assert_eq!(args.len(), 2);

        let e = parse("SUBSTRING(name FROM 2 FOR 3)");
        let Expr::FunctionCall { name, args, .. } = e else {
            panic!("expected substring function");
        };
        assert_eq!(name, "SUBSTRING");
        assert_eq!(args.len(), 3);

        let e = parse("SUBSTRING(name FOR 3)");
        let Expr::FunctionCall { args, .. } = e else {
            panic!("expected substring function");
        };
        assert_eq!(args.len(), 3);
        assert!(matches!(
            args[1],
            Expr::Literal {
                value: Value::Integer(1),
                ..
            }
        ));
    }

    #[test]
    fn postfix_in_accepts_subquery_and_empty_list() {
        let e = parse("id IN (SELECT user_id FROM users)");
        let Expr::InList { values, .. } = e else {
            panic!("expected InList");
        };
        assert!(matches!(&values[..], [Expr::Subquery { .. }]));

        let e = parse("id IN ()");
        let Expr::InList { values, .. } = e else {
            panic!("expected InList");
        };
        assert!(values.is_empty());
    }

    #[test]
    fn postfix_not_requires_between_or_in() {
        let mut parser = Parser::new("status NOT NULL").expect("lexer");
        let err = parser.parse_expr().expect_err("postfix NOT should fail");
        assert!(err.to_string().contains("BETWEEN or IN"));
    }

    #[test]
    fn case_reports_missing_then_end_and_empty_branch() {
        for input in [
            "CASE END",
            "CASE WHEN a = 1 'one' END",
            "CASE WHEN a = 1 THEN 'one'",
        ] {
            let mut parser = Parser::new(input).expect("lexer");
            assert!(
                parser.parse_expr().is_err(),
                "expected CASE parse failure for {input}"
            );
        }
    }

    #[test]
    fn span_tracks_token_range() {
        // A literal's span must cover the exact tokens consumed.
        let mut parser = Parser::new("123 + 456").expect("lexer");
        let e = parser.parse_expr().expect("parse_expr");
        let span = e.span();
        assert!(!span.is_synthetic(), "root span must be real");
        assert!(span.start.offset < span.end.offset);
    }

    // ====================================================================
    // Window OVER clause — issue #589 slice 7a
    // ====================================================================

    fn try_parse(input: &str) -> Result<Expr, ParseError> {
        let mut parser = Parser::new(input).expect("lexer init");
        parser.parse_expr()
    }

    #[test]
    fn window_lag_partition_and_order() {
        let e = parse("LAG(ts) OVER (PARTITION BY user_id ORDER BY ts)");
        let Expr::WindowFunctionCall {
            name, args, window, ..
        } = e
        else {
            panic!("expected WindowFunctionCall");
        };
        assert_eq!(name.to_uppercase(), "LAG");
        assert_eq!(args.len(), 1);
        assert_eq!(window.partition_by.len(), 1);
        assert_eq!(window.order_by.len(), 1);
        assert!(window.order_by[0].ascending);
        assert!(window.frame.is_none());
    }

    #[test]
    fn window_row_number_empty_over() {
        let e = parse("ROW_NUMBER() OVER ()");
        let Expr::WindowFunctionCall {
            name, args, window, ..
        } = e
        else {
            panic!("expected WindowFunctionCall");
        };
        assert_eq!(name.to_uppercase(), "ROW_NUMBER");
        assert!(args.is_empty());
        assert!(window.partition_by.is_empty());
        assert!(window.order_by.is_empty());
        assert!(window.frame.is_none());
    }

    #[test]
    fn window_sum_with_frame_rows_between() {
        let e = parse(
            "SUM(amount) OVER (PARTITION BY user_id ORDER BY ts \
             ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
        );
        let Expr::WindowFunctionCall { name, window, .. } = e else {
            panic!("expected WindowFunctionCall");
        };
        assert_eq!(name.to_uppercase(), "SUM");
        let frame = window.frame.expect("frame present");
        assert!(matches!(frame.unit, crate::ast::WindowFrameUnit::Rows));
        assert!(matches!(
            frame.start,
            crate::ast::WindowFrameBound::Preceding(_)
        ));
        assert!(matches!(
            frame.end,
            Some(crate::ast::WindowFrameBound::CurrentRow)
        ));
    }

    #[test]
    fn window_rank_order_desc_multiple_keys() {
        let e = parse("RANK() OVER (ORDER BY score DESC, ts)");
        let Expr::WindowFunctionCall { window, .. } = e else {
            panic!("expected WindowFunctionCall");
        };
        assert_eq!(window.order_by.len(), 2);
        assert!(!window.order_by[0].ascending);
        assert!(window.order_by[1].ascending);
    }

    #[test]
    fn window_unbounded_preceding_following_frame() {
        let e = parse(
            "AVG(x) OVER (ORDER BY t \
             RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
        );
        let Expr::WindowFunctionCall { window, .. } = e else {
            panic!("expected WindowFunctionCall");
        };
        let frame = window.frame.expect("frame present");
        assert!(matches!(frame.unit, crate::ast::WindowFrameUnit::Range));
        assert!(matches!(
            frame.start,
            crate::ast::WindowFrameBound::UnboundedPreceding
        ));
        assert!(matches!(
            frame.end,
            Some(crate::ast::WindowFrameBound::UnboundedFollowing)
        ));
    }

    #[test]
    fn window_rejects_non_window_function() {
        // UPPER is a scalar function, not eligible for OVER.
        let err = try_parse("UPPER(name) OVER (PARTITION BY id)")
            .err()
            .expect("should reject scalar OVER");
        let msg = err.to_string();
        assert!(
            msg.contains("UPPER") || msg.contains("upper"),
            "error should mention function name, got: {msg}"
        );
        assert!(msg.to_ascii_uppercase().contains("OVER") || msg.contains("window"));
    }

    #[test]
    fn window_rejects_missing_open_paren() {
        let err = try_parse("LAG(ts) OVER PARTITION BY user_id")
            .err()
            .expect("should reject");
        let msg = err.to_string();
        assert!(
            msg.contains("(") || msg.to_ascii_uppercase().contains("EXPECTED"),
            "got: {msg}"
        );
    }

    #[test]
    fn window_rejects_invalid_frame_syntax() {
        // CURRENT without ROW is malformed.
        let err = try_parse("LAG(ts) OVER (ORDER BY ts ROWS CURRENT)")
            .err()
            .expect("should reject");
        let msg = err.to_string();
        assert!(
            !msg.is_empty(),
            "expected non-empty error for malformed frame"
        );
    }

    #[test]
    fn window_first_value_with_partition_only() {
        let e = parse("FIRST_VALUE(price) OVER (PARTITION BY symbol)");
        let Expr::WindowFunctionCall {
            name, window, args, ..
        } = e
        else {
            panic!("expected WindowFunctionCall");
        };
        assert_eq!(name.to_uppercase(), "FIRST_VALUE");
        assert_eq!(args.len(), 1);
        assert_eq!(window.partition_by.len(), 1);
        assert!(window.order_by.is_empty());
    }

    #[test]
    fn window_order_nulls_first_and_last() {
        let e = parse("SUM(x) OVER (ORDER BY score ASC NULLS FIRST, ts DESC NULLS LAST)");
        let Expr::WindowFunctionCall { window, .. } = e else {
            panic!("expected WindowFunctionCall");
        };
        assert_eq!(window.order_by.len(), 2);
        assert!(window.order_by[0].ascending);
        assert!(window.order_by[0].nulls_first);
        assert!(!window.order_by[1].ascending);
        assert!(!window.order_by[1].nulls_first);
    }

    #[test]
    fn window_single_bound_frames() {
        let e = parse("SUM(x) OVER (ORDER BY ts ROWS 3 PRECEDING)");
        let Expr::WindowFunctionCall { window, .. } = e else {
            panic!("expected WindowFunctionCall");
        };
        let frame = window.frame.expect("frame");
        assert!(matches!(
            frame.start,
            crate::ast::WindowFrameBound::Preceding(_)
        ));
        assert!(frame.end.is_none());

        let e = parse("SUM(x) OVER (ORDER BY ts RANGE 1 FOLLOWING)");
        let Expr::WindowFunctionCall { window, .. } = e else {
            panic!("expected WindowFunctionCall");
        };
        let frame = window.frame.expect("frame");
        assert!(matches!(
            frame.start,
            crate::ast::WindowFrameBound::Following(_)
        ));
        assert!(frame.end.is_none());
    }

    #[test]
    fn window_reports_nulls_and_frame_bound_errors() {
        for input in [
            "SUM(x) OVER (ORDER BY score NULLS MIDDLE)",
            "SUM(x) OVER (ORDER BY score ROWS UNBOUNDED)",
            "SUM(x) OVER (ORDER BY score ROWS 3)",
        ] {
            let err = try_parse(input).expect_err("window syntax should fail");
            assert!(!err.to_string().is_empty(), "{input}");
        }
    }

    #[test]
    fn order_by_is_null_and_boolean_predicates_parse() {
        for sql in [
            "SELECT id, col FROM t ORDER BY (col IS NULL) DESC, col ASC",
            "SELECT id, col FROM t ORDER BY (col IS NOT NULL) ASC, col DESC",
            "SELECT id, col FROM t ORDER BY col IS NULL DESC, col ASC",
            "SELECT id, flag FROM t ORDER BY (flag IS TRUE) DESC, (flag IS NOT FALSE) ASC",
            "SELECT id, flag FROM t ORDER BY (flag IS UNKNOWN) DESC, (flag IS NOT UNKNOWN) ASC",
            "SELECT id FROM t WHERE flag IS TRUE AND (other IS NOT FALSE)",
        ] {
            let parsed = crate::parser::parse(sql)
                .unwrap_or_else(|err| panic!("failed to parse {sql:?}: {err}"));
            assert!(matches!(parsed.query, crate::ast::QueryExpr::Table(_)));
        }

        let parsed =
            crate::parser::parse("SELECT id, col FROM t ORDER BY (col IS NULL) DESC, col ASC")
                .expect("ORDER BY (col IS NULL) DESC, col ASC should parse");
        let crate::ast::QueryExpr::Table(table) = parsed.query else {
            panic!("expected TableQuery");
        };
        assert_eq!(table.order_by.len(), 2);
        assert!(matches!(
            table.order_by[0].expr,
            Some(Expr::IsNull { negated: false, .. })
        ));
        assert!(!table.order_by[0].ascending);
        assert!(table.order_by[1].expr.is_none());
        assert!(table.order_by[1].ascending);
    }
}
