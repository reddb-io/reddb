//! Filter parsing for WHERE clauses

use super::error::ParseError;
use super::Parser;
use crate::ast::{BinOp, CompareOp, Expr, FieldRef, Filter, Span, UnaryOp};
use crate::lexer::Token;
use reddb_types::types::Value;

fn token_can_start_field_ref(token: &Token) -> bool {
    !matches!(
        token,
        Token::Eof
            | Token::LParen
            | Token::RParen
            | Token::LBracket
            | Token::RBracket
            | Token::Integer(_)
            | Token::Float(_)
            | Token::String(_)
            | Token::True
            | Token::False
            | Token::Null
            | Token::Comma
            | Token::Dot
            | Token::Eq
            | Token::Lt
            | Token::Gt
            | Token::Le
            | Token::Ge
            | Token::Arrow
            | Token::ArrowText
            | Token::JsonContains
            | Token::ArrowLeft
            | Token::Dash
            | Token::Colon
            | Token::DoubleColon
            | Token::Tilde
            | Token::Semi
            | Token::Star
            | Token::Plus
            | Token::Slash
            | Token::Question
    )
}

fn token_is_bare_zero_arg_function(token: &Token) -> bool {
    match token {
        Token::Ident(name) => super::expr::bare_zero_arg_function_name(name).is_some(),
        _ => false,
    }
}

/// Combine `filters` in their order with `AND` or `OR`.
///
/// Every step that walks a filter goes one call deeper for each level of this
/// tree. A chain leans to the left, so a long one is first combined in pairs:
/// thousands of conditions then take a few levels instead of thousands.
pub(super) fn chain_filters(
    mut filters: Vec<Filter>,
    combine: fn(Box<Filter>, Box<Filter>) -> Filter,
) -> Option<Filter> {
    const LONGEST_CHAIN: usize = 32;
    while filters.len() > LONGEST_CHAIN {
        let mut rest = filters.into_iter();
        filters = Vec::with_capacity(rest.len().div_ceil(2));
        while let Some(left) = rest.next() {
            filters.push(match rest.next() {
                Some(right) => combine(Box::new(left), Box::new(right)),
                None => left,
            });
        }
    }
    filters
        .into_iter()
        .reduce(|left, right| combine(Box::new(left), Box::new(right)))
}

impl<'a> Parser<'a> {
    /// Parse a filter expression (WHERE condition)
    pub fn parse_filter(&mut self) -> Result<Filter, ParseError> {
        self.parse_or_expr()
    }

    /// Parse OR expression
    fn parse_or_expr(&mut self) -> Result<Filter, ParseError> {
        let first = self.parse_and_expr()?;
        if !self.check(&Token::Or) {
            return Ok(first);
        }
        let mut filters = vec![first];
        while self.consume(&Token::Or)? {
            filters.push(self.parse_and_expr()?);
        }
        Ok(chain_filters(filters, Filter::Or).expect("at least two filters"))
    }

    /// Parse AND expression
    fn parse_and_expr(&mut self) -> Result<Filter, ParseError> {
        let first = self.parse_not_expr()?;
        if !self.check(&Token::And) {
            return Ok(first);
        }
        let mut filters = vec![first];
        while self.consume(&Token::And)? {
            filters.push(self.parse_not_expr()?);
        }
        Ok(chain_filters(filters, Filter::And).expect("at least two filters"))
    }

    /// Parse NOT expression
    ///
    /// `NOT` recurses into itself for chained negations (`NOT NOT NOT x`).
    /// Each frame must enter the depth counter — otherwise an
    /// adversarial payload like `NOT NOT NOT … (10k×) … x` overflows
    /// the Rust stack BEFORE `ParserLimits::max_depth` fires (the leaf
    /// only reaches `parse_expr_prec`, which tracks depth, after the
    /// stack has already blown). Bracket the recursion explicitly.
    fn parse_not_expr(&mut self) -> Result<Filter, ParseError> {
        if self.consume(&Token::Not)? {
            self.enter_depth()?;
            let result = self
                .parse_not_expr()
                .map(|expr| Filter::Not(Box::new(expr)));
            self.exit_depth();
            result
        } else {
            self.parse_primary_filter()
        }
    }

    /// Parse primary filter (comparison, parenthesized, etc.)
    fn parse_primary_filter(&mut self) -> Result<Filter, ParseError> {
        let filter = self.parse_primary_filter_leaf()?;
        if self.peek_distinctness_comparison()?.is_some() {
            let left = crate::sql_lowering::filter_to_expr(&filter);
            let expression = self.parse_is_predicate(left)?;
            return Ok(crate::sql_lowering::expr_to_filter(&expression));
        }
        Ok(filter)
    }

    fn parse_primary_filter_leaf(&mut self) -> Result<Filter, ParseError> {
        let lhs = self.parse_filter_operand_expr()?;
        let lhs_field = expr_as_field_ref(&lhs);

        if self.check(&Token::Is) {
            return self
                .parse_is_predicate(lhs)
                .map(|expression| crate::sql_lowering::expr_to_filter(&expression));
        }

        // Infix `NOT IN` / `NOT LIKE` / `NOT BETWEEN`. A prefix `NOT` is consumed
        // earlier at `parse_not_expr`, so reaching this point with `NOT` means the
        // user wrote the infix negated form `lhs NOT IN (...)` / `lhs NOT LIKE '…'`.
        // Only `IN`, `LIKE`, `ILIKE` and `BETWEEN` follow an infix NOT here; anything
        // else stays an error so we don't silently swallow malformed input.
        let negated = if self.check(&Token::Not) {
            match self.peek_next()? {
                Token::In | Token::Like | Token::Between => true,
                Token::Ident(name) => name.eq_ignore_ascii_case("ILIKE"),
                _ => false,
            }
        } else {
            false
        };
        if negated {
            self.advance()?;
        }

        if self.consume(&Token::Between)? {
            let column_target = lhs_field.is_some();
            let low = self.parse_between_bound(column_target)?;
            self.expect(Token::And)?;
            let high = self.parse_between_bound(column_target)?;
            if let Some(field) = lhs_field {
                if matches!(
                    (&low, &high),
                    (
                        Expr::Column { .. },
                        Expr::Column { .. } | Expr::Literal { .. }
                    ) | (Expr::Literal { .. }, Expr::Column { .. })
                ) {
                    let compare = |op, bound| match bound {
                        Expr::Column { field: right, .. } => Filter::CompareFields {
                            left: field.clone(),
                            op,
                            right,
                        },
                        Expr::Literal { value, .. } => Filter::Compare {
                            field: field.clone(),
                            op,
                            value,
                        },
                        _ => unreachable!("checked BETWEEN bounds"),
                    };
                    return Ok(negate_if(
                        negated,
                        Filter::And(
                            Box::new(compare(CompareOp::Ge, low)),
                            Box::new(compare(CompareOp::Le, high)),
                        ),
                    ));
                }
            }

            let between = Expr::Between {
                target: Box::new(lhs),
                low: Box::new(low),
                high: Box::new(high),
                negated: false,
                span: Span::synthetic(),
            };
            return Ok(negate_if(
                negated,
                crate::sql_lowering::expr_to_filter(&between),
            ));
        }

        // IN
        if self.consume(&Token::In)? {
            if lhs_field.is_some() {
                self.expect(Token::LParen)?;
                if self.check(&Token::Select) {
                    // Bracket the subquery recursion in the depth counter so a
                    // deeply nested `x IN (SELECT … WHERE x IN (…))` payload
                    // hits `max_depth` and errors instead of overflowing the
                    // Rust stack before the limit can fire (mirrors
                    // `parse_not_expr`).
                    self.enter_depth()?;
                    let query = self.parse_select_query();
                    self.exit_depth();
                    let query = query?;
                    self.expect(Token::RParen)?;
                    // Keep NOT IN within the expression so a NULL comparison
                    // stays unknown until the WHERE truth test.
                    return Ok(Filter::CompareExpr {
                        lhs: super::expr::in_select_expr(lhs, query, negated, Span::synthetic()),
                        op: CompareOp::Eq,
                        rhs: Expr::lit(Value::Boolean(true)),
                    });
                }
                if self.check(&Token::RParen) {
                    return Err(ParseError::new(
                        "IN requires at least one value",
                        self.position(),
                    ));
                }
                let values = self.parse_filter_expr_list()?;
                self.expect(Token::RParen)?;
                // Keep bound placeholders as expressions. With only known
                // literals the lowering retains the indexed membership path.
                let typed_not = negated && values.iter().any(|value| !matches!(value, Expr::Literal { value, .. } if !matches!(value, Value::Null)));
                let expr = Expr::InList {
                    target: Box::new(lhs),
                    values,
                    negated: typed_not,
                    span: Span::synthetic(),
                };
                return Ok(negate_if(
                    negated && !typed_not,
                    crate::sql_lowering::expr_to_filter(&expr),
                ));
            }

            self.expect(Token::LParen)?;
            let values = self.parse_filter_expr_list()?;
            self.expect(Token::RParen)?;
            return Ok(negate_if(
                negated,
                Filter::CompareExpr {
                    lhs: Expr::InList {
                        target: Box::new(lhs),
                        values,
                        negated: false,
                        span: Span::synthetic(),
                    },
                    op: CompareOp::Eq,
                    rhs: Expr::Literal {
                        value: Value::Boolean(true),
                        span: Span::synthetic(),
                    },
                },
            ));
        }

        if self.consume_ident_ci("ILIKE")? {
            let predicate = self.parse_like_predicate("ILIKE", lhs, negated)?;
            return Ok(crate::sql_lowering::expr_to_filter(&predicate));
        }

        // LIKE
        if self.consume(&Token::Like)? {
            if matches!(self.peek(), Token::Integer(_) | Token::Float(_)) {
                return Err(ParseError::expected(
                    vec!["string"],
                    self.peek(),
                    self.position(),
                ));
            }
            let predicate = self.parse_like_predicate("LIKE", lhs, negated)?;
            return Ok(crate::sql_lowering::expr_to_filter(&predicate));
        }

        // STARTS WITH
        if self.consume(&Token::Starts)? {
            let Some(field) = lhs_field.cloned() else {
                return Err(ParseError::new(
                    "STARTS WITH requires a column reference on the left-hand side".to_string(),
                    self.position(),
                ));
            };
            self.expect(Token::With)?;
            let prefix = self.parse_string()?;
            return Ok(Filter::StartsWith { field, prefix });
        }

        // ENDS WITH
        if self.consume(&Token::Ends)? {
            let Some(field) = lhs_field.cloned() else {
                return Err(ParseError::new(
                    "ENDS WITH requires a column reference on the left-hand side".to_string(),
                    self.position(),
                ));
            };
            self.expect(Token::With)?;
            let suffix = self.parse_string()?;
            return Ok(Filter::EndsWith { field, suffix });
        }

        // CONTAINS
        if self.consume(&Token::Contains)? {
            let Some(field) = lhs_field.cloned() else {
                return Err(ParseError::new(
                    "CONTAINS requires a column reference on the left-hand side".to_string(),
                    self.position(),
                ));
            };
            let substring = self.parse_string()?;
            return Ok(Filter::Contains { field, substring });
        }

        // A boolean-valued expression is its own predicate. Two ways in:
        // a booleanish *shape* sitting at a clause boundary, or a call to
        // a function that returns boolean — the latter is recognised
        // wherever it appears (before `ORDER BY`, `LIMIT`, …) as long as
        // the user did not go on to compare it, as in `... = TRUE`.
        let compared = matches!(
            self.peek(),
            Token::Eq | Token::Ne | Token::Lt | Token::Le | Token::Gt | Token::Ge
        );
        // Every predicate operator that can follow an operand (IS, BETWEEN,
        // IN, LIKE, CONTAINS) was consumed above, so an uncompared operand ends
        // the predicate here: before AND/OR/`)`/EOF and equally before
        // ORDER BY, LIMIT, GROUP BY, RETURNING, `;` and the other clauses.
        // `... AND (a IS NULL OR a <= $5) ORDER BY id` used to fail with
        // "expected: =, <>, ...".
        let at_clause_boundary = !compared;
        if at_clause_boundary && lhs_field.is_some() {
            return Ok(crate::sql_lowering::strict_boolean_predicate(lhs));
        }
        if (at_clause_boundary
            && (expr_is_booleanish(&lhs) || crate::sql_lowering::is_coalesce_call(&lhs)))
            || (!compared
                && matches!(
                    lhs,
                    Expr::BinaryOp { op, .. } if op.is_distinctness_comparison()
                ))
        {
            // Parentheses carry no meaning of their own: `(id = $1)` and
            // `(id = $1 OR id = $2)` lower to the typed form they have
            // without them, which index selection and DML targeting match.
            return Ok(crate::sql_lowering::expr_to_filter(&lhs));
        }
        if !compared && expr_is_boolean_function_call(&lhs) {
            return Ok(Filter::CompareExpr {
                lhs,
                op: CompareOp::Eq,
                rhs: Expr::Literal {
                    value: Value::Boolean(true),
                    span: Span::synthetic(),
                },
            });
        }

        // Comparison operator — now accepts an `Expr` RHS so users
        // can write `WHERE age = price + 1`, `WHERE status = CAST(flag AS TEXT)`,
        // or `WHERE name = UPPER(alias)`. The parser uses a cheap
        // token lookahead to pick the fast `Filter::Compare` form
        // when the RHS is a bare literal, and falls back to
        // `Filter::CompareExpr` when it sees anything expression-shaped.
        let op = self.parse_compare_op()?;
        if let Some(field) = lhs_field {
            if self.rhs_looks_like_bare_field_ref()? {
                let start = self.position();
                let right = self.parse_field_ref()?;
                if !self.rhs_field_ref_extends_to_expression() {
                    return Ok(Filter::CompareFields {
                        left: field.clone(),
                        op,
                        right,
                    });
                }
                let rhs = self.continue_expr(
                    Expr::Column {
                        field: right,
                        span: Span::new(start, self.position()),
                    },
                    35,
                )?;
                return Ok(Filter::CompareExpr { lhs, op, rhs });
            }
            if self.rhs_looks_like_expression()? {
                let rhs = self.parse_comparison_rhs(35, op == CompareOp::Eq)?;
                return Ok(Filter::CompareExpr { lhs, op, rhs });
            }
            let value = self.parse_value()?;
            return Ok(Filter::Compare {
                field: field.clone(),
                op,
                value,
            });
        }

        let rhs = if self.rhs_looks_like_bare_field_ref()? || self.rhs_looks_like_expression()? {
            self.parse_comparison_rhs(35, op == CompareOp::Eq)?
        } else {
            Expr::Literal {
                value: self.parse_value()?,
                span: Span::synthetic(),
            }
        };
        Ok(Filter::CompareExpr { lhs, op, rhs })
    }

    fn parse_filter_operand_expr(&mut self) -> Result<Expr, ParseError> {
        // Comparison and postfix predicate operators stay at the Filter layer.
        self.parse_expr_with_min_precedence(35)
    }

    fn parse_filter_expr_list(&mut self) -> Result<Vec<Expr>, ParseError> {
        let mut values = Vec::new();
        if self.peek() == &Token::RParen {
            return Ok(values);
        }
        let words = self.tokens_consumed;
        loop {
            values.push(self.parse_filter_operand_expr()?);
            if !self.consume(&Token::Comma)? {
                break;
            }
            self.next_in_item(words)?;
        }
        Ok(values)
    }

    /// Returns true when the next token starts an expression-shaped
    /// RHS (function call, CAST, CASE, parenthesised, unary sign, or
    /// any identifier that isn't already in the literal-value set).
    /// Used by `parse_primary_filter` to decide between the fast
    /// `Compare` form and the general `CompareExpr` form.
    fn rhs_looks_like_expression(&mut self) -> Result<bool, ParseError> {
        Ok(match self.peek() {
            // Literal tokens stay on the fast path.
            Token::Integer(_)
            | Token::Float(_)
            | Token::String(_)
            | Token::True
            | Token::False
            | Token::Null => matches!(
                self.peek_next()?,
                Token::DoubleColon
                    | Token::Tilde
                    | Token::Arrow
                    | Token::ArrowText
                    | Token::JsonContains
                    | Token::LBracket
            ),
            // Minus is ambiguous — `-5` is a literal, `-col` is an
            // expression. The legacy `parse_value` already handles
            // the literal case, so err on the literal side.
            Token::Dash => false,
            // Anything else that can start a primary expression goes
            // through the Expr path.
            Token::Dollar | Token::Question => true,
            Token::LParen => true,
            token if token_can_start_field_ref(token) => true,
            _ => false,
        })
    }

    /// Bare RHS identifiers should stay on the `CompareFields` fast
    /// path unless they are immediately followed by `(`, which makes
    /// them a function call and therefore a general expression.
    fn rhs_looks_like_bare_field_ref(&mut self) -> Result<bool, ParseError> {
        match self.peek() {
            Token::Dollar | Token::Question => Ok(false),
            token if token_is_bare_zero_arg_function(token) => Ok(false),
            token if token_can_start_field_ref(token) => {
                Ok(!matches!(self.peek_next()?, Token::LParen))
            }
            _ => Ok(false),
        }
    }

    fn rhs_field_ref_extends_to_expression(&self) -> bool {
        matches!(
            self.peek(),
            Token::Eq
                | Token::Ne
                | Token::Lt
                | Token::Le
                | Token::Gt
                | Token::Ge
                | Token::Plus
                | Token::Dash
                | Token::Star
                | Token::Slash
                | Token::Percent
                | Token::DoublePipe
                | Token::DoubleColon
                | Token::Tilde
                | Token::Arrow
                | Token::ArrowText
                | Token::JsonContains
                | Token::LBracket
                | Token::Is
                | Token::Between
                | Token::In
        ) || matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("AT"))
    }

    fn parse_between_bound(&mut self, column_target: bool) -> Result<Expr, ParseError> {
        let expr = self.parse_filter_operand_expr()?;
        // Fold a standalone signed numeric literal (`-1`, `-2.5`) back into
        // `Expr::Literal` so column-target `BETWEEN` keeps range-index
        // eligibility, while still allowing full arithmetic expressions like
        // `temp BETWEEN -2 + $1 AND $2`.
        if column_target {
            if let Expr::UnaryOp {
                op: UnaryOp::Neg,
                operand,
                span,
            } = expr
            {
                return Ok(match *operand {
                    Expr::Literal {
                        value: Value::Integer(n),
                        ..
                    } => match n.checked_neg() {
                        Some(neg) => Expr::Literal {
                            value: Value::Integer(neg),
                            span,
                        },
                        None => Expr::UnaryOp {
                            op: UnaryOp::Neg,
                            operand: Box::new(Expr::Literal {
                                value: Value::Integer(n),
                                span,
                            }),
                            span,
                        },
                    },
                    Expr::Literal {
                        value: Value::Float(f),
                        ..
                    } => Expr::Literal {
                        value: Value::Float(-f),
                        span,
                    },
                    other => Expr::UnaryOp {
                        op: UnaryOp::Neg,
                        operand: Box::new(other),
                        span,
                    },
                });
            }
        }
        Ok(expr)
    }

    /// Parse comparison operator
    fn parse_compare_op(&mut self) -> Result<CompareOp, ParseError> {
        let op = match self.peek() {
            Token::Eq => CompareOp::Eq,
            Token::Ne => CompareOp::Ne,
            Token::Lt => CompareOp::Lt,
            Token::Le => CompareOp::Le,
            Token::Gt => CompareOp::Gt,
            Token::Ge => CompareOp::Ge,
            other => {
                return Err(ParseError::expected(
                    vec!["=", "<>", "<", "<=", ">", ">="],
                    other,
                    self.position(),
                ))
            }
        };
        self.advance()?;
        Ok(op)
    }

    /// Parse field reference (table.column or just column)
    pub fn parse_field_ref(&mut self) -> Result<FieldRef, ParseError> {
        let first = self.parse_field_ref_segment()?;
        let (table, column) = if self.consume(&Token::Dot)? {
            (first, self.parse_field_ref_tail()?)
        } else {
            (String::new(), first)
        };
        Ok(FieldRef::TableColumn { table, column })
    }

    pub(super) fn parse_field_ref_tail(&mut self) -> Result<String, ParseError> {
        let mut column = self.parse_field_ref_segment()?;
        while self.consume(&Token::Dot)? {
            let segment = self.parse_field_ref_segment()?;
            column.push('.');
            column.push_str(&segment);
        }
        Ok(column)
    }

    pub(super) fn parse_field_ref_segment(&mut self) -> Result<String, ParseError> {
        match &self.current.token {
            Token::Ident(_) | Token::QuotedIdent(_) => self.expect_ident(),
            Token::Eof
            | Token::LParen
            | Token::RParen
            | Token::LBracket
            | Token::RBracket
            | Token::Comma
            | Token::Dot
            | Token::Eq
            | Token::Lt
            | Token::Gt
            | Token::Le
            | Token::Ge
            | Token::Arrow
            | Token::ArrowText
            | Token::JsonContains
            | Token::ArrowLeft
            | Token::Dash
            | Token::Colon
            | Token::DoubleColon
            | Token::Tilde
            | Token::Semi
            | Token::Star
            | Token::Plus
            | Token::Slash => Err(ParseError::expected(
                vec!["identifier or field name"],
                &self.current.token,
                self.position(),
            )),
            other => {
                let name = other.to_string().to_ascii_lowercase();
                self.advance()?;
                Ok(name)
            }
        }
    }
}

/// Wrap `filter` in `Filter::Not` when `negated` is set. Used by the infix
/// `NOT IN` / `NOT LIKE` forms, which reuse the positive predicate construction
/// and negate the whole result.
fn negate_if(negated: bool, filter: Filter) -> Filter {
    if negated {
        Filter::Not(Box::new(filter))
    } else {
        filter
    }
}

fn expr_as_field_ref(expr: &Expr) -> Option<&FieldRef> {
    match expr {
        Expr::Column { field, .. } => Some(field),
        _ => None,
    }
}

fn expr_is_booleanish(expr: &Expr) -> bool {
    match expr {
        Expr::Literal {
            value: Value::Boolean(_),
            ..
        } => true,
        Expr::BinaryOp { op, .. } => matches!(
            op,
            BinOp::Eq
                | BinOp::Ne
                | BinOp::Lt
                | BinOp::Le
                | BinOp::Gt
                | BinOp::Ge
                | BinOp::And
                | BinOp::Or
        ),
        Expr::UnaryOp {
            op: UnaryOp::Not, ..
        }
        | Expr::IsNull { .. }
        | Expr::InList { .. }
        | Expr::Between { .. } => true,
        Expr::FunctionCall { name, .. } => matches!(name.as_str(), "LIKE" | "ILIKE"),
        _ => false,
    }
}

/// Scalar functions that already return a boolean and therefore stand
/// alone as a WHERE predicate — `WHERE GEO_WITHIN(loc, POLYGON(...))`
/// needs no `= TRUE` to be a filter.
fn expr_is_boolean_function_call(expr: &Expr) -> bool {
    matches!(expr, Expr::FunctionCall { name, .. }
        if name.eq_ignore_ascii_case("GEO_WITHIN")
            || name.eq_ignore_ascii_case("CRON_OVERLAPS")
            || name == crate::ast::EXISTS_EXPR
            || name.eq_ignore_ascii_case("REGEXP_LIKE")
            || matches!(name.as_str(),
                "__SQL_JSONB_CONTAINS" | "__SQL_CONTAINED_BY" | "__SQL_ARRAY_OVERLAP")
            || name.eq_ignore_ascii_case("STARTS_WITH"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn not_between_is_the_opposite_of_between() {
        for (negated, plain) in [
            ("n NOT BETWEEN 1 AND 5", "n BETWEEN 1 AND 5"),
            ("n NOT BETWEEN -5 AND -1", "n BETWEEN -5 AND -1"),
            ("n NOT BETWEEN a AND b", "n BETWEEN a AND b"),
            ("n + 1 NOT BETWEEN 1 AND b * 2", "n + 1 BETWEEN 1 AND b * 2"),
        ] {
            assert_eq!(
                format!("{:?}", parse(negated)),
                format!("{:?}", Filter::Not(Box::new(parse(plain)))),
                "{negated}"
            );
        }
    }

    #[test]
    fn a_long_chain_keeps_its_order_and_stays_shallow() {
        fn depth(filter: &Filter) -> usize {
            match filter {
                Filter::And(left, right) | Filter::Or(left, right) => {
                    1 + depth(left).max(depth(right))
                }
                _ => 0,
            }
        }
        fn leaves(filter: &Filter, found: &mut Vec<Filter>) {
            match filter {
                Filter::And(left, right) | Filter::Or(left, right) => {
                    leaves(left, found);
                    leaves(right, found);
                }
                other => found.push(other.clone()),
            }
        }
        for combine in [Filter::And, Filter::Or] {
            for count in [1, 2, 31, 32, 33, 64, 65, 1_000, 4_001] {
                let filters: Vec<_> = (0..count)
                    .map(|n| Filter::IsNull(FieldRef::column("t", &format!("c{n}"))))
                    .collect();
                let chain = chain_filters(filters.clone(), combine).expect("not empty");
                let mut found = Vec::new();
                leaves(&chain, &mut found);
                assert_eq!(found, filters, "{count}");
                if count <= 32 {
                    let mut left = &chain;
                    for _ in 1..count {
                        let (Filter::And(next, _) | Filter::Or(next, _)) = left else {
                            panic!("a short chain leans to the left");
                        };
                        left = next;
                    }
                }
                assert!(depth(&chain) <= 31 + 8, "{count}: {}", depth(&chain));
            }
        }
        assert_eq!(chain_filters(Vec::new(), Filter::And), None);
    }

    fn parse(input: &str) -> Filter {
        let mut parser =
            Parser::new(input).unwrap_or_else(|err| panic!("failed to lex {input:?}: {err:?}"));
        let filter = parser
            .parse_filter()
            .unwrap_or_else(|err| panic!("failed to parse filter {input:?}: {err:?}"));
        assert_eq!(
            parser.peek(),
            &Token::Eof,
            "filter did not consume all input: {input:?}"
        );
        filter
    }

    #[test]
    fn a_parenthesised_predicate_parses_to_its_typed_form() {
        let Filter::And(left, right) = parse("completed_at IS NULL AND (id = 7)") else {
            panic!("expected AND");
        };
        assert!(matches!(*left, Filter::IsNull(_)));
        assert_compare_integer(&right, "id", CompareOp::Eq, 7);
        let Filter::Or(first, second) = parse("(id = 1 OR id = 2)") else {
            panic!("expected OR");
        };
        assert_compare_integer(&first, "id", CompareOp::Eq, 1);
        assert_compare_integer(&second, "id", CompareOp::Eq, 2);
        assert_eq!(parse("(id = 1 OR id = 2)"), parse("id = 1 OR id = 2"));
        assert_eq!(parse("NOT (id = 3)"), parse("NOT id = 3"));
    }

    #[test]
    fn a_parenthesised_predicate_ends_before_any_following_clause() {
        for clause in [
            "ORDER BY id",
            "LIMIT 10",
            "GROUP BY id",
            "OFFSET 5",
            "RETURNING id",
        ] {
            let input = format!("a = 1 AND (b IS NULL OR b <= 5) {clause}");
            let mut parser = Parser::new(&input).unwrap();
            let filter = parser
                .parse_filter()
                .unwrap_or_else(|err| panic!("failed to parse {input:?}: {err:?}"));
            assert_eq!(filter, parse("a = 1 AND (b IS NULL OR b <= 5)"), "{input}");
            assert!(
                matches!(
                    parser.peek(),
                    Token::Order | Token::Limit | Token::Group | Token::Offset | Token::Returning
                ),
                "{input}: stopped at {:?}",
                parser.peek()
            );
        }
        // A comparison after the parentheses still compares the expression.
        assert!(matches!(
            parse("(a = 1) = TRUE"),
            Filter::CompareExpr { .. }
        ));
        // An operand known to be non-boolean before a clause is still an error.
        let mut parser = Parser::new("1 ORDER BY id").unwrap();
        assert!(parser.parse_filter().is_err());
    }

    #[test]
    fn a_select_with_a_parenthesised_or_and_placeholders_parses() {
        for sql in [
            "SELECT id FROM t WHERE env = $1 AND id > $4 AND (retry_after IS NULL OR retry_after <= $5) ORDER BY id LIMIT 10",
            "SELECT id FROM t WHERE env = $1 AND (retry_after <= $2) ORDER BY id LIMIT 10",
            "SELECT id FROM t WHERE (retry_after IS NULL OR retry_after <= 'z') LIMIT 10",
        ] {
            crate::parser::parse(sql).unwrap_or_else(|err| panic!("failed to parse {sql:?}: {err:?}"));
        }
    }

    #[test]
    fn a_parenthesised_like_predicate_keeps_bound_patterns() {
        let Filter::Or(left, right) =
            parse("((source_resource LIKE $2 OR destination_resource LIKE $3))")
        else {
            panic!("expected OR");
        };
        for (branch, parameter) in [(left, 1), (right, 2)] {
            let Filter::CompareExpr {
                lhs: Expr::FunctionCall { name, args, .. },
                ..
            } = *branch
            else {
                panic!("expected LIKE function");
            };
            assert_eq!(name, "LIKE");
            assert!(matches!(
                args.as_slice(),
                [Expr::Column { .. }, Expr::Parameter { index, .. }] if *index == parameter
            ));
        }
        assert!(matches!(
            parse("(resource LIKE 'peer%')"),
            Filter::Like { .. }
        ));
    }

    fn parse_err(input: &str) -> ParseError {
        let mut parser =
            Parser::new(input).unwrap_or_else(|err| panic!("failed to lex {input:?}: {err:?}"));
        parser.parse_filter().unwrap_err()
    }

    fn assert_table_column(field: &FieldRef, table: &str, column: &str) {
        let FieldRef::TableColumn {
            table: actual_table,
            column: actual_column,
        } = field
        else {
            panic!("expected table column, got {field:?}");
        };
        assert_eq!(actual_table, table);
        assert_eq!(actual_column, column);
    }

    fn assert_compare_integer(filter: &Filter, column: &str, op: CompareOp, expected: i64) {
        let Filter::Compare {
            field,
            op: actual_op,
            value,
        } = filter
        else {
            panic!("expected integer Compare filter, got {filter:?}");
        };
        assert_table_column(field, "", column);
        assert_eq!(*actual_op, op);
        assert_eq!(value, &Value::Integer(expected));
    }

    fn assert_true_literal(expr: &Expr) {
        assert!(
            matches!(
                expr,
                Expr::Literal {
                    value: Value::Boolean(true),
                    ..
                }
            ),
            "expected literal true, got {expr:?}"
        );
    }

    fn assert_text_value(value: &Value, expected: &str) {
        let Value::Text(actual) = value else {
            panic!("expected text value {expected:?}, got {value:?}");
        };
        assert_eq!(actual.as_ref(), expected);
    }

    #[test]
    fn parse_or_expression_chains_left_associatively() {
        let filter = parse("a = 1 OR b = 2 OR c = 3");
        let Filter::Or(left, right) = filter else {
            panic!("expected OR filter");
        };

        assert!(matches!(*left, Filter::Or(_, _)));
        assert_compare_integer(right.as_ref(), "c", CompareOp::Eq, 3);
    }

    #[test]
    fn parse_all_compare_operators_on_literal_rhs() {
        for (input, expected_op) in [
            ("a = 1", CompareOp::Eq),
            ("a <> 1", CompareOp::Ne),
            ("a < 1", CompareOp::Lt),
            ("a <= 1", CompareOp::Le),
            ("a > 1", CompareOp::Gt),
            ("a >= 1", CompareOp::Ge),
        ] {
            assert_compare_integer(&parse(input), "a", expected_op, 1);
        }
    }

    #[test]
    fn parse_compare_rhs_field_value_and_expression_paths() {
        let filter = parse("temp = max_temp");
        let Filter::CompareFields { left, op, right } = filter else {
            panic!("expected CompareFields");
        };
        assert_table_column(&left, "", "temp");
        assert_eq!(op, CompareOp::Eq);
        assert_table_column(&right, "", "max_temp");

        let filter = parse("temp = max_temp + 1");
        let Filter::CompareExpr { rhs, .. } = filter else {
            panic!("expected CompareExpr for arithmetic rhs");
        };
        assert!(matches!(rhs, Expr::BinaryOp { op: BinOp::Add, .. }));

        let filter = parse("created_at >= CURRENT_TIMESTAMP");
        let Filter::CompareExpr { rhs, .. } = filter else {
            panic!("expected CompareExpr for bare zero-arg function rhs");
        };
        assert!(matches!(
            rhs,
            Expr::FunctionCall { ref name, ref args, .. }
                if name == "CURRENT_TIMESTAMP" && args.is_empty()
        ));

        let filter = parse("LOWER(name) = 'ada'");
        let Filter::CompareExpr { lhs, rhs, .. } = filter else {
            panic!("expected CompareExpr for expression lhs");
        };
        assert!(matches!(lhs, Expr::FunctionCall { ref name, .. } if name == "LOWER"));
        assert!(matches!(
            rhs,
            Expr::Literal {
                value: Value::Text(ref text),
                ..
            } if text.as_ref() == "ada"
        ));
    }

    #[test]
    fn parse_in_value_expression_and_subquery_lists() {
        let filter = parse("status IN ('open', 'closed')");
        let Filter::In { field, values } = filter else {
            panic!("expected value-list IN filter");
        };
        assert_table_column(&field, "", "status");
        assert_eq!(values.len(), 2);
        assert_text_value(&values[0], "open");
        assert_text_value(&values[1], "closed");

        let filter = parse("LOWER(name) IN ('ada', UPPER(alias), 1 + 2)");
        let Filter::CompareExpr { lhs, op, rhs } = filter else {
            panic!("expected expression-list IN as CompareExpr");
        };
        assert_eq!(op, CompareOp::Eq);
        assert_true_literal(&rhs);
        let Expr::InList { target, values, .. } = lhs else {
            panic!("expected InList lhs");
        };
        assert!(matches!(*target, Expr::FunctionCall { ref name, .. } if name == "LOWER"));
        assert_eq!(values.len(), 3);
        assert!(matches!(values[0], Expr::Literal { .. }));
        assert!(matches!(values[1], Expr::FunctionCall { ref name, .. } if name == "UPPER"));
        assert!(matches!(values[2], Expr::BinaryOp { op: BinOp::Add, .. }));

        let filter = parse("LOWER(name) IN ()");
        let Filter::CompareExpr { lhs, .. } = filter else {
            panic!("expected empty expression-list IN as CompareExpr");
        };
        let Expr::InList { values, .. } = lhs else {
            panic!("expected InList lhs");
        };
        assert!(values.is_empty());

        let filter = parse("id IN (SELECT user_id FROM users)");
        let Filter::CompareExpr { lhs, rhs, .. } = filter else {
            panic!("expected subquery IN as CompareExpr");
        };
        assert_true_literal(&rhs);
        let Expr::InList { values, .. } = lhs else {
            panic!("expected InList lhs");
        };
        assert!(matches!(&values[..], [Expr::Subquery { .. }]));

        let filter = parse("id NOT IN (SELECT user_id FROM users)");
        let Filter::CompareExpr { lhs, rhs, .. } = filter else {
            panic!("expected subquery NOT IN as CompareExpr");
        };
        assert_true_literal(&rhs);
        assert!(matches!(lhs, Expr::InList { negated: true, .. }));
    }

    #[test]
    fn parse_between_accepts_parameters_and_signed_expression_bounds() {
        for sql in [
            "ABS(temp) BETWEEN -2 + $1 AND $2",
            "temp BETWEEN -2 + $1 AND $2",
        ] {
            let filter = parse(sql);
            let Filter::CompareExpr {
                lhs: Expr::Between { low, high, .. },
                ..
            } = filter
            else {
                panic!("expected expression BETWEEN with parameters for {sql}");
            };
            assert!(matches!(*low, Expr::BinaryOp { op: BinOp::Add, .. }));
            assert!(matches!(*high, Expr::Parameter { index: 1, .. }));
        }

        let range = parse("temp BETWEEN -1 AND 2");
        let Filter::Between { field, low, high } = range else {
            panic!("expected literal Filter::Between for signed numeric bounds");
        };
        assert_table_column(&field, "", "temp");
        assert_eq!(low, Value::Integer(-1));
        assert_eq!(high, Value::Integer(2));
    }

    #[test]
    fn parse_between_literal_mixed_and_expression_variants() {
        let filter = parse("temp BETWEEN 10 AND 20");
        let Filter::Between { field, low, high } = filter else {
            panic!("expected literal BETWEEN");
        };
        assert_table_column(&field, "", "temp");
        assert_eq!(low, Value::Integer(10));
        assert_eq!(high, Value::Integer(20));

        let filter = parse("temp BETWEEN 0 AND max_temp");
        let Filter::And(left, right) = filter else {
            panic!("expected mixed value/field BETWEEN to lower to AND");
        };
        assert_compare_integer(left.as_ref(), "temp", CompareOp::Ge, 0);
        let Filter::CompareFields { left, op, right } = right.as_ref() else {
            panic!("expected upper field bound CompareFields");
        };
        assert_table_column(left, "", "temp");
        assert_eq!(*op, CompareOp::Le);
        assert_table_column(right, "", "max_temp");

        let filter = parse("temp BETWEEN min_temp AND 100");
        let Filter::And(left, right) = filter else {
            panic!("expected mixed field/value BETWEEN to lower to AND");
        };
        let Filter::CompareFields {
            left: lower_left,
            op,
            right: lower_right,
        } = left.as_ref()
        else {
            panic!("expected lower field bound CompareFields");
        };
        assert_table_column(lower_left, "", "temp");
        assert_eq!(*op, CompareOp::Ge);
        assert_table_column(lower_right, "", "min_temp");
        assert_compare_integer(right.as_ref(), "temp", CompareOp::Le, 100);

        let filter = parse("LOWER(name) BETWEEN 'a' AND 'm'");
        let Filter::CompareExpr { lhs, op, rhs } = filter else {
            panic!("expected expression BETWEEN to become CompareExpr");
        };
        assert_eq!(op, CompareOp::Eq);
        assert_true_literal(&rhs);
        let Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } = lhs
        else {
            panic!("expected Expr::Between lhs");
        };
        assert!(!negated);
        assert!(matches!(*target, Expr::FunctionCall { ref name, .. } if name == "LOWER"));
        assert!(matches!(
            *low,
            Expr::Literal {
                value: Value::Text(ref text),
                ..
            } if text.as_ref() == "a"
        ));
        assert!(matches!(
            *high,
            Expr::Literal {
                value: Value::Text(ref text),
                ..
            } if text.as_ref() == "m"
        ));
    }

    #[test]
    fn parse_string_predicates_and_infix_not() {
        let filter = parse("name LIKE 'A%'");
        let Filter::Like { field, pattern } = filter else {
            panic!("expected LIKE filter");
        };
        assert_table_column(&field, "", "name");
        assert_eq!(pattern, "A%");

        let filter = parse("name NOT LIKE 'A%'");
        let Filter::Not(inner) = filter else {
            panic!("expected NOT LIKE filter");
        };
        assert!(matches!(*inner, Filter::Like { .. }));

        // Any other value or pattern stays a function call.
        for input in [
            "LOWER(name) LIKE 'a%'",
            "name LIKE $1",
            "name LIKE other",
            "name LIKE NULL",
        ] {
            assert!(matches!(
                parse(input),
                Filter::CompareExpr { lhs: Expr::FunctionCall { ref name, .. }, .. } if name == "LIKE"
            ));
        }
        assert!(matches!(
            parse("name NOT LIKE $1"),
            Filter::Not(inner) if matches!(*inner, Filter::CompareExpr { .. })
        ));

        let filter = parse("name STARTS WITH 'A'");
        let Filter::StartsWith { field, prefix } = filter else {
            panic!("expected STARTS WITH filter");
        };
        assert_table_column(&field, "", "name");
        assert_eq!(prefix, "A");

        let filter = parse("name ENDS WITH 'z'");
        let Filter::EndsWith { field, suffix } = filter else {
            panic!("expected ENDS WITH filter");
        };
        assert_table_column(&field, "", "name");
        assert_eq!(suffix, "z");

        let filter = parse("name CONTAINS 'mid'");
        let Filter::Contains { field, substring } = filter else {
            panic!("expected CONTAINS filter");
        };
        assert_table_column(&field, "", "name");
        assert_eq!(substring, "mid");
    }

    #[test]
    fn string_predicates_reject_expression_lhs() {
        for (input, message) in [
            (
                "LOWER(name) STARTS WITH 'a'",
                "STARTS WITH requires a column reference on the left-hand side",
            ),
            (
                "LOWER(name) ENDS WITH 'z'",
                "ENDS WITH requires a column reference on the left-hand side",
            ),
            (
                "LOWER(name) CONTAINS 'm'",
                "CONTAINS requires a column reference on the left-hand side",
            ),
        ] {
            let err = parse_err(input);
            assert!(
                err.to_string().contains(message),
                "unexpected error for {input:?}: {err}"
            );
        }
    }

    #[test]
    fn booleanish_lhs_becomes_compare_expr_against_true() {
        let filter = parse("TRUE");
        let Filter::CompareExpr { lhs, op, rhs } = filter else {
            panic!("expected boolean literal to become CompareExpr");
        };
        assert_eq!(op, CompareOp::Eq);
        assert_true_literal(&lhs);
        assert_true_literal(&rhs);
    }

    #[test]
    fn bare_boolean_column_survives_filter_expression_roundtrip() {
        use crate::sql_lowering::{boolean_column_test, expr_to_filter, filter_to_expr};

        let filter = expr_to_filter(&filter_to_expr(&parse("zones.enabled")));
        let (Expr::Column { field, .. }, true) =
            boolean_column_test(&filter).expect("strict column predicate")
        else {
            panic!("expected a positive column test");
        };
        assert_table_column(field, "zones", "enabled");
        assert!(matches!(
            parse("zones.enabled = TRUE"),
            Filter::Compare { .. }
        ));
        let Filter::Not(negated) = parse("NOT (zones.enabled OR zones.id = 'disabled')") else {
            panic!("expected negated expression");
        };
        let Filter::Or(left, _) = negated.as_ref() else {
            panic!("expected nested disjunction");
        };
        assert!(boolean_column_test(left).is_some());
    }

    #[test]
    fn compare_operator_error_reports_expected_ops() {
        let err = parse_err("age + 1 AND active = true");
        let message = err.to_string();
        assert!(message.contains("="), "{message}");
        assert!(message.contains("<="), "{message}");
        assert!(message.contains(">="), "{message}");
    }

    #[test]
    fn field_ref_segments_accept_keywords_and_reject_empty_segments() {
        let mut parser = Parser::new("table.ORDER.by").expect("lexer init");
        let field = parser.parse_field_ref().expect("parse field ref");
        assert_table_column(&field, "table", "order.by");
        assert_eq!(parser.peek(), &Token::Eof);

        for input in ["table.", "*"] {
            let mut parser = Parser::new(input).expect("lexer init");
            let err = parser.parse_field_ref().unwrap_err();
            assert!(
                err.to_string().contains("identifier or field name"),
                "unexpected error for {input:?}: {err}"
            );
        }
    }
}
