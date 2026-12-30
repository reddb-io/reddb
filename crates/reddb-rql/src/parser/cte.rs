//! CTE (Common Table Expression) parsing

use super::error::{ParseError, SafeTokenDisplay};
use super::Parser;
use crate::ast::{CteDefinition, QueryExpr, QueryWithCte, TableQuery, TableSource, WithClause};
use crate::lexer::Token;

impl<'a> Parser<'a> {
    /// Parse a complete query with optional WITH clause
    pub fn parse_with_cte(&mut self) -> Result<QueryWithCte, ParseError> {
        // Check for WITH clause
        if self.check(&Token::With) && !self.is_with_filter_context() {
            let with_clause = self.parse_with_clause()?;
            // The binder walks the main query after inlining. CTE definitions
            // may be removed or duplicated, so their slots cannot be used here.
            if let Some(searches) = &mut self.vector_bindings {
                if searches.iter().any(|s| s.indices().next().is_some()) {
                    return Err(ParseError::new(
                        "VECTOR SEARCH parameters in a CTE definition are not supported"
                            .to_string(),
                        self.position(),
                    ));
                }
                searches.clear();
            }
            let query = self.parse_query_expr()?;

            // Expect end of input
            if !self.check(&Token::Eof) {
                return Err(ParseError::new(
                    // F-05: route the offending token through
                    // `SafeTokenDisplay` so user-controlled `Ident` /
                    // `String` / `JsonLiteral` payloads are escaped before
                    // the message reaches downstream serialization sinks.
                    format!(
                        "Unexpected token after query: {}",
                        SafeTokenDisplay(&self.current.token)
                    ),
                    self.position(),
                ));
            }

            Ok(QueryWithCte::with_ctes(with_clause, query))
        } else {
            let query = self.parse_query_expr()?;

            // Expect end of input
            if !self.check(&Token::Eof) {
                return Err(ParseError::new(
                    // F-05: same rationale as the CTE arm above.
                    format!(
                        "Unexpected token after query: {}",
                        SafeTokenDisplay(&self.current.token)
                    ),
                    self.position(),
                ));
            }

            Ok(QueryWithCte::simple(query))
        }
    }

    /// Check if WITH is part of a filter (STARTS WITH, ENDS WITH)
    fn is_with_filter_context(&self) -> bool {
        // WITH at start of query is CTE, not filter
        false
    }

    /// Parse WITH clause containing one or more CTEs
    ///
    /// Syntax:
    /// ```text
    /// WITH [RECURSIVE] cte_name [(columns)] AS (query) [, ...]
    /// ```
    fn parse_with_clause(&mut self) -> Result<WithClause, ParseError> {
        self.expect(Token::With)?;

        // Check for RECURSIVE keyword
        let is_recursive = self.consume(&Token::Recursive)?;

        let mut with_clause = WithClause::new();

        // Parse CTEs (comma-separated)
        loop {
            let cte = self.parse_cte_definition(is_recursive)?;
            // Filling in the parts counts each one where it is named.
            self.chained_joins = 0;
            with_clause = with_clause.add(cte);

            // Check for more CTEs
            if !self.consume(&Token::Comma)? {
                break;
            }
        }

        Ok(with_clause)
    }

    /// Parse a single CTE definition
    ///
    /// Syntax:
    /// ```text
    /// cte_name [(column1, column2, ...)] AS [NOT] MATERIALIZED (query)
    /// ```
    fn parse_cte_definition(&mut self, is_recursive: bool) -> Result<CteDefinition, ParseError> {
        // CTE name
        let name = self.expect_ident()?;

        // Optional column list
        let mut columns = if self.consume(&Token::LParen)? {
            let mut cols = Vec::new();
            loop {
                cols.push(self.expect_ident()?);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            self.expect(Token::RParen)?;
            cols
        } else {
            Vec::new()
        };

        // AS keyword followed by optional `[NOT] MATERIALIZED` planner hint
        // (PostgreSQL & SQLite drop-in compatibility).
        self.expect(Token::As)?;
        if self.consume(&Token::Not)? {
            self.expect(Token::Materialized)?;
        } else {
            let _ = self.consume(&Token::Materialized)?;
        }

        // CTE query in parentheses
        self.expect(Token::LParen)?;
        let query = if self.consume(&Token::Values)? {
            let mut rows = Vec::new();
            let words = self.tokens_consumed;
            loop {
                self.tokens_consumed = words;
                self.expect(Token::LParen)?;
                let row = self.parse_dml_expr_list()?;
                self.expect(Token::RParen)?;
                self.count_values_row(row.len())?;
                if rows.is_empty() && columns.is_empty() {
                    columns = (1..=row.len())
                        .map(|index| format!("column{index}"))
                        .collect();
                }
                if row.len() != columns.len() {
                    return Err(ParseError::new(
                        "VALUES row width does not match its columns",
                        self.position(),
                    ));
                }
                rows.push(row);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            let mut table = TableQuery::new("__subq_values");
            table.source = Some(TableSource::Values {
                columns: columns.clone(),
                rows,
            });
            QueryExpr::Table(table)
        } else if is_recursive && self.check(&Token::Select) {
            self.parse_recursive_select_term()?
        } else {
            self.parse_query_expr()?
        };
        let recursive_term = if self.consume(&Token::Union)? {
            self.expect(Token::All)?;
            if !is_recursive || !matches!(query, QueryExpr::Table(_) | QueryExpr::Join(_)) {
                return Err(ParseError::new(
                    "UNION ALL requires a recursive SELECT CTE",
                    self.position(),
                ));
            }
            let term = if self.check(&Token::Select) {
                self.parse_recursive_select_term()?
            } else {
                self.parse_query_expr()?
            };
            if !matches!(term, QueryExpr::Table(_) | QueryExpr::Join(_)) {
                return Err(ParseError::new(
                    "recursive term must be a SELECT",
                    self.position(),
                ));
            }
            Some(Box::new(term))
        } else {
            None
        };
        self.expect(Token::RParen)?;

        let mut cte = if is_recursive {
            CteDefinition::recursive(&name, query)
        } else {
            CteDefinition::new(&name, query)
        };

        if !columns.is_empty() {
            cte = cte.with_columns(columns);
        }

        cte.recursive_term = recursive_term;
        Ok(cte)
    }
}

#[cfg(test)]
mod tests {
    use crate::parser::parse;

    #[test]
    fn cte_as_materialized_and_not_materialized_parse() {
        let materialized =
            parse("WITH active AS MATERIALIZED (SELECT id FROM users) SELECT * FROM active")
                .expect("AS MATERIALIZED should parse");
        let with = materialized
            .with_clause
            .expect("with_clause should be present");
        assert_eq!(with.ctes.len(), 1);
        assert_eq!(with.ctes[0].name, "active");
        assert!(!with.ctes[0].recursive);

        let not_materialized =
            parse("WITH active AS NOT MATERIALIZED (SELECT id FROM users) SELECT * FROM active")
                .expect("AS NOT MATERIALIZED should parse");
        let with = not_materialized
            .with_clause
            .expect("with_clause should be present");
        assert_eq!(with.ctes.len(), 1);
        assert_eq!(with.ctes[0].name, "active");

        let recursive = parse(
            "WITH RECURSIVE retained_checkpoint_threads AS MATERIALIZED ( \
             SELECT id FROM threads WHERE id = 1 \
             UNION ALL \
             SELECT t.id FROM threads t JOIN retained_checkpoint_threads r ON t.parent_id = r.id \
             ) SELECT * FROM retained_checkpoint_threads",
        )
        .expect("WITH RECURSIVE ... AS MATERIALIZED should parse");
        let with = recursive
            .with_clause
            .expect("with_clause should be present");
        assert!(with.has_recursive);
        assert_eq!(with.ctes.len(), 1);
        assert_eq!(with.ctes[0].name, "retained_checkpoint_threads");
        assert!(with.ctes[0].recursive);
        assert!(with.ctes[0].recursive_term.is_some());

        let multi = parse(
            "WITH a(x, y) AS MATERIALIZED (VALUES (1, 2)), \
             b AS NOT MATERIALIZED (SELECT x FROM a) \
             SELECT * FROM b",
        )
        .expect("multiple CTEs with materialization hints should parse");
        let with = multi.with_clause.expect("with_clause should be present");
        assert_eq!(with.ctes.len(), 2);
        assert_eq!(with.ctes[0].columns, vec!["x".to_string(), "y".to_string()]);
        assert_eq!(with.ctes[1].name, "b");

        let err = parse("WITH bad AS NOT (SELECT 1) SELECT * FROM bad")
            .expect_err("AS NOT without MATERIALIZED must fail");
        assert!(
            err.to_string().contains("MATERIALIZED"),
            "unexpected error: {err}"
        );
    }
}
