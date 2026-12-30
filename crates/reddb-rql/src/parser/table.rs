//! Table query parsing (SELECT ... FROM ...)

use super::error::ParseError;
use crate::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, OrderByClause, Projection, QueryExpr,
    QueueSelectQuery, SelectItem, Span, TableQuery, UnaryOp,
};
use crate::lexer::Token;
use crate::sql_lowering::{
    conditional_max_condition, expr_to_projection, filter_to_expr, select_item_to_projection,
};
use reddb_types::types::Value;

pub(super) const JSON_ARRAY_TEXT_TABLE: &str = "__subq_json_array_elements_text";

/// Whether the statement has more than its select list and its source.
fn has_other_clauses(query: &TableQuery) -> bool {
    query.distinct
        || query.where_expr.is_some()
        || query.filter.is_some()
        || !query.group_by_exprs.is_empty()
        || !query.grouping_sets.is_empty()
        || query.having_expr.is_some()
        || query.having.is_some()
        || !query.order_by.is_empty()
        || query.limit.is_some()
        || query.limit_param.is_some()
        || query.offset.is_some()
        || query.offset_param.is_some()
        || query.sessionize.is_some()
        || query.expand.is_some()
        || query.as_of.is_some()
}

/// Read `CURRENT_USER`, `SESSION_USER`, `CURRENT_ROLE` and `CURRENT_TENANT` as
/// functions in a `SELECT` without `FROM`. As fields they made the statement
/// read every collection, and return one row for each record.
///
/// `USER` is a common name for a field, so it counts only in an outermost
/// `SELECT` that reads no field and has no other clause. A name in double
/// quotes is always a field.
fn lower_session_names(query: &mut TableQuery, source: &str, outermost: bool) {
    const NAMES: [&str; 4] = [
        "CURRENT_USER",
        "SESSION_USER",
        "CURRENT_ROLE",
        "CURRENT_TENANT",
    ];
    let mut lowered = false;
    let mut only_user = outermost && query.distinct_on.is_empty() && !has_other_clauses(query);
    for item in &mut query.select_items {
        let SelectItem::Expr { expr, alias } = item else {
            return;
        };
        only_user &= !contains_nested_aggregate(expr);
        let written = unquoted_name(expr, source);
        for_each_column(expr, &mut |column| match unquoted_name(column, source) {
            Some(name) if NAMES.iter().any(|known| name.eq_ignore_ascii_case(known)) => {
                *column = session_function(name, column.span());
                lowered = true;
            }
            Some(name) if name.eq_ignore_ascii_case("USER") => {}
            _ => only_user = false,
        });
        // The answer keeps the name of the column as it was written.
        if alias.is_none() && matches!(expr, Expr::FunctionCall { .. }) {
            *alias = written;
        }
    }
    if only_user {
        for item in &mut query.select_items {
            let SelectItem::Expr { expr, alias } = item else {
                return;
            };
            if alias.is_none() {
                *alias = unquoted_name(expr, source);
            }
            for_each_column(expr, &mut |column| {
                *column = session_function("CURRENT_USER".into(), column.span());
                lowered = true;
            });
        }
    }
    if lowered {
        query.columns = query
            .select_items
            .iter()
            .filter_map(select_item_to_projection)
            .collect();
    }
}

fn session_function(name: String, span: Span) -> Expr {
    Expr::FunctionCall {
        name,
        args: Vec::new(),
        span,
    }
}

/// The name of a column that has no table and is written without quotes.
fn unquoted_name(expr: &Expr, source: &str) -> Option<String> {
    let Expr::Column {
        field: FieldRef::TableColumn { table, column },
        span,
    } = expr
    else {
        return None;
    };
    let written = source.get(span.start.offset as usize..)?;
    (table.is_empty() && written.starts_with(column.as_str())).then(|| column.clone())
}

/// Every column of `expr`, but not those of a subquery or a window function.
pub fn for_each_column(expr: &mut Expr, visit: &mut dyn FnMut(&mut Expr)) {
    match expr {
        Expr::Column { .. } => visit(expr),
        Expr::BinaryOp { lhs, rhs, .. } => {
            for_each_column(lhs, visit);
            for_each_column(rhs, visit);
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            for_each_column(operand, visit);
        }
        Expr::Cast { inner, .. } => for_each_column(inner, visit),
        Expr::FunctionCall { args, .. } => {
            for arg in args {
                for_each_column(arg, visit);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (condition, value) in branches {
                for_each_column(condition, visit);
                for_each_column(value, visit);
            }
            if let Some(value) = else_ {
                for_each_column(value, visit);
            }
        }
        Expr::InList { target, values, .. } => {
            for_each_column(target, visit);
            for value in values {
                for_each_column(value, visit);
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            for_each_column(target, visit);
            for_each_column(low, visit);
            for_each_column(high, visit);
        }
        Expr::Literal { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. }
        | Expr::WindowFunctionCall { .. } => {}
    }
}

fn lower_json_array_text_projection(query: &mut TableQuery) {
    if has_other_clauses(query) {
        return;
    }
    let [SelectItem::Expr {
        expr: Expr::FunctionCall { name, args, span },
        alias,
    }] = query.select_items.as_mut_slice()
    else {
        return;
    };
    if !name.eq_ignore_ascii_case("json_array_elements_text") || args.len() != 1 {
        return;
    }
    let column = "json_array_elements_text";
    query.table = JSON_ARRAY_TEXT_TABLE.into();
    query.source = Some(crate::ast::TableSource::Unnest {
        column: column.into(),
        ordinality: None,
        array: Box::new(Expr::FunctionCall {
            name: "__SQL_JSON_ARRAY_TEXT_VALUES".into(),
            args: std::mem::take(args),
            span: *span,
        }),
    });
    let item = SelectItem::Expr {
        expr: Expr::col(FieldRef::column("", column)),
        alias: alias.take(),
    };
    query.columns = select_item_to_projection(&item).into_iter().collect();
    query.select_items[0] = item;
}

fn is_scalar_function(name: &str) -> bool {
    matches!(
        name,
        "GEO_DISTANCE"
            | "GEO_DISTANCE_VINCENTY"
            | "GEO_BEARING"
            | "GEO_MIDPOINT"
            | "HAVERSINE"
            | "VINCENTY"
            | "TIME_BUCKET"
            | "UPPER"
            | "LOWER"
            | "LENGTH"
            | "CHAR_LENGTH"
            | "CHARACTER_LENGTH"
            | "OCTET_LENGTH"
            | "BIT_LENGTH"
            | "SUBSTRING"
            | "SUBSTR"
            | "POSITION"
            | "TRIM"
            | "LTRIM"
            | "RTRIM"
            | "BTRIM"
            | "CONCAT"
            | "CONCAT_WS"
            | "REVERSE"
            | "LEFT"
            | "RIGHT"
            | "QUOTE_LITERAL"
            | "ABS"
            | "ROUND"
            | "COALESCE"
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
            | "SUM_DISTINCT"
            | "APPROX_COUNT_DISTINCT"
            | "APPROX_PERCENTILE"
            | "APPROX_TOP_K"
            | "HLL_STATE"
            | "HLL_MERGE"
            | "HLL_COUNT"
            | "TDIGEST_STATE"
            | "TDIGEST_MERGE"
            | "TDIGEST_QUANTILE"
            | "HISTOGRAM_STATE"
            | "HISTOGRAM_MERGE"
            | "HISTOGRAM_QUANTILE"
            | "HISTOGRAM_MEAN"
            | "HISTOGRAM_COUNT"
            | "MONEY"
            | "MONEY_ASSET"
            | "MONEY_MINOR"
            | "MONEY_SCALE"
            | "VERIFY_PASSWORD"
            | "CAST"
            | "CASE"
    )
}

pub(crate) fn is_aggregate_function(name: &str) -> bool {
    matches!(
        name,
        "COUNT"
            | "AVG"
            | "SUM"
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
            | "SUM_DISTINCT"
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

fn aggregate_token_name(token: &Token) -> Option<&'static str> {
    match token {
        Token::Count => Some("COUNT"),
        Token::Sum => Some("SUM"),
        Token::Avg => Some("AVG"),
        Token::Min => Some("MIN"),
        Token::Max => Some("MAX"),
        Token::First => Some("FIRST"),
        Token::Last => Some("LAST"),
        _ => None,
    }
}

fn scalar_token_name(token: &Token) -> Option<&'static str> {
    match token {
        Token::Left => Some("LEFT"),
        Token::Right => Some("RIGHT"),
        _ => None,
    }
}
use super::Parser;

impl<'a> Parser<'a> {
    /// Parse SELECT ... FROM ... query
    pub fn parse_select_query(&mut self) -> Result<QueryExpr, ParseError> {
        // Recursion guard: nested subqueries (UNION, derived tables,
        // EXISTS) re-enter through this point, so depth here bounds
        // the SELECT-shaped recursion in addition to the expr Pratt
        // climb guarded in `parse_expr_prec`.
        self.enter_depth()?;
        let result = self.parse_select_set_query();
        self.exit_depth();
        result
    }

    pub(super) fn parse_recursive_select_term(&mut self) -> Result<QueryExpr, ParseError> {
        self.enter_depth()?;
        let result = self.parse_select_query_inner(false).and_then(|mut query| {
            self.bind_select_order(&mut query)?;
            Ok(query)
        });
        self.exit_depth();
        result
    }

    fn parse_select_set_query(&mut self) -> Result<QueryExpr, ParseError> {
        let above = self.chained_joins;
        let mut first = self.parse_select_query_inner(true)?;
        if self.select_set_operator().is_none() {
            self.bind_select_order(&mut first)?;
            return Ok(first);
        }
        self.parse_select_set_tail(first, above)
    }

    fn bind_select_order(&self, query: &mut QueryExpr) -> Result<(), ParseError> {
        match query {
            QueryExpr::Table(table) => {
                self.bind_select_order_by(
                    &mut table.order_by,
                    &table.select_items,
                    !table.distinct_on.is_empty(),
                )?;
            }
            QueryExpr::Join(join) if join.group_by.is_empty() => {
                self.bind_select_order_by(&mut join.order_by, &join.return_items, true)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn select_set_operator(&self) -> Option<crate::ast::SqlSetOperator> {
        use crate::ast::SqlSetOperator;
        match self.peek() {
            Token::Union => Some(SqlSetOperator::Union { all: false }),
            Token::Ident(name) if name.eq_ignore_ascii_case("INTERSECT") => {
                Some(SqlSetOperator::Intersect { all: false })
            }
            Token::Ident(name) if name.eq_ignore_ascii_case("EXCEPT") => {
                Some(SqlSetOperator::Except { all: false })
            }
            _ => None,
        }
    }

    /// `above` is the number of chained joins before `first`.
    fn parse_select_set_tail(
        &mut self,
        first: QueryExpr,
        above: usize,
    ) -> Result<QueryExpr, ParseError> {
        use crate::ast::SqlSetOperator;
        // Each operator adds a layer to the tree that the planner walks.
        const MAX_SET_OPERATORS: usize = 64;
        let mut output = TableQuery::new("__subq_set");
        let mut intersect_term = first;
        self.take_set_output_clauses(&mut intersect_term, &mut output)?;
        let mut lower_precedence: Option<(QueryExpr, SqlSetOperator)> = None;
        let mut operators = 0;
        // The operands stand next to each other, so only the longest one counts.
        let mut longest = self.chained_joins;
        while let Some(operator) = self.select_set_operator() {
            if !output.order_by.is_empty()
                || output.limit.is_some()
                || output.limit_param.is_some()
                || output.offset.is_some()
                || output.offset_param.is_some()
            {
                return Err(ParseError::new(
                    "parenthesize a set-operation operand with ORDER BY or pagination",
                    self.position(),
                ));
            }
            operators += 1;
            if operators > MAX_SET_OPERATORS {
                return Err(ParseError::new(
                    "too many SQL set operators",
                    self.position(),
                ));
            }
            self.chained_joins = above;
            self.advance()?;
            let all = self.consume(&Token::All)?;
            if !all {
                self.consume(&Token::Distinct)?;
            }
            let parenthesized = self.consume(&Token::LParen)?;
            let right = if parenthesized {
                let right = self.parse_select_query()?;
                self.expect(Token::RParen)?;
                self.parse_select_output_clauses(&mut output)?;
                right
            } else {
                let mut right = self.parse_select_query_inner(false)?;
                self.take_set_output_clauses(&mut right, &mut output)?;
                right
            };
            if !matches!(right, QueryExpr::Table(_) | QueryExpr::Join(_)) {
                return Err(ParseError::new(
                    "set operations require SELECT operands",
                    self.position(),
                ));
            }
            longest = longest.max(self.chained_joins);
            self.chained_joins = longest + 2 * operators;
            self.check_chained_joins()?;
            if matches!(operator, SqlSetOperator::Intersect { .. }) {
                intersect_term =
                    Self::build_set_query(intersect_term, right, SqlSetOperator::Intersect { all });
            } else {
                if let Some((left, previous)) = lower_precedence.take() {
                    intersect_term = Self::build_set_query(left, intersect_term, previous);
                }
                let operator = match operator {
                    SqlSetOperator::Union { .. } => SqlSetOperator::Union { all },
                    _ => SqlSetOperator::Except { all },
                };
                lower_precedence = Some((intersect_term, operator));
                intersect_term = right;
            }
        }
        let combined = match lower_precedence {
            Some((left, operator)) => Self::build_set_source(left, intersect_term, operator),
            None => {
                let QueryExpr::Table(table) = intersect_term else {
                    unreachable!("INTERSECT builds a table query")
                };
                return Ok(QueryExpr::Table(TableQuery {
                    source: table.source,
                    ..output
                }));
            }
        };
        output.source = Some(combined);
        Ok(QueryExpr::Table(output))
    }

    fn build_set_source(
        left: QueryExpr,
        right: QueryExpr,
        operator: crate::ast::SqlSetOperator,
    ) -> crate::ast::TableSource {
        crate::ast::TableSource::SetOperation {
            left: Box::new(left),
            right: Box::new(right),
            operator,
        }
    }

    fn build_set_query(
        left: QueryExpr,
        right: QueryExpr,
        operator: crate::ast::SqlSetOperator,
    ) -> QueryExpr {
        let mut table = TableQuery::new("__subq_set");
        table.source = Some(Self::build_set_source(left, right, operator));
        QueryExpr::Table(table)
    }

    fn take_set_output_clauses(
        &self,
        query: &mut QueryExpr,
        output: &mut TableQuery,
    ) -> Result<(), ParseError> {
        let (order, limit, limit_param, offset, offset_param) = match query {
            QueryExpr::Table(t) => (
                &mut t.order_by,
                &mut t.limit,
                &mut t.limit_param,
                &mut t.offset,
                &mut t.offset_param,
            ),
            QueryExpr::Join(j) => (
                &mut j.order_by,
                &mut j.limit,
                &mut j.limit_param,
                &mut j.offset,
                &mut j.offset_param,
            ),
            _ => {
                return Err(ParseError::new(
                    "set operations require SELECT operands",
                    self.position(),
                ));
            }
        };
        output.order_by = std::mem::take(order);
        output.limit = limit.take();
        output.limit_param = limit_param.take();
        output.offset = offset.take();
        output.offset_param = offset_param.take();
        Ok(())
    }

    /// Parse the comma-separated argument list of a table-valued function
    /// call. The opening `(` has already been consumed; the caller consumes
    /// the closing `)`. Requires at least one argument and rejects malformed
    /// forms (issue #795).
    ///
    /// Three argument shapes are accepted (issues #796 / #799):
    /// - positional identifiers, e.g. the graph collection `g`;
    /// - named numeric arguments `key => <number>`, e.g. `resolution => 0.5`;
    /// - named subquery arguments `key => (<SELECT …>)`, e.g.
    ///   `nodes => (SELECT id FROM hosts)` (the inline-graph form).
    ///
    /// Positional arguments must precede named arguments; a positional
    /// argument after any named one is a clear error. Returns the positional
    /// identifiers, the named numeric `(key, value)` pairs, and the named
    /// subquery `(key, query)` pairs, each in source order.
    #[allow(clippy::type_complexity)]
    fn parse_table_function_args(
        &mut self,
        name: &str,
    ) -> Result<(Vec<String>, Vec<(String, f64)>, Vec<(String, QueryExpr)>), ParseError> {
        // Zero-argument form `name()` is rejected with a clear message.
        if matches!(self.peek(), Token::RParen) {
            return Err(ParseError::new(
                format!("table function '{name}' requires at least one argument"),
                self.position(),
            ));
        }

        let mut args = Vec::new();
        let mut named_args = Vec::new();
        let mut subquery_args: Vec<(String, QueryExpr)> = Vec::new();
        loop {
            // Each argument starts with an identifier (the positional value or
            // the named-argument key). A handful of named-argument keys lex as
            // reserved keywords (e.g. `max_iterations`); accept those here so
            // the centrality TVFs (issue #797) can name them, mapping the token
            // back to its lowercase identifier spelling.
            let ident = match self.advance()? {
                Token::Ident(arg) | Token::String(arg) => arg,
                Token::MaxIterations => "max_iterations".to_string(),
                other => {
                    return Err(ParseError::expected(
                        vec!["table function argument identifier or string literal"],
                        &other,
                        self.position(),
                    ));
                }
            };

            // `ident => (SELECT …)` is a named subquery argument;
            // `ident => <number>` is a named numeric argument; otherwise it is
            // a bare positional identifier.
            if matches!(self.peek(), Token::FatArrow) {
                self.advance()?; // consume '=>'
                if matches!(self.peek(), Token::LParen) {
                    self.advance()?; // consume '('
                    if !self.check(&Token::Select) {
                        let found = self.peek().clone();
                        return Err(ParseError::expected(
                            vec!["SELECT subquery"],
                            &found,
                            self.position(),
                        ));
                    }
                    let query = self.parse_select_query()?;
                    self.expect(Token::RParen)?;
                    subquery_args.push((ident, query));
                } else {
                    let value = self.parse_float()?;
                    named_args.push((ident, value));
                }
            } else if named_args.is_empty() && subquery_args.is_empty() {
                args.push(ident);
            } else {
                return Err(ParseError::new(
                    format!(
                        "table function '{name}' positional argument '{ident}' cannot follow a named argument"
                    ),
                    self.position(),
                ));
            }

            // A comma continues the list; a `)` ends it (consumed by caller).
            // Anything else is a clear error (e.g. a missing closing paren).
            match self.peek() {
                Token::Comma => {
                    self.advance()?;
                    continue;
                }
                Token::RParen => break,
                _ => {
                    let found = self.peek().clone();
                    return Err(ParseError::expected(
                        vec!["','", "')'"],
                        &found,
                        self.position(),
                    ));
                }
            }
        }
        Ok((args, named_args, subquery_args))
    }

    /// Build the `TableSource` for a table-valued function call from its
    /// parsed argument lists. When `subquery_args` is non-empty the call uses
    /// the inline-graph form (`nodes => / edges =>`); otherwise it is the
    /// graph-collection form (issue #799).
    fn build_table_function_source(
        &self,
        name: String,
        args: Vec<String>,
        named_args: Vec<(String, f64)>,
        subquery_args: Vec<(String, QueryExpr)>,
    ) -> Result<crate::ast::TableSource, ParseError> {
        use crate::ast::TableSource;

        if subquery_args.is_empty() {
            return Ok(TableSource::Function {
                name,
                args,
                named_args,
            });
        }

        // Inline-graph form: exactly one `nodes` and one `edges` subquery, no
        // positional graph-collection argument.
        if !args.is_empty() {
            return Err(ParseError::new(
                format!(
                    "table function '{name}' inline form takes no positional graph argument; pass `nodes => (…), edges => (…)`"
                ),
                self.position(),
            ));
        }

        let mut nodes: Option<QueryExpr> = None;
        let mut edges: Option<QueryExpr> = None;
        for (key, query) in subquery_args {
            if key.eq_ignore_ascii_case("nodes") {
                if nodes.is_some() {
                    return Err(ParseError::new(
                        format!(
                            "table function '{name}' has a duplicate 'nodes' subquery argument"
                        ),
                        self.position(),
                    ));
                }
                nodes = Some(query);
            } else if key.eq_ignore_ascii_case("edges") {
                if edges.is_some() {
                    return Err(ParseError::new(
                        format!(
                            "table function '{name}' has a duplicate 'edges' subquery argument"
                        ),
                        self.position(),
                    ));
                }
                edges = Some(query);
            } else {
                return Err(ParseError::new(
                    format!(
                        "table function '{name}' has no subquery argument '{key}' (expected 'nodes' or 'edges')"
                    ),
                    self.position(),
                ));
            }
        }

        let (Some(nodes), Some(edges)) = (nodes, edges) else {
            return Err(ParseError::new(
                format!(
                    "table function '{name}' inline form requires both `nodes => (…)` and `edges => (…)` subqueries"
                ),
                self.position(),
            ));
        };

        Ok(TableSource::InlineGraphFunction {
            name,
            nodes: Box::new(nodes),
            edges: Box::new(edges),
            named_args,
        })
    }

    fn parse_select_query_inner(&mut self, first: bool) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Select)?;

        // `SELECT DISTINCT <projection>` — the projection-level quantifier
        // (issue #1126). Detected immediately after SELECT, before the
        // projection list, so it never collides with the aggregate-argument
        // form `COUNT(DISTINCT x)`, which is parsed inside the call args.
        let distinct = self.consume(&Token::Distinct)?;
        let mut distinct_on = Vec::new();
        if distinct && self.consume(&Token::On)? {
            self.expect(Token::LParen)?;
            loop {
                distinct_on.push(self.parse_expr()?);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            self.expect(Token::RParen)?;
        }
        if !distinct {
            self.consume(&Token::All)?;
        }

        // Parse column list
        let (select_items, columns) = self.parse_select_items_and_projections(true)?;

        // Parse optional table source. If omitted, default to `ANY` so the query
        // can return mixed entities (table, document, graph, and vector) by default.
        let has_from = self.consume(&Token::From)?;
        // Optional structured FROM source. Currently populated only for
        // table-valued function calls such as `components(g)` (issue #795);
        // plain tables leave this `None` and rely on the legacy `table` slot.
        let mut table_source: Option<crate::ast::TableSource> = None;
        let mut from_subquery: Option<QueryExpr> = None;
        let table = if has_from {
            if self.consume(&Token::Queue)? {
                if !distinct_on.is_empty() {
                    return Err(ParseError::new(
                        "DISTINCT ON is unsupported for queue reads",
                        self.position(),
                    ));
                }
                let queue = self.expect_ident()?;
                let filter = if self.consume(&Token::Where)? {
                    Some(self.parse_filter()?)
                } else {
                    None
                };
                let limit = if self.consume(&Token::Limit)? {
                    Some(self.parse_integer()? as u64)
                } else {
                    None
                };
                return Ok(QueryExpr::QueueSelect(QueueSelectQuery {
                    queue,
                    columns: queue_projection_columns(&columns)?,
                    filter,
                    limit,
                }));
            } else if self.check(&Token::LParen) {
                self.advance()?; // consume '('
                if !self.check(&Token::Select) {
                    return Err(ParseError::new(
                        "subquery in FROM must start with SELECT".to_string(),
                        self.position(),
                    ));
                }
                from_subquery = Some(self.parse_select_query()?);
                self.expect(Token::RParen)?;
                "__subq_pending".to_string()
            } else if self.consume(&Token::Star)? {
                "*".to_string()
            } else if self.consume(&Token::All)? {
                "all".to_string()
            } else if matches!(self.peek(), Token::Components) {
                // `components` lexes as the graph-analytics keyword
                // `Token::Components`, so it never reaches `expect_ident`.
                // In FROM position it is the connected-components
                // table-valued function: `FROM components(g)` (issue #795).
                self.advance()?; // consume COMPONENTS
                let name = "components".to_string();
                self.expect(Token::LParen)?;
                let (args, named_args, subquery_args) = self.parse_table_function_args(&name)?;
                self.expect(Token::RParen)?;
                table_source = Some(self.build_table_function_source(
                    name.clone(),
                    args,
                    named_args,
                    subquery_args,
                )?);
                name
            } else if matches!(self.peek(), Token::ShortestPath) {
                // `shortest_path` lexes as the graph-analytics keyword
                // `Token::ShortestPath`, so it never reaches `expect_ident`.
                // In FROM position it is the shortest-path table-valued
                // function: `FROM shortest_path(g, src => .., dst => ..)`
                // (issue #798). The bare `SHORTEST_PATH ... FROM ... TO ...`
                // graph-command form is dispatched separately at statement
                // start, so the two grammars never collide.
                self.advance()?; // consume SHORTEST_PATH
                let name = "shortest_path".to_string();
                self.expect(Token::LParen)?;
                let (args, named_args, subquery_args) = self.parse_table_function_args(&name)?;
                self.expect(Token::RParen)?;
                table_source = Some(self.build_table_function_source(
                    name.clone(),
                    args,
                    named_args,
                    subquery_args,
                )?);
                name
            } else {
                let name = self.parse_collection_name()?;
                // Table-valued function call: `ident(arg, ...)` (issue #795).
                if self.consume(&Token::LParen)? {
                    if name.eq_ignore_ascii_case("unnest")
                        || name.eq_ignore_ascii_case("pg_catalog.unnest")
                    {
                        let array = self.parse_expr()?;
                        self.expect(Token::RParen)?;
                        let ordinality = if self.check(&Token::With)
                            && matches!(self.peek_next()?, Token::Ident(name)
                                if name.eq_ignore_ascii_case("ORDINALITY"))
                        {
                            self.advance()?;
                            self.advance()?;
                            Some("ordinality".into())
                        } else {
                            None
                        };
                        table_source = Some(crate::ast::TableSource::Unnest {
                            column: "unnest".into(),
                            array: Box::new(array),
                            ordinality,
                        });
                        "__subq_unnest".into()
                    } else {
                        let (args, named_args, subquery_args) =
                            self.parse_table_function_args(&name)?;
                        self.expect(Token::RParen)?;
                        table_source = Some(self.build_table_function_source(
                            name.clone(),
                            args,
                            named_args,
                            subquery_args,
                        )?);
                        name
                    }
                } else {
                    name
                }
            }
        } else {
            "any".to_string()
        };

        // Parse optional alias (only when a FROM clause exists).
        // `AS OF` is a clause — don't gobble the `AS` as an alias
        // marker when the following token is `OF`.
        let mut alias =
            if !has_from || (self.check(&Token::As) && matches!(self.peek_next()?, Token::Of)) {
                None
            } else if self.consume(&Token::As)?
                || (matches!(self.peek(), Token::Ident(_) | Token::QuotedIdent(_))
                    && !self.is_clause_keyword()
                    && !self.is_latest_on()?
                    && !self.unaliased_asof_join()?
                    && !self.is_fetch_clause()?)
            {
                Some(self.expect_ident()?)
            } else {
                None
            };

        if let Some(crate::ast::TableSource::Unnest {
            column, ordinality, ..
        }) = &mut table_source
        {
            if let Some(name) = &alias {
                if self.consume(&Token::LParen)? {
                    *column = self.expect_column_ident()?;
                    if let Some(position) = ordinality {
                        if self.consume(&Token::Comma)? {
                            *position = self.expect_column_ident()?;
                        }
                    }
                    self.expect(Token::RParen)?;
                } else if ordinality.is_none() {
                    *column = name.clone();
                }
            }
            alias.get_or_insert_with(|| "unnest".into());
        }

        let mut query = if let Some(inner) = from_subquery {
            let mut query = TableQuery::from_subquery(inner, alias);
            query.select_items = select_items;
            query.columns = columns;
            query.distinct = distinct;
            query.distinct_on = distinct_on;
            query
        } else {
            TableQuery {
                table,
                source: table_source,
                alias,
                select_items,
                columns,
                where_expr: None,
                filter: None,
                group_by_exprs: Vec::new(),
                group_by: Vec::new(),
                having_expr: None,
                having: None,
                order_by: Vec::new(),
                limit: None,
                limit_param: None,
                offset: None,
                offset_param: None,
                expand: None,
                as_of: None,
                sessionize: None,
                distinct,
                distinct_on,
                grouping_sets: Vec::new(),
            }
        };

        let asof = self.at_asof_join()?;
        if self.is_join_keyword() || asof {
            if !query.distinct_on.is_empty() {
                return Err(ParseError::new(
                    "DISTINCT ON across JOIN inputs is not supported",
                    self.position(),
                ));
            }
            let return_items = std::mem::take(&mut query.select_items);
            let return_ = std::mem::take(&mut query.columns);
            let mut expr = self.parse_join_query(QueryExpr::Table(query))?;
            if let QueryExpr::Join(join) = &mut expr {
                if !join.group_by.is_empty() && distinct {
                    return Err(ParseError::new(
                        "SELECT DISTINCT with GROUP BY on joins is unsupported",
                        self.position(),
                    ));
                }
                join.return_items = return_items;
                join.return_ = return_;
            }
            if asof {
                super::joined_select::project_asof_lookup(&mut expr)
                    .map_err(|message| ParseError::new(message, self.position()))?;
            }
            return self.with_checked_selects(expr);
        }

        // SESSIONIZE BY <ident> GAP <duration> [ORDER BY <ident>]
        // — issue #585 slice 8. Parsed before WHERE/GROUP BY so the
        // optional inner ORDER BY (which the user binds to the
        // operator's timestamp axis) cannot be confused with the
        // SELECT's top-level ORDER BY further down. Both `BY` and
        // `GAP` may be omitted when the source collection's
        // descriptor carries `SESSION_KEY` / `SESSION_GAP` defaults
        // (slice 1) — the executor resolves them at run time and
        // raises `MissingSessionKey` if neither side supplies a
        // value.
        if self.consume(&Token::Sessionize)? {
            query.sessionize = Some(self.parse_sessionize_clause()?);
        }

        // Parse optional clauses
        if !self.check(&Token::Eof) {
            self.parse_table_clauses_inner(&mut query, has_from && first)?;
        }
        if !distinct && !query.distinct_on.is_empty() && self.select_set_operator().is_some() {
            return Err(ParseError::new(
                "Use a subquery for LATEST ON in a set operation",
                self.position(),
            ));
        }
        if !has_from {
            // One level for the statement and one for its `SELECT`. The parts
            // of a `UNION` have to agree, so none of them counts.
            let alone = first && self.select_set_operator().is_none();
            let outermost = alone && self.depth.depth <= 2;
            lower_session_names(&mut query, self.lexer.source(), outermost);
            lower_json_array_text_projection(&mut query);
        }

        Ok(QueryExpr::Table(query))
    }

    fn parse_pagination(
        &mut self,
        clause: &'static str,
    ) -> Result<(Option<u64>, Option<usize>), ParseError> {
        if self.consume(&Token::Null)? {
            Ok((None, None))
        } else if matches!(self.peek(), Token::Dollar | Token::Question) {
            Ok((None, Some(self.parse_param_slot(clause)?)))
        } else {
            Ok((Some(self.parse_row_count()?), None))
        }
    }

    pub(super) fn parse_limit_clause(
        &mut self,
    ) -> Result<Option<(Option<u64>, Option<usize>)>, ParseError> {
        if self.consume(&Token::Limit)? {
            if self.consume(&Token::All)? {
                Ok(Some((None, None)))
            } else {
                self.parse_pagination("LIMIT").map(Some)
            }
        } else if self.is_fetch_clause()? {
            self.parse_fetch_only().map(Some)
        } else {
            Ok(None)
        }
    }

    pub(super) fn is_fetch_clause(&mut self) -> Result<bool, ParseError> {
        if !matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("FETCH")) {
            return Ok(false);
        }
        let next = self.peek_next()?;
        Ok(matches!(next, Token::First)
            || matches!(next, Token::Ident(name) if name.eq_ignore_ascii_case("NEXT")))
    }

    pub(super) fn parse_offset_rows(&mut self) -> Result<(Option<u64>, Option<usize>), ParseError> {
        let offset = self.parse_pagination("OFFSET")?;
        if !self.consume(&Token::Row)? {
            self.consume(&Token::Rows)?;
        }
        Ok(offset)
    }

    fn parse_fetch_only(&mut self) -> Result<(Option<u64>, Option<usize>), ParseError> {
        self.expect_ident_ci("FETCH")?;
        if !self.consume(&Token::First)? {
            self.expect_ident_ci("NEXT")?;
        }
        let count = if matches!(self.peek(), Token::Row | Token::Rows) {
            (Some(1), None)
        } else {
            self.parse_pagination("FETCH")?
        };
        if !self.consume(&Token::Row)? {
            self.expect(Token::Rows)?;
        }
        self.expect_ident_ci("ONLY")?;
        Ok(count)
    }

    fn parse_row_count(&mut self) -> Result<u64, ParseError> {
        let count = match self.peek() {
            Token::String(text) => text.trim().parse::<u64>().ok(),
            Token::Integer(n) => u64::try_from(*n).ok(),
            _ => None,
        }
        .ok_or_else(|| ParseError::new("expected a nonnegative row count", self.position()))?;
        self.advance()?;
        Ok(count)
    }

    fn bind_select_order_by(
        &self,
        clauses: &mut [OrderByClause],
        items: &[SelectItem],
        bind_aliases: bool,
    ) -> Result<(), ParseError> {
        for clause in clauses {
            if let Some(Expr::UnaryOp {
                op: UnaryOp::Neg,
                operand,
                ..
            }) = &clause.expr
            {
                if let Expr::Literal {
                    value: Value::Integer(position),
                    ..
                } = operand.as_ref()
                {
                    return Err(ParseError::new(
                        format!("ORDER BY position -{position} is not in the select list"),
                        self.position(),
                    ));
                }
            }
            let selected = match (&clause.expr, &clause.field) {
                (
                    Some(Expr::Literal {
                        value: Value::Integer(position),
                        ..
                    }),
                    _,
                ) => {
                    let item = usize::try_from(*position)
                        .ok()
                        .and_then(|position| position.checked_sub(1))
                        .and_then(|index| items.get(index));
                    let Some(item) = item else {
                        return Err(ParseError::new(
                            format!("ORDER BY position {position} is not in the select list"),
                            self.position(),
                        ));
                    };
                    if items
                        .iter()
                        .any(|item| matches!(item, SelectItem::Wildcard))
                    {
                        return Err(ParseError::new(
                            "ORDER BY position with SELECT * is unsupported",
                            self.position(),
                        ));
                    }
                    Some(item)
                }
                (None, FieldRef::TableColumn { table, column })
                    if bind_aliases && table.is_empty() =>
                {
                    let mut aliases = items.iter().filter(|item| {
                        matches!(item, SelectItem::Expr { alias: Some(alias), .. } if alias == column)
                    });
                    let selected = aliases.next();
                    if aliases.next().is_some() {
                        return Err(ParseError::new(
                            format!("ORDER BY alias {column} is ambiguous"),
                            self.position(),
                        ));
                    }
                    selected
                }
                _ => None,
            };
            if let Some(SelectItem::Expr { expr, .. }) = selected {
                match expr {
                    Expr::Column { field, .. } => {
                        clause.field = field.clone();
                        clause.expr = None;
                        if let FieldRef::TableColumn { table, column } = field {
                            if table.is_empty()
                                && items.iter().any(|item| {
                                    matches!(
                                        item,
                                        SelectItem::Expr {
                                            expr: Expr::Column { field: other, .. },
                                            alias: Some(alias),
                                        } if alias == column.as_str() && other != field
                                    )
                                })
                            {
                                clause.expr = Some(expr.clone());
                            }
                        }
                    }
                    _ => clause.expr = Some(expr.clone()),
                }
            }
        }
        Ok(())
    }

    fn parse_sessionize_clause(&mut self) -> Result<crate::ast::SessionizeClause, ParseError> {
        use crate::ast::SessionizeClause;

        let mut clause = SessionizeClause::default();

        if self.consume(&Token::By)? {
            clause.actor_col = Some(self.expect_ident()?);
        }
        if self.consume(&Token::Gap)? {
            let value = self.parse_float()?;
            let unit = self.parse_duration_unit()?;
            clause.gap_ms = Some((value * unit) as u64);
        }
        // Optional `ORDER BY <ident>` immediately after GAP. The
        // top-level SELECT ORDER BY parsed by `parse_table_clauses`
        // sees the next ORDER token, so this only consumes the one
        // immediately attached to SESSIONIZE.
        if self.consume(&Token::Order)? {
            self.expect(Token::By)?;
            clause.order_col = Some(self.expect_ident()?);
        }
        Ok(clause)
    }
}

impl<'a> Parser<'a> {
    /// Check if current identifier is a clause keyword
    pub fn is_clause_keyword(&self) -> bool {
        matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("HAVING"))
            || self.select_set_operator().is_some()
            || matches!(
                self.peek(),
                Token::Where
                    | Token::Order
                    | Token::Limit
                    | Token::Offset
                    | Token::Join
                    | Token::Inner
                    | Token::Left
                    | Token::Right
                    | Token::As
                    | Token::Sessionize
            )
    }

    /// Parse projection list (column selections)
    pub fn parse_projection_list(&mut self) -> Result<Vec<Projection>, ParseError> {
        Ok(self.parse_select_items_and_projections(false)?.1)
    }

    pub(crate) fn parse_select_items_and_projections(
        &mut self,
        allow_bare_alias: bool,
    ) -> Result<(Vec<SelectItem>, Vec<Projection>), ParseError> {
        // Handle SELECT *
        if self.consume(&Token::Star)? {
            return Ok((vec![SelectItem::Wildcard], Vec::new())); // Empty legacy vec means all columns
        }

        let mut select_items = Vec::new();
        let mut projections = Vec::new();
        loop {
            let (item, proj) = self.parse_projection(allow_bare_alias)?;
            select_items.push(item);
            projections.push(proj);

            if !self.consume(&Token::Comma)? {
                break;
            }
            if self.check(&Token::From) {
                return Err(ParseError::new(
                    "expected a projection after comma".to_string(),
                    self.position(),
                ));
            }
        }
        Ok((select_items, projections))
    }

    /// Parse a single projection — supports columns, aggregate functions, and scalar functions
    fn parse_projection(
        &mut self,
        allow_bare_alias: bool,
    ) -> Result<(SelectItem, Projection), ParseError> {
        let expr = self.parse_expr()?;
        if contains_nested_aggregate(&expr)
            && !is_plain_aggregate_expr(&expr)
            && !is_computed_array_aggregate(&expr)
            && !matches!(&expr, Expr::FunctionCall { name, args, .. }
                if (name.eq_ignore_ascii_case("LOCF") || name.eq_ignore_ascii_case("INTERPOLATE"))
                    && matches!(args.as_slice(), [arg] if is_plain_aggregate_expr(arg)))
            && conditional_max_condition(&expr).is_none_or(contains_nested_aggregate)
        {
            return Err(ParseError::new(
                "aggregate function is not valid inside another expression".to_string(),
                self.position(),
            ));
        }
        let alias = if self.consume(&Token::As)?
            || (allow_bare_alias
                && matches!(self.peek(), Token::Ident(_) | Token::QuotedIdent(_))
                // An adjacent identifier in 1abc is not a SQL alias.
                && !self.lexer.source()[..self.position().offset as usize]
                    .ends_with(|c: char| c.is_ascii_digit())
                && !self.is_clause_keyword()
                && !matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("FETCH")))
        {
            Some(self.expect_column_ident()?)
        } else {
            None
        };
        let select_item = SelectItem::Expr { expr, alias };
        let projection = select_item_to_projection(&select_item).ok_or_else(|| {
            ParseError::new(
                "projection cannot yet be lowered to legacy runtime representation".to_string(),
                self.position(),
            )
        })?;
        Ok((select_item, projection))
    }
}

pub(super) fn contains_nested_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::FunctionCall { name, args, .. } => {
            is_aggregate_function(&name.to_uppercase())
                || args.iter().any(contains_nested_aggregate)
        }
        // Issue #589 slice 7a: a window function aggregate (e.g.
        // `SUM(x) OVER (...)`) is NOT a plain aggregate from the
        // group-by analyser's point of view — it operates over a
        // partitioned window, not a GROUP BY group. We still recurse
        // into args / partition / order keys so a *nested* aggregate
        // (e.g. `SUM(COUNT(*) OVER ()) OVER (...)`) is caught.
        Expr::WindowFunctionCall { args, window, .. } => {
            args.iter().any(contains_nested_aggregate)
                || window.partition_by.iter().any(contains_nested_aggregate)
                || window
                    .order_by
                    .iter()
                    .any(|o| contains_nested_aggregate(&o.expr))
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            contains_nested_aggregate(lhs) || contains_nested_aggregate(rhs)
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            contains_nested_aggregate(operand)
        }
        Expr::Cast { inner, .. } => contains_nested_aggregate(inner),
        Expr::Case {
            branches, else_, ..
        } => {
            branches.iter().any(|(cond, value)| {
                contains_nested_aggregate(cond) || contains_nested_aggregate(value)
            }) || else_.as_deref().is_some_and(contains_nested_aggregate)
        }
        Expr::InList { target, values, .. } => {
            contains_nested_aggregate(target) || values.iter().any(contains_nested_aggregate)
        }
        Expr::Between {
            target, low, high, ..
        } => {
            contains_nested_aggregate(target)
                || contains_nested_aggregate(low)
                || contains_nested_aggregate(high)
        }
        Expr::Literal { .. }
        | Expr::Column { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. } => false,
    }
}

// A scalar expression may consume ARRAY_AGG results. Aggregate arguments
// themselves still cannot contain another aggregate.
pub fn is_computed_array_aggregate(expr: &Expr) -> bool {
    let is_array_aggregate = |expr: &Expr| {
        matches!(
            expr,
            Expr::FunctionCall { name, .. }
                if name.eq_ignore_ascii_case("ARRAY_AGG")
                    || name.eq_ignore_ascii_case("HLL_STATE")
                    || name.eq_ignore_ascii_case("HLL_MERGE")
                    || name.eq_ignore_ascii_case("TDIGEST_STATE")
                    || name.eq_ignore_ascii_case("TDIGEST_MERGE")
                    || name.eq_ignore_ascii_case("HISTOGRAM_STATE")
                    || name.eq_ignore_ascii_case("HISTOGRAM_MERGE")
        ) && is_plain_aggregate_expr(expr)
    };
    let allowed = |expr: &Expr| {
        is_array_aggregate(expr)
            || is_computed_array_aggregate(expr)
            || !contains_nested_aggregate(expr)
    };
    match expr {
        Expr::FunctionCall { name, args, .. }
            if !is_aggregate_function(&name.to_ascii_uppercase()) =>
        {
            args.iter().all(allowed) && args.iter().any(contains_nested_aggregate)
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            allowed(lhs)
                && allowed(rhs)
                && (contains_nested_aggregate(lhs) || contains_nested_aggregate(rhs))
        }
        Expr::Cast { inner, .. } | Expr::UnaryOp { operand: inner, .. } => {
            is_array_aggregate(inner) || is_computed_array_aggregate(inner)
        }
        _ => false,
    }
}

fn is_plain_aggregate_expr(expr: &Expr) -> bool {
    match expr {
        Expr::FunctionCall { name, args, .. } if is_aggregate_function(&name.to_uppercase()) => {
            !args.iter().any(contains_nested_aggregate)
        }
        _ => false,
    }
}

fn attach_projection_alias(proj: Projection, alias: Option<String>) -> Projection {
    let Some(alias) = alias else { return proj };
    match proj {
        Projection::Field(field, _) => Projection::Field(field, Some(alias)),
        Projection::Expression(filter, _) => Projection::Expression(filter, Some(alias)),
        Projection::Function(name, args) => {
            if name.contains(':') {
                Projection::Function(name, args)
            } else {
                Projection::Function(format!("{name}:{alias}"), args)
            }
        }
        Projection::Column(column) => Projection::Alias(column, alias),
        Projection::Window {
            name, args, window, ..
        } => Projection::Window {
            name,
            args,
            window,
            alias: Some(alias),
        },
        other => other,
    }
}

fn queue_projection_columns(columns: &[Projection]) -> Result<Vec<String>, ParseError> {
    let mut out = Vec::new();
    for column in columns {
        match column {
            Projection::Column(name) => out.push(name.clone()),
            Projection::Alias(name, _) => out.push(name.clone()),
            Projection::Field(FieldRef::TableColumn { table, column }, _) if table.is_empty() => {
                out.push(column.clone());
            }
            Projection::All => return Ok(Vec::new()),
            other => {
                return Err(ParseError::new(
                    format!(
                        "unsupported SELECT FROM QUEUE projection {other:?}; use `SELECT *` or bare column names, or use queue verbs (PUSH, POP, PEEK, LEN, ACK, NACK, …) for queue operations"
                    ),
                    crate::lexer::Position::default(),
                ));
            }
        }
    }
    Ok(out)
}

impl<'a> Parser<'a> {
    /// Parse table query clauses (AS OF, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, OFFSET)
    pub fn parse_table_clauses(&mut self, query: &mut TableQuery) -> Result<(), ParseError> {
        self.parse_table_clauses_inner(query, false)
    }

    fn parse_table_clauses_inner(
        &mut self,
        query: &mut TableQuery,
        allow_latest: bool,
    ) -> Result<(), ParseError> {
        // AS OF clause — time-travel anchor. Must come before WHERE
        // so the executor can bind the snapshot before filter eval.
        if self.check(&Token::As) {
            let next_is_of = matches!(self.peek_next()?, Token::Of);
            if next_is_of {
                self.expect(Token::As)?;
                self.expect(Token::Of)?;
                query.as_of = Some(self.parse_as_of_spec()?);
            }
        }

        // WHERE clause
        if self.consume(&Token::Where)? {
            let previous = std::mem::replace(&mut self.allow_exists, true);
            let filter = self.parse_filter();
            self.allow_exists = previous;
            let filter = filter?;
            query.where_expr = Some(filter_to_expr(&filter));
            query.filter = Some(filter);
            if self.check(&Token::Eof) {
                return Ok(());
            }
        }

        // GROUP BY clause
        if self.consume(&Token::Group)? {
            self.expect(Token::By)?;
            if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("GROUPING"))
                && matches!(self.peek_next()?, Token::Ident(name) if name.eq_ignore_ascii_case("SETS"))
            {
                self.advance()?;
                self.advance()?;
                query.grouping_sets = self.parse_grouping_units()?;
            } else if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("ROLLUP") || name.eq_ignore_ascii_case("CUBE"))
                && matches!(self.peek_next()?, Token::LParen)
            {
                let cube = self.consume_ident_ci("CUBE")?;
                if !cube {
                    self.advance()?;
                }
                let start = self.position().offset;
                let units = self.parse_grouping_units()?;
                let source_bytes = self.position().offset.saturating_sub(start) as usize;
                query.grouping_sets = self.expand_grouping_units(&units, cube, source_bytes)?;
            } else {
                let (group_by_exprs, group_by) = self.parse_group_by_items()?;
                query.group_by_exprs = group_by_exprs;
                query.group_by = group_by;
            }
        }

        // Without GROUP BY, HAVING filters the single implicit group.
        if self.consume_ident_ci("HAVING")? {
            let previous = std::mem::replace(&mut self.allow_exists, true);
            let having = self.parse_filter();
            self.allow_exists = previous;
            let having = having?;
            query.having_expr = Some(filter_to_expr(&having));
            query.having = Some(having);
        }

        let latest = self.is_latest_on()?;
        if latest {
            if !allow_latest {
                return Err(ParseError::new(
                    "LATEST ON requires a SELECT with FROM. Use a subquery in a set operation",
                    self.position(),
                ));
            }
            self.parse_latest_on(query)?;
        }
        self.parse_select_output_clauses(query)?;

        // WITH EXPAND clause
        if self.consume(&Token::With)? && self.consume_ident_ci("EXPAND")? {
            if latest {
                return Err(ParseError::new(
                    "LATEST ON cannot be combined with EXPAND",
                    self.position(),
                ));
            }
            query.expand = Some(self.parse_expand_options()?);
        }

        Ok(())
    }

    fn is_latest_on(&mut self) -> Result<bool, ParseError> {
        Ok(
            matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("latest"))
                && matches!(self.peek_next()?, Token::On),
        )
    }

    fn parse_latest_column(&mut self, query: &TableQuery) -> Result<FieldRef, ParseError> {
        let pos = self.position();
        let Expr::Column { mut field, .. } = self.parse_expr()? else {
            return Err(ParseError::new("LATEST ON requires a column", pos));
        };
        if let FieldRef::TableColumn { table, .. } = &mut field {
            if table.is_empty() {
                table.clone_from(query.alias.as_ref().unwrap_or(&query.table));
            }
        }
        Ok(field)
    }

    fn parse_latest_on(&mut self, query: &mut TableQuery) -> Result<(), ParseError> {
        if query.distinct
            || query.sessionize.is_some()
            || !query.group_by_exprs.is_empty()
            || !query.grouping_sets.is_empty()
            || query.having.is_some()
        {
            return Err(ParseError::new(
                "LATEST ON cannot be combined with DISTINCT, SESSIONIZE, GROUP BY or HAVING",
                self.position(),
            ));
        }
        self.advance()?;
        self.expect(Token::On)?;
        let time = self.parse_latest_column(query)?;
        self.expect(Token::Partition)?;
        self.expect(Token::By)?;
        query.distinct = true;
        loop {
            let field = self.parse_latest_column(query)?;
            let key = Expr::FunctionCall {
                name: "COALESCE".into(),
                args: vec![
                    Expr::Column {
                        field: field.clone(),
                        span: Span::synthetic(),
                    },
                    Expr::Literal {
                        value: Value::Null,
                        span: Span::synthetic(),
                    },
                ],
                span: Span::synthetic(),
            };
            query.distinct_on.push(key.clone());
            query.order_by.push(OrderByClause {
                field,
                expr: Some(key),
                ascending: true,
                nulls_first: false,
            });
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        query.order_by.push(OrderByClause {
            field: time,
            expr: None,
            ascending: false,
            nulls_first: false,
        });
        if self.check(&Token::Order) {
            return Err(ParseError::new(
                "Use an outer SELECT to order the results of LATEST ON",
                self.position(),
            ));
        }
        Ok(())
    }

    fn parse_select_output_clauses(&mut self, query: &mut TableQuery) -> Result<(), ParseError> {
        // ORDER BY clause
        if self.consume(&Token::Order)? {
            self.expect(Token::By)?;
            query.order_by = self.parse_order_by_list()?;
        }

        // PostgreSQL allows OFFSET before or after LIMIT or FETCH.
        let leading_offset = self.consume(&Token::Offset)?;
        if leading_offset {
            (query.offset, query.offset_param) = self.parse_offset_rows()?;
        }
        if let Some(limit) = self.parse_limit_clause()? {
            (query.limit, query.limit_param) = limit;
        }
        if !leading_offset && self.consume(&Token::Offset)? {
            (query.offset, query.offset_param) = self.parse_offset_rows()?;
        }

        Ok(())
    }

    /// Parse an AS OF spec after `AS OF` has already been consumed.
    /// Grammar:
    ///   AS OF COMMIT   '<hex>'
    ///   AS OF BRANCH   '<name>'
    ///   AS OF TAG      '<name>'
    ///   AS OF TIMESTAMP <integer-ms>
    ///   AS OF SNAPSHOT  <xid>
    fn parse_as_of_spec(&mut self) -> Result<crate::ast::AsOfClause, ParseError> {
        use crate::ast::AsOfClause;

        // Keyword — accept both tokenized forms (e.g. Token::Commit
        // if present) and bare identifiers for flexibility.
        let keyword = match self.peek() {
            Token::Ident(s) => {
                let s = s.to_ascii_uppercase();
                self.advance()?;
                s
            }
            Token::Commit => {
                self.advance()?;
                "COMMIT".to_string()
            }
            other => {
                return Err(ParseError::expected(
                    vec!["COMMIT", "BRANCH", "TAG", "TIMESTAMP", "SNAPSHOT"],
                    other,
                    self.position(),
                ));
            }
        };

        match keyword.as_str() {
            "COMMIT" => {
                let value = self.parse_string()?;
                Ok(AsOfClause::Commit(value))
            }
            "BRANCH" => {
                let value = self.parse_string()?;
                Ok(AsOfClause::Branch(value))
            }
            "TAG" => {
                let value = self.parse_string()?;
                Ok(AsOfClause::Tag(value))
            }
            "TIMESTAMP" => {
                let value = self.parse_integer()?;
                Ok(AsOfClause::TimestampMs(value))
            }
            "SNAPSHOT" => {
                let value = self.parse_integer()?;
                if value < 0 {
                    return Err(ParseError::new(
                        "AS OF SNAPSHOT requires non-negative xid".to_string(),
                        self.position(),
                    ));
                }
                Ok(AsOfClause::Snapshot(value as u64))
            }
            other => Err(ParseError::expected(
                vec!["COMMIT", "BRANCH", "TAG", "TIMESTAMP", "SNAPSHOT"],
                &Token::Ident(other.into()),
                self.position(),
            )),
        }
    }

    /// Parse EXPAND options: GRAPH [DEPTH n], CROSS_REFS, ALL
    fn parse_expand_options(&mut self) -> Result<crate::ast::ExpandOptions, ParseError> {
        use crate::ast::ExpandOptions;
        let mut opts = ExpandOptions::default();

        loop {
            if self.consume(&Token::Graph)? || self.consume_ident_ci("GRAPH")? {
                opts.graph = true;
                opts.graph_depth = if self.consume(&Token::Depth)? {
                    self.parse_integer()? as usize
                } else {
                    1
                };
            } else if self.consume_ident_ci("CROSS_REFS")?
                || self.consume_ident_ci("CROSSREFS")?
                || self.consume_ident_ci("REFS")?
            {
                opts.cross_refs = true;
            } else if self.consume(&Token::All)? || self.consume_ident_ci("ALL")? {
                opts.graph = true;
                opts.cross_refs = true;
                opts.graph_depth = 1;
            } else {
                break;
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }

        if !opts.graph && !opts.cross_refs {
            opts.graph = true;
            opts.cross_refs = true;
            opts.graph_depth = 1;
        }

        Ok(opts)
    }

    /// Parse GROUP BY field list
    pub fn parse_group_by_list(&mut self) -> Result<Vec<String>, ParseError> {
        Ok(self.parse_group_by_items()?.1)
    }

    fn parse_grouping_units(&mut self) -> Result<Vec<Vec<Expr>>, ParseError> {
        self.expect(Token::LParen)?;
        let mut units = Vec::new();
        loop {
            let mut expressions = Vec::new();
            if self.consume(&Token::LParen)? {
                if !self.consume(&Token::RParen)? {
                    loop {
                        expressions.push(self.parse_expr()?);
                        if !self.consume(&Token::Comma)? {
                            break;
                        }
                    }
                    self.expect(Token::RParen)?;
                }
            } else {
                expressions.push(self.parse_expr()?);
            }
            units.push(expressions);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        Ok(units)
    }

    fn expand_grouping_units(
        &self,
        units: &[Vec<Expr>],
        cube: bool,
        source_bytes: usize,
    ) -> Result<Vec<Vec<Expr>>, ParseError> {
        // CUBE enumerates every subset, and ROLLUP clones progressively shorter
        // prefixes. Bound the expanded representation before cloning it.
        const MAX_CUBE_UNITS: usize = 12;
        const MAX_EXPANDED_KEYS: usize = 24_576;
        const MAX_EXPANDED_SOURCE_BYTES: usize = 4 * 1024 * 1024;
        if cube && units.len() > MAX_CUBE_UNITS {
            return Err(ParseError::new(
                "CUBE is limited to 12 elements",
                self.position(),
            ));
        }
        let grouping_sets = if cube {
            1 << units.len()
        } else {
            units.len() + 1
        };
        let expanded_keys = if cube {
            let keys: usize = units.iter().map(Vec::len).sum();
            keys.saturating_mul(grouping_sets / 2)
        } else {
            units
                .iter()
                .zip((1..grouping_sets).rev())
                .map(|(unit, copies)| unit.len().saturating_mul(copies))
                .fold(0usize, usize::saturating_add)
        };
        if expanded_keys > MAX_EXPANDED_KEYS
            || source_bytes.saturating_mul(grouping_sets) > MAX_EXPANDED_SOURCE_BYTES
        {
            return Err(ParseError::new(
                "ROLLUP or CUBE expands to too many grouping keys",
                self.position(),
            ));
        }
        let sets = if cube {
            (0..grouping_sets)
                .rev()
                .map(|mask| {
                    units
                        .iter()
                        .enumerate()
                        .filter(|(index, _)| mask & (1 << index) != 0)
                        .flat_map(|(_, unit)| unit.iter().cloned())
                        .collect()
                })
                .collect()
        } else {
            (0..grouping_sets)
                .rev()
                .map(|prefix| units[..prefix].iter().flatten().cloned().collect())
                .collect()
        };
        Ok(sets)
    }

    fn parse_group_by_items(&mut self) -> Result<(Vec<Expr>, Vec<String>), ParseError> {
        let mut exprs = Vec::new();
        let mut fields = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let rendered = render_group_by_expr(&expr).ok_or_else(|| {
                ParseError::new(
                    "GROUP BY expression cannot yet be lowered to legacy runtime representation"
                        .to_string(),
                    self.position(),
                )
            })?;
            exprs.push(expr);
            fields.push(rendered);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        Ok((exprs, fields))
    }

    /// Parse ORDER BY list.
    ///
    /// Fase 1.6 unlock: uses the new `Expr` Pratt parser so
    /// `ORDER BY CAST(age AS INT)`, `ORDER BY a + b * 2`,
    /// `ORDER BY last_seen - created_at` all parse cleanly. If the
    /// parsed expression is a bare `Column`, we store it in the
    /// legacy `field` slot and leave `expr` None so downstream
    /// consumers (planner cost, mode translators) keep using the
    /// fast path. Otherwise we stash the full tree in `expr` and
    /// populate `field` with a synthetic marker that runtime code
    /// never touches.
    pub fn parse_order_by_list(&mut self) -> Result<Vec<OrderByClause>, ParseError> {
        use crate::ast::Expr as AstExpr;
        let mut clauses = Vec::new();
        loop {
            let parsed = self.parse_expr()?;
            let (field, expr_slot) = match parsed {
                AstExpr::Column { field, .. } => (field, None),
                other => (
                    // Synthetic placeholder so legacy pattern-matches
                    // on `OrderByClause.field` still destructure.
                    // Runtime comparators check `expr` first when set,
                    // so the sentinel never gets resolved against a
                    // real record.
                    FieldRef::TableColumn {
                        table: String::new(),
                        column: String::new(),
                    },
                    Some(other),
                ),
            };

            let ascending = if self.consume(&Token::Desc)? {
                false
            } else {
                self.consume(&Token::Asc)?;
                true
            };

            let nulls_first = if self.consume(&Token::Nulls)? {
                if self.consume(&Token::First)? {
                    true
                } else {
                    self.expect(Token::Last)?;
                    false
                }
            } else {
                !ascending // Default: nulls last for ASC, first for DESC
            };

            clauses.push(OrderByClause {
                field,
                expr: expr_slot,
                ascending,
                nulls_first,
            });

            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        Ok(clauses)
    }

    fn parse_function_literal_arg(&mut self) -> Result<String, ParseError> {
        let negative = self.consume(&Token::Dash)?;
        let mut literal = match self.advance()? {
            Token::Integer(n) => {
                if negative {
                    format!("-{n}")
                } else {
                    n.to_string()
                }
            }
            Token::Float(n) => {
                let value = if negative { -n } else { n };
                if value.fract().abs() < f64::EPSILON {
                    format!("{}", value as i64)
                } else {
                    value.to_string()
                }
            }
            other => {
                return Err(ParseError::new(
                    // F-05: `other` is a `Token` whose Display arms emit raw
                    // user bytes for `Ident` / `String` / `JsonLiteral`.
                    // Render via `{:?}` so CR/LF/NUL/quotes are escaped
                    // before the message reaches downstream serialization
                    // sinks.
                    format!("expected number, got {:?}", other),
                    self.position(),
                ));
            }
        };

        if let Token::Ident(unit) = self.peek().clone() {
            if is_duration_unit(&unit) {
                self.advance()?;
                literal.push_str(&unit.to_ascii_lowercase());
            }
        }

        Ok(literal)
    }
}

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

fn render_group_by_expr(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column { field, .. } => match field {
            FieldRef::TableColumn { table, column } if table.is_empty() => Some(column.clone()),
            FieldRef::TableColumn { table, column } => Some(format!("{table}.{column}")),
            other => Some(format!("{other:?}")),
        },
        Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("TIME_BUCKET") => {
            let rendered = args
                .iter()
                .map(render_group_by_expr)
                .collect::<Option<Vec<_>>>()?;
            Some(format!("TIME_BUCKET({})", rendered.join(",")))
        }
        Expr::Literal { value, .. } => Some(match value {
            Value::Null => String::new(),
            Value::Text(text) => text.to_string(),
            other => other.to_string(),
        }),
        _ => expr_to_projection(expr).map(|projection| match projection {
            Projection::Field(FieldRef::TableColumn { table, column }, _) if table.is_empty() => {
                column
            }
            Projection::Field(FieldRef::TableColumn { table, column }, _) => {
                format!("{table}.{column}")
            }
            Projection::Function(name, args) => {
                let rendered = args
                    .iter()
                    .map(render_group_by_function_arg)
                    .collect::<Option<Vec<_>>>()
                    .unwrap_or_default();
                format!(
                    "{}({})",
                    name.split(':').next().unwrap_or(&name),
                    rendered.join(",")
                )
            }
            Projection::Column(column) | Projection::Alias(column, _) => column,
            Projection::All => "*".to_string(),
            Projection::Expression(_, _) => "expr".to_string(),
            Projection::Field(other, _) => format!("{other:?}"),
            Projection::Window { name, .. } => name,
        }),
    }
}

fn render_group_by_function_arg(arg: &Projection) -> Option<String> {
    match arg {
        Projection::Column(col) => Some(
            crate::projection_literal::literal_text(col)
                .map(str::to_string)
                .unwrap_or_else(|| col.clone()),
        ),
        Projection::All => Some("*".to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{AsOfClause, BinOp, CompareOp, ExpandOptions, TableSource};

    fn parse_table(sql: &str) -> TableQuery {
        let parsed = crate::parser::parse(sql).unwrap().query;
        let QueryExpr::Table(table) = parsed else {
            panic!("expected table query");
        };
        table
    }

    #[test]
    fn latest_on_partitions_source_columns_before_pagination() {
        let q = parse_table("SELECT value AS \"metric\" FROM ts t WHERE value > 0 LATEST ON timestamp PARTITION BY metric, tags.host LIMIT 4 OFFSET 1");
        assert!(q.distinct && q.filter.is_some());
        assert_eq!(q.distinct_on.len(), 2);
        assert_eq!(q.order_by.len(), 3);
        assert_eq!(q.order_by[0].field, FieldRef::column("t", "metric"));
        assert_eq!(q.order_by[1].field, FieldRef::column("tags", "host"));
        assert_eq!(q.order_by[2].field, FieldRef::column("t", "timestamp"));
        assert!(!q.order_by[2].ascending && !q.order_by[2].nulls_first);
        assert_eq!((q.limit, q.offset), (Some(4), Some(1)));
        assert_eq!(
            parse_table("SELECT latest.value FROM ts latest")
                .alias
                .as_deref(),
            Some("latest")
        );
        for sql in [
            "SELECT * FROM ts LATEST ON timestamp",
            "SELECT * FROM ts LATEST ON timestamp PARTITION BY",
            "SELECT * FROM ts LATEST ON timestamp PARTITION BY 1",
            "SELECT * FROM ts LATEST ON timestamp PARTITION BY metric ORDER BY value",
            "SELECT DISTINCT value FROM ts LATEST ON timestamp PARTITION BY metric",
            "SELECT metric FROM ts GROUP BY metric LATEST ON timestamp PARTITION BY metric",
            "SELECT 1 LATEST ON timestamp PARTITION BY metric",
            "SELECT value FROM a UNION ALL SELECT value FROM b LATEST ON timestamp PARTITION BY metric",
            "SELECT value FROM a LATEST ON timestamp PARTITION BY metric UNION ALL SELECT value FROM b",
        ] {
            assert!(crate::parser::parse(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn session_names_are_functions_only_without_a_source() {
        let reads_a_field = |sql: &str| {
            let mut found = false;
            for item in &mut parse_table(sql).select_items {
                if let SelectItem::Expr { expr, .. } = item {
                    for_each_column(expr, &mut |_| found = true);
                }
            }
            found
        };
        for sql in [
            "SELECT CURRENT_USER",
            "SELECT current_role AS r",
            "SELECT SESSION_USER, CURRENT_TENANT",
            "SELECT UPPER(CURRENT_USER) || '!' LIMIT 1",
            "SELECT CASE WHEN CURRENT_TENANT IS NULL THEN 1 ELSE 2 END",
            "SELECT USER",
            "SELECT user, CURRENT_ROLE",
        ] {
            assert!(!reads_a_field(sql), "{sql}");
        }
        for sql in [
            "SELECT CURRENT_USER FROM t",
            "SELECT user FROM t",
            "SELECT user FROM any",
            "SELECT \"current_user\"",
            "SELECT \"user\"",
            "SELECT t.current_user",
            "SELECT user, name",
            "SELECT user WHERE passport = 'x'",
            "SELECT user LIMIT 10",
            "SELECT COUNT(user)",
        ] {
            assert!(reads_a_field(sql), "{sql}");
        }
        // A subquery and the parts of a `UNION` keep the field.
        for sql in [
            "SELECT * FROM (SELECT user) AS s",
            "SELECT user UNION ALL SELECT user",
            "SELECT user EXCEPT SELECT user INTERSECT SELECT user",
        ] {
            let parsed = format!("{:?}", crate::parser::parse(sql).expect(sql).query);
            assert!(!parsed.contains("CURRENT_USER"), "{sql}: {parsed}");
        }

        let table = parse_table("SELECT user");
        let [SelectItem::Expr { expr, alias }] = table.select_items.as_slice() else {
            panic!("one expression");
        };
        assert_eq!(alias.as_deref(), Some("user"));
        assert!(matches!(expr, Expr::FunctionCall { name, .. } if name == "CURRENT_USER"));
        assert_eq!(
            table.columns,
            [select_item_to_projection(&table.select_items[0]).expect("projection")]
        );
    }

    fn col(name: &str) -> Expr {
        Expr::Column {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: name.to_string(),
            },
            span: Span::synthetic(),
        }
    }

    #[test]
    fn helper_function_catalogs_cover_all_names() {
        for name in [
            "GEO_DISTANCE",
            "GEO_DISTANCE_VINCENTY",
            "GEO_BEARING",
            "GEO_MIDPOINT",
            "HAVERSINE",
            "VINCENTY",
            "TIME_BUCKET",
            "UPPER",
            "LOWER",
            "LENGTH",
            "CHAR_LENGTH",
            "CHARACTER_LENGTH",
            "OCTET_LENGTH",
            "BIT_LENGTH",
            "SUBSTRING",
            "SUBSTR",
            "POSITION",
            "TRIM",
            "LTRIM",
            "RTRIM",
            "BTRIM",
            "CONCAT",
            "CONCAT_WS",
            "REVERSE",
            "LEFT",
            "RIGHT",
            "QUOTE_LITERAL",
            "ABS",
            "ROUND",
            "COALESCE",
            "STDDEV",
            "VARIANCE",
            "MEDIAN",
            "PERCENTILE",
            "GROUP_CONCAT",
            "STRING_AGG",
            "FIRST",
            "LAST",
            "ARRAY_AGG",
            "COUNT_DISTINCT",
            "HISTOGRAM_STATE",
            "HISTOGRAM_MERGE",
            "HISTOGRAM_QUANTILE",
            "HISTOGRAM_MEAN",
            "HISTOGRAM_COUNT",
            "MONEY",
            "MONEY_ASSET",
            "MONEY_MINOR",
            "MONEY_SCALE",
            "VERIFY_PASSWORD",
            "CAST",
            "CASE",
        ] {
            assert!(is_scalar_function(name), "{name}");
        }
        assert!(!is_scalar_function("NOT_A_FUNCTION"));

        for name in [
            "COUNT",
            "AVG",
            "SUM",
            "MIN",
            "MAX",
            "STDDEV",
            "VARIANCE",
            "MEDIAN",
            "PERCENTILE",
            "GROUP_CONCAT",
            "STRING_AGG",
            "FIRST",
            "LAST",
            "ARRAY_AGG",
            "COUNT_DISTINCT",
            "HISTOGRAM_STATE",
            "HISTOGRAM_MERGE",
        ] {
            assert!(is_aggregate_function(name), "{name}");
        }
        assert!(!is_aggregate_function("LOWER"));

        assert_eq!(aggregate_token_name(&Token::Count), Some("COUNT"));
        assert_eq!(aggregate_token_name(&Token::Sum), Some("SUM"));
        assert_eq!(aggregate_token_name(&Token::Avg), Some("AVG"));
        assert_eq!(aggregate_token_name(&Token::Min), Some("MIN"));
        assert_eq!(aggregate_token_name(&Token::Max), Some("MAX"));
        assert_eq!(aggregate_token_name(&Token::First), Some("FIRST"));
        assert_eq!(aggregate_token_name(&Token::Last), Some("LAST"));
        assert_eq!(aggregate_token_name(&Token::Ident("COUNT".into())), None);

        assert_eq!(scalar_token_name(&Token::Left), Some("LEFT"));
        assert_eq!(scalar_token_name(&Token::Right), Some("RIGHT"));
        assert_eq!(scalar_token_name(&Token::Ident("LEFT".into())), None);

        for unit in [
            "ms",
            "msec",
            "millisecond",
            "milliseconds",
            "s",
            "sec",
            "secs",
            "second",
            "seconds",
            "m",
            "min",
            "mins",
            "minute",
            "minutes",
            "h",
            "hr",
            "hrs",
            "hour",
            "hours",
            "d",
            "day",
            "days",
        ] {
            assert!(is_duration_unit(unit), "{unit}");
        }
        assert!(!is_duration_unit("fortnight"));
    }

    #[test]
    fn projection_and_group_render_helpers_cover_aliases_and_exprs() {
        let field = FieldRef::TableColumn {
            table: String::new(),
            column: "name".into(),
        };
        let filter = Filter::Compare {
            field: field.clone(),
            op: CompareOp::Eq,
            value: Value::text("alice"),
        };

        assert_eq!(
            attach_projection_alias(Projection::Field(field.clone(), None), Some("n".into())),
            Projection::Field(field.clone(), Some("n".into()))
        );
        assert_eq!(
            attach_projection_alias(
                Projection::Expression(Box::new(filter.clone()), None),
                Some("ok".into())
            ),
            Projection::Expression(Box::new(filter), Some("ok".into()))
        );
        assert_eq!(
            attach_projection_alias(
                Projection::Function("LOWER".into(), vec![]),
                Some("l".into())
            ),
            Projection::Function("LOWER:l".into(), vec![])
        );
        assert_eq!(
            attach_projection_alias(
                Projection::Function("LOWER:l".into(), vec![]),
                Some("ignored".into())
            ),
            Projection::Function("LOWER:l".into(), vec![])
        );
        assert_eq!(
            attach_projection_alias(Projection::Column("name".into()), Some("n".into())),
            Projection::Alias("name".into(), "n".into())
        );
        assert_eq!(
            attach_projection_alias(Projection::All, Some("ignored".into())),
            Projection::All
        );

        assert_eq!(render_group_by_expr(&col("dept")).as_deref(), Some("dept"));
        assert_eq!(
            render_group_by_expr(&Expr::Column {
                field: FieldRef::TableColumn {
                    table: "employees".into(),
                    column: "dept".into()
                },
                span: Span::synthetic()
            })
            .as_deref(),
            Some("employees.dept")
        );
        assert_eq!(
            render_group_by_expr(&Expr::Column {
                field: FieldRef::NodeId { alias: "n".into() },
                span: Span::synthetic()
            }),
            Some("NodeId { alias: \"n\" }".into())
        );
        assert_eq!(
            render_group_by_expr(&Expr::Literal {
                value: Value::Null,
                span: Span::synthetic()
            })
            .as_deref(),
            Some("")
        );
        assert_eq!(
            render_group_by_expr(&Expr::Literal {
                value: Value::text("5m"),
                span: Span::synthetic()
            })
            .as_deref(),
            Some("5m")
        );
        assert_eq!(
            render_group_by_expr(&Expr::Literal {
                value: Value::Integer(7),
                span: Span::synthetic()
            })
            .as_deref(),
            Some("7")
        );
        assert_eq!(
            render_group_by_expr(&Expr::FunctionCall {
                name: "TIME_BUCKET".into(),
                args: vec![
                    col("ts"),
                    Expr::Literal {
                        value: Value::text("5m"),
                        span: Span::synthetic()
                    }
                ],
                span: Span::synthetic()
            })
            .as_deref(),
            Some("TIME_BUCKET(ts,5m)")
        );
        assert_eq!(
            render_group_by_expr(&Expr::FunctionCall {
                name: "LOWER".into(),
                args: vec![col("dept")],
                span: Span::synthetic()
            })
            .as_deref(),
            Some("LOWER()")
        );

        assert_eq!(
            render_group_by_function_arg(&Projection::Column("LIT:5m".into())),
            Some("5m".into())
        );
        assert_eq!(
            render_group_by_function_arg(&Projection::Column("dept".into())),
            Some("dept".into())
        );
        assert_eq!(
            render_group_by_function_arg(&Projection::All),
            Some("*".into())
        );
        assert_eq!(
            render_group_by_function_arg(&Projection::Function("LOWER".into(), vec![])),
            None
        );
    }

    #[test]
    fn expression_aggregate_detection_branches() {
        let count = Expr::FunctionCall {
            name: "COUNT".into(),
            args: vec![col("id")],
            span: Span::synthetic(),
        };
        assert!(contains_nested_aggregate(&count));
        assert!(is_plain_aggregate_expr(&count));

        let nested = Expr::FunctionCall {
            name: "SUM".into(),
            args: vec![count.clone()],
            span: Span::synthetic(),
        };
        assert!(contains_nested_aggregate(&nested));
        assert!(!is_plain_aggregate_expr(&nested));

        let binary = Expr::BinaryOp {
            op: BinOp::Add,
            lhs: Box::new(col("a")),
            rhs: Box::new(count.clone()),
            span: Span::synthetic(),
        };
        assert!(contains_nested_aggregate(&binary));

        let unary = Expr::UnaryOp {
            op: UnaryOp::Not,
            operand: Box::new(count.clone()),
            span: Span::synthetic(),
        };
        assert!(contains_nested_aggregate(&unary));

        let cast = Expr::Cast {
            inner: Box::new(count.clone()),
            target: reddb_types::types::DataType::Integer,
            span: Span::synthetic(),
        };
        assert!(contains_nested_aggregate(&cast));

        let case = Expr::Case {
            branches: vec![(col("flag"), count.clone())],
            else_: Some(Box::new(col("fallback"))),
            span: Span::synthetic(),
        };
        assert!(contains_nested_aggregate(&case));

        let in_list = Expr::InList {
            target: Box::new(col("id")),
            values: vec![count.clone()],
            negated: false,
            span: Span::synthetic(),
        };
        assert!(contains_nested_aggregate(&in_list));

        let between = Expr::Between {
            target: Box::new(col("id")),
            low: Box::new(col("low")),
            high: Box::new(count),
            negated: false,
            span: Span::synthetic(),
        };
        assert!(contains_nested_aggregate(&between));
        assert!(!contains_nested_aggregate(&Expr::Parameter {
            index: 1,
            span: Span::synthetic()
        }));

        assert!(crate::parser::parse("SELECT SUM(COUNT(id)) FROM t").is_err());
    }

    #[test]
    fn positional_order_by_does_not_rebind_the_source_as_another_alias() {
        for from in ["d", "d AS doc"] {
            let query = parse_table(&format!(
                "SELECT x AS output_key, y AS x, info.n FROM {from} ORDER BY 1 DESC, 2, x LIMIT 1"
            ));
            let fields: Vec<_> = query
                .order_by
                .iter()
                .map(|order| {
                    let FieldRef::TableColumn { table, column } = &order.field else {
                        panic!("expected table field");
                    };
                    (table.as_str(), column.as_str())
                })
                .collect();
            assert_eq!(fields, [("", "x"), ("", "y"), ("", "x")]);
            assert!(matches!(&query.order_by[0].expr,
                Some(Expr::Column { field, .. }) if field == &query.order_by[0].field));
            assert!(query.order_by[2].expr.is_none());
            assert!(!query.order_by[0].ascending);
        }
    }

    #[test]
    fn table_clause_parsing_covers_as_of_order_offset_and_expand() {
        let table = parse_table(
            "SELECT name FROM users AS OF COMMIT 'abc123' \
             WHERE deleted_at IS NULL \
             ORDER BY LOWER(name) ASC NULLS FIRST, created_at DESC NULLS LAST \
             LIMIT 10 OFFSET 5 WITH EXPAND GRAPH DEPTH 3, CROSS_REFS",
        );
        assert!(matches!(table.as_of, Some(AsOfClause::Commit(ref v)) if v == "abc123"));
        assert!(table.filter.is_some());
        assert_eq!(table.order_by.len(), 2);
        assert!(table.order_by[0].expr.is_some());
        assert!(table.order_by[0].ascending);
        assert!(table.order_by[0].nulls_first);
        assert!(!table.order_by[1].ascending);
        assert!(!table.order_by[1].nulls_first);
        assert_eq!(table.limit, Some(10));
        assert_eq!(table.offset, Some(5));
        assert!(matches!(
            table.expand,
            Some(ExpandOptions {
                graph: true,
                graph_depth: 3,
                cross_refs: true,
                ..
            })
        ));

        let table = parse_table("SELECT * FROM users AS OF BRANCH 'main'");
        assert!(matches!(table.as_of, Some(AsOfClause::Branch(ref v)) if v == "main"));

        let table = parse_table("SELECT * FROM users AS OF TAG 'v1'");
        assert!(matches!(table.as_of, Some(AsOfClause::Tag(ref v)) if v == "v1"));

        let table = parse_table("SELECT * FROM users AS OF TIMESTAMP 1710000000000");
        assert!(matches!(
            table.as_of,
            Some(AsOfClause::TimestampMs(1_710_000_000_000))
        ));

        let table = parse_table("SELECT * FROM users AS OF SNAPSHOT 42");
        assert!(matches!(table.as_of, Some(AsOfClause::Snapshot(42))));

        let table = parse_table("SELECT * FROM users WITH EXPAND");
        assert!(matches!(
            table.expand,
            Some(ExpandOptions {
                graph: true,
                graph_depth: 1,
                cross_refs: true,
                ..
            })
        ));

        assert!(crate::parser::parse("SELECT * FROM users AS OF SNAPSHOT -1").is_err());
        assert!(crate::parser::parse("SELECT * FROM users AS OF UNKNOWN 'x'").is_err());
    }

    #[test]
    fn select_items_accept_bare_aliases_without_consuming_clauses() {
        let table = parse_table(
            r#"SELECT 'IN' record_class, name "Record Name", LOWER(name) normalized FROM records"#,
        );
        let names = ["record_class", "Record Name", "normalized"];
        for (item, name) in table.select_items.iter().zip(names) {
            assert!(matches!(item, SelectItem::Expr { alias: Some(alias), .. } if alias == name));
        }
        assert_eq!(table.select_items.len(), 3);
        assert_eq!(table.table, "records");

        let source_free = parse_table(r#"SELECT 'IN' "fetch""#);
        assert!(matches!(
            source_free.select_items.as_slice(),
            [SelectItem::Expr { alias: Some(alias), .. }] if alias == "fetch"
        ));
        let paginated = parse_table("SELECT 1 FETCH FIRST 1 ROW ONLY");
        assert_eq!(paginated.limit, Some(1));
        assert!(matches!(
            paginated.select_items.as_slice(),
            [SelectItem::Expr { alias: None, .. }]
        ));
        assert!(crate::parser::parse("SELECT 'IN' fetch").is_err());
        let grouped = parse_table("SELECT COUNT(*) HAVING COUNT(*) > 0");
        assert!(grouped.having_expr.is_some());
    }

    #[test]
    fn select_set_operations_precedence_and_output_order() {
        use crate::ast::{SqlSetOperator, TableSource};
        let query = parse_table("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 ORDER BY 1");
        assert_eq!(query.order_by.len(), 1);
        let Some(TableSource::SetOperation {
            operator, right, ..
        }) = query.source
        else {
            panic!("expected SQL set operation");
        };
        assert_eq!(operator, SqlSetOperator::Union { all: false });
        let QueryExpr::Table(right) = right.as_ref() else {
            panic!("expected the right SELECT operand");
        };
        assert!(matches!(
            right.source,
            Some(TableSource::SetOperation {
                operator: SqlSetOperator::Intersect { all: false },
                ..
            })
        ));
        assert!(right.order_by.is_empty());
        assert!(crate::parser::parse("SELECT 1 ORDER BY 1 UNION SELECT 2").is_err());
    }

    #[test]
    fn rollup_and_cube_preserve_grouping_units_and_bound_expansion() {
        let rollup = parse_table("SELECT a, b, c FROM t GROUP BY ROLLUP ((a,b), c)");
        assert_eq!(
            rollup
                .grouping_sets
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            [3, 2, 0],
        );
        let cube = parse_table("SELECT a, b, c FROM t GROUP BY CUBE ((a,b), c)");
        assert_eq!(
            cube.grouping_sets.iter().map(Vec::len).collect::<Vec<_>>(),
            [3, 1, 2, 0],
        );
        let oversized = "SELECT a FROM t GROUP BY CUBE (a,b,c,d,e,f,g,h,i,j,k,l,m)";
        assert!(crate::parser::parse(oversized).is_err());
        let long_dimension = format!(
            "SELECT a FROM t GROUP BY CUBE ('{}',b,c,d,e,f,g,h,i,j,k,l)",
            "x".repeat(1024)
        );
        assert!(crate::parser::parse(&long_dimension).is_err());
    }

    #[test]
    fn direct_parser_helpers_cover_projection_group_order_and_literals() {
        let mut parser = Parser::new("name, LOWER(email) AS email_l").unwrap();
        let projections = parser.parse_projection_list().unwrap();
        assert_eq!(projections.len(), 2);

        let mut parser = Parser::new("dept, TIME_BUCKET(5 m)").unwrap();
        let group_by = parser.parse_group_by_list().unwrap();
        assert_eq!(group_by, vec!["dept", "TIME_BUCKET(5m)"]);

        let mut parser = Parser::new("LOWER(name) DESC, created_at").unwrap();
        let order_by = parser.parse_order_by_list().unwrap();
        assert_eq!(order_by.len(), 2);
        assert!(order_by[0].expr.is_some());
        assert!(!order_by[0].ascending);
        assert!(order_by[0].nulls_first);
        assert!(order_by[1].ascending);
        assert!(!order_by[1].nulls_first);

        let mut parser = Parser::new("-5 ms").unwrap();
        assert_eq!(parser.parse_function_literal_arg().unwrap(), "-5ms");
        let mut parser = Parser::new("2.0 H").unwrap();
        assert_eq!(parser.parse_function_literal_arg().unwrap(), "2h");
        let mut parser = Parser::new("bad").unwrap();
        assert!(parser.parse_function_literal_arg().is_err());
    }

    #[test]
    fn from_subquery_source_is_preserved() {
        let parsed = crate::parser::parse("FROM (SELECT id FROM users) AS u RETURN u.id")
            .unwrap()
            .query;
        let QueryExpr::Table(table) = parsed else {
            panic!("expected table query");
        };
        assert_eq!(table.table, "__subq_u");
        assert_eq!(table.alias.as_deref(), Some("u"));
        assert!(matches!(table.source, Some(TableSource::Subquery(_))));
        assert_eq!(table.select_items.len(), 1);

        let parsed = crate::parser::parse("SELECT id FROM (SELECT id FROM users) AS u")
            .unwrap()
            .query;
        let QueryExpr::Table(table) = parsed else {
            panic!("expected table query");
        };
        assert_eq!(table.table, "__subq_u");
        assert_eq!(table.alias.as_deref(), Some("u"));
        assert!(matches!(table.source, Some(TableSource::Subquery(_))));
        assert_eq!(table.select_items.len(), 1);

        assert!(crate::parser::parse("FROM (MATCH (n) RETURN n) AS g").is_err());
        assert!(crate::parser::parse("SELECT * FROM (MATCH (n) RETURN n) AS g").is_err());
    }

    // ── Table-valued function arguments (issues #795 / #796) ──

    #[test]
    fn louvain_tvf_parses_positional_and_named_args() {
        // Bare positional form: louvain(<graph>).
        let table = parse_table("SELECT * FROM louvain(g)");
        match table.source {
            Some(TableSource::Function {
                ref name,
                ref args,
                ref named_args,
            }) => {
                assert_eq!(name, "louvain");
                assert_eq!(args, &vec!["g".to_string()]);
                assert!(named_args.is_empty());
            }
            other => panic!("expected louvain TVF source, got {other:?}"),
        }

        // Named-argument form: louvain(<graph>, resolution => <f64>).
        let table = parse_table("SELECT * FROM louvain(g, resolution => 0.5)");
        match table.source {
            Some(TableSource::Function {
                ref name,
                ref args,
                ref named_args,
            }) => {
                assert_eq!(name, "louvain");
                assert_eq!(args, &vec!["g".to_string()]);
                assert_eq!(named_args.len(), 1);
                assert_eq!(named_args[0].0, "resolution");
                assert!((named_args[0].1 - 0.5).abs() < f64::EPSILON);
            }
            other => panic!("expected louvain TVF source, got {other:?}"),
        }

        // Integer resolution is accepted and coerced to f64.
        let table = parse_table("SELECT * FROM louvain(g, resolution => 2)");
        match table.source {
            Some(TableSource::Function { ref named_args, .. }) => {
                assert!((named_args[0].1 - 2.0).abs() < f64::EPSILON);
            }
            other => panic!("expected louvain TVF source, got {other:?}"),
        }
    }

    // ── Inline graph TVF: `nodes => / edges =>` subqueries (issue #799) ──

    #[test]
    fn tvf_inline_form_parses_nodes_and_edges_subqueries() {
        // The inline form must produce a structurally distinct AST node
        // (InlineGraphFunction) from the graph-collection Function form.
        let table = parse_table(
            "SELECT * FROM components(nodes => (SELECT id FROM hosts), edges => (SELECT src, dst FROM links))",
        );
        match table.source {
            Some(TableSource::InlineGraphFunction {
                ref name,
                ref nodes,
                ref edges,
                ref named_args,
            }) => {
                assert_eq!(name, "components");
                assert!(named_args.is_empty());
                assert!(matches!(**nodes, QueryExpr::Table(_)));
                assert!(matches!(**edges, QueryExpr::Table(_)));
            }
            other => panic!("expected inline graph TVF source, got {other:?}"),
        }
    }

    #[test]
    fn tvf_inline_form_carries_numeric_named_args() {
        // `resolution => <f64>` coexists with the inline subqueries.
        let table = parse_table(
            "SELECT * FROM louvain(nodes => (SELECT id FROM n), edges => (SELECT a, b FROM e), resolution => 0.5)",
        );
        match table.source {
            Some(TableSource::InlineGraphFunction {
                ref name,
                ref named_args,
                ..
            }) => {
                assert_eq!(name, "louvain");
                assert_eq!(named_args.len(), 1);
                assert_eq!(named_args[0].0, "resolution");
                assert!((named_args[0].1 - 0.5).abs() < f64::EPSILON);
            }
            other => panic!("expected inline graph TVF source, got {other:?}"),
        }
    }

    #[test]
    fn tvf_inline_form_rejects_malformed_shapes() {
        // A positional graph argument cannot mix with inline subqueries.
        assert!(crate::parser::parse(
            "SELECT * FROM components(g, nodes => (SELECT id FROM n), edges => (SELECT a, b FROM e))"
        )
        .is_err());
        // The inline form requires both `nodes` and `edges`.
        assert!(
            crate::parser::parse("SELECT * FROM components(nodes => (SELECT id FROM n))").is_err()
        );
        assert!(
            crate::parser::parse("SELECT * FROM components(edges => (SELECT a, b FROM e))")
                .is_err()
        );
        // An unknown subquery key is rejected.
        assert!(crate::parser::parse(
            "SELECT * FROM components(nodes => (SELECT id FROM n), verts => (SELECT a, b FROM e))"
        )
        .is_err());
        // A `=>` followed by a non-SELECT parenthesised group is rejected.
        assert!(crate::parser::parse(
            "SELECT * FROM components(nodes => (1 + 2), edges => (SELECT a, b FROM e))"
        )
        .is_err());
    }

    #[test]
    fn shortest_path_tvf_parses_graph_ref_with_scalar_named_args() {
        // Required src/dst only.
        let table = parse_table("SELECT * FROM shortest_path(g, src => 1, dst => 4)");
        match table.source {
            Some(TableSource::Function {
                ref name,
                ref args,
                ref named_args,
            }) => {
                assert_eq!(name, "shortest_path");
                assert_eq!(args, &vec!["g".to_string()]);
                assert_eq!(named_args.len(), 2);
                assert_eq!(named_args[0].0, "src");
                assert!((named_args[0].1 - 1.0).abs() < f64::EPSILON);
                assert_eq!(named_args[1].0, "dst");
                assert!((named_args[1].1 - 4.0).abs() < f64::EPSILON);
            }
            other => panic!("expected shortest_path TVF source, got {other:?}"),
        }

        // Optional max_hops named argument is accepted alongside src/dst.
        let table =
            parse_table("SELECT * FROM shortest_path(g, src => 1, dst => 4, max_hops => 3)");
        match table.source {
            Some(TableSource::Function { ref named_args, .. }) => {
                assert_eq!(named_args.len(), 3);
                assert_eq!(named_args[2].0, "max_hops");
                assert!((named_args[2].1 - 3.0).abs() < f64::EPSILON);
            }
            other => panic!("expected shortest_path TVF source, got {other:?}"),
        }
    }

    #[test]
    fn centrality_tvfs_parse_positional_and_named_args() {
        // Bare positional form for each centrality TVF (issue #797). These flow
        // through the generic `ident(args)` path (not a dedicated keyword), so
        // the parser records them as a `TableSource::Function`.
        for name in ["betweenness", "eigenvector", "pagerank"] {
            let table = parse_table(&format!("SELECT * FROM {name}(g)"));
            match table.source {
                Some(TableSource::Function {
                    name: ref got,
                    ref args,
                    ref named_args,
                }) => {
                    assert_eq!(got, name);
                    assert_eq!(args, &vec!["g".to_string()]);
                    assert!(named_args.is_empty());
                }
                other => panic!("expected {name} TVF source, got {other:?}"),
            }
        }

        // eigenvector(<graph>, max_iterations => <i64>, tolerance => <f64>).
        let table =
            parse_table("SELECT * FROM eigenvector(g, max_iterations => 50, tolerance => 0.0001)");
        match table.source {
            Some(TableSource::Function { ref named_args, .. }) => {
                assert_eq!(named_args.len(), 2);
                assert_eq!(named_args[0].0, "max_iterations");
                assert!((named_args[0].1 - 50.0).abs() < f64::EPSILON);
                assert_eq!(named_args[1].0, "tolerance");
                assert!((named_args[1].1 - 0.0001).abs() < f64::EPSILON);
            }
            other => panic!("expected eigenvector TVF source, got {other:?}"),
        }

        // pagerank(<graph>, damping => <f64>, max_iterations => <i64>).
        let table =
            parse_table("SELECT * FROM pagerank(g, damping => 0.85, max_iterations => 100)");
        match table.source {
            Some(TableSource::Function {
                ref args,
                ref named_args,
                ..
            }) => {
                assert_eq!(args, &vec!["g".to_string()]);
                assert_eq!(named_args.len(), 2);
                assert_eq!(named_args[0].0, "damping");
                assert!((named_args[0].1 - 0.85).abs() < f64::EPSILON);
                assert_eq!(named_args[1].0, "max_iterations");
                assert!((named_args[1].1 - 100.0).abs() < f64::EPSILON);
            }
            other => panic!("expected pagerank TVF source, got {other:?}"),
        }
    }

    #[test]
    fn tvf_named_arg_grammar_rejects_malformed_forms() {
        // A positional argument after a named argument is rejected.
        assert!(crate::parser::parse("SELECT * FROM louvain(g, resolution => 0.5, h)").is_err());
        // `=>` must be followed by a number.
        assert!(crate::parser::parse("SELECT * FROM louvain(g, resolution => foo)").is_err());
        // Zero-argument form is still rejected (issue #795 invariant).
        assert!(crate::parser::parse("SELECT * FROM louvain()").is_err());
    }

    // ── SESSIONIZE operator (issue #585 slice 8) ──

    #[test]
    fn test_parse_sessionize_full_clause() {
        let q = parse_table(
            "SELECT user_id, ts FROM events SESSIONIZE BY user_id GAP 30 m ORDER BY ts",
        );
        let s = q.sessionize.expect("sessionize present");
        assert_eq!(s.actor_col.as_deref(), Some("user_id"));
        assert_eq!(s.gap_ms, Some(30 * 60_000));
        assert_eq!(s.order_col.as_deref(), Some("ts"));
    }

    #[test]
    fn test_parse_sessionize_omits_optional_order_by() {
        let q = parse_table("SELECT * FROM events SESSIONIZE BY user_id GAP 5 s");
        let s = q.sessionize.expect("sessionize present");
        assert_eq!(s.actor_col.as_deref(), Some("user_id"));
        assert_eq!(s.gap_ms, Some(5_000));
        assert!(s.order_col.is_none());
    }

    #[test]
    fn test_parse_sessionize_bare_defers_to_descriptor() {
        // Both BY and GAP omitted — parser accepts the shape; the
        // executor raises MissingSessionKey when the descriptor
        // doesn't supply defaults.
        let q = parse_table("SELECT * FROM events SESSIONIZE");
        let s = q.sessionize.expect("sessionize present");
        assert!(s.actor_col.is_none());
        assert!(s.gap_ms.is_none());
        assert!(s.order_col.is_none());
    }

    #[test]
    fn test_parse_sessionize_composes_with_where_and_limit() {
        let q = parse_table(
            "SELECT user_id FROM events \
             SESSIONIZE BY user_id GAP 1 m \
             WHERE user_id = 'u1' LIMIT 10",
        );
        let s = q.sessionize.expect("sessionize present");
        assert_eq!(s.actor_col.as_deref(), Some("user_id"));
        assert_eq!(s.gap_ms, Some(60_000));
        assert!(q.where_expr.is_some(), "WHERE still parsed");
        assert_eq!(q.limit, Some(10));
    }

    #[test]
    fn test_parse_sessionize_absent_leaves_field_none() {
        let q = parse_table("SELECT * FROM events");
        assert!(q.sessionize.is_none());
    }

    #[test]
    fn test_parse_sessionize_with_session_id_in_projection_e2e_shape() {
        // Matches the literal shape e2e tests use — session_id in the
        // projection list must not confuse the parser.
        let q = parse_table(
            "SELECT id, user_id, ts, session_id FROM events \
             SESSIONIZE BY user_id GAP 30 s ORDER BY ts",
        );
        let s = q.sessionize.expect("sessionize present");
        assert_eq!(s.actor_col.as_deref(), Some("user_id"));
        assert_eq!(s.gap_ms, Some(30_000));
    }
}
