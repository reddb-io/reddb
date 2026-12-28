//! Join query parsing (FROM ... JOIN GRAPH/PATH/TABLE/VECTOR ...)

use super::error::ParseError;
use super::filter::chain_filters;
use super::joined_select::{check_joined_selects, JOINED_SELECT};
use super::Parser;
use crate::ast::{
    CompareOp, Expr, FieldRef, Filter, GraphQuery, JoinCondition, JoinQuery, JoinType, Projection,
    QueryExpr, SelectItem, TableQuery,
};
use crate::lexer::Token;
use crate::sql_lowering::{filter_to_expr, projection_to_select_item};
impl<'a> Parser<'a> {
    /// Parse FROM ... JOIN (GRAPH / PATH / TABLE / VECTOR / HYBRID) query
    pub fn parse_from_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::From)?;

        // Fase 1.7 unlock: `FROM (SELECT … FROM t) AS alias` — subquery
        // in FROM position. Detect by peeking LParen before falling
        // through to the legacy identifier-only parse_table_source.
        // The subquery branch builds the outer TableQuery via
        // `TableQuery::from_subquery` which sets `source` to
        // `TableSource::Subquery` and marks `table` with a sentinel
        // `__subq_<alias>` so code that still reads `table.as_str()`
        // errors loudly instead of silently mis-resolving.
        let mut table_query = if self.check(&Token::LParen) {
            self.advance()?;
            if self.check(&Token::Vector) {
                let QueryExpr::Vector(mut vector) = self.parse_vector_query()? else {
                    unreachable!("VECTOR SEARCH parser returns a vector query");
                };
                self.expect(Token::RParen)?;
                vector.alias = self.parse_join_rhs_alias()?;
                let join = self.parse_join_query(QueryExpr::Vector(vector))?;
                return self.with_checked_selects(join);
            }
            if !self.check(&Token::Select) {
                return Err(ParseError::new(
                    "subquery in FROM must start with SELECT".to_string(),
                    self.position(),
                ));
            }
            let inner = self.parse_select_query()?;
            self.expect(Token::RParen)?;
            let alias = if self.consume(&Token::As)?
                || (self.check(&Token::Ident("".into())) && !self.unaliased_asof_join()?)
            {
                Some(self.expect_ident()?)
            } else {
                None
            };
            TableQuery::from_subquery(inner, alias)
        } else {
            // Parse table name and alias
            let table = self.parse_table_source()?;
            let alias = if self.consume(&Token::As)?
                || (self.check(&Token::Ident("".into())) && !self.unaliased_asof_join()?)
            {
                Some(self.expect_ident()?)
            } else {
                None
            };
            TableQuery {
                table,
                source: None,
                alias,
                select_items: Vec::new(),
                columns: Vec::new(),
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
                distinct: false,
                distinct_on: Vec::new(),
                grouping_sets: Vec::new(),
            }
        };

        // Check for JOIN
        let asof = self.at_asof_join()?;
        if self.is_join_keyword() || asof {
            let mut join = self.parse_join_query(QueryExpr::Table(table_query))?;
            if asof {
                super::joined_select::project_asof_lookup(&mut join)
                    .map_err(|message| ParseError::new(message, self.position()))?;
            }
            return self.with_checked_selects(join);
        }

        // Parse optional WHERE clause
        if self.consume(&Token::Where)? {
            let filter = self.parse_filter()?;
            table_query.where_expr = Some(filter_to_expr(&filter));
            table_query.filter = Some(filter);
        }

        // Parse optional ORDER BY
        if self.consume(&Token::Order)? {
            self.expect(Token::By)?;
            table_query.order_by = self.parse_order_by_list()?;
        }

        // Parse optional LIMIT/OFFSET
        if let Some((limit, limit_param)) = self.parse_limit_clause()? {
            table_query.limit = limit;
            table_query.limit_param = limit_param;
        }
        if self.consume(&Token::Offset)? {
            (table_query.offset, table_query.offset_param) = self.parse_offset_rows()?;
        }

        // Check for RETURN (shorthand for column selection)
        if self.consume(&Token::Return)? {
            let (select_items, columns) = self.parse_select_items_and_projections(false)?;
            table_query.select_items = select_items;
            table_query.columns = columns;
        }

        Ok(QueryExpr::Table(table_query))
    }

    /// `join`, unless it uses the columns of a SELECT that it joins in a way
    /// that has no answer.
    pub(super) fn with_checked_selects(&self, join: QueryExpr) -> Result<QueryExpr, ParseError> {
        match check_joined_selects(&join) {
            Ok(()) => Ok(join),
            Err(message) => Err(ParseError::new(message, self.position())),
        }
    }

    /// Check if current token is a join keyword
    pub fn is_join_keyword(&self) -> bool {
        matches!(
            self.peek(),
            Token::Join | Token::Inner | Token::Left | Token::Right | Token::Full | Token::Cross
        )
    }

    pub(super) fn at_asof_join(&mut self) -> Result<bool, ParseError> {
        Ok(
            matches!(self.peek(), Token::Ident(word) if word.eq_ignore_ascii_case("asof"))
                && matches!(self.peek_next()?, Token::Join | Token::Left),
        )
    }

    pub(super) fn unaliased_asof_join(&mut self) -> Result<bool, ParseError> {
        if !self.at_asof_join()? {
            return Ok(false);
        }
        let mut tokens = self.lexer.clone();
        let mut on = false;
        loop {
            match tokens.next_token()?.token {
                Token::On => on = true,
                Token::Using | Token::LParen if !on => return Ok(false),
                Token::Join if on => return Ok(true),
                Token::Eof
                | Token::Semi
                | Token::Where
                | Token::Order
                | Token::Group
                | Token::Limit
                | Token::Offset
                | Token::Return
                | Token::RParen => return Ok(true),
                Token::Ident(name) | Token::QuotedIdent(name)
                    if on
                        && name.eq_ignore_ascii_case("asof")
                        && matches!(tokens.peek_token()?.token, Token::Dot) =>
                {
                    return Ok(false);
                }
                _ => {}
            }
        }
    }

    /// Parse JOIN query
    pub(crate) fn parse_join_query(&mut self, left: QueryExpr) -> Result<QueryExpr, ParseError> {
        self.chained_joins += 1;
        self.check_chained_joins()?;
        if self.consume_ident_ci("asof")? {
            return self.parse_asof_join(left);
        }

        // Parse join type
        let join_type = if self.consume(&Token::Inner)? {
            self.expect(Token::Join)?;
            JoinType::Inner
        } else if self.consume(&Token::Left)? {
            self.consume(&Token::Outer)?;
            self.expect(Token::Join)?;
            JoinType::LeftOuter
        } else if self.consume(&Token::Right)? {
            self.consume(&Token::Outer)?;
            self.expect(Token::Join)?;
            JoinType::RightOuter
        } else if self.consume(&Token::Full)? {
            // `FULL JOIN` and `FULL OUTER JOIN` are aliases.
            self.consume(&Token::Outer)?;
            self.expect(Token::Join)?;
            JoinType::FullOuter
        } else if self.consume(&Token::Cross)? {
            self.expect(Token::Join)?;
            JoinType::Cross
        } else {
            self.expect(Token::Join)?;
            JoinType::Inner
        };

        if self.consume(&Token::Graph)? {
            return self.parse_graph_join_query(left, join_type);
        }
        if self.check(&Token::Path) {
            return self.parse_path_join_query(left, join_type);
        }
        if self.check(&Token::Vector) {
            return self.parse_vector_join_query(left, join_type);
        }
        if self.check(&Token::Hybrid) {
            return self.parse_hybrid_join_query(left, join_type);
        }

        self.parse_table_join_query(left, join_type)
    }

    fn parse_graph_join_query(
        &mut self,
        left: QueryExpr,
        join_type: JoinType,
    ) -> Result<QueryExpr, ParseError> {
        // Parse graph pattern
        let pattern = self.parse_graph_pattern()?;
        let alias = self.parse_join_rhs_alias()?;

        // Parse ON condition
        self.expect(Token::On)?;
        let on = self.parse_graph_join_condition()?;
        let (
            filter,
            group_by,
            having,
            order_by,
            (limit, limit_param),
            (offset, offset_param),
            mut return_items,
            mut return_,
        ) = self.parse_join_post_clauses()?;
        if let QueryExpr::Vector(vector) = &left {
            let source_alias = vector.alias.as_deref().unwrap_or("vector");
            for projection in &mut return_ {
                let Projection::Field(field, _) = projection else {
                    continue;
                };
                if let FieldRef::NodeProperty { alias, property } = field {
                    if alias == source_alias {
                        *field = FieldRef::TableColumn {
                            table: std::mem::take(alias),
                            column: std::mem::take(property),
                        };
                    }
                }
            }
            return_items = return_
                .iter()
                .filter_map(projection_to_select_item)
                .collect();
        }
        let graph_query = GraphQuery {
            alias,
            pattern,
            filter: None,
            return_: Vec::new(),
            limit: None,
        };

        Ok(QueryExpr::Join(JoinQuery {
            left: Box::new(left),
            right: Box::new(QueryExpr::Graph(graph_query)),
            join_type,
            lateral: false,
            using_columns: Vec::new(),
            on,
            filter,
            group_by,
            having,
            order_by,
            limit,
            offset,
            limit_param,
            offset_param,
            return_items,
            return_,
        }))
    }

    fn parse_table_join_query(
        &mut self,
        left: QueryExpr,
        mut join_type: JoinType,
    ) -> Result<QueryExpr, ParseError> {
        let lateral =
            matches!(self.peek(), Token::Ident(word) if word.eq_ignore_ascii_case("lateral"));
        let (source, mut table) = if lateral {
            if !matches!(join_type, JoinType::Cross | JoinType::LeftOuter) {
                return Err(ParseError::new(
                    "LATERAL requires CROSS JOIN or LEFT JOIN",
                    self.position(),
                ));
            }
            self.advance()?;
            self.expect(Token::LParen)?;
            let inner = self.parse_select_query()?;
            self.expect(Token::RParen)?;
            (Some(inner), String::new())
        } else if self.consume(&Token::LParen)? {
            if !self.check(&Token::Select) {
                return Err(ParseError::new(
                    "a subquery after JOIN must start with SELECT",
                    self.position(),
                ));
            }
            let inner = self.parse_select_query()?;
            self.expect(Token::RParen)?;
            (Some(inner), String::new())
        } else {
            (None, self.parse_table_source()?)
        };
        let alias = if self.consume(&Token::As)?
            || (self.check(&Token::Ident("".into()))
                && !self.is_clause_keyword()
                && !self.is_fetch_clause()?)
        {
            Some(self.expect_ident()?)
        } else {
            None
        };
        if source.is_some() && !lateral {
            let Some(name) = &alias else {
                return Err(ParseError::new(
                    "a SELECT after JOIN needs a name: JOIN (SELECT ...) AS name",
                    self.position(),
                ));
            };
            table = format!("{JOINED_SELECT}{name}");
        }

        // CROSS JOIN has no ON clause — emit a sentinel JoinCondition
        // that the runtime join loops treat as "always matches".
        let mut using_columns = Vec::new();
        let mut on_filters = Vec::new();
        let on = if matches!(join_type, JoinType::Cross) {
            cross_join_sentinel()
        } else if lateral {
            self.expect(Token::On)?;
            self.expect(Token::True)?;
            cross_join_sentinel()
        } else if self.consume(&Token::Using)? {
            let QueryExpr::Table(left) = &left else {
                return Err(ParseError::new(
                    "JOIN USING requires two relations",
                    self.position(),
                ));
            };
            if !matches!(join_type, JoinType::Inner) {
                return Err(ParseError::new(
                    "USING currently requires INNER JOIN",
                    self.position(),
                ));
            }
            self.expect(Token::LParen)?;
            using_columns = self.parse_ident_list()?;
            self.expect(Token::RParen)?;
            let left_name = left.alias.as_deref().unwrap_or(&left.table);
            let right_name = alias.as_deref().unwrap_or(&table);
            let Some(first) = using_columns.first() else {
                return Err(ParseError::new(
                    "USING requires at least one column",
                    self.position(),
                ));
            };
            let mut seen = std::collections::HashSet::new();
            for (index, column) in using_columns.iter().enumerate() {
                if !seen.insert(column) {
                    return Err(ParseError::new(
                        "duplicate column in USING",
                        self.position(),
                    ));
                }
                let left_field = FieldRef::column(left_name, column);
                let right_field = FieldRef::column(right_name, column);
                on_filters.push(Filter::IsNotNull(left_field.clone()));
                on_filters.push(Filter::IsNotNull(right_field.clone()));
                if index > 0 {
                    on_filters.push(Filter::CompareFields {
                        left: left_field,
                        op: CompareOp::Eq,
                        right: right_field,
                    });
                }
            }
            JoinCondition {
                left_field: FieldRef::column(left_name, first),
                right_field: FieldRef::column(right_name, first),
            }
        } else {
            self.expect(Token::On)?;
            if matches!(join_type, JoinType::Inner) {
                let (key, conditions) =
                    self.parse_inner_join_conditions(&left, &table, alias.as_deref())?;
                on_filters = conditions;
                key.unwrap_or_else(|| {
                    // Without a key every combination of rows is tested.
                    join_type = JoinType::Cross;
                    cross_join_sentinel()
                })
            } else {
                self.parse_table_join_condition()?
            }
        };
        let table_query = if let Some(inner) = source {
            let mut query = TableQuery::from_subquery(inner, alias);
            if !lateral {
                query.table = table;
            }
            query
        } else {
            let mut query = TableQuery::new(&table);
            query.alias = alias;
            query
        };

        let expr = QueryExpr::Join(JoinQuery {
            left: Box::new(left),
            right: Box::new(QueryExpr::Table(table_query)),
            join_type,
            lateral,
            using_columns,
            on,
            filter: chain_filters(on_filters, Filter::And),
            group_by: Vec::new(),
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            limit_param: None,
            offset_param: None,
            return_items: Vec::new(),
            return_: Vec::new(),
        });

        self.finish_table_join(expr)
    }

    fn finish_table_join(&mut self, mut expr: QueryExpr) -> Result<QueryExpr, ParseError> {
        if self.is_join_keyword() {
            return self.parse_join_query(expr);
        }

        let (
            filter,
            group_by,
            having,
            order_by,
            (limit, limit_param),
            (offset, offset_param),
            _,
            return_,
        ) = self.parse_join_post_clauses()?;
        let return_ = normalize_table_join_return_projections(return_);
        let return_items = return_
            .iter()
            .filter_map(projection_to_select_item)
            .collect();
        if let QueryExpr::Join(join) = &mut expr {
            join.filter = match (join.filter.take(), filter) {
                (Some(on), Some(predicate)) => Some(Filter::And(Box::new(on), Box::new(predicate))),
                (on, predicate) => on.or(predicate),
            };
            join.group_by = group_by;
            join.having = having;
            join.order_by = order_by;
            join.limit = limit;
            join.offset = offset;
            join.limit_param = limit_param;
            join.offset_param = offset_param;
            join.return_items = return_items;
            join.return_ = return_;
        }
        Ok(expr)
    }

    fn parse_asof_join(&mut self, left: QueryExpr) -> Result<QueryExpr, ParseError> {
        let QueryExpr::Table(source) = &left else {
            return Err(ParseError::new(
                "ASOF JOIN needs two named tables",
                self.position(),
            ));
        };
        if source.source.is_some()
            || source.distinct
            || matches!(source.table.as_str(), "any" | "*" | "all")
        {
            return Err(ParseError::new(
                "ASOF JOIN needs a named table on the left",
                self.position(),
            ));
        }
        let outer = self.consume(&Token::Left)?;
        self.expect(Token::Join)?;
        let table = self.parse_collection_name()?;
        let alias = self
            .parse_join_rhs_alias()?
            .unwrap_or_else(|| table.clone());
        let left_name = source.alias.as_deref().unwrap_or(&source.table);
        if alias.eq_ignore_ascii_case(left_name) || matches!(table.as_str(), "any" | "*" | "all") {
            return Err(ParseError::new(
                "ASOF JOIN needs distinct input names",
                self.position(),
            ));
        }
        self.expect(Token::On)?;
        let mut time = false;
        let mut key = false;
        let mut conditions = Vec::new();
        loop {
            let mut a = self.parse_join_column()?;
            let op = self.parse_compare_op()?;
            let mut b = self.parse_join_column()?;
            let belongs = |field: &FieldRef, input: &str| {
                matches!(field, FieldRef::TableColumn { table, column }
                    if table == input && !column.is_empty() && column != "*" && !column.contains('.'))
            };
            let reversed = belongs(&a, &alias) && belongs(&b, left_name);
            if reversed {
                std::mem::swap(&mut a, &mut b);
            } else if !belongs(&a, left_name) || !belongs(&b, &alias) {
                return Err(ParseError::new(
                    "ASOF JOIN needs a qualified column from each input",
                    self.position(),
                ));
            }
            let left_time = a == FieldRef::column(left_name, "timestamp");
            let right_time = b == FieldRef::column(&alias, "timestamp");
            let comparison = if left_time
                && right_time
                && !time
                && matches!(
                    (op, reversed),
                    (CompareOp::Ge, false) | (CompareOp::Le, true)
                ) {
                time = true;
                CompareOp::Le
            } else if !left_time && !right_time && !key && op == CompareOp::Eq {
                key = true;
                CompareOp::Eq
            } else {
                return Err(ParseError::new("ASOF JOIN expects left.timestamp >= right.timestamp and at most one equality key", self.position()));
            };
            conditions.push(Filter::IsNotNull(a.clone()));
            conditions.push(Filter::IsNotNull(b.clone()));
            conditions.push(Filter::CompareFields {
                left: b,
                op: comparison,
                right: a,
            });
            if !self.consume(&Token::And)? {
                break;
            }
        }
        if !time {
            return Err(ParseError::new(
                "ASOF JOIN needs left.timestamp >= right.timestamp",
                self.position(),
            ));
        }
        if self.is_join_keyword() || self.at_asof_join()? || self.check(&Token::Or) {
            return Err(ParseError::new(
                "ASOF JOIN does not support OR or chained joins",
                self.position(),
            ));
        }
        let mut lookup = TableQuery::new(&table);
        lookup.alias = Some(alias.clone());
        lookup.where_expr = chain_filters(conditions, Filter::And)
            .as_ref()
            .map(filter_to_expr);
        lookup.order_by = ["timestamp", "rid"]
            .map(|column| crate::ast::OrderByClause::desc(FieldRef::column(&alias, column)))
            .into();
        lookup.limit = Some(1);
        let right = TableQuery::from_subquery(QueryExpr::Table(lookup), Some(alias));
        let mut join = JoinQuery::new(left, QueryExpr::Table(right), cross_join_sentinel());
        join.join_type = if outer {
            JoinType::LeftOuter
        } else {
            JoinType::Cross
        };
        join.lateral = true;
        self.finish_table_join(QueryExpr::Join(join))
    }

    fn parse_vector_join_query(
        &mut self,
        left: QueryExpr,
        join_type: JoinType,
    ) -> Result<QueryExpr, ParseError> {
        let mut right = match self.parse_vector_query()? {
            QueryExpr::Vector(query) => query,
            _ => unreachable!("vector parser must return QueryExpr::Vector"),
        };
        right.alias = self.parse_join_rhs_alias()?;
        self.expect(Token::On)?;
        let on = self.parse_table_join_condition()?;
        let (
            filter,
            group_by,
            having,
            order_by,
            (limit, limit_param),
            (offset, offset_param),
            return_items,
            return_,
        ) = self.parse_join_post_clauses()?;

        Ok(QueryExpr::Join(JoinQuery {
            left: Box::new(left),
            right: Box::new(QueryExpr::Vector(right)),
            join_type,
            lateral: false,
            using_columns: Vec::new(),
            on,
            filter,
            group_by,
            having,
            order_by,
            limit,
            offset,
            limit_param,
            offset_param,
            return_items,
            return_,
        }))
    }

    fn parse_path_join_query(
        &mut self,
        left: QueryExpr,
        join_type: JoinType,
    ) -> Result<QueryExpr, ParseError> {
        let mut right = match self.parse_path_query()? {
            QueryExpr::Path(query) => query,
            _ => unreachable!("path parser must return QueryExpr::Path"),
        };
        right.alias = self.parse_join_rhs_alias()?;
        self.expect(Token::On)?;
        let on = self.parse_table_join_condition()?;
        let (
            filter,
            group_by,
            having,
            order_by,
            (limit, limit_param),
            (offset, offset_param),
            return_items,
            return_,
        ) = self.parse_join_post_clauses()?;

        Ok(QueryExpr::Join(JoinQuery {
            left: Box::new(left),
            right: Box::new(QueryExpr::Path(right)),
            join_type,
            lateral: false,
            using_columns: Vec::new(),
            on,
            filter,
            group_by,
            having,
            order_by,
            limit,
            offset,
            limit_param,
            offset_param,
            return_items,
            return_,
        }))
    }

    fn parse_hybrid_join_query(
        &mut self,
        left: QueryExpr,
        join_type: JoinType,
    ) -> Result<QueryExpr, ParseError> {
        let mut right = match self.parse_hybrid_query()? {
            QueryExpr::Hybrid(query) => query,
            _ => unreachable!("hybrid parser must return QueryExpr::Hybrid"),
        };
        right.alias = self.parse_join_rhs_alias()?;
        self.expect(Token::On)?;
        let on = self.parse_table_join_condition()?;
        let (
            filter,
            group_by,
            having,
            order_by,
            (limit, limit_param),
            (offset, offset_param),
            return_items,
            return_,
        ) = self.parse_join_post_clauses()?;

        Ok(QueryExpr::Join(JoinQuery {
            left: Box::new(left),
            right: Box::new(QueryExpr::Hybrid(right)),
            join_type,
            lateral: false,
            using_columns: Vec::new(),
            on,
            filter,
            group_by,
            having,
            order_by,
            limit,
            offset,
            limit_param,
            offset_param,
            return_items,
            return_,
        }))
    }

    fn parse_join_post_clauses(
        &mut self,
    ) -> Result<
        (
            Option<crate::ast::Filter>,
            Vec<FieldRef>,
            Option<Expr>,
            Vec<crate::ast::OrderByClause>,
            (Option<u64>, Option<usize>),
            (Option<u64>, Option<usize>),
            Vec<SelectItem>,
            Vec<crate::ast::Projection>,
        ),
        ParseError,
    > {
        let mut filter = None;
        let mut group_by = Vec::new();
        let mut having = None;
        let mut order_by = Vec::new();
        let mut limit = None;
        let mut offset = None;
        let mut return_items = Vec::new();
        let mut return_ = Vec::new();

        loop {
            if self.consume(&Token::Where)? {
                filter = Some(self.parse_filter()?);
            } else if self.consume(&Token::Group)? {
                self.expect(Token::By)?;
                loop {
                    match self.parse_expr()? {
                        Expr::Column {
                            field: field @ FieldRef::TableColumn { .. },
                            ..
                        } => {
                            group_by.push(field);
                        }
                        _ => {
                            return Err(ParseError::new(
                                "GROUP BY on joins requires column references",
                                self.position(),
                            ))
                        }
                    }
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
            } else if !group_by.is_empty() && self.consume_ident_ci("HAVING")? {
                having = Some(self.parse_expr()?);
            } else if self.consume(&Token::Order)? {
                self.expect(Token::By)?;
                order_by = self.parse_order_by_list()?;
            } else if let Some(parsed_limit) = self.parse_limit_clause()? {
                if limit.is_some() {
                    return Err(ParseError::new(
                        "multiple LIMIT or FETCH clauses",
                        self.position(),
                    ));
                }
                limit = Some(parsed_limit);
            } else if self.consume(&Token::Offset)? {
                if offset.is_some() {
                    return Err(ParseError::new("multiple OFFSET clauses", self.position()));
                }
                offset = Some(self.parse_offset_rows()?);
            } else if self.consume(&Token::Return)? {
                return_ = self.parse_return_list()?;
                return_items = return_
                    .iter()
                    .filter_map(projection_to_select_item)
                    .collect();
            } else {
                break;
            }
        }

        Ok((
            filter,
            group_by,
            having,
            order_by,
            limit.unwrap_or_default(),
            offset.unwrap_or_default(),
            return_items,
            return_,
        ))
    }

    fn parse_join_rhs_alias(&mut self) -> Result<Option<String>, ParseError> {
        if self.consume(&Token::As)?
            || (self.check(&Token::Ident("".into())) && !self.is_join_rhs_clause_keyword())
        {
            Ok(Some(self.expect_ident()?))
        } else {
            Ok(None)
        }
    }

    fn is_join_rhs_clause_keyword(&self) -> bool {
        matches!(
            self.peek(),
            Token::On
                | Token::Where
                | Token::Order
                | Token::Limit
                | Token::Offset
                | Token::Return
                | Token::Join
                | Token::Inner
                | Token::Left
                | Token::Right
        )
    }

    fn parse_table_source(&mut self) -> Result<String, ParseError> {
        if self.consume(&Token::Star)? {
            Ok("*".to_string())
        } else if self.consume(&Token::All)? {
            Ok("all".to_string())
        } else {
            self.parse_collection_name()
        }
    }

    /// Parse join condition: table.col = node.prop
    fn parse_graph_join_condition(&mut self) -> Result<JoinCondition, ParseError> {
        let left_field = self.parse_join_column()?;
        self.expect(Token::Eq)?;
        let right_first = self.expect_ident()?;
        self.expect(Token::Dot)?;
        let right_second = self.expect_ident()?;

        // Try to determine if right side is node property or ID
        let right_field = if right_second == "id" {
            FieldRef::NodeId { alias: right_first }
        } else {
            FieldRef::NodeProperty {
                alias: right_first,
                property: right_second,
            }
        };

        Ok(JoinCondition {
            left_field,
            right_field,
        })
    }

    fn parse_table_join_condition(&mut self) -> Result<JoinCondition, ParseError> {
        let left_field = self.parse_join_column()?;
        self.expect(Token::Eq)?;
        let right_field = self.parse_join_column()?;

        Ok(JoinCondition {
            left_field,
            right_field,
        })
    }

    /// Parse one side of a join key. `parse_field_ref` accepts any keyword as
    /// a column name, and would also take `2` or `NULL` for one.
    fn parse_join_column(&mut self) -> Result<FieldRef, ParseError> {
        if matches!(
            self.peek(),
            Token::Integer(_)
                | Token::Float(_)
                | Token::String(_)
                | Token::True
                | Token::False
                | Token::Null
                | Token::Dollar
                | Token::Question
        ) {
            return Err(ParseError::new(
                "ON in this JOIN compares a column of each table, not a value",
                self.position(),
            ));
        }
        self.parse_field_ref()
    }

    /// Parse the `ON` of an inner join. A condition keeps the same rows there
    /// as in `WHERE`, so it is read as one: an equality between the two inputs
    /// becomes the join key and the others filter the joined rows.
    fn parse_inner_join_conditions(
        &mut self,
        left: &QueryExpr,
        table: &str,
        alias: Option<&str>,
    ) -> Result<(Option<JoinCondition>, Vec<Filter>), ParseError> {
        let mut conditions = Vec::new();
        let mut pending = vec![self.parse_filter()?];
        while let Some(filter) = pending.pop() {
            if let Filter::And(first, second) = filter {
                pending.push(*second);
                pending.push(*first);
            } else {
                conditions.push(filter);
            }
        }

        // None when the qualifier is missing, unknown or names both inputs.
        let is_right = |field: &FieldRef| {
            let FieldRef::TableColumn { table: name, .. } = field else {
                return None;
            };
            let right = [Some(table), alias]
                .into_iter()
                .flatten()
                .any(|known| known.eq_ignore_ascii_case(name));
            (right != join_input_is_named(left, name)).then_some(right)
        };
        let sides: Vec<_> = conditions
            .iter()
            .map(|condition| {
                compared_columns(condition)
                    .map(|(first, second)| (is_right(first), is_right(second)))
            })
            .collect();
        // Prefer a pair that is known to span both inputs. Two columns of the
        // same input cannot be the key.
        let key = sides
            .iter()
            .position(|side| matches!(side, Some((Some(first), Some(second))) if first != second))
            .or_else(|| {
                sides
                    .iter()
                    .position(|side| matches!(side, Some((None, _) | (_, None))))
            });
        let key = key
            .map(|index| conditions.remove(index))
            .as_ref()
            .and_then(compared_columns)
            .map(|(first, second)| JoinCondition {
                left_field: first.clone(),
                right_field: second.clone(),
            });
        Ok((key, conditions))
    }
}

/// The two columns of a `column = column` condition.
fn compared_columns(condition: &Filter) -> Option<(&FieldRef, &FieldRef)> {
    match condition {
        Filter::CompareFields {
            left,
            op: CompareOp::Eq,
            right,
        } => Some((left, right)),
        Filter::CompareExpr {
            lhs: Expr::Column { field: left, .. },
            op: CompareOp::Eq,
            rhs: Expr::Column { field: right, .. },
        } => Some((left, right)),
        _ => None,
    }
}

/// Whether `name` is the table name or alias of an input in `query`.
fn join_input_is_named(query: &QueryExpr, name: &str) -> bool {
    let is_named = |known: &str| known.eq_ignore_ascii_case(name);
    match query {
        QueryExpr::Table(query) => {
            is_named(&query.table) || query.alias.as_deref().is_some_and(is_named)
        }
        QueryExpr::Vector(query) => query.alias.as_deref().is_some_and(is_named),
        QueryExpr::Join(query) => {
            join_input_is_named(&query.left, name) || join_input_is_named(&query.right, name)
        }
        _ => false,
    }
}

fn normalize_table_join_return_projections(projections: Vec<Projection>) -> Vec<Projection> {
    projections
        .into_iter()
        .map(|projection| match projection {
            Projection::Field(FieldRef::NodeProperty { alias, property }, output_alias) => {
                let output_alias = output_alias.or_else(|| Some(property.clone()));
                Projection::Field(
                    FieldRef::TableColumn {
                        table: alias,
                        column: property,
                    },
                    output_alias,
                )
            }
            other => other,
        })
        .collect()
}

/// Sentinel JoinCondition used for CROSS JOIN — neither field references
/// anything real. The runtime join loops must detect
/// `join_type == JoinType::Cross` and skip predicate evaluation entirely
/// rather than resolving these empty fields.
fn cross_join_sentinel() -> JoinCondition {
    JoinCondition {
        left_field: FieldRef::TableColumn {
            table: String::new(),
            column: String::new(),
        },
        right_field: FieldRef::TableColumn {
            table: String::new(),
            column: String::new(),
        },
    }
}
