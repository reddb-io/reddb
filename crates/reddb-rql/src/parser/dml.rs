//! DML SQL Parser: INSERT, UPDATE, DELETE

use super::error::ParseError;
use super::Parser;
use crate::ast::{
    AskCacheClause, AskQuery, BinOp, DeleteQuery, Expr, FieldRef, Filter, InsertEntityType,
    InsertQuery, OnConflictAction, OnConflictClause, OrderByClause, QueryExpr, ReturningItem, Span,
    SqlDmlSource, SqlMergeInsert, UpdateQuery, UpdateTarget,
};
use crate::lexer::{Spanned, Token, TokenRef};
use crate::sql_lowering::{filter_to_expr, fold_expr_to_value};
use reddb_types::types::Value;

/// Maximum nesting depth for JSON object literals — shared constant
/// that now lives in the crate-level [`crate::limits`] module so every
/// depth cap is co-located with [`crate::limits::ParserLimits`].
pub(crate) use crate::limits::JSON_LITERAL_MAX_DEPTH;

fn ask_budget_microusd(raw: &str) -> Option<u64> {
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    if fraction.len() > 6 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let dollars = whole.parse::<u64>().ok()?.checked_mul(1_000_000)?;
    let digits = fraction
        .bytes()
        .fold(0_u64, |n, b| n * 10 + u64::from(b - b'0'));
    dollars.checked_add(digits * 10_u64.pow(6 - fraction.len() as u32))
}

/// Walk a `JsonValue` tree and bail out if nesting exceeds
/// `JSON_LITERAL_MAX_DEPTH`.
///
/// This runs *after* the document has been parsed, so despite the iterative
/// walk it never actually prevented a stack overflow in the parser — the
/// recursive descent had already built the whole tree by the time it ran.
/// The parser enforces the same bound while parsing
/// (`reddb_types::utils::json::JSON_MAX_NESTING_DEPTH`), which is what makes
/// a hostile document safe; this walk remains as a cheap check for trees
/// built by other means.
pub(crate) fn json_literal_depth_check(
    value: &reddb_types::utils::json::JsonValue,
) -> Result<(), String> {
    use reddb_types::utils::json::JsonValue;
    let mut stack: Vec<(&JsonValue, u32)> = vec![(value, 1)];
    while let Some((node, depth)) = stack.pop() {
        if depth > JSON_LITERAL_MAX_DEPTH {
            return Err(format!(
                "JSON object literal exceeds JSON_LITERAL_MAX_DEPTH ({})",
                JSON_LITERAL_MAX_DEPTH
            ));
        }
        match node {
            JsonValue::Object(entries) => {
                for (_, v) in entries {
                    stack.push((v, depth + 1));
                }
            }
            JsonValue::Array(items) => {
                for v in items {
                    stack.push((v, depth + 1));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

impl<'a> Parser<'a> {
    /// Parse: INSERT INTO table [NODE|EDGE|VECTOR|DOCUMENT|KV] (col1, col2) VALUES (val1, val2), (val3, val4) [RETURNING]
    pub fn parse_insert_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Insert)?;
        self.require(&Token::Into)?;
        let super::InsertRowBuffers {
            mut table,
            mut columns,
            exprs: mut all_value_exprs,
            values: mut all_values,
        } = self
            .insert_rows
            .take()
            .map(std::mem::take)
            .unwrap_or_default();
        self.advance_to_name(Some(&mut table))?;
        // Issue #789 — Analytics v0 explicitly excludes `INSERT INTO
        // METRIC <path>` as a raw write path (PRD #782 non-goal). Raw
        // samples land in ordinary RedDB collections; the metric
        // descriptor catalog is reached through `CREATE METRIC` and
        // `red.analytics.metrics`. Reject the form here before the
        // identifier slot so the error names the actual reason, not a
        // generic "expected identifier".
        if matches!(self.peek(), Token::Metric) {
            return Err(ParseError::new(
                "INSERT INTO METRIC is not supported in Analytics v0 — \
                 write raw samples into an ordinary TABLE/DOCUMENT \
                 collection; the metric descriptor catalog is reached \
                 via CREATE METRIC and red.analytics.metrics \
                 (PRD #782 non-goal)",
                self.position(),
            ));
        }
        let table = self.parse_collection_name()?;

        // Check for entity type keyword
        let entity_type = match self.peek().clone() {
            Token::Node => {
                self.advance()?;
                InsertEntityType::Node
            }
            Token::Edge => {
                self.advance()?;
                InsertEntityType::Edge
            }
            Token::Vector => {
                self.advance()?;
                InsertEntityType::Vector
            }
            Token::Document => {
                self.advance()?;
                InsertEntityType::Document
            }
            Token::Kv => {
                self.advance()?;
                InsertEntityType::Kv
            }
            _ => InsertEntityType::Row,
        };

        // Parse column list. ADR 0067 (#1709): the document INSERT column
        // list is removed — the canonical form is bare
        // `VALUES (<json-literal>)`. For documents we synthesize the
        // implicit `body` column so the runtime document path is unchanged,
        // and reject the legacy `(body)` / `_ttl` column lists with a
        // didactic error. Every other entity type keeps its mandatory
        // column list.
        let mut keyword_names = Vec::new();
        let columns = if matches!(entity_type, InsertEntityType::Document) {
            self.parse_document_insert_columns()?
        } else if matches!(entity_type, InsertEntityType::Row)
            && matches!(self.peek(), Token::Values | Token::Select)
        {
            // ADR 0067 (#1710): the bare `INSERT INTO c VALUES (…)` form
            // carries no column list and no model marker. The model is
            // inferred from the catalog at analysis time — an existing
            // document collection routes to document creation — so the
            // parser leaves the column list empty and defers the routing
            // decision to the runtime. INSERT ... SELECT without a target
            // list uses positional columns from the declared table.
            Vec::new()
        } else {
            self.require(&Token::LParen)?;
            self.advance_to_name(columns.first_mut())?;
            let columns = self.parse_ident_list_into(columns, &mut keyword_names)?;
            self.expect(Token::RParen)?;
            columns
        };

        let source = if entity_type == InsertEntityType::Row && self.check(&Token::Select) {
            Some(Box::new(self.parse_select_query()?))
        } else {
            self.expect(Token::Values)?;
            None
        };
        let mut row = 0;
        let words = self.tokens_consumed;
        while source.is_none() {
            self.tokens_consumed = words;
            self.require(&Token::LParen)?;
            if row == all_value_exprs.len() {
                let width = all_value_exprs.last().map_or(0, Vec::len);
                all_value_exprs.push(Vec::with_capacity(width));
            }
            let row_exprs = &mut all_value_exprs[row];
            loop {
                self.parse_insert_value(row_exprs)?;
                if !self.check(&Token::Comma) {
                    break;
                }
            }
            self.expect(Token::RParen)?;
            self.count_values_row(row_exprs.len())?;
            if row == all_values.len() {
                all_values.push(Vec::with_capacity(row_exprs.len()));
            }
            let row_values = &mut all_values[row];
            for expr in row_exprs.iter() {
                // Keep the expression for binding. A bare parameter needs no
                // attempt to fold it (and no temporary error string). #355.
                let value = match expr {
                    Expr::Literal { value, .. } => value.clone(),
                    Expr::Parameter { .. } => Value::Null,
                    _ => match crate::sql_lowering::fold_insert_template_value(expr.clone()) {
                        Ok(value) => value,
                        Err(_) if crate::sql_lowering::expr_contains_parameter(expr) => Value::Null,
                        Err(msg) => return Err(ParseError::new(msg, self.position())),
                    },
                };
                row_values.push(value);
            }
            row += 1;
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        all_value_exprs.truncate(row);
        all_values.truncate(row);

        // ADR 0067 (#1709): a document body is an inline strict-JSON
        // literal. Reject the removed quoted-string coercion
        // (`VALUES ('{…}')`) with a didactic error naming the inline
        // literal and `JSON_PARSE`.
        if matches!(entity_type, InsertEntityType::Document) {
            self.reject_document_string_body(&all_value_exprs)?;
        }

        // Parse optional WITH clauses
        let (ttl_ms, expires_at_ms, with_metadata, auto_embed) = self.parse_with_clauses()?;

        let mut later_names = Vec::new();
        let on_conflict = self.parse_on_conflict_clause(&mut later_names)?;
        let returning = self.parse_returning_clause_for(None, &mut later_names)?;
        // `(id, "LEVEL") … RETURNING level` means the field that it has just
        // written, so a name in quotes in the column list stays as it is.
        later_names.retain(|name| !columns.contains(name));
        keyword_names.append(&mut later_names);
        if matches!(
            on_conflict.as_ref().map(|clause| &clause.action),
            Some(OnConflictAction::DoSelect)
        ) {
            if returning.is_none() {
                return Err(ParseError::new(
                    "ON CONFLICT DO SELECT requires RETURNING",
                    self.position(),
                ));
            }
            if entity_type != InsertEntityType::Row || all_value_exprs.len() != 1 {
                return Err(ParseError::new(
                    "ON CONFLICT DO SELECT requires a single table row",
                    self.position(),
                ));
            }
        }

        let suppress_events = if self.consume_ident_ci("SUPPRESS")? {
            self.expect_ident_ci("EVENTS")?;
            true
        } else {
            false
        };

        Ok(QueryExpr::Insert(InsertQuery {
            table,
            entity_type,
            columns,
            value_exprs: all_value_exprs,
            values: all_values,
            source,
            on_conflict,
            returning,
            keyword_names,
            ttl_ms,
            expires_at_ms,
            with_metadata,
            auto_embed,
            suppress_events,
        }))
    }

    fn parse_on_conflict_clause(
        &mut self,
        keyword_names: &mut Vec<String>,
    ) -> Result<Option<OnConflictClause>, ParseError> {
        if !self.consume(&Token::On)? {
            return Ok(None);
        }
        self.expect_ident_ci("CONFLICT")?;
        let target = if self.consume(&Token::LParen)? {
            let columns = self.parse_ident_list_into(Vec::new(), keyword_names)?;
            self.expect(Token::RParen)?;
            Some(columns)
        } else {
            None
        };
        self.expect_ident_ci("DO")?;
        let action = if self.consume_ident_ci("NOTHING")? {
            OnConflictAction::DoNothing
        } else if self.consume(&Token::Select)? {
            if target.as_ref().is_none_or(Vec::is_empty) {
                return Err(ParseError::new(
                    "ON CONFLICT DO SELECT requires a column target",
                    self.position(),
                ));
            }
            OnConflictAction::DoSelect
        } else {
            if target.is_none() {
                return Err(ParseError::new(
                    "ON CONFLICT DO UPDATE requires a column target",
                    self.position(),
                ));
            }
            self.expect(Token::Update)?;
            self.expect(Token::Set)?;
            let mut assignments = Vec::new();
            loop {
                let column = self.parse_update_assignment_target()?;
                self.expect(Token::Eq)?;
                assignments.push((column, self.parse_expr()?));
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            let predicate = if self.consume(&Token::Where)? {
                Some(self.parse_expr()?)
            } else {
                None
            };
            OnConflictAction::DoUpdate {
                assignments,
                predicate,
            }
        };
        Ok(Some(OnConflictClause { target, action }))
    }

    /// ADR 0067 (#1709): the document INSERT column list is dead. The
    /// canonical form is bare `VALUES (<json-literal>)`, so a document
    /// INSERT carries no column list and we synthesize the implicit
    /// `body` column here for the runtime document path. A leftover `(…)`
    /// column list is rejected with a didactic error: `_ttl` metadata
    /// columns point at `WITH TTL`; anything else (including the old
    /// ceremonial `body`) shows the bare `VALUES` form.
    fn parse_document_insert_columns(&mut self) -> Result<Vec<String>, ParseError> {
        if !self.check(&Token::LParen) {
            return Ok(vec!["body".to_string()]);
        }
        self.expect(Token::LParen)?;
        let columns = self.parse_ident_list()?;
        self.expect(Token::RParen)?;
        if columns.iter().any(|column| is_legacy_ttl_column(column)) {
            return Err(ParseError::document_insert_ttl_column(self.position()));
        }
        Err(ParseError::document_insert_column_list(self.position()))
    }

    /// ADR 0067 (#1709): a document body must be an inline strict-JSON
    /// literal. A bare quoted string literal in a document `VALUES` row is
    /// the removed coercion (`VALUES ('{…}')`) and is rejected with a
    /// didactic error. Parameters (`$N` / `?`) and `JSON_PARSE(<expr>)`
    /// remain valid, so only `Expr::Literal { Value::Text }` is rejected.
    fn reject_document_string_body(&self, value_exprs: &[Vec<Expr>]) -> Result<(), ParseError> {
        for row in value_exprs {
            for expr in row {
                if let Expr::Literal {
                    value: Value::Text(_),
                    ..
                } = expr
                {
                    return Err(ParseError::document_insert_quoted_body(self.position()));
                }
            }
        }
        Ok(())
    }

    /// Parse TTL duration value using the same logic as CREATE TABLE ... WITH TTL.
    fn parse_ttl_duration(&mut self) -> Result<u64, ParseError> {
        // Reuse the DDL TTL parser: expects a number followed by optional unit
        let ttl_value = self.parse_float()?;
        let ttl_unit = match self.peek() {
            Token::Ident(unit) => {
                let unit = unit.clone();
                self.advance()?;
                unit
            }
            _ => "s".to_string(),
        };

        let multiplier_ms = match ttl_unit.to_ascii_lowercase().as_str() {
            "ms" | "msec" | "millisecond" | "milliseconds" => 1.0,
            "s" | "sec" | "secs" | "second" | "seconds" => 1_000.0,
            "m" | "min" | "mins" | "minute" | "minutes" => 60_000.0,
            "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000.0,
            "d" | "day" | "days" => 86_400_000.0,
            other => {
                return Err(ParseError::new(
                    // F-05: render `other` via `{:?}` so caller-controlled
                    // bytes (CR / LF / NUL / quotes) are escaped before
                    // landing in the JSON/audit/log/gRPC error sinks.
                    format!(
                        "unsupported TTL unit {other:?}; supported units: ms, s, m, h, d (e.g. `WITH TTL 30 m`)"
                    ),
                    self.position(),
                ));
            }
        };

        Ok((ttl_value * multiplier_ms) as u64)
    }

    /// Parse WITH clauses: WITH TTL | EXPIRES AT | METADATA | AUTO EMBED
    /// Returns (ttl_ms, expires_at_ms, metadata, auto_embed)
    pub fn parse_with_clauses(
        &mut self,
    ) -> Result<
        (
            Option<u64>,
            Option<u64>,
            Vec<(String, Value)>,
            Option<crate::ast::AutoEmbedConfig>,
        ),
        ParseError,
    > {
        let mut ttl_ms = None;
        let mut expires_at_ms = None;
        let mut with_metadata = Vec::new();
        let mut auto_embed = None;

        while self.consume(&Token::With)? {
            if self.consume_ident_ci("TTL")? {
                ttl_ms = Some(self.parse_ttl_duration()?);
            } else if self.consume_ident_ci("EXPIRES")? {
                self.expect_ident_ci("AT")?;
                let ts = self.parse_expires_at_value()?;
                expires_at_ms = Some(ts);
            } else if self.consume(&Token::Metadata)? || self.consume_ident_ci("METADATA")? {
                with_metadata = self.parse_with_metadata_pairs()?;
            } else if self.consume_ident_ci("AUTO")? {
                // WITH AUTO EMBED (field1, field2) [USING provider] [MODEL 'model']
                self.consume_ident_ci("EMBED")?;
                self.expect(Token::LParen)?;
                let mut fields = Vec::new();
                loop {
                    fields.push(self.expect_ident()?);
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
                self.expect(Token::RParen)?;
                // `USING` is a reserved keyword (`Token::Using`), so
                // `consume_ident_ci` would never match. Use the typed
                // consumer instead. See bug #108 (mirrors the #92 fix
                // for migration `DEPENDS ON`).
                // Empty means "no explicit provider" — the runtime resolves
                // it via the embeddings task pointer (ADR-0068 §5). Only an
                // explicit `USING` names a provider here.
                let provider = if self.consume(&Token::Using)? {
                    match self.peek() {
                        Token::String(_) => self.parse_string()?,
                        _ => self.expect_ident()?,
                    }
                } else {
                    String::new()
                };
                let model = if self.consume_ident_ci("MODEL")? {
                    Some(self.parse_string()?)
                } else {
                    None
                };
                auto_embed = Some(crate::ast::AutoEmbedConfig {
                    fields,
                    provider,
                    model,
                });
            } else {
                return Err(ParseError::expected(
                    vec!["TTL", "EXPIRES AT", "METADATA", "AUTO EMBED"],
                    self.peek(),
                    self.position(),
                ));
            }
        }

        Ok((ttl_ms, expires_at_ms, with_metadata, auto_embed))
    }

    /// Expect a case-insensitive identifier (error if not found)
    pub(super) fn expect_ident_ci(&mut self, expected: &str) -> Result<(), ParseError> {
        if self.consume_ident_ci(expected)? {
            Ok(())
        } else {
            Err(ParseError::expected(
                vec![expected],
                self.peek(),
                self.position(),
            ))
        }
    }

    /// Parse an absolute expiration timestamp (unix ms or string date)
    fn parse_expires_at_value(&mut self) -> Result<u64, ParseError> {
        // Try integer (unix timestamp in ms)
        if let Ok(value) = self.parse_integer() {
            return Ok(value as u64);
        }
        // Try string like '2026-12-31' — convert to unix ms
        if let Ok(text) = self.parse_string() {
            // Simple ISO date parsing: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS
            let trimmed = text.trim();
            if let Ok(ts) = trimmed.parse::<u64>() {
                return Ok(ts);
            }
            // Basic date parsing — delegate to chrono if available, or simple heuristic
            return Err(ParseError::new(
                // F-05: `trimmed` is caller-controlled string-literal bytes.
                // Render via `{:?}` so CR/LF/NUL/quotes are escaped before
                // the message reaches the JSON / audit / log / gRPC sinks.
                format!("EXPIRES AT requires a unix timestamp in milliseconds, got {trimmed:?}"),
                self.position(),
            ));
        }
        Err(ParseError::expected(
            vec!["timestamp (unix ms) or 'YYYY-MM-DD'"],
            self.peek(),
            self.position(),
        ))
    }

    /// Parse WITH METADATA (key1 = 'value1', key2 = 42)
    fn parse_with_metadata_pairs(&mut self) -> Result<Vec<(String, Value)>, ParseError> {
        self.expect(Token::LParen)?;
        let mut pairs = Vec::new();
        if !self.check(&Token::RParen) {
            loop {
                let key = self.expect_ident_or_keyword()?.to_ascii_lowercase();
                self.expect(Token::Eq)?;
                let value = self.parse_literal_value()?;
                pairs.push((key, value));
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
        }
        self.expect(Token::RParen)?;
        Ok(pairs)
    }

    /// Parse: UPDATE table SET col1=val1, col2=val2 [WHERE filter] [WITH TTL|EXPIRES AT|METADATA]
    pub fn parse_update_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Update)?;
        let table = self.parse_collection_name()?;
        let target = self.parse_update_target()?;
        let target_alias = self.parse_dml_relation_alias()?;
        self.expect(Token::Set)?;

        let mut assignments = Vec::new();
        let mut assignment_exprs = Vec::new();
        let mut compound_assignment_ops = Vec::new();
        loop {
            let col = self.parse_update_assignment_target()?;
            let compound_op = if self.consume(&Token::Eq)? {
                None
            } else {
                let op = match self.peek() {
                    Token::Plus => BinOp::Add,
                    Token::Dash | Token::Minus => BinOp::Sub,
                    Token::Star => BinOp::Mul,
                    Token::Slash => BinOp::Div,
                    Token::Percent => BinOp::Mod,
                    _ => {
                        return Err(ParseError::expected(
                            vec!["=", "+=", "-=", "*=", "/=", "%="],
                            self.peek(),
                            self.position(),
                        ));
                    }
                };
                self.advance()?;
                self.expect(Token::Eq)?;
                Some(op)
            };
            let expr = self.parse_expr()?;
            let folded = fold_expr_to_value(expr.clone()).ok();
            assignment_exprs.push((col.clone(), expr));
            compound_assignment_ops.push(compound_op);
            if compound_op.is_none() {
                if let Some(val) = folded {
                    assignments.push((col.clone(), val));
                }
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }

        let source = self.parse_dml_source(Token::From, target_alias)?;
        let filter = if self.consume(&Token::Where)? {
            Some(self.parse_filter()?)
        } else {
            None
        };
        let where_expr = filter.as_ref().map(filter_to_expr);

        let (ttl_ms, expires_at_ms, with_metadata, _auto_embed) = self.parse_with_clauses()?;

        let (claim_limit, claim_exact) = if self.consume_ident_ci("CLAIM")? {
            if self.consume_ident_ci("EXACT")? {
                (Some(self.parse_integer()? as u64), true)
            } else {
                self.expect(Token::Limit)?;
                (Some(self.parse_integer()? as u64), false)
            }
        } else {
            (None, false)
        };

        let mut order_by = if self.consume(&Token::Order)? {
            self.expect(Token::By)?;
            let clauses = self.parse_order_by_list()?;
            validate_update_order_by(&clauses, self.position())?;
            clauses
        } else {
            Vec::new()
        };

        // Optional `LIMIT N` — used by `BATCH N ROWS` data migrations
        // to cap a single batch. Must come after WHERE / WITH because
        // those have their own keyword tokens that the LIMIT branch
        // would otherwise mis-consume.
        let limit = if self.consume(&Token::Limit)? {
            Some(self.parse_integer()? as u64)
        } else {
            None
        };
        // CLAIM LIMIT acts as the LIMIT for the purpose of ORDER BY semantics:
        // a claim without a conventional LIMIT still has a deterministic bound.
        let effective_limit = limit.is_some() || claim_limit.is_some();
        if !order_by.is_empty() && !effective_limit {
            return Err(ParseError::new(
                "UPDATE ORDER BY requires LIMIT",
                self.position(),
            ));
        }
        if claim_limit.is_some() && order_by.is_empty() {
            return Err(ParseError::new(
                "UPDATE CLAIM requires ORDER BY",
                self.position(),
            ));
        }
        if !order_by.is_empty() && !update_order_by_mentions_rid(&order_by) {
            order_by.push(OrderByClause {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: "rid".to_string(),
                },
                expr: None,
                ascending: true,
                nulls_first: false,
            });
        }

        let mut keyword_names = Vec::new();
        let returning = self.parse_returning_clause_for(
            source
                .as_ref()
                .map(|source| source.target_alias.as_deref().unwrap_or(&table)),
            &mut keyword_names,
        )?;

        let suppress_events = if self.consume_ident_ci("SUPPRESS")? {
            self.expect_ident_ci("EVENTS")?;
            true
        } else {
            false
        };

        Ok(QueryExpr::Update(UpdateQuery {
            table,
            source,
            target,
            assignment_exprs,
            compound_assignment_ops,
            assignments,
            where_expr,
            filter,
            ttl_ms,
            expires_at_ms,
            with_metadata,
            returning,
            keyword_names,
            claim_limit,
            claim_exact,
            order_by,
            limit,
            suppress_events,
        }))
    }

    fn parse_update_assignment_target(&mut self) -> Result<String, ParseError> {
        // Dotted assignment targets (`SET a.b.c = …`) parse for every target
        // (ADR 0067, #1711). Whether a nested path is legal is a model
        // question the parser cannot answer — the analyzer resolves the
        // collection's model from the catalog and rejects dotted targets off a
        // document collection.
        let mut segments = vec![self.expect_column_ident()?];
        while self.consume(&Token::Dot)? {
            segments.push(self.expect_column_ident()?);
        }
        Ok(segments.join("."))
    }

    fn parse_update_target(&mut self) -> Result<UpdateTarget, ParseError> {
        // Model markers on UPDATE are removed (ADR 0067, #1711): the catalog
        // already knows every existing collection's model, so `DOCUMENTS` /
        // `ROWS` / `KV` are redundant and rejected with a didactic error that
        // points at the unmarked form. `NODES` / `EDGES` stay — a graph
        // collection holds both record kinds, so only the user can say which
        // one an UPDATE targets.
        if self.check(&Token::Kv) {
            return Err(self.removed_update_marker_error("KV"));
        }
        if self.check(&Token::Rows) {
            return Err(self.removed_update_marker_error("ROWS"));
        }
        if matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("DOCUMENTS")) {
            return Err(self.removed_update_marker_error("DOCUMENTS"));
        }
        if self.consume_ident_ci("NODES")? {
            return Ok(UpdateTarget::Nodes);
        }
        if self.consume_ident_ci("EDGES")? {
            return Ok(UpdateTarget::Edges);
        }
        Ok(UpdateTarget::Rows)
    }

    /// Build the didactic error for a removed UPDATE model marker (ADR 0067,
    /// #1711). The catalog knows the collection's model, so the marker is
    /// redundant; the message names the unmarked form and the graph exception.
    fn removed_update_marker_error(&self, marker: &str) -> ParseError {
        ParseError::new(
            format!(
                "the `{marker}` UPDATE model marker has been removed; the catalog \
                 already knows the collection's model — write `UPDATE <collection> \
                 SET …` with no marker. (Graph updates still name `NODES` or `EDGES`, \
                 since a graph collection holds both record kinds.)"
            ),
            self.position(),
        )
    }

    /// Parse: DELETE FROM table [WHERE filter]
    pub fn parse_delete_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Delete)?;
        self.expect(Token::From)?;
        let table = self.parse_collection_name()?;
        let target_alias = self.parse_dml_relation_alias()?;
        let source = self.parse_dml_source(Token::Using, target_alias)?;

        let filter = if self.consume(&Token::Where)? {
            let previous = std::mem::replace(&mut self.allow_exists, true);
            let parsed = self.parse_filter();
            self.allow_exists = previous;
            Some(parsed?)
        } else {
            None
        };

        let where_expr = filter.as_ref().map(filter_to_expr);

        let mut keyword_names = Vec::new();
        let returning = self.parse_returning_clause_for(
            source
                .as_ref()
                .map(|source| source.target_alias.as_deref().unwrap_or(&table)),
            &mut keyword_names,
        )?;

        let suppress_events = if self.consume_ident_ci("SUPPRESS")? {
            self.expect_ident_ci("EVENTS")?;
            true
        } else {
            false
        };

        Ok(QueryExpr::Delete(DeleteQuery {
            table,
            source,
            where_expr,
            filter,
            returning,
            keyword_names,
            suppress_events,
        }))
    }

    fn parse_dml_relation_alias(&mut self) -> Result<Option<String>, ParseError> {
        if self.consume(&Token::As)?
            || matches!(self.peek(), Token::Ident(name) if !name.eq_ignore_ascii_case("SUPPRESS"))
            || matches!(self.peek(), Token::QuotedIdent(_))
        {
            return self.expect_ident().map(Some);
        }
        Ok(None)
    }

    fn parse_dml_source(
        &mut self,
        keyword: Token,
        target_alias: Option<String>,
    ) -> Result<Option<SqlDmlSource>, ParseError> {
        if !self.consume(&keyword)? {
            if target_alias.is_some() {
                return Err(ParseError::new(
                    "a target alias requires FROM or USING in this mutation",
                    self.position(),
                ));
            }
            return Ok(None);
        }
        Ok(Some(SqlDmlSource {
            target_alias,
            table: self.parse_collection_name()?,
            alias: self.parse_dml_relation_alias()?,
            merge_insert: None,
        }))
    }

    pub(crate) fn parse_merge_into(&mut self) -> Result<UpdateQuery, ParseError> {
        self.expect_ident_ci("MERGE")?;
        self.expect(Token::Into)?;
        let table = self.parse_collection_name()?;
        let target_alias = self.parse_dml_relation_alias()?;
        self.expect(Token::Using)?;
        let source_table = self.parse_collection_name()?;
        let source_alias = self.parse_dml_relation_alias()?;
        self.expect(Token::On)?;
        let filter = self.parse_filter()?;
        let where_expr = Some(filter_to_expr(&filter));

        self.expect_ident_ci("WHEN")?;
        self.expect_ident_ci("MATCHED")?;
        self.expect_ident_ci("THEN")?;
        self.expect(Token::Update)?;
        self.expect(Token::Set)?;
        let mut assignment_exprs = Vec::new();
        loop {
            let column = self.expect_column_ident()?;
            self.expect(Token::Eq)?;
            assignment_exprs.push((column, self.parse_expr()?));
            if !self.consume(&Token::Comma)? {
                break;
            }
        }

        self.expect_ident_ci("WHEN")?;
        self.expect(Token::Not)?;
        self.expect_ident_ci("MATCHED")?;
        self.expect_ident_ci("THEN")?;
        self.expect(Token::Insert)?;
        self.expect(Token::LParen)?;
        let mut keyword_names = Vec::new();
        let columns = self.parse_ident_list_into(Vec::new(), &mut keyword_names)?;
        self.expect(Token::RParen)?;
        self.expect(Token::Values)?;
        self.expect(Token::LParen)?;
        let values = self.parse_dml_expr_list()?;
        self.expect(Token::RParen)?;
        if columns.len() != values.len() {
            return Err(ParseError::new(
                "MERGE INSERT column and value counts differ",
                self.position(),
            ));
        }

        Ok(UpdateQuery {
            table,
            source: Some(SqlDmlSource {
                target_alias,
                table: source_table,
                alias: source_alias,
                merge_insert: Some(SqlMergeInsert { columns, values }),
            }),
            target: UpdateTarget::Rows,
            compound_assignment_ops: vec![None; assignment_exprs.len()],
            assignment_exprs,
            assignments: Vec::new(),
            where_expr,
            filter: Some(filter),
            ttl_ms: None,
            expires_at_ms: None,
            with_metadata: Vec::new(),
            returning: None,
            keyword_names,
            claim_limit: None,
            claim_exact: false,
            order_by: Vec::new(),
            limit: None,
            suppress_events: false,
        })
    }

    /// Parse optional `RETURNING (* | col [, col ...])` clause.
    /// Returns `None` if no RETURNING token, errors if RETURNING is present
    /// but not followed by `*` or a non-empty column list.
    fn parse_returning_clause_for(
        &mut self,
        qualifier: Option<&str>,
        keyword_names: &mut Vec<String>,
    ) -> Result<Option<Vec<ReturningItem>>, ParseError> {
        if !self.consume(&Token::Returning)? {
            return Ok(None);
        }
        if self.consume(&Token::Star)? {
            return Ok(Some(vec![ReturningItem::All]));
        }
        let mut items = Vec::new();
        loop {
            if returning_expr_start(self.peek()) {
                return Err(returning_expr_not_supported(self.position()));
            }
            let mut col = self.expect_update_returning_column(keyword_names)?;
            if qualifier.is_some() && self.consume(&Token::Dot)? {
                if qualifier != Some(col.as_str()) {
                    return Err(ParseError::new(
                        "RETURNING currently supports target columns only",
                        self.position(),
                    ));
                }
                if self.consume(&Token::Star)? {
                    items.push(ReturningItem::All);
                    break;
                }
                col = self.expect_update_returning_column(keyword_names)?;
            }
            items.push(ReturningItem::Column(col));
            if returning_expr_tail(self.peek()) {
                return Err(returning_expr_not_supported(self.position()));
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        if items.is_empty() {
            return Err(ParseError::expected(
                vec!["*", "column name"],
                self.peek(),
                self.position(),
            ));
        }
        Ok(Some(items))
    }

    fn expect_update_returning_column(
        &mut self,
        keyword_names: &mut Vec<String>,
    ) -> Result<String, ParseError> {
        if self.consume(&Token::Weight)? {
            keyword_names.push("weight".to_string());
            return Ok("weight".to_string());
        }
        self.expect_name_noting_keyword(keyword_names)
    }

    /// A name, noted in `keyword_names` when it is a keyword without quotes.
    fn expect_name_noting_keyword(
        &mut self,
        keyword_names: &mut Vec<String>,
    ) -> Result<String, ParseError> {
        let keyword = !matches!(self.peek(), Token::Ident(_) | Token::QuotedIdent(_));
        let name = self.expect_ident_or_keyword()?;
        if keyword {
            keyword_names.push(name.clone());
        }
        Ok(name)
    }

    /// Parse: ASK 'question' [USING provider] [MODEL 'model'] [DEPTH n]
    /// [LIMIT n] [MIN_SCORE x] [COLLECTION col] [PLAN] [STEPS n | EFFORT level]
    pub fn parse_ask_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.parse_ask_query_with_explain(false)
    }

    /// Parse: EXPLAIN ASK 'question' ...
    pub fn parse_explain_ask_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.advance()?; // consume EXPLAIN
        if !matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("ASK")) {
            return Err(ParseError::expected(
                vec!["ASK"],
                self.peek(),
                self.position(),
            ));
        }
        self.parse_ask_query_with_explain(true)
    }

    fn parse_ask_query_with_explain(&mut self, explain: bool) -> Result<QueryExpr, ParseError> {
        self.advance()?; // consume ASK

        let (question, question_param) = match self.peek() {
            Token::String(_) => (self.parse_string()?, None),
            Token::Dollar | Token::Question => {
                let index = self.parse_param_slot("ASK question")?;
                (String::new(), Some(index))
            }
            other => {
                return Err(ParseError::expected(
                    vec!["string", "$N", "?"],
                    other,
                    self.position(),
                ));
            }
        };

        let mut provider = None;
        let mut model = None;
        let mut depth = None;
        let mut limit = None;
        let mut min_score = None;
        let mut collection = None;
        let mut temperature = None;
        let mut seed = None;
        let mut strict = true;
        let mut stream = false;
        let mut cache = AskCacheClause::Default;
        let mut plan_only = false;
        let mut steps = None;
        let mut effort = None;
        let mut budget_microusd = None;
        let mut thread = None;

        // Parse optional clauses in any order. Loop bound = number of
        // clause kinds, so each can appear at most once.
        for _ in 0..18 {
            if self.consume(&Token::Using)? {
                provider = Some(match &self.current.token {
                    Token::String(_) => self.parse_string()?,
                    _ => self.expect_ident()?,
                });
            } else if self.consume_ident_ci("MODEL")? {
                model = Some(self.parse_string()?);
            } else if self.consume(&Token::Depth)? {
                depth = Some(self.parse_integer()? as usize);
            } else if self.consume(&Token::Limit)? {
                limit = Some(self.parse_integer()? as usize);
            } else if self.consume(&Token::MinScore)? {
                min_score = Some(self.parse_float()? as f32);
            } else if self.consume(&Token::Collection)? {
                collection = Some(self.expect_ident()?);
            } else if self.consume_ident_ci("TEMPERATURE")? {
                temperature = Some(self.parse_float()? as f32);
            } else if self.consume_ident_ci("SEED")? {
                seed = Some(self.parse_integer()? as u64);
            } else if self.consume_ident_ci("STRICT")? {
                let value = self.expect_ident_or_keyword()?;
                if value.eq_ignore_ascii_case("ON") {
                    strict = true;
                } else if value.eq_ignore_ascii_case("OFF") {
                    strict = false;
                } else {
                    return Err(ParseError::new(
                        "Expected ON or OFF after STRICT",
                        self.position(),
                    ));
                }
            } else if self.consume_ident_ci("STREAM")? {
                stream = true;
            } else if self.consume_ident_ci("CACHE")? {
                if !matches!(cache, AskCacheClause::Default) {
                    return Err(ParseError::new(
                        "ASK cache clause specified more than once",
                        self.position(),
                    ));
                }
                let ttl = self.expect_ident_or_keyword()?;
                if !ttl.eq_ignore_ascii_case("TTL") {
                    return Err(ParseError::new("Expected TTL after CACHE", self.position()));
                }
                cache = AskCacheClause::CacheTtl(self.parse_string()?);
            } else if self.consume_ident_ci("NOCACHE")? {
                if !matches!(cache, AskCacheClause::Default) {
                    return Err(ParseError::new(
                        "ASK cache clause specified more than once",
                        self.position(),
                    ));
                }
                cache = AskCacheClause::NoCache;
            } else if self.consume(&Token::As)? {
                // Clean break (ADR 0068, #1751): `ASK ... AS RQL` was removed.
                // Point the caller at the replacement: `PLAN` returns the
                // typed plan and candidate query without executing.
                return Err(ParseError::new(
                    "ASK ... AS RQL was removed: use `ASK '<question>' PLAN` to return the \
                     typed plan and candidate query without executing",
                    self.position(),
                ));
            } else if self.consume_ident_ci("EXECUTE")? {
                // Clean break (ADR 0068, #1751): `ASK ... EXECUTE` was removed.
                // Read-only candidates auto-execute by default; `PLAN`
                // inspects the query without running it.
                return Err(ParseError::new(
                    "ASK ... EXECUTE was removed: read-only candidates auto-execute by default; \
                     use `ASK '<question>' PLAN` to inspect the query without executing",
                    self.position(),
                ));
            } else if self.consume_ident_ci("PLAN")? {
                if plan_only {
                    return Err(ParseError::new(
                        "ASK PLAN specified more than once",
                        self.position(),
                    ));
                }
                plan_only = true;
            } else if self.consume_ident_ci("THREAD")? {
                if thread.is_some() {
                    return Err(ParseError::new(
                        "ASK THREAD specified twice",
                        self.position(),
                    ));
                }
                thread = Some(self.parse_string()?);
            } else if self.consume_ident_ci("BUDGET")? {
                if budget_microusd.is_some() {
                    return Err(ParseError::new(
                        "ASK BUDGET specified more than once",
                        self.position(),
                    ));
                }
                // Parse the source spelling, before any floating-point rounding.
                let token = &self.current;
                let amount = match token.token {
                    Token::Integer(_) | Token::Float(_) => self
                        .lexer
                        .source()
                        .get(token.start.offset as usize..token.end.offset as usize)
                        .and_then(ask_budget_microusd),
                    _ => None,
                };
                budget_microusd = Some(amount.ok_or_else(|| {
                    ParseError::new(
                        "ASK BUDGET expects non-negative USD with up to six decimal places",
                        self.position(),
                    )
                })?);
                self.advance()?;
            } else if self.consume_ident_ci("EFFORT")? {
                if effort.is_some() {
                    return Err(ParseError::new(
                        "ASK EFFORT specified more than once",
                        self.position(),
                    ));
                }
                let position = self.position();
                let level = match self.peek() {
                    Token::String(_) => self.parse_string()?,
                    _ => self.expect_ident()?,
                };
                effort = AskQuery::effort_steps(&level);
                if effort.is_none() {
                    return Err(ParseError::new(
                        "ASK EFFORT expects LOW, MEDIUM, HIGH, XHIGH or XXHIGH",
                        position,
                    ));
                }
            } else if self.consume_ident_ci("STEPS")? {
                if steps.is_some() {
                    return Err(ParseError::new(
                        "ASK STEPS specified more than once",
                        self.position(),
                    ));
                }
                let n = self.parse_integer()?;
                if n < 1 {
                    return Err(ParseError::new(
                        "ASK STEPS must be a positive integer",
                        self.position(),
                    ));
                }
                steps = Some(n as usize);
            } else {
                break;
            }
        }

        if steps.is_some() && effort.is_some() {
            return Err(ParseError::new(
                "ASK STEPS and EFFORT are mutually exclusive",
                self.position(),
            ));
        }
        Ok(QueryExpr::Ask(AskQuery {
            explain,
            question,
            question_param,
            thread,
            provider,
            model,
            depth,
            limit,
            min_score,
            collection,
            temperature,
            seed,
            strict,
            stream,
            cache,
            plan_only,
            steps: steps.or(effort),
            budget_microusd,
        }))
    }

    /// Consume a checked separator. Only change how a borrowed name becomes
    /// owned, leaving keyword handling and identifier validation to the caller.
    fn advance_to_name(&mut self, spare: Option<&mut String>) -> Result<(), ParseError> {
        let Some(buffer) = spare.filter(|s| s.capacity() != 0) else {
            self.advance()?;
            return Ok(());
        };
        self.count_token()?;
        let next = self.lexer.next_token_ref()?;
        let mut reuse = |text: &str| {
            debug_assert!(buffer.is_empty());
            buffer.push_str(text);
            std::mem::take(buffer)
        };
        let token = match next.token {
            TokenRef::Ident(s) => Token::Ident(reuse(s)),
            TokenRef::QuotedIdent(s) => Token::QuotedIdent(reuse(s)),
            other => other.into_owned(),
        };
        self.current = Spanned::new(token, next.start, next.end);
        Ok(())
    }

    /// Parse comma-separated identifiers (accepts keywords as column names in DML context)
    pub(super) fn parse_ident_list(&mut self) -> Result<Vec<String>, ParseError> {
        self.parse_ident_list_into(Vec::new(), &mut Vec::new())
    }

    fn parse_ident_list_into(
        &mut self,
        mut idents: Vec<String>,
        keyword_names: &mut Vec<String>,
    ) -> Result<Vec<String>, ParseError> {
        let mut count = 0;
        loop {
            let name = self.expect_name_noting_keyword(keyword_names)?;
            if let Some(slot) = idents.get_mut(count) {
                *slot = name;
            } else {
                idents.push(name);
            }
            count += 1;
            if !self.check(&Token::Comma) {
                break;
            }
            self.advance_to_name(idents.get_mut(count))?;
        }
        idents.truncate(count);
        Ok(idents)
    }

    /// Parse comma-separated literal values for DML statements
    fn parse_dml_value_list(&mut self) -> Result<Vec<Value>, ParseError> {
        self.parse_dml_expr_list()?
            .into_iter()
            .map(fold_expr_to_value)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|msg| ParseError::new(msg, self.position()))
    }

    pub(super) fn parse_dml_expr_list(&mut self) -> Result<Vec<Expr>, ParseError> {
        let mut values = Vec::new();
        loop {
            values.push(self.parse_expr()?);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        Ok(values)
    }

    /// Consume the opening parenthesis or comma and parse the next VALUES
    /// expression. Plain string atoms can go straight from SQL to Value.
    fn parse_insert_value(&mut self, values: &mut Vec<Expr>) -> Result<(), ParseError> {
        self.count_token()?;
        let next = self.lexer.next_token_ref()?;
        // Let the normal cursor report limit errors at the literal itself.
        let text = match next.token {
            TokenRef::String(text)
                if self.tokens_consumed < self.max_tokens
                    && self.depth.depth < self.depth.max_depth =>
            {
                text
            }
            _ => {
                self.current = next.into_owned();
                values.push(self.parse_expr()?);
                return Ok(());
            }
        };
        let value = Value::text_str(text);
        // On a lexer error, peek() must still see the literal we just read.
        if let Err(error) = self.advance() {
            self.current = next.into_owned();
            return Err(error);
        }
        let atom = Expr::Literal {
            value,
            span: Span::new(next.start, self.position()),
        };
        self.enter_depth()?;
        let result = self.continue_expr(atom, 0);
        self.exit_depth();
        values.push(result?);
        Ok(())
    }

    /// Parse a single literal value (string, number, true, false, null, array)
    pub(crate) fn parse_literal_value(&mut self) -> Result<Value, ParseError> {
        // Depth guard: this function recurses for nested array `[…]`
        // and object `{…}` literals (see the LBracket / LBrace arms
        // below). Without entering the depth counter, an adversarial
        // payload like `[[[[…(10k×)…]]]]` would overflow the Rust
        // stack BEFORE `ParserLimits::max_depth` fires. The
        // `JsonLiteral` token path uses `json_literal_depth_check`
        // (iterative) — the bare `[`/`{` path needs the recursion
        // counter explicitly.
        self.enter_depth()?;
        let result = self.parse_literal_value_inner();
        self.exit_depth();
        result
    }

    // Double quotes remain string delimiters inside JSON arrays and objects.
    // At a SQL expression boundary the same token denotes a column identifier.
    fn parse_nested_json_value(&mut self) -> Result<Value, ParseError> {
        if let Token::QuotedIdent(value) = self.peek() {
            let text = Value::text_str(value);
            self.advance()?;
            return Ok(text);
        }
        self.parse_literal_value()
    }

    fn parse_literal_value_inner(&mut self) -> Result<Value, ParseError> {
        if let Token::String(text) = self.peek() {
            let value = Value::text_str(text);
            self.advance()?;
            return Ok(value);
        }

        // Consume the owned payload before any token clones. Advance first
        // so syntax and depth errors still point at the following token.
        if matches!(self.peek(), Token::JsonLiteral(_)) {
            let Token::JsonLiteral(raw) = self.advance()? else {
                unreachable!("peeked a JSON literal");
            };
            let json_value = reddb_types::utils::json::parse_rql_literal(&raw).map_err(|err| {
                ParseError::new(
                    // F-05: render the underlying parse-error string
                    // via `{:?}` so any user fragment serde echoed
                    // back (unexpected character, key text, …) is
                    // Debug-escaped before reaching the downstream
                    // JSON / audit / log / gRPC sinks.
                    format!("invalid JSON object literal: {:?}", err.to_string()),
                    self.position(),
                )
            })?;
            json_literal_depth_check(&json_value)
                .map_err(|err| ParseError::new(err, self.position()))?;
            let canonical = reddb_types::serde_json::Value::from(json_value);
            let bytes = reddb_types::json::to_vec(&canonical).map_err(|err| {
                ParseError::new(
                    // F-05: escape the encoder error via `{:?}` so any
                    // user fragment it carries cannot smuggle control
                    // bytes through downstream serialization sinks.
                    format!("failed to encode JSON literal: {:?}", err.to_string()),
                    self.position(),
                )
            })?;
            return Ok(Value::Json(bytes));
        }

        // Recognize PASSWORD('plaintext') and SECRET('plaintext') as
        // typed literal constructors. The parser stores them as
        // sentinel-prefixed values so that the INSERT executor can
        // apply the crypto transform (argon2id hash / AES-256-GCM
        // encrypt) without the parser depending on auth or crypto
        // subsystems.
        if let Token::Ident(name) = self.peek().clone() {
            let upper = name.to_uppercase();
            if upper == "PASSWORD" || upper == "SECRET" {
                self.advance()?; // consume ident
                self.expect(Token::LParen)?;
                let plaintext = self.parse_string()?;
                self.expect(Token::RParen)?;
                return Ok(match upper.as_str() {
                    "PASSWORD" => Value::Password(format!("@@plain@@{plaintext}")),
                    "SECRET" => Value::Secret(format!("@@plain@@{plaintext}").into_bytes()),
                    _ => unreachable!(),
                });
            }
            if upper == "SECRET_REF" {
                self.advance()?; // consume ident
                self.expect(Token::LParen)?;
                let store = self.expect_ident_or_keyword()?.to_ascii_lowercase();
                if store != "vault" {
                    return Err(ParseError::expected(
                        vec!["vault"],
                        self.peek(),
                        self.position(),
                    ));
                }
                self.expect(Token::Comma)?;
                let (collection, key) =
                    self.parse_kv_key(reddb_types::catalog::CollectionModel::VAULT)?;
                self.expect(Token::RParen)?;
                return Ok(secret_ref_value(&store, &collection, &key));
            }
        }

        match self.peek().clone() {
            Token::Minus | Token::Dash | Token::Plus => {
                let negative = !matches!(self.peek(), Token::Plus);
                self.advance()?;
                match self.peek().clone() {
                    Token::Integer(n) => {
                        self.advance()?;
                        let value = if negative {
                            n.checked_neg().ok_or_else(|| {
                                ParseError::new("integer negation overflow", self.position())
                            })?
                        } else {
                            n
                        };
                        Ok(Value::Integer(value))
                    }
                    Token::Float(n) => {
                        self.advance()?;
                        Ok(Value::Float(if negative { -n } else { n }))
                    }
                    ref other => Err(ParseError::expected(
                        vec!["number after sign"],
                        other,
                        self.position(),
                    )),
                }
            }
            Token::Integer(n) => {
                self.advance()?;
                Ok(Value::Integer(n))
            }
            Token::Float(n) => {
                self.advance()?;
                Ok(Value::Float(n))
            }
            Token::True => {
                self.advance()?;
                Ok(Value::Boolean(true))
            }
            Token::False => {
                self.advance()?;
                Ok(Value::Boolean(false))
            }
            Token::Null => {
                self.advance()?;
                Ok(Value::Null)
            }
            Token::LBracket => {
                // Parse array literal `[val1, val2, ...]` **losslessly** into a
                // `Value::Array`, preserving each element's integer/float/other
                // identity (issue #1708, ADR 0067). The parser deliberately does
                // NOT decide here whether the array is a vector or a JSON array:
                // committing to an f32 `Value::Vector` at parse time silently
                // corrupts large integers destined for a JSON position (e.g.
                // `[9007199254740993]`). Instead the analyzer/runtime resolves
                // the concrete shape from the target's type — a vector-typed
                // position coerces `Value::Array` → `Value::Vector`, a JSON
                // position coerces it to an exact JSON array.
                self.advance()?; // consume '['
                let mut items = Vec::new();
                if !self.check(&Token::RBracket) {
                    loop {
                        items.push(self.parse_nested_json_value()?);
                        if !self.consume(&Token::Comma)? {
                            break;
                        }
                    }
                }
                self.expect(Token::RBracket)?;
                Ok(Value::Array(items))
            }
            Token::LBrace => {
                // Parse JSON object literal {key: value, ...}
                self.advance()?; // consume '{'
                let mut map = reddb_types::json::Map::new();
                if !self.check(&Token::RBrace) {
                    loop {
                        // Key: string or identifier. Reserved-word
                        // keys (`level`, `msg`, `type`, …) fall through
                        // to `expect_ident_or_keyword`, which returns
                        // the canonical UPPERCASE spelling; lowercase
                        // that path so the JSON object preserves the
                        // source casing.
                        let key = match self.peek().clone() {
                            Token::String(s) => {
                                self.advance()?;
                                s
                            }
                            Token::Ident(s) | Token::QuotedIdent(s) => {
                                self.advance()?;
                                s
                            }
                            _ => self.expect_ident_or_keyword()?.to_ascii_lowercase(),
                        };
                        // Separator: ':' or '='
                        if !self.consume(&Token::Colon)? {
                            self.expect(Token::Eq)?;
                        }
                        // Value: recursive
                        let val = self.parse_nested_json_value()?;
                        map.insert(key, literal_value_to_json(&val));
                        if !self.consume(&Token::Comma)? {
                            break;
                        }
                    }
                }
                self.expect(Token::RBrace)?;
                let json_val = reddb_types::json::Value::Object(map);
                let bytes = reddb_types::json::to_vec(&json_val).unwrap_or_default();
                Ok(Value::Json(bytes))
            }
            ref other => Err(ParseError::expected(
                vec!["string", "number", "true", "false", "null", "[", "{"],
                other,
                self.position(),
            )),
        }
    }
}

/// ADR 0067 (#1709): the legacy metadata columns whose presence in a
/// document INSERT column list should steer the didactic error toward
/// `WITH TTL`. Mirrors `resolve_sql_ttl_metadata_key` in the server
/// runtime; kept local so the parser has no server dependency.
fn is_legacy_ttl_column(column: &str) -> bool {
    column.eq_ignore_ascii_case("_ttl")
        || column.eq_ignore_ascii_case("_ttl_ms")
        || column.eq_ignore_ascii_case("_expires_at")
}

/// Convert a parsed literal `Value` into a `reddb_types::json::Value`.
///
/// Array literals now parse into `Value::Array` (issue #1708). When an array
/// appears inside a JSON object-literal position (e.g.
/// `{roles: ['edge', 'cache']}`) it must serialise as a JSON array rather than
/// collapsing to `null` the way the old catch-all arm did. Recurses so nested
/// arrays and objects round-trip.
fn literal_value_to_json(val: &Value) -> reddb_types::json::Value {
    match val {
        Value::Null => reddb_types::json::Value::Null,
        Value::Boolean(b) => reddb_types::json::Value::Bool(*b),
        Value::Integer(i) => reddb_types::json::Value::Number(*i as f64),
        Value::Float(f) => reddb_types::json::Value::Number(*f),
        Value::Text(s) => reddb_types::json::Value::String(s.to_string()),
        Value::Json(bytes) => {
            reddb_types::json::from_slice(bytes).unwrap_or(reddb_types::json::Value::Null)
        }
        Value::Array(items) => {
            reddb_types::json::Value::Array(items.iter().map(literal_value_to_json).collect())
        }
        _ => reddb_types::json::Value::Null,
    }
}

fn returning_expr_start(token: &Token) -> bool {
    matches!(
        token,
        Token::Integer(_)
            | Token::Float(_)
            | Token::String(_)
            | Token::JsonLiteral(_)
            | Token::Null
            | Token::True
            | Token::False
            | Token::LParen
            | Token::Minus
            | Token::Question
            | Token::Dollar
    )
}

fn returning_expr_tail(token: &Token) -> bool {
    matches!(
        token,
        Token::LParen
            | Token::Plus
            | Token::Minus
            | Token::Star
            | Token::Slash
            | Token::Percent
            | Token::DoublePipe
            | Token::Pipe
            | Token::Eq
            | Token::Ne
            | Token::Lt
            | Token::Le
            | Token::Gt
            | Token::Ge
            | Token::Dot
            | Token::Colon
    )
}

fn validate_update_order_by(
    clauses: &[OrderByClause],
    position: crate::lexer::Position,
) -> Result<(), ParseError> {
    for clause in clauses {
        if clause.expr.is_some() {
            return Err(ParseError::new(
                "UPDATE ORDER BY only supports top-level fields",
                position,
            ));
        }
        match &clause.field {
            FieldRef::TableColumn { table, column }
                if table.is_empty() && !column.contains('.') => {}
            _ => {
                return Err(ParseError::new(
                    "UPDATE ORDER BY only supports top-level fields",
                    position,
                ));
            }
        }
    }
    Ok(())
}

fn update_order_by_mentions_rid(clauses: &[OrderByClause]) -> bool {
    clauses.iter().any(|clause| {
        matches!(
            &clause.field,
            FieldRef::TableColumn { table, column }
                if table.is_empty() && column.eq_ignore_ascii_case("rid")
        )
    })
}

fn returning_expr_not_supported(position: crate::lexer::Position) -> ParseError {
    ParseError::new(
        "NOT_YET_SUPPORTED: RETURNING expressions are not supported yet; use RETURNING * or named columns. Track a follow-up issue for RETURNING <expr>.",
        position,
    )
}

fn secret_ref_value(store: &str, collection: &str, key: &str) -> Value {
    let mut map = reddb_types::json::Map::new();
    map.insert(
        "type".to_string(),
        reddb_types::json::Value::String("secret_ref".to_string()),
    );
    map.insert(
        "store".to_string(),
        reddb_types::json::Value::String(store.to_string()),
    );
    map.insert(
        "collection".to_string(),
        reddb_types::json::Value::String(collection.to_string()),
    );
    map.insert(
        "key".to_string(),
        reddb_types::json::Value::String(key.to_string()),
    );
    Value::Json(
        reddb_types::json::to_vec(&reddb_types::json::Value::Object(map)).unwrap_or_default(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{InsertEntityType, ReturningItem, UpdateTarget};

    fn make_parser(input: &str) -> Parser<'_> {
        Parser::new(input).expect("lexer")
    }

    fn insert(input: &str) -> InsertQuery {
        let mut parser = make_parser(input);
        let QueryExpr::Insert(query) = parser.parse_insert_query().expect("insert") else {
            panic!("expected insert query");
        };
        query
    }

    fn update(input: &str) -> UpdateQuery {
        let mut parser = make_parser(input);
        let QueryExpr::Update(query) = parser.parse_update_query().expect("update") else {
            panic!("expected update query");
        };
        query
    }

    fn delete(input: &str) -> DeleteQuery {
        let mut parser = make_parser(input);
        let QueryExpr::Delete(query) = parser.parse_delete_query().expect("delete") else {
            panic!("expected delete query");
        };
        query
    }

    fn ask(input: &str) -> AskQuery {
        let mut parser = make_parser(input);
        let QueryExpr::Ask(query) = parser.parse_ask_query().expect("ask") else {
            panic!("expected ask query");
        };
        query
    }

    #[test]
    fn borrowed_text_preserves_owned_peek_and_advance() {
        let mut parser = make_parser("alpha 'one' 'two' 'it''s' \"beta\"");
        for expected in [
            Token::Ident("alpha".into()),
            Token::String("one".into()),
            Token::String("two".into()),
            Token::String("it's".into()),
            Token::QuotedIdent("beta".into()),
        ] {
            assert!(parser.check(&expected));
            assert_eq!(parser.peek(), &expected);
            assert_eq!(parser.peek(), &expected);
            assert_eq!(parser.advance().unwrap(), expected);
        }
        assert_eq!(parser.peek(), &Token::Eof);
    }

    #[test]
    fn insert_value_matches_regular_expression_including_limits_and_cursor_on_error() {
        for sql in [
            "('São Paulo' || 'x')",
            ", /* note */ 'a'::TEXT,",
            "('first' 'bad",
            "('it''s',",
            "('',",
            "('a' || ($1 || 'b'))",
            "($1,",
        ] {
            for max_depth in 0..=3 {
                for max_tokens in 0..=10 {
                    let limits = crate::ParserLimits {
                        max_depth,
                        max_tokens,
                        ..Default::default()
                    };
                    let mut regular = Parser::with_limits(sql, limits).unwrap();
                    let mut insert = Parser::with_limits(sql, limits).unwrap();
                    let expected = regular.advance().and_then(|_| regular.parse_expr());
                    let mut values = Vec::new();
                    let actual = insert
                        .parse_insert_value(&mut values)
                        .map(|()| values.pop().unwrap());
                    assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{sql}");
                    assert_eq!(insert.peek(), regular.peek());
                    assert_eq!(insert.position(), regular.position());
                    assert_eq!(insert.tokens_consumed, regular.tokens_consumed);
                    assert_eq!(insert.depth.depth, regular.depth.depth);
                }
            }
        }
    }

    #[test]
    fn recycled_rows_match_owned_inserts_across_batch_shapes_and_errors() {
        let mut buffers = crate::InsertRowBuffers::default();
        for sql in [
            "INSERT INTO products (id, title, price) VALUES (1, 'one', 2)",
            "INSERT INTO \"db.items\" (\"ação\", count) VALUES (1, 2)",
            "INSERT INTO t (x, y, z, w) VALUES (1, 2, 3, 4)",
            "INSERT INTO db.t (\"a.b\") VALUES (1)",
            "INSERT INTO t (a, b) VALUES (1, 2)",
            "INSERT INTO \"bad..name\" (a) VALUES (1)",
            "INSERT INTO t (id) VALUES (1)",
            "INSERT INTO \"a\"\"b\" (\"x\"\"y\") SELECT id FROM s",
            "INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')",
            "INSERT INTO t VALUES ($1)",
            "INSERT INTO t VALUES (1), (2, 3, 4, 5), (6, ''), (7, 'á')",
            "INSERT INTO t VALUES (1, ?), (2, ?), (3, ?)",
            "INSERT INTO t VALUES (1) ON CONFLICT (id) DO SELECT RETURNING id",
            "INSERT INTO t VALUES (1), (2) ON CONFLICT (id) DO SELECT RETURNING id",
            "INSERT INTO t VALUES (4), (5)",
            "INSERT INTO t SELECT id FROM s",
            "INSERT INTO t DOCUMENT VALUES ({\"id\":1})",
            "INSERT INTO t DOCUMENT VALUES ('bad')",
            "INSERT INTO t VALUES (4, CURRENT_TIMESTAMP)",
            "INSERT INTO t VALUES (1), (2, )",
            "INSERT INTO t VALUES (9, -1)",
        ] {
            let parsed = buffers.parse(sql);
            assert_eq!(
                format!("{parsed:?}"),
                format!("{:?}", crate::parse(sql)),
                "{sql}"
            );
            if let Ok(parsed) = parsed {
                let QueryExpr::Insert(query) = parsed.query else {
                    panic!("expected INSERT");
                };
                buffers.recycle(query);
            }
        }
    }

    #[test]
    fn recycling_clears_names_and_counts_their_spare_capacity() {
        let mut buffers = crate::InsertRowBuffers::default();
        let sql = "INSERT INTO products (title, price) VALUES ('a', 1)";
        buffers.recycle(insert(sql));
        assert!(buffers.table.is_empty());
        assert_eq!(buffers.columns.len(), 2);
        assert!(buffers.columns.iter().all(String::is_empty));

        let QueryExpr::Insert(mut query) = buffers.parse(sql).unwrap().query else {
            panic!("expected INSERT");
        };
        query.columns[0].reserve(128 * 1024);
        buffers.recycle(query);
        assert!(buffers.columns.is_empty() && buffers.exprs.is_empty());
        assert_eq!(buffers.table.capacity(), 0);
    }

    #[test]
    fn recycling_drops_payloads_and_limits_spare_capacity() {
        use std::sync::Arc;

        let mut buffers = crate::InsertRowBuffers::default();
        let query = insert("INSERT INTO t VALUES ('a long value outside the short text cache')");
        let Value::Text(text) = &query.values[0][0] else {
            panic!("expected text");
        };
        let weak = Arc::downgrade(text);
        buffers.recycle(query);
        assert!(weak.upgrade().is_none());
        buffers.parse_frontend("SELECT 1").unwrap();
        assert_eq!(buffers.exprs.len(), 1);
        assert!(buffers.exprs[0].is_empty() && buffers.values[0].is_empty());

        let QueryExpr::Insert(mut query) = buffers.parse("INSERT INTO t VALUES (1)").unwrap().query
        else {
            panic!("expected INSERT");
        };
        query.value_exprs[0].reserve(128 * 1024 / size_of::<Expr>() + 1);
        buffers.recycle(query);
        assert!(buffers.exprs.is_empty() && buffers.values.is_empty());
    }

    #[test]
    fn insert_preserves_expressions_and_folded_values_across_rows() {
        let query = insert(
            "INSERT INTO \"catalog.items\" (id, \"título\", price) VALUES \
             (1, 'São ''Paulo''', 2.5), ($1, 'São ''Paulo''', -3), (3, '', $2)",
        );
        assert_eq!(query.table, "catalog.items");
        assert_eq!(query.columns, ["id", "título", "price"]);
        assert_eq!(
            query.values,
            [
                vec![
                    Value::Integer(1),
                    Value::text("São 'Paulo'"),
                    Value::Float(2.5)
                ],
                vec![Value::Null, Value::text("São 'Paulo'"), Value::Integer(-3)],
                vec![Value::Integer(3), Value::text(""), Value::Null],
            ]
        );
        assert_eq!(query.value_exprs.len(), 3);
        assert!(matches!(
            query.value_exprs[1][0],
            Expr::Parameter { index: 0, .. }
        ));
        assert!(matches!(
            query.value_exprs[2][2],
            Expr::Parameter { index: 1, .. }
        ));
        for (exprs, values) in query.value_exprs.iter().zip(&query.values) {
            assert_eq!(exprs.len(), values.len());
            assert!(matches!(&exprs[1], Expr::Literal { value, .. } if value == &values[1]));
        }
    }

    #[test]
    fn insert_entity_types_with_options_returning_and_suppress_events() {
        let cases = [
            (
                "INSERT INTO items NODE (id) VALUES (1)",
                InsertEntityType::Node,
            ),
            (
                "INSERT INTO items EDGE (id) VALUES (1)",
                InsertEntityType::Edge,
            ),
            (
                "INSERT INTO items VECTOR (id) VALUES (1)",
                InsertEntityType::Vector,
            ),
            (
                "INSERT INTO items DOCUMENT VALUES ({\"id\": 1})",
                InsertEntityType::Document,
            ),
            ("INSERT INTO items KV (id) VALUES (1)", InsertEntityType::Kv),
        ];
        for (input, expected) in cases {
            assert_eq!(insert(input).entity_type, expected, "{input}");
        }

        let query = insert(
            "INSERT INTO docs (id, body) VALUES (1, 'red'), (2, ?) \
             WITH TTL 2 h WITH EXPIRES AT 999 \
             WITH METADATA (source = 'test', score = 3) \
             WITH AUTO EMBED (body, title) USING openai MODEL 'text-embedding-3-small' \
             RETURNING * SUPPRESS EVENTS",
        );
        assert_eq!(query.table, "docs");
        assert_eq!(query.entity_type, InsertEntityType::Row);
        assert_eq!(query.columns, vec!["id", "body"]);
        assert_eq!(query.values.len(), 2);
        assert_eq!(query.value_exprs.len(), 2);
        assert_eq!(query.ttl_ms, Some(7_200_000));
        assert_eq!(query.expires_at_ms, Some(999));
        assert_eq!(query.with_metadata.len(), 2);
        assert_eq!(
            query.returning.as_deref(),
            Some([ReturningItem::All].as_slice())
        );
        let auto_embed = query.auto_embed.expect("auto embed");
        assert_eq!(auto_embed.fields, vec!["body", "title"]);
        assert_eq!(auto_embed.provider, "openai");
        assert_eq!(auto_embed.model.as_deref(), Some("text-embedding-3-small"));
        assert!(query.suppress_events);
    }

    #[test]
    fn insert_rejects_metric_and_bad_with_clause() {
        let mut parser = make_parser("INSERT INTO METRIC cpu.usage (value) VALUES (1)");
        let err = parser
            .parse_insert_query()
            .expect_err("metric insert should fail");
        assert!(err.to_string().contains("INSERT INTO METRIC"));

        let mut parser = make_parser("INSERT INTO docs (id) VALUES (1) WITH TTL 1 fortnight");
        let err = parser
            .parse_insert_query()
            .expect_err("bad ttl unit should fail");
        assert!(err.to_string().contains("unsupported TTL unit"));

        let mut parser = make_parser("INSERT INTO docs (id) VALUES (1) WITH UNKNOWN");
        let err = parser
            .parse_insert_query()
            .expect_err("bad WITH should fail");
        assert!(err.to_string().contains("expected"));
    }

    #[test]
    fn document_insert_canonical_bare_values_form() {
        // Bare inline JSON literal, no column list — the ADR 0067 form.
        let query = insert("INSERT INTO events DOCUMENT VALUES ({\"level\": \"info\"})");
        assert_eq!(query.table, "events");
        assert_eq!(query.entity_type, InsertEntityType::Document);
        assert_eq!(query.columns, vec!["body"]);
        assert_eq!(query.values.len(), 1);
        assert!(matches!(query.values[0][0], Value::Json(_)));

        // Multi-row plus WITH clauses keep working.
        let query = insert(
            "INSERT INTO events DOCUMENT VALUES ({\"a\": 1}), ({\"b\": 2}) \
             WITH TTL 30 s WITH METADATA (source = 'test') RETURNING *",
        );
        assert_eq!(query.columns, vec!["body"]);
        assert_eq!(query.values.len(), 2);
        assert_eq!(query.ttl_ms, Some(30_000));
        assert_eq!(query.with_metadata.len(), 1);
        assert_eq!(
            query.returning.as_deref(),
            Some([ReturningItem::All].as_slice())
        );
    }

    #[test]
    fn unmarked_bare_values_insert_parses_with_empty_columns() {
        // ADR 0067 (#1710): `INSERT INTO c VALUES ({…})` with no column
        // list and no marker parses to a Row insert with an empty column
        // list; the runtime infers the model from the catalog.
        let query = insert("INSERT INTO events VALUES ({\"level\": \"info\"})");
        assert_eq!(query.table, "events");
        assert_eq!(query.entity_type, InsertEntityType::Row);
        assert!(query.columns.is_empty());
        assert_eq!(query.values.len(), 1);
        assert!(matches!(query.values[0][0], Value::Json(_)));

        // Multi-row bare VALUES keeps working.
        let query = insert("INSERT INTO events VALUES ({\"a\": 1}), ({\"b\": 2})");
        assert!(query.columns.is_empty());
        assert_eq!(query.entity_type, InsertEntityType::Row);
        assert_eq!(query.values.len(), 2);

        // An explicit column list is still parsed positionally.
        let query = insert("INSERT INTO t (id) VALUES (1)");
        assert_eq!(query.columns, vec!["id"]);
    }

    #[test]
    fn document_insert_rejects_removed_forms() {
        // `(body)` column list -> didactic bare-VALUES rewrite.
        let mut parser =
            make_parser("INSERT INTO events DOCUMENT (body) VALUES ({\"level\": \"info\"})");
        let err = parser
            .parse_insert_query()
            .expect_err("document column list should fail");
        assert!(err.to_string().contains("column list is removed"), "{err}");

        // Legacy `_ttl` column -> point at WITH TTL.
        let mut parser =
            make_parser("INSERT INTO events DOCUMENT (body, _ttl) VALUES ({\"a\": 1}, 30)");
        let err = parser
            .parse_insert_query()
            .expect_err("legacy _ttl column should fail");
        assert!(err.to_string().contains("WITH TTL"), "{err}");

        // Quoted-string body coercion -> inline literal + JSON_PARSE.
        let mut parser =
            make_parser("INSERT INTO events DOCUMENT VALUES ('{\"level\": \"info\"}')");
        let err = parser
            .parse_insert_query()
            .expect_err("quoted-string body should fail");
        let msg = err.to_string();
        assert!(msg.contains("inline JSON literal"), "{msg}");
        assert!(msg.contains("JSON_PARSE"), "{msg}");
    }

    #[test]
    fn update_targets_compound_assignments_order_limit_returning() {
        // Only NODES/EDGES survive as parse-time markers (ADR 0067, #1711);
        // an unmarked UPDATE parses to the default Rows target and the runtime
        // resolves document/KV semantics from the catalog.
        let cases = [
            ("UPDATE docs SET count = 1", UpdateTarget::Rows),
            ("UPDATE docs NODES SET count = 1", UpdateTarget::Nodes),
            ("UPDATE docs EDGES SET count = 1", UpdateTarget::Edges),
        ];
        for (input, expected) in cases {
            assert_eq!(update(input).target, expected, "{input}");
        }

        // The removed markers are rejected with a didactic error.
        for marker in ["DOCUMENTS", "ROWS", "KV"] {
            let input = format!("UPDATE docs {marker} SET count = 1");
            let mut parser = make_parser(&input);
            let err = parser
                .parse_update_query()
                .expect_err("removed update marker should fail");
            let msg = err.to_string();
            assert!(msg.contains(marker), "{msg}");
            assert!(msg.contains("has been removed"), "{msg}");
            assert!(msg.contains("with no marker"), "{msg}");
        }

        let query = update(
            "UPDATE docs SET count += 2, title = UPPER(title) \
             WHERE id = 1 WITH TTL 30 s WITH METADATA (source = 'update') \
             ORDER BY updated_at DESC LIMIT 5 RETURNING weight, title SUPPRESS EVENTS",
        );
        assert_eq!(query.table, "docs");
        assert_eq!(query.target, UpdateTarget::Rows);
        assert_eq!(query.assignment_exprs.len(), 2);
        assert_eq!(query.compound_assignment_ops, vec![Some(BinOp::Add), None]);
        assert_eq!(query.assignments.len(), 0);
        assert!(query.filter.is_some());
        assert!(query.where_expr.is_some());
        assert_eq!(query.ttl_ms, Some(30_000));
        assert_eq!(query.with_metadata.len(), 1);
        assert_eq!(query.claim_limit, None);
        assert!(!query.claim_exact);
        assert_eq!(query.limit, Some(5));
        assert_eq!(query.order_by.len(), 2);
        assert!(matches!(
            &query.order_by[1].field,
            FieldRef::TableColumn { column, .. } if column == "rid"
        ));
        assert_eq!(
            query.returning.as_deref(),
            Some(
                [
                    ReturningItem::Column("weight".to_string()),
                    ReturningItem::Column("title".to_string())
                ]
                .as_slice()
            )
        );
        assert!(query.suppress_events);
    }

    #[test]
    fn update_dotted_targets_parse_unmarked_for_every_target() {
        // Dotted assignment targets parse for the unmarked (Rows) target and
        // for graph targets alike (ADR 0067, #1711); legality is an analyzer
        // concern, not a parser one.
        let unmarked = update("UPDATE docs SET profile.address.city = 'Lisbon' WHERE name = 'ada'");
        assert_eq!(unmarked.target, UpdateTarget::Rows);
        assert_eq!(unmarked.assignment_exprs[0].0, "profile.address.city");
        assert_eq!(unmarked.assignments[0].0, "profile.address.city");

        let graph = update("UPDATE social NODES SET meta.seen_at = 1");
        assert_eq!(graph.target, UpdateTarget::Nodes);
        assert_eq!(graph.assignment_exprs[0].0, "meta.seen_at");
    }

    #[test]
    fn update_claim_limit_requires_order_by() {
        let query = update(
            "UPDATE docs SET status = 'reserved' WHERE status = 'available' \
             CLAIM LIMIT 2 ORDER BY priority ASC RETURNING id",
        );
        assert_eq!(query.claim_limit, Some(2));
        assert!(!query.claim_exact);
        assert_eq!(query.limit, None);
        assert_eq!(query.order_by.len(), 2);
        assert!(matches!(
            &query.order_by[1].field,
            FieldRef::TableColumn { column, .. } if column == "rid"
        ));

        let query = update(
            "UPDATE docs SET status = 'reserved' WHERE status = 'available' \
             CLAIM EXACT 2 ORDER BY priority ASC RETURNING id",
        );
        assert_eq!(query.claim_limit, Some(2));
        assert!(query.claim_exact);
        assert_eq!(query.limit, None);
        assert_eq!(query.order_by.len(), 2);
        assert!(matches!(
            &query.order_by[1].field,
            FieldRef::TableColumn { column, .. } if column == "rid"
        ));

        let mut parser = make_parser("UPDATE docs SET status = 'reserved' CLAIM LIMIT 1");
        let err = parser
            .parse_update_query()
            .expect_err("claim without order should fail");
        assert!(err.to_string().contains("CLAIM requires ORDER BY"));
    }

    #[test]
    fn update_rejects_invalid_assignment_and_order_by_forms() {
        let mut parser = make_parser("UPDATE docs SET count ^= 1");
        let err = parser
            .parse_update_query()
            .expect_err("unknown compound assignment should fail");
        assert!(err.to_string().contains("expected"));

        let mut parser = make_parser("UPDATE docs SET count = 1 ORDER BY updated_at");
        let err = parser
            .parse_update_query()
            .expect_err("ORDER BY without LIMIT should fail");
        assert!(err.to_string().contains("requires LIMIT"));

        let mut parser = make_parser("UPDATE docs SET count = 1 ORDER BY updated_at + 1 LIMIT 1");
        let err = parser
            .parse_update_query()
            .expect_err("ORDER BY expression should fail");
        assert!(err.to_string().contains("top-level fields"));
    }

    #[test]
    fn keyword_names_without_quotes_are_noted() {
        let query = insert(
            r#"INSERT INTO t (id, level, "mode") VALUES (1, 'a', 'b')
               ON CONFLICT (level) DO NOTHING RETURNING path, "text""#,
        );
        assert_eq!(query.columns, ["id", "LEVEL", "mode"]);
        assert_eq!(query.keyword_names, ["LEVEL", "PATH"]);
        let quoted = insert(r#"INSERT INTO t (id, "LEVEL") VALUES (1, 'a') RETURNING level"#);
        assert!(quoted.keyword_names.is_empty());
        assert_eq!(
            update("UPDATE t SET id = 1 RETURNING id, level").keyword_names,
            ["LEVEL"]
        );
        assert_eq!(
            delete("DELETE FROM t RETURNING level").keyword_names,
            ["LEVEL"]
        );
    }

    #[test]
    fn delete_returning_and_suppress_events() {
        let query = delete("DELETE FROM docs WHERE id = 1 RETURNING id, title SUPPRESS EVENTS");
        assert_eq!(query.table, "docs");
        assert!(query.filter.is_some());
        assert!(query.where_expr.is_some());
        assert_eq!(
            query.returning.as_deref(),
            Some(
                [
                    ReturningItem::Column("id".to_string()),
                    ReturningItem::Column("title".to_string())
                ]
                .as_slice()
            )
        );
        assert!(query.suppress_events);

        let query = delete("DELETE FROM docs RETURNING *");
        assert_eq!(
            query.returning.as_deref(),
            Some([ReturningItem::All].as_slice())
        );
    }

    #[test]
    fn returning_rejects_expression_forms() {
        for input in [
            "DELETE FROM docs RETURNING 1",
            "DELETE FROM docs RETURNING UPPER(title)",
            "DELETE FROM docs RETURNING title || body",
        ] {
            let mut parser = make_parser(input);
            let err = parser
                .parse_delete_query()
                .expect_err("RETURNING expression should fail");
            assert!(err.to_string().contains("RETURNING expressions"));
        }
    }

    #[test]
    fn ask_parses_all_optional_clauses_and_cache_modes() {
        let query = ask(
            "ASK 'what changed?' USING 'openai' MODEL 'gpt' DEPTH 3 LIMIT 4 \
             MIN_SCORE 0.7 COLLECTION docs TEMPERATURE 0.2 SEED 42 STRICT OFF \
             STREAM CACHE TTL '10m'",
        );
        assert_eq!(query.question, "what changed?");
        assert_eq!(query.provider.as_deref(), Some("openai"));
        assert_eq!(query.model.as_deref(), Some("gpt"));
        assert_eq!(query.depth, Some(3));
        assert_eq!(query.limit, Some(4));
        assert_eq!(query.min_score, Some(0.7));
        assert_eq!(query.collection.as_deref(), Some("docs"));
        assert_eq!(query.temperature, Some(0.2));
        assert_eq!(query.seed, Some(42));
        assert!(!query.strict);
        assert!(query.stream);
        assert_eq!(query.cache, AskCacheClause::CacheTtl("10m".to_string()));

        let query = ask("ASK ? NOCACHE");
        assert_eq!(query.question, "");
        assert_eq!(query.question_param, Some(0));
        assert_eq!(query.cache, AskCacheClause::NoCache);
    }

    #[test]
    fn ask_parses_steps_budget_clause() {
        // Absent by default — the runtime falls back to the config cap.
        assert_eq!(ask("ASK 'q'").steps, None);

        // A positive STEPS N is captured verbatim (clamping to the config
        // cap happens later, in the planner).
        let query = ask("ASK 'q' STEPS 2 STRICT OFF");
        assert_eq!(query.steps, Some(2));

        // STEPS composes with the other clauses in any order.
        let query = ask("ASK 'q' DEPTH 3 STEPS 5 LIMIT 4");
        assert_eq!(query.steps, Some(5));
        assert_eq!(query.depth, Some(3));
        assert_eq!(query.limit, Some(4));
    }

    #[test]
    fn ask_budget_is_exact_and_independent_of_steps() {
        assert_eq!(ask("ASK 'q'").budget_microusd, None);
        for (clause, amount, steps) in [
            ("EFFORT HIGH BUDGET 0.01", 10_000, Some(3)),
            ("budget 0.000001 STEPS 2", 1, Some(2)),
            ("BUDGET 0 PLAN", 0, None),
            ("BUDGET 2.000500 EFFORT XXHIGH", 2_000_500, Some(7)),
            ("BUDGET 3", 3_000_000, None),
        ] {
            let query = ask(&format!("ASK $1 {clause}"));
            assert_eq!(query.budget_microusd, Some(amount));
            assert_eq!(query.steps, steps);
        }
        for clause in [
            "BUDGET",
            "BUDGET -1",
            "BUDGET NaN",
            "BUDGET '0.01'",
            "BUDGET 0.0000001",
            "BUDGET 18446744073710",
            "BUDGET 0 BUDGET 1",
        ] {
            let sql = format!("ASK 'q' {clause}");
            assert!(make_parser(&sql).parse_ask_query().is_err(), "{sql}");
        }
    }

    #[test]
    fn ask_effort_requests_a_named_step_budget() {
        for (level, steps) in [
            ("LOW", 1),
            ("medium", 2),
            ("'HiGh'", 3),
            ("XHIGH", 5),
            ("xxhigh", 7),
        ] {
            let query = ask(&format!("ASK $1 STRICT OFF EFFORT {level} PLAN"));
            assert_eq!(query.question_param, Some(0));
            assert_eq!(query.steps, Some(steps));
            assert!(query.plan_only && !query.strict);
        }
    }

    #[test]
    fn ask_rejects_unknown_or_conflicting_effort() {
        for sql in [
            "ASK 'q' EFFORT",
            "ASK 'q' EFFORT 4",
            "ASK 'q' EFFORT unlimited",
            "ASK 'q' EFFORT HIGH EFFORT LOW",
            "ASK 'q' EFFORT LOW STEPS 5",
            "ASK 'q' STEPS 2 EFFORT HIGH",
        ] {
            assert!(make_parser(sql).parse_ask_query().is_err(), "{sql}");
        }
    }

    #[test]
    fn ask_steps_clause_error_paths() {
        let mut parser = make_parser("ASK 'q' STEPS 0");
        let err = parser.parse_ask_query().expect_err("STEPS 0 should fail");
        assert!(
            err.to_string()
                .contains("ASK STEPS must be a positive integer"),
            "got: {err}"
        );

        let mut parser = make_parser("ASK 'q' STEPS 2 STEPS 3");
        let err = parser
            .parse_ask_query()
            .expect_err("duplicate STEPS should fail");
        assert!(
            err.to_string()
                .contains("ASK STEPS specified more than once"),
            "got: {err}"
        );

        let mut parser = make_parser("ASK 'q' STEPS abc");
        let err = parser
            .parse_ask_query()
            .expect_err("non-integer STEPS should fail");
        assert!(
            err.to_string().to_ascii_lowercase().contains("integer"),
            "got: {err}"
        );
    }

    #[test]
    fn explain_ask_and_ask_error_paths() {
        let mut parser = make_parser("EXPLAIN ASK $2 STRICT ON");
        let QueryExpr::Ask(query) = parser.parse_explain_ask_query().expect("explain ask") else {
            panic!("expected ask query");
        };
        assert!(query.explain);
        assert_eq!(query.question_param, Some(1));
        assert!(query.strict);

        let mut parser = make_parser("EXPLAIN SELECT 1");
        let err = parser
            .parse_explain_ask_query()
            .expect_err("missing ASK should fail");
        assert!(err.to_string().contains("expected"));

        let mut parser = make_parser("ASK 'q' STRICT MAYBE");
        let err = parser
            .parse_ask_query()
            .expect_err("bad strict should fail");
        assert!(err.to_string().contains("Expected ON or OFF"));

        let mut parser = make_parser("ASK 'q' CACHE TTL '10m' NOCACHE");
        let err = parser
            .parse_ask_query()
            .expect_err("duplicate cache should fail");
        assert!(err.to_string().contains("cache clause"));

        let mut parser = make_parser("ASK 'q' CACHE FOREVER '10m'");
        let err = parser
            .parse_ask_query()
            .expect_err("bad cache ttl keyword should fail");
        assert!(err.to_string().contains("Expected TTL"));
    }

    #[test]
    fn literal_value_special_constructors_arrays_and_objects() {
        let mut parser = make_parser("PASSWORD('pw')");
        assert!(matches!(
            parser.parse_literal_value().expect("password"),
            Value::Password(secret) if secret == "@@plain@@pw"
        ));

        let mut parser = make_parser("SECRET('pw')");
        assert!(matches!(
            parser.parse_literal_value().expect("secret"),
            Value::Secret(bytes) if bytes == b"@@plain@@pw"
        ));

        let mut parser = make_parser("SECRET_REF(vault, red.vault.api_key)");
        let value = parser.parse_literal_value().expect("secret ref");
        assert!(matches!(value, Value::Json(_)));

        // Array literals parse losslessly into `Value::Array`, preserving each
        // element's integer/float identity (issue #1708). Vector-vs-JSON typing
        // is resolved downstream from the target, not guessed at parse time.
        let mut parser = make_parser("[1, 2.5]");
        assert!(matches!(
            parser.parse_literal_value().expect("array"),
            Value::Array(items)
                if items == vec![Value::Integer(1), Value::Float(2.5)]
        ));

        let mut parser = make_parser("['a', 2]");
        assert!(matches!(
            parser.parse_literal_value().expect("mixed array"),
            Value::Array(items)
                if items == vec![Value::Text("a".into()), Value::Integer(2)]
        ));

        // A large integer that cannot survive an f32 (or even f64) round-trip
        // keeps its exact `Value::Integer` identity through the parser.
        let mut parser = make_parser("[1, 2, 9007199254740993]");
        assert!(matches!(
            parser.parse_literal_value().expect("lossless big-int array"),
            Value::Array(items)
                if items
                    == vec![
                        Value::Integer(1),
                        Value::Integer(2),
                        Value::Integer(9007199254740993),
                    ]
        ));

        let mut parser = make_parser("{level = 'info', count: 2}");
        assert!(matches!(
            parser.parse_literal_value().expect("json object"),
            Value::Json(_)
        ));
    }

    #[test]
    fn signed_array_literals_preserve_numeric_types() {
        let mut parser = make_parser("[-9007199254740993, -0.25, +2, [-2.5e-3]]");
        assert_eq!(
            parser.parse_literal_value().expect("signed nested array"),
            Value::Array(vec![
                Value::Integer(-9007199254740993),
                Value::Float(-0.25),
                Value::Integer(2),
                Value::Array(vec![Value::Float(-0.0025)]),
            ])
        );
        for input in ["[-true]", "[-'text']", "[-[]]", "[+]", "[-]"] {
            assert!(make_parser(input).parse_literal_value().is_err(), "{input}");
        }
    }

    #[test]
    fn literal_value_rejects_invalid_secret_ref_and_scalar_start() {
        let mut parser = make_parser("SECRET_REF(config, red.vault.api_key)");
        let err = parser
            .parse_literal_value()
            .expect_err("non-vault secret ref should fail");
        assert!(err.to_string().contains("expected"));

        let mut parser = make_parser("ORDER");
        let err = parser
            .parse_literal_value()
            .expect_err("non literal should fail");
        assert!(err.to_string().contains("expected"));
    }

    #[test]
    fn b147h_json_literals_preserve_values_expressions_and_offsets() {
        let inputs = [
            (r#"{ }"#, r#"{}"#),
            (r#"{"x":1,"x":2}"#, r#"{"x":2}"#),
            (
                r#"{ "café" : [true, null, {"x":"λ"}] }"#,
                r#"{"café":[true,null,{"x":"λ"}]}"#,
            ),
            (r#"{"n":9007199254740993}"#, r#"{"n":9007199254740993}"#),
        ];
        let rows = inputs.map(|(raw, _)| format!("({raw})")).join(",\n");
        let sql = format!("INSERT INTO docs DOCUMENT VALUES {rows} RETURNING *");
        let query = insert(&sql);
        assert_eq!(query.values.len(), inputs.len());
        assert_eq!(query.value_exprs.len(), inputs.len());
        for (i, (raw, canonical)) in inputs.iter().enumerate() {
            let expected = Value::Json(canonical.as_bytes().to_vec());
            assert_eq!(query.values[i], [expected.clone()]);
            let [Expr::Literal { value, span }] = query.value_exprs[i].as_slice() else {
                panic!("missing document expression");
            };
            assert_eq!(value, &expected);
            assert_eq!(
                &sql[span.start.offset as usize..span.end.offset as usize],
                *raw
            );
        }
    }

    #[test]
    fn b147h_json_errors_keep_next_token_position_and_message() {
        let nested = format!(r#"{{"x":{}0{}}}"#, "[".repeat(128), "]".repeat(128));
        for raw in [r#"{"é":?}"#, r#"{"x":1e}"#, &nested] {
            let sql = format!("INSERT INTO docs DOCUMENT VALUES ({raw}\n  )");
            let mut parser = make_parser(&sql);
            let err = parser.parse_insert_query().unwrap_err();
            let cause = reddb_types::utils::json::parse_rql_literal(raw).unwrap_err();
            assert_eq!(
                err.message,
                format!("invalid JSON object literal: {cause:?}")
            );
            assert_eq!(
                err.position,
                crate::lexer::Position::new(2, 3, (sql.len() - 1) as u32)
            );
            assert_eq!(parser.peek(), &Token::RParen);
        }
    }

    #[test]
    fn b147h_nested_object_and_failed_lookahead_preserve_the_cursor() {
        let mut parser = make_parser(r#"["label", {"id": 1}], 2"#);
        assert_eq!(
            parser.parse_literal_value().unwrap(),
            Value::Array(vec![
                Value::text("label"),
                Value::Json(br#"{"id":1}"#.to_vec())
            ])
        );
        assert_eq!(parser.peek(), &Token::Comma);

        // A lexer error in the following token wins even if the current
        // object would also fail JSON validation.
        let sql = r#"{"id":?} 'unfinished"#;
        let mut parser = make_parser(sql);
        let expected = make_parser(sql).advance().unwrap_err();
        let err = parser.parse_literal_value().unwrap_err();
        assert_eq!(err.message, expected.message);
        assert_eq!(err.position, expected.position);
        assert_eq!(parser.peek(), &Token::JsonLiteral(r#"{"id":?}"#.into()));
    }

    #[test]
    fn b147h_json_limit_errors_leave_literal_at_cursor() {
        let raw = r#"{"id":1}"#;
        let start = crate::lexer::Position::new(1, 1, 0);
        for (max_depth, max_tokens, expected) in [
            (0, 1, ParseError::depth_limit("max_depth", 0, start)),
            (1, 0, ParseError::token_limit("max_tokens", 0, start)),
        ] {
            let limits = crate::ParserLimits {
                max_depth,
                max_tokens,
                ..Default::default()
            };
            let mut parser = Parser::with_limits(raw, limits).unwrap();
            let err = parser.parse_literal_value().unwrap_err();
            assert_eq!(err.kind, expected.kind);
            assert_eq!(err.message, expected.message);
            assert_eq!(err.position, start);
            assert_eq!(parser.peek(), &Token::JsonLiteral(raw.into()));
        }
    }

    #[test]
    fn json_depth_check_rejects_deep_literals() {
        let mut deep = reddb_types::utils::json::JsonValue::Array(vec![]);
        for _ in 0..JSON_LITERAL_MAX_DEPTH {
            deep = reddb_types::utils::json::JsonValue::Array(vec![deep]);
        }
        let err = json_literal_depth_check(&deep).expect_err("depth should fail");
        assert!(err.contains("JSON_LITERAL_MAX_DEPTH"));
    }
}
