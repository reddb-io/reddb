//! DDL SQL Parser: CREATE TABLE, DROP TABLE, ALTER TABLE

use super::error::ParseError;
use super::Parser;
use crate::ast::{
    AlterOperation, AlterTableQuery, CreateCollectionQuery, CreateColumnDef, CreateTableQuery,
    CreateUniqueConstraint, CreateVcsRefQuery, CreateVectorQuery, DropCollectionQuery,
    DropDocumentQuery, DropGraphQuery, DropKvQuery, DropTableQuery, DropVcsRefQuery,
    DropVectorQuery, ExplainAlterQuery, ExplainFormat, PartitionKind, PartitionSpec, QueryExpr,
    TruncateQuery, VcsRefKind,
};
use crate::lexer::Token;
use reddb_types::catalog::{
    CollectionModel, SubscriptionDescriptor, SubscriptionOperation, SubscriptionTargetKind,
};
use reddb_types::types::{SqlTypeName, TypeModifier, Value};

/// Maximum partition columns accepted in `CREATE VECTOR ... PARTITION BY (...)`.
const MAX_VECTOR_PARTITION_COLUMNS: usize = 32;

impl<'a> Parser<'a> {
    /// Parse: CREATE TABLE [IF NOT EXISTS] name (col1 TYPE [modifiers], ...)
    pub fn parse_create_table_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Create)?;
        self.expect(Token::Table)?;

        let if_not_exists = self.match_if_not_exists()?;
        let name = self.parse_collection_name()?;

        let (columns, unique_constraints, foreign_keys) =
            self.parse_create_table_elements(&name)?;

        let mut default_ttl_ms = None;
        let mut context_index_fields = Vec::new();
        let mut context_index_enabled = false;
        let mut timestamps = false;
        let mut subscriptions = Vec::new();

        while self.consume(&Token::With)? {
            if self.consume_ident_ci("EVENTS")? {
                subscriptions.push(self.parse_subscription_descriptor(name.clone())?);
            } else if self.consume_ident_ci("CONTEXT_INDEX")? {
                context_index_enabled = self.parse_bool_assign()?;
            } else if self.consume_ident_ci("CONTEXT")? {
                // Consume INDEX token (reserved keyword)
                if !self.consume(&Token::Index)? {
                    return Err(ParseError::expected(
                        vec!["INDEX"],
                        self.peek(),
                        self.position(),
                    ));
                }
                self.expect(Token::On)?;
                self.expect(Token::LParen)?;
                loop {
                    context_index_fields.push(self.expect_ident()?);
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
                self.expect(Token::RParen)?;
                context_index_enabled = true;
            } else if self.consume_ident_ci("TIMESTAMPS")? {
                timestamps = self.parse_bool_assign()?;
            } else {
                default_ttl_ms = self.parse_create_table_ttl_clause()?;
            }
        }

        Ok(QueryExpr::CreateTable(CreateTableQuery {
            temporary: false,
            as_select: None,
            collection_model: CollectionModel::TABLE,
            name,
            description: None,
            columns,
            unique_constraints,
            foreign_keys,
            if_not_exists,
            default_ttl_ms,
            metrics_rollup_policies: Vec::new(),
            context_index_fields,
            context_index_enabled,
            timestamps,
            partition_by: None,
            tenant_by: None,
            append_only: false,
            subscriptions,
            analytics_config: Vec::new(),
            vault_own_master_key: false,
            ai_policy: None,
            durability: None,
            schema_mode: None,
        }))
    }

    fn parse_create_table_elements(
        &mut self,
        table: &str,
    ) -> Result<
        (
            Vec<CreateColumnDef>,
            Vec<CreateUniqueConstraint>,
            Vec<reddb_types::Constraint>,
        ),
        ParseError,
    > {
        self.expect(Token::LParen)?;
        let mut columns = Vec::new();
        let mut unique_constraints = Vec::new();
        let mut foreign_keys = Vec::new();
        loop {
            let name = if self.consume_ident_ci("CONSTRAINT")? {
                Some(self.expect_ident()?)
            } else {
                None
            };
            let primary_key = self.match_primary_key()?;
            if !primary_key && self.consume(&Token::Foreign)? {
                self.expect(Token::Key)?;
                let columns = self.parse_constraint_columns()?;
                if !self.consume_ident_ci("REFERENCES")? {
                    return Err(ParseError::expected(
                        vec!["REFERENCES"],
                        self.peek(),
                        self.position(),
                    ));
                }
                let parent = self.parse_collection_name()?;
                let parent_columns = self.parse_constraint_columns()?;
                let action = if self.consume(&Token::On)? {
                    self.expect(Token::Delete)?;
                    self.expect(Token::Cascade)?;
                    reddb_types::ConstraintType::ForeignKeyOnDeleteCascade
                } else {
                    reddb_types::ConstraintType::ForeignKey
                };

                let name = name.unwrap_or_else(|| format!("{table}_{}_fkey", columns.join("_")));
                foreign_keys.push(
                    reddb_types::Constraint::new(name, action)
                        .on_columns(columns)
                        .references(parent, parent_columns),
                );
            } else if primary_key || name.is_some() || self.check(&Token::Unique) {
                if !primary_key {
                    self.expect(Token::Unique)?;
                }
                let keys = self.parse_constraint_columns()?;
                unique_constraints.push(CreateUniqueConstraint {
                    primary_key,
                    name,
                    columns: keys,
                });
            } else {
                columns.push(self.parse_column_def()?);
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        for key in unique_constraints.iter().filter(|key| key.primary_key) {
            for column in &mut columns {
                if key
                    .columns
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(&column.name))
                {
                    column.not_null = true;
                }
            }
        }
        Ok((columns, unique_constraints, foreign_keys))
    }

    fn parse_constraint_columns(&mut self) -> Result<Vec<String>, ParseError> {
        self.expect(Token::LParen)?;
        let mut columns = vec![self.expect_column_ident()?];
        while self.consume(&Token::Comma)? {
            columns.push(self.expect_column_ident()?);
        }
        self.expect(Token::RParen)?;
        Ok(columns)
    }

    /// Parse: DROP TABLE [IF EXISTS] name
    pub fn parse_drop_table_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Drop)?;
        self.expect(Token::Table)?;
        self.parse_drop_table_body()
    }

    pub fn parse_create_vcs_ref_body(&mut self, kind: VcsRefKind) -> Result<QueryExpr, ParseError> {
        let name = self.expect_string_or_ident()?;
        let target = match kind {
            VcsRefKind::Branch => {
                if self.consume(&Token::From)? {
                    Some(self.expect_string_or_ident()?)
                } else {
                    None
                }
            }
            VcsRefKind::Tag => {
                if self.consume_ident_ci("AT")? {
                    Some(self.expect_string_or_ident()?)
                } else {
                    None
                }
            }
        };
        Ok(QueryExpr::CreateVcsRef(CreateVcsRefQuery {
            kind,
            name,
            target,
        }))
    }

    pub fn parse_drop_vcs_ref_body(&mut self, kind: VcsRefKind) -> Result<QueryExpr, ParseError> {
        let name = self.expect_string_or_ident()?;
        Ok(QueryExpr::DropVcsRef(DropVcsRefQuery { kind, name }))
    }

    /// Parse the body of CREATE TABLE after CREATE TABLE has been consumed
    pub fn parse_create_table_body(&mut self) -> Result<QueryExpr, ParseError> {
        self.parse_create_table_body_with_persistence(false)
    }

    pub(crate) fn parse_create_table_body_with_persistence(
        &mut self,
        temporary: bool,
    ) -> Result<QueryExpr, ParseError> {
        let if_not_exists = self.match_if_not_exists()?;
        let name = self.parse_collection_name()?;

        // Didactic (#1704): `CREATE TABLE <name> DOCUMENT (…)` is a Postgres-ism
        // a document-model newcomer predictably tries. Teach the native form
        // before the generic `expected (` error fires.
        if self.check(&Token::Document) {
            return Err(ParseError::document_create_table(self.position()));
        }

        let as_select = if temporary && self.consume(&Token::As)? {
            let start = self.position().offset as usize;
            let query = self.parse_select_query()?;
            let end = self.position().offset as usize;
            Some(crate::ast::CreateTableSelect {
                query: Box::new(query),
                sql: self.lexer.source()[start..end].trim_end().to_string(),
            })
        } else {
            None
        };
        let (columns, unique_constraints, foreign_keys) = if as_select.is_some() {
            (Vec::new(), Vec::new(), Vec::new())
        } else {
            self.parse_create_table_elements(&name)?
        };

        let mut default_ttl_ms = None;
        let mut context_index_fields = Vec::new();
        let mut context_index_enabled = false;
        let mut timestamps = false;
        let mut tenant_by: Option<String> = None;
        let mut append_only = false;
        let mut subscriptions = Vec::new();
        let mut ai_policy = reddb_types::catalog::AiPolicy::default();
        let mut description = None;
        let mut durability: Option<String> = None;
        let mut schema_mode: Option<reddb_types::catalog::SchemaMode> = None;

        // Accept `CREATE TABLE t (...) FLEXIBLE [WITH (...)]` and
        // `CREATE TABLE t (...) STRICT [WITH (...)]` before `WITH`.
        if as_select.is_none() {
            if self.consume_ident_ci("FLEXIBLE")? {
                self.assign_schema_mode(
                    &mut schema_mode,
                    reddb_types::catalog::SchemaMode::SemiStructured,
                )?;
            } else if self.consume_ident_ci("STRICT")? {
                self.assign_schema_mode(
                    &mut schema_mode,
                    reddb_types::catalog::SchemaMode::Strict,
                )?;
            }
        }

        while as_select.is_none() && self.consume(&Token::With)? {
            if self.consume_ident_ci("EVENTS")? {
                subscriptions.push(self.parse_subscription_descriptor(name.clone())?);
                continue;
            }
            // Accept both spellings:
            //   WITH key = value
            //   WITH (key = value, key = value)
            // Postgres / ClickHouse use the parenthesised form; the
            // bare form is our legacy shorthand. The parenthesised
            // form collects options separated by commas until `)`.
            let has_parens = self.consume(&Token::LParen)?;

            loop {
                if self.consume_ident_ci("CONTEXT_INDEX")? {
                    context_index_enabled = self.parse_bool_assign()?;
                } else if self.consume_ident_ci("CONTEXT")? {
                    if !self.consume(&Token::Index)? {
                        return Err(ParseError::expected(
                            vec!["INDEX"],
                            self.peek(),
                            self.position(),
                        ));
                    }
                    self.expect(Token::On)?;
                    self.expect(Token::LParen)?;
                    loop {
                        context_index_fields.push(self.expect_ident()?);
                        if !self.consume(&Token::Comma)? {
                            break;
                        }
                    }
                    self.expect(Token::RParen)?;
                    context_index_enabled = true;
                } else if self.consume_ident_ci("TIMESTAMPS")? {
                    timestamps = self.parse_bool_assign()?;
                } else if self.consume_ident_ci("DESCRIPTION")? {
                    self.expect(Token::Eq)?;
                    description = Some(self.parse_description()?);
                } else if self.consume_ident_ci("EMBED")? {
                    if ai_policy.embed.is_some() {
                        return Err(ParseError::new(
                            "duplicate EMBED clause in AI policy".to_string(),
                            self.position(),
                        ));
                    }
                    ai_policy.embed = Some(self.parse_ai_embed_policy()?);
                } else if self.consume_ident_ci("MODERATE")? {
                    if ai_policy.moderate.is_some() {
                        return Err(ParseError::new(
                            "duplicate MODERATE clause in AI policy".to_string(),
                            self.position(),
                        ));
                    }
                    ai_policy.moderate = Some(self.parse_ai_moderate_policy()?);
                } else if self.consume_ident_ci("VISION")? {
                    if ai_policy.vision.is_some() {
                        return Err(ParseError::new(
                            "duplicate VISION clause in AI policy".to_string(),
                            self.position(),
                        ));
                    }
                    ai_policy.vision = Some(self.parse_ai_vision_policy()?);
                } else if self.consume_ident_ci("APPEND_ONLY")? {
                    append_only = self.parse_bool_assign()?;
                } else if self.consume_ident_ci("TENANT_BY")? {
                    // `WITH (tenant_by = 'col')` form — accepts `=` optional
                    // and expects a string literal column name.
                    let _ = self.consume(&Token::Eq)?;
                    let value = self.parse_literal_value()?;
                    match value {
                        Value::Text(col) => tenant_by = Some(col.to_string()),
                        other => {
                            return Err(ParseError::new(
                                format!("WITH tenant_by expects a text literal, got {other:?}"),
                                self.position(),
                            ));
                        }
                    }
                } else if self.consume_ident_ci("DURABILITY")? {
                    let _ = self.consume(&Token::Eq)?;
                    durability = Some(self.parse_durability_option()?);
                } else if self.consume_ident_ci("FLEXIBLE")? {
                    let on = self.parse_bool_assign()?;
                    let mode = if on {
                        reddb_types::catalog::SchemaMode::SemiStructured
                    } else {
                        reddb_types::catalog::SchemaMode::Strict
                    };
                    self.assign_schema_mode(&mut schema_mode, mode)?;
                } else if self.consume_ident_ci("STRICT")? {
                    let on = self.parse_bool_assign()?;
                    let mode = if on {
                        reddb_types::catalog::SchemaMode::Strict
                    } else {
                        reddb_types::catalog::SchemaMode::SemiStructured
                    };
                    self.assign_schema_mode(&mut schema_mode, mode)?;
                } else if self.consume_ident_ci("SCHEMA_MODE")? {
                    let _ = self.consume(&Token::Eq)?;
                    let mode = self.parse_schema_mode_option()?;
                    self.assign_schema_mode(&mut schema_mode, mode)?;
                } else {
                    default_ttl_ms = self.parse_create_table_ttl_clause()?;
                }
                if has_parens {
                    if self.consume(&Token::Comma)? {
                        continue;
                    }
                    self.expect(Token::RParen)?;
                }
                break;
            }
        }

        // Optional `PARTITION BY RANGE|LIST|HASH (col)` clause (Phase 2.2).
        let partition_by = if self.consume(&Token::Partition)? {
            self.expect(Token::By)?;
            let kind = if self.consume(&Token::Range)? {
                PartitionKind::Range
            } else if self.consume(&Token::List)? {
                PartitionKind::List
            } else if self.consume(&Token::Hash)? {
                PartitionKind::Hash
            } else {
                return Err(ParseError::expected(
                    vec!["RANGE", "LIST", "HASH"],
                    self.peek(),
                    self.position(),
                ));
            };
            self.expect(Token::LParen)?;
            let column = self.expect_column_ident()?;
            self.expect(Token::RParen)?;
            Some(PartitionSpec { kind, column })
        } else {
            None
        };

        // Trailing table-level modifiers accepted in any order after column /
        // WITH / PARTITION BY clauses:
        // - `APPEND ONLY` (PG / ClickHouse style)
        // - `FLEXIBLE` / `STRICT` (RedDB / SurrealDB / SQLite style)
        // - `TENANT BY (col | root.sub.path)`
        loop {
            if !append_only && self.consume_ident_ci("APPEND")? {
                if !self.consume_ident_ci("ONLY")? {
                    return Err(ParseError::expected(
                        vec!["ONLY"],
                        self.peek(),
                        self.position(),
                    ));
                }
                append_only = true;
            } else if as_select.is_none() && self.consume_ident_ci("FLEXIBLE")? {
                self.assign_schema_mode(
                    &mut schema_mode,
                    reddb_types::catalog::SchemaMode::SemiStructured,
                )?;
            } else if as_select.is_none() && self.consume_ident_ci("STRICT")? {
                self.assign_schema_mode(
                    &mut schema_mode,
                    reddb_types::catalog::SchemaMode::Strict,
                )?;
            } else if tenant_by.is_none() && self.consume_ident_ci("TENANT")? {
                self.expect(Token::By)?;
                self.expect(Token::LParen)?;
                // Allow keyword-idents (`metadata`, `type`, `data`) as
                // column names — SQL treats them as bare identifiers in
                // this context.
                let mut path = self.expect_ident_or_keyword()?;
                while self.consume(&Token::Dot)? {
                    let next = self.expect_ident_or_keyword()?;
                    path = format!("{path}.{next}");
                }
                self.expect(Token::RParen)?;
                tenant_by = Some(path);
            } else {
                break;
            }
        }

        Ok(QueryExpr::CreateTable(CreateTableQuery {
            temporary,
            as_select,
            collection_model: CollectionModel::TABLE,
            name,
            description,
            columns,
            unique_constraints,
            foreign_keys,
            if_not_exists,
            default_ttl_ms,
            metrics_rollup_policies: Vec::new(),
            context_index_fields,
            context_index_enabled,
            timestamps,
            partition_by,
            tenant_by,
            append_only,
            subscriptions,
            analytics_config: Vec::new(),
            vault_own_master_key: false,
            ai_policy: (!ai_policy.is_empty()).then_some(ai_policy),
            durability,
            schema_mode,
        }))
    }

    fn assign_schema_mode(
        &self,
        slot: &mut Option<reddb_types::catalog::SchemaMode>,
        next: reddb_types::catalog::SchemaMode,
    ) -> Result<(), ParseError> {
        if let Some(existing) = *slot {
            if existing != next {
                return Err(ParseError::new(
                    format!(
                        "conflicting schema mode clauses: '{}' vs '{}'",
                        existing.as_str(),
                        next.as_str()
                    ),
                    self.position(),
                ));
            }
        }
        *slot = Some(next);
        Ok(())
    }

    fn parse_schema_mode_option(&mut self) -> Result<reddb_types::catalog::SchemaMode, ParseError> {
        let raw = if matches!(self.peek(), Token::String(_)) {
            match self.parse_literal_value()? {
                Value::Text(s) => s.to_string(),
                other => {
                    return Err(ParseError::new(
                        format!("schema_mode expects a mode string, got {other:?}"),
                        self.position(),
                    ));
                }
            }
        } else {
            self.expect_ident_or_keyword()?
        };
        reddb_types::catalog::SchemaMode::from_sql_name(&raw).ok_or_else(|| {
            ParseError::new(
                format!(
                    "invalid schema_mode '{raw}': expected strict, flexible, semi_structured, or dynamic"
                ),
                self.position(),
            )
        })
    }

    fn parse_durability_option(&mut self) -> Result<String, ParseError> {
        if matches!(self.peek(), Token::String(_)) {
            return match self.parse_literal_value()? {
                Value::Text(spec) => Ok(spec.to_string()),
                other => Err(ParseError::new(
                    format!("WITH durability expects a durability mode string, got {other:?}"),
                    self.position(),
                )),
            };
        }
        let ident = self.expect_ident_or_keyword()?;
        if self.consume(&Token::LParen)? {
            let mut arg = match self.peek() {
                Token::Integer(n) => {
                    let n = *n;
                    self.advance()?;
                    n.to_string()
                }
                Token::String(_) => match self.parse_literal_value()? {
                    Value::Text(s) => s.to_string(),
                    other => {
                        return Err(ParseError::new(
                            format!("WITH durability window expects duration, got {other:?}"),
                            self.position(),
                        ));
                    }
                },
                _ => self.expect_ident_or_keyword()?,
            };
            // Allow optional unit suffix like `250 ms` or `1 s` after integer.
            if matches!(self.peek(), Token::Ident(_)) {
                let unit = self.expect_ident_or_keyword()?;
                arg.push_str(&unit);
            }
            self.expect(Token::RParen)?;
            Ok(format!("{ident}({arg})"))
        } else {
            Ok(ident)
        }
    }

    /// Parse: EXPLAIN ALTER FOR CREATE TABLE name (...) [FORMAT JSON|SQL]
    ///
    /// Pure read: does not execute DDL. Returns a schema-diff rendering of the
    /// difference between the table's current contract and the target CREATE
    /// TABLE body.
    pub fn parse_explain_alter_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Explain)?;
        self.expect(Token::Alter)?;
        self.expect(Token::For)?;
        self.expect(Token::Create)?;
        self.expect(Token::Table)?;

        let body = self.parse_create_table_body()?;
        let target = match body {
            QueryExpr::CreateTable(t) => t,
            _ => {
                return Err(ParseError::new(
                    "EXPLAIN ALTER FOR CREATE TABLE body must be a CREATE TABLE statement"
                        .to_string(),
                    self.position(),
                ));
            }
        };

        let format = if self.consume(&Token::Format)? {
            if self.consume(&Token::Json)? {
                ExplainFormat::Json
            } else if self.consume_ident_ci("SQL")? {
                ExplainFormat::Sql
            } else {
                return Err(ParseError::expected(
                    vec!["JSON", "SQL"],
                    self.peek(),
                    self.position(),
                ));
            }
        } else {
            ExplainFormat::Sql
        };

        Ok(QueryExpr::ExplainAlter(ExplainAlterQuery {
            target,
            format,
        }))
    }

    /// Parse the body of DROP TABLE after DROP TABLE has been consumed
    pub fn parse_drop_table_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::DropTable(DropTableQuery { name, if_exists }))
    }

    pub fn parse_drop_graph_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::DropGraph(DropGraphQuery { name, if_exists }))
    }

    pub fn parse_drop_vector_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::DropVector(DropVectorQuery { name, if_exists }))
    }

    pub fn parse_drop_document_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::DropDocument(DropDocumentQuery {
            name,
            if_exists,
        }))
    }

    pub fn parse_create_keyed_body(
        &mut self,
        model: CollectionModel,
    ) -> Result<QueryExpr, ParseError> {
        let if_not_exists = self.match_if_not_exists()?;
        let name = self.parse_collection_name()?;
        let vault_own_master_key =
            if model == CollectionModel::VAULT && self.consume(&Token::With)? {
                if !self.consume_ident_ci("OWN")? {
                    return Err(ParseError::expected(
                        vec!["OWN"],
                        self.peek(),
                        self.position(),
                    ));
                }
                if !self.consume_ident_ci("MASTER")? {
                    return Err(ParseError::expected(
                        vec!["MASTER"],
                        self.peek(),
                        self.position(),
                    ));
                }
                if !self.consume(&Token::Key)? && !self.consume_ident_ci("KEY")? {
                    return Err(ParseError::expected(
                        vec!["KEY"],
                        self.peek(),
                        self.position(),
                    ));
                }
                true
            } else {
                false
            };
        // `CREATE GRAPH <name> WITH ANALYTICS (...)` — the analytics opt-in
        // is graph-only (issue #800). Other keyed models reject the clause so
        // a misplaced `WITH ANALYTICS` fails loudly instead of being ignored.
        let analytics_config = if model == CollectionModel::GRAPH && self.consume(&Token::With)? {
            if !self.consume_ident_ci("ANALYTICS")? {
                return Err(ParseError::expected(
                    vec!["ANALYTICS"],
                    self.peek(),
                    self.position(),
                ));
            }
            self.parse_analytics_clause()?
        } else {
            Vec::new()
        };
        let description = if self.consume_ident_ci("DESCRIPTION")? {
            Some(self.parse_description()?)
        } else {
            None
        };
        Ok(QueryExpr::CreateTable(CreateTableQuery {
            temporary: false,
            as_select: None,
            collection_model: model,
            name,
            description,
            columns: Vec::new(),
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            if_not_exists,
            default_ttl_ms: None,
            metrics_rollup_policies: Vec::new(),
            context_index_fields: Vec::new(),
            context_index_enabled: false,
            timestamps: false,
            partition_by: None,
            tenant_by: None,
            append_only: false,
            subscriptions: Vec::new(),
            analytics_config,
            vault_own_master_key,
            ai_policy: None,
            durability: None,
            schema_mode: None,
        }))
    }

    /// Parse the `( <output> [ ( <key> = <value> [, ...] ) ] [, ...] )` body of
    /// a `WITH ANALYTICS` clause (issue #800). Recognised outputs are
    /// `communities`, `components`, `centrality`; recognised options are
    /// `using`, `resolution`, `max_iterations`, `tolerance`. Unknown output
    /// names and option keys are rejected with a clear, structured error.
    fn parse_analytics_clause(
        &mut self,
    ) -> Result<Vec<reddb_types::catalog::AnalyticsViewDescriptor>, ParseError> {
        use reddb_types::catalog::{AnalyticsOutput, AnalyticsViewDescriptor};

        self.expect(Token::LParen)?;
        let mut views: Vec<AnalyticsViewDescriptor> = Vec::new();
        loop {
            let output_name = self.parse_analytics_output_name()?;
            let output = AnalyticsOutput::from_str(&output_name).ok_or_else(|| {
                ParseError::new(
                    format!(
                        "unknown analytics output '{output_name}': expected communities, components, or centrality"
                    ),
                    self.position(),
                )
            })?;
            if views.iter().any(|view| view.output == output) {
                return Err(ParseError::new(
                    format!("duplicate analytics output '{output_name}'"),
                    self.position(),
                ));
            }
            let mut view = AnalyticsViewDescriptor {
                output,
                algorithm: None,
                resolution: None,
                max_iterations: None,
                tolerance: None,
            };
            if self.consume(&Token::LParen)? {
                loop {
                    let key = self.parse_analytics_option_key()?;
                    self.expect(Token::Eq)?;
                    match key.as_str() {
                        "using" => {
                            view.algorithm =
                                Some(self.expect_ident_or_keyword()?.to_ascii_lowercase());
                        }
                        "resolution" => view.resolution = Some(self.parse_float()?),
                        "max_iterations" => view.max_iterations = Some(self.parse_integer()?),
                        "tolerance" => view.tolerance = Some(self.parse_float()?),
                        other => {
                            return Err(ParseError::new(
                                format!(
                                    "unknown analytics option '{other}': expected using, resolution, max_iterations, or tolerance"
                                ),
                                self.position(),
                            ))
                        }
                    }
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
                self.expect(Token::RParen)?;
            }
            views.push(view);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        if views.is_empty() {
            return Err(ParseError::new(
                "WITH ANALYTICS requires at least one output".to_string(),
                self.position(),
            ));
        }
        Ok(views)
    }

    /// Read one analytics output name, normalising the keyword-lexed outputs
    /// (`components`, `centrality`) back to their lowercase spelling so they
    /// compare uniformly with the ident-lexed `communities`.
    fn parse_analytics_output_name(&mut self) -> Result<String, ParseError> {
        match self.peek() {
            Token::Components => {
                self.advance()?;
                Ok("components".to_string())
            }
            Token::Centrality => {
                self.advance()?;
                Ok("centrality".to_string())
            }
            _ => Ok(self.expect_ident()?.to_ascii_lowercase()),
        }
    }

    /// Read one analytics option key, normalising the keyword-lexed keys
    /// (`using`, `max_iterations`) back to their lowercase spelling.
    fn parse_analytics_option_key(&mut self) -> Result<String, ParseError> {
        match self.peek() {
            Token::Using => {
                self.advance()?;
                Ok("using".to_string())
            }
            Token::MaxIterations => {
                self.advance()?;
                Ok("max_iterations".to_string())
            }
            _ => Ok(self.expect_ident()?.to_ascii_lowercase()),
        }
    }

    pub fn parse_create_collection_model_body(
        &mut self,
        model: CollectionModel,
    ) -> Result<QueryExpr, ParseError> {
        self.parse_create_keyed_body(model)
    }

    pub fn parse_create_collection_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_not_exists = self.match_if_not_exists()?;
        let name = self.parse_collection_name()?;
        if !self.consume_ident_ci("KIND")? {
            return Err(ParseError::expected(
                vec!["KIND"],
                self.peek(),
                self.position(),
            ));
        }
        let mut kind = self.expect_ident_or_keyword()?.to_ascii_lowercase();
        while self.consume(&Token::Dot)? {
            let part = self.expect_ident_or_keyword()?.to_ascii_lowercase();
            kind.push('.');
            kind.push_str(&part);
        }
        let (vector_dimension, vector_metric) = if kind == "vector.turbo" {
            if !self.consume_ident_ci("DIM")? {
                return Err(ParseError::expected(
                    vec!["DIM"],
                    self.peek(),
                    self.position(),
                ));
            }
            let dimension = self.parse_integer()?;
            if dimension <= 0 {
                return Err(ParseError::new(
                    "VECTOR DIM must be a positive integer".to_string(),
                    self.position(),
                ));
            }
            let metric = if self.consume(&Token::Metric)? {
                self.parse_distance_metric()?
            } else {
                reddb_types::distance::DistanceMetric::Cosine
            };
            (Some(dimension as usize), Some(metric))
        } else {
            (None, None)
        };
        let allowed_signers = if self.consume_ident_ci("SIGNED_BY")? {
            self.parse_signed_by_list()?
        } else {
            Vec::new()
        };
        let description = if self.consume_ident_ci("DESCRIPTION")? {
            Some(self.parse_description()?)
        } else {
            None
        };
        Ok(QueryExpr::CreateCollection(CreateCollectionQuery {
            name,
            description,
            kind,
            if_not_exists,
            vector_dimension,
            vector_metric,
            allowed_signers,
        }))
    }

    /// Parse a single `'hex32'` string literal as a 32-byte Ed25519
    /// pubkey. Used by `ALTER COLLECTION ... ADD|REVOKE SIGNER 'hex'`
    /// (issue #522).
    fn parse_single_signer_hex(&mut self) -> Result<[u8; 32], ParseError> {
        let hex = match self.peek().clone() {
            Token::String(s) => {
                self.advance()?;
                s
            }
            _ => {
                return Err(ParseError::expected(
                    vec!["string literal (ed25519 pubkey hex)"],
                    self.peek(),
                    self.position(),
                ));
            }
        };
        decode_hex_32(&hex).map_err(|msg| {
            ParseError::new(
                format!("SIGNER pubkey '{hex}' invalid: {msg}"),
                self.position(),
            )
        })
    }

    /// Parse `( 'hex32', 'hex32', ... )` — Ed25519 pubkey list. Each entry
    /// must decode to exactly 32 bytes. Used by both `CREATE COLLECTION ...
    /// SIGNED_BY (...)` and (in a later iteration) `ALTER COLLECTION` signer
    /// mutations. Issue #520.
    fn parse_signed_by_list(&mut self) -> Result<Vec<[u8; 32]>, ParseError> {
        self.expect(Token::LParen)?;
        let mut out = Vec::new();
        loop {
            let hex = match self.peek().clone() {
                Token::String(s) => {
                    self.advance()?;
                    s
                }
                _ => {
                    return Err(ParseError::expected(
                        vec!["string literal (ed25519 pubkey hex)"],
                        self.peek(),
                        self.position(),
                    ));
                }
            };
            let bytes = decode_hex_32(&hex).map_err(|msg| {
                ParseError::new(
                    format!("SIGNED_BY pubkey '{hex}' invalid: {msg}"),
                    self.position(),
                )
            })?;
            out.push(bytes);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        if out.is_empty() {
            return Err(ParseError::new(
                "SIGNED_BY list must contain at least one pubkey".to_string(),
                self.position(),
            ));
        }
        Ok(out)
    }

    pub fn parse_create_vector_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_not_exists = self.match_if_not_exists()?;
        let name = self.parse_collection_name()?;
        if !self.consume_ident_ci("DIM")? {
            return Err(ParseError::expected(
                vec!["DIM"],
                self.peek(),
                self.position(),
            ));
        }
        let dimension = self.parse_integer()?;
        if dimension <= 0 {
            return Err(ParseError::new(
                "VECTOR DIM must be a positive integer".to_string(),
                self.position(),
            ));
        }
        let dimension = usize::try_from(dimension).map_err(|_| {
            ParseError::new(
                "VECTOR DIM must be a positive integer".to_string(),
                self.position(),
            )
        })?;
        let metric = if self.consume(&Token::Metric)? {
            self.parse_distance_metric()?
        } else {
            reddb_types::distance::DistanceMetric::Cosine
        };
        let partition_by = if self.consume(&Token::Partition)? {
            self.expect(Token::By)?;
            self.parse_vector_partition_columns()?
        } else {
            Vec::new()
        };
        Ok(QueryExpr::CreateVector(CreateVectorQuery {
            name,
            dimension,
            metric,
            if_not_exists,
            partition_by,
        }))
    }

    fn parse_vector_partition_columns(&mut self) -> Result<Vec<String>, ParseError> {
        let mut columns = Vec::new();
        if self.consume(&Token::LParen)? {
            if self.check(&Token::RParen) {
                return Err(ParseError::new(
                    "PARTITION BY requires at least one column".to_string(),
                    self.position(),
                ));
            }
            loop {
                let col = self.expect_column_ident()?;
                if columns
                    .iter()
                    .any(|existing: &String| existing.eq_ignore_ascii_case(&col))
                {
                    return Err(ParseError::new(
                        format!("duplicate column '{col}' in PARTITION BY"),
                        self.position(),
                    ));
                }
                if columns.len() >= MAX_VECTOR_PARTITION_COLUMNS {
                    return Err(ParseError::new(
                        format!(
                            "PARTITION BY supports at most {MAX_VECTOR_PARTITION_COLUMNS} columns"
                        ),
                        self.position(),
                    ));
                }
                columns.push(col);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            self.expect(Token::RParen)?;
        } else {
            columns.push(self.expect_column_ident()?);
        }
        Ok(columns)
    }

    pub fn parse_drop_keyed_body(
        &mut self,
        model: CollectionModel,
    ) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::DropKv(DropKvQuery {
            name,
            if_exists,
            model,
        }))
    }

    pub fn parse_drop_kv_body(&mut self) -> Result<QueryExpr, ParseError> {
        self.parse_drop_keyed_body(CollectionModel::KV)
    }

    pub fn parse_drop_collection_body(&mut self) -> Result<QueryExpr, ParseError> {
        self.parse_drop_collection_model_body(None)
    }

    pub fn parse_drop_collection_model_body(
        &mut self,
        model: Option<CollectionModel>,
    ) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::DropCollection(DropCollectionQuery {
            name,
            if_exists,
            model,
        }))
    }

    pub fn parse_truncate_body(
        &mut self,
        model: Option<CollectionModel>,
    ) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::Truncate(TruncateQuery {
            name,
            model,
            if_exists,
        }))
    }

    pub(crate) fn parse_drop_collection_name(&mut self) -> Result<String, ParseError> {
        let name = self.collection_name_segment(false)?;
        self.finish_collection_name(name, true)
    }

    /// Parse: ALTER TABLE name ADD/DROP/RENAME COLUMN ...
    ///
    /// Also accepts `ALTER COLLECTION name ADD|REVOKE SIGNER 'hex'`
    /// (issue #522) — collection-level signer registry mutations share
    /// the AlterTable AST so the existing executor dispatch path picks
    /// them up without a new top-level variant.
    pub fn parse_alter_table_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Alter)?;
        if !self.consume(&Token::Table)?
            && !self.consume(&Token::Collection)?
            && !self.consume_ident_ci("COLLECTION")?
        {
            return Err(ParseError::expected(
                vec!["TABLE", "COLLECTION"],
                self.peek(),
                self.position(),
            ));
        }
        let name = self.parse_collection_name()?;

        let mut operations = Vec::new();
        loop {
            let op = self.parse_alter_operation(&name)?;
            operations.push(op);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }

        Ok(QueryExpr::AlterTable(AlterTableQuery { name, operations }))
    }

    /// Parse: `ALTER GRAPH <name> ADD ANALYTICS ( <output> [, ...] )`
    /// and `ALTER GRAPH <name> DROP ANALYTICS <output>` (issue #801).
    ///
    /// Lifecycle management of the `WITH ANALYTICS` configuration declared at
    /// `CREATE GRAPH` time (#800), without recreating the collection. Shares
    /// the `AlterTable` AST so the existing executor dispatch path picks the
    /// mutations up; the executor validates the target is a graph and that the
    /// dropped output is actually enabled.
    pub fn parse_alter_graph_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Alter)?;
        self.expect(Token::Graph)?;
        let name = self.parse_collection_name()?;

        let mut operations = Vec::new();
        loop {
            operations.push(self.parse_alter_graph_operation()?);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }

        Ok(QueryExpr::AlterTable(AlterTableQuery { name, operations }))
    }

    /// Parse a single `ALTER GRAPH` analytics operation: either
    /// `ADD ANALYTICS ( ... )` or `DROP ANALYTICS <output>`.
    fn parse_alter_graph_operation(&mut self) -> Result<AlterOperation, ParseError> {
        if self.consume(&Token::Add)? {
            if !self.consume_ident_ci("ANALYTICS")? {
                return Err(ParseError::expected(
                    vec!["ANALYTICS"],
                    self.peek(),
                    self.position(),
                ));
            }
            // Reuse the `WITH ANALYTICS (...)` body grammar verbatim so the
            // ADD form accepts the exact same outputs and options as CREATE.
            let views = self.parse_analytics_clause()?;
            Ok(AlterOperation::AddAnalytics(views))
        } else if self.consume(&Token::Drop)? {
            if !self.consume_ident_ci("ANALYTICS")? {
                return Err(ParseError::expected(
                    vec!["ANALYTICS"],
                    self.peek(),
                    self.position(),
                ));
            }
            let output_name = self.parse_analytics_output_name()?;
            let output = reddb_types::catalog::AnalyticsOutput::from_str(&output_name).ok_or_else(|| {
                ParseError::new(
                    format!(
                        "unknown analytics output '{output_name}': expected communities, components, or centrality"
                    ),
                    self.position(),
                )
            })?;
            Ok(AlterOperation::DropAnalytics(output))
        } else {
            Err(ParseError::expected(
                vec!["ADD", "DROP"],
                self.peek(),
                self.position(),
            ))
        }
    }

    /// Parse a single ALTER TABLE operation
    fn parse_alter_operation(&mut self, table_name: &str) -> Result<AlterOperation, ParseError> {
        if self.consume(&Token::Add)? {
            if self.consume_ident_ci("SUBSCRIPTION")? {
                // ADD SUBSCRIPTION name TO queue [REDACT (...)] [WHERE ...]
                // #1374 — a subscription name may be a keyword (e.g. `search`);
                // accept keyword tokens as identifiers here (PG-style).
                let sub_name = self.expect_ident_or_keyword()?;
                let descriptor = self.parse_subscription_descriptor(table_name.to_string())?;
                Ok(AlterOperation::AddSubscription {
                    name: sub_name,
                    descriptor,
                })
            } else if self.consume_ident_ci("SIGNER")? {
                // ADD SIGNER 'hex_pubkey' — issue #522.
                let pubkey = self.parse_single_signer_hex()?;
                Ok(AlterOperation::AddSigner { pubkey })
            } else {
                // ADD COLUMN definition (COLUMN keyword is optional)
                let _ = self.consume(&Token::Column)?;
                let col_def = self.parse_column_def()?;
                Ok(AlterOperation::AddColumn(col_def))
            }
        } else if self.consume_ident_ci("REVOKE")? {
            // REVOKE SIGNER 'hex_pubkey' — issue #522.
            if !self.consume_ident_ci("SIGNER")? {
                return Err(ParseError::expected(
                    vec!["SIGNER"],
                    self.peek(),
                    self.position(),
                ));
            }
            let pubkey = self.parse_single_signer_hex()?;
            Ok(AlterOperation::RevokeSigner { pubkey })
        } else if self.consume(&Token::Drop)? {
            if self.consume_ident_ci("SUBSCRIPTION")? {
                // DROP SUBSCRIPTION name (may be a keyword, e.g. `search`)
                let sub_name = self.expect_ident_or_keyword()?;
                Ok(AlterOperation::DropSubscription { name: sub_name })
            } else {
                // DROP COLUMN name (COLUMN keyword is optional)
                let _ = self.consume(&Token::Column)?;
                let col_name = self.expect_column_ident()?;
                Ok(AlterOperation::DropColumn(col_name))
            }
        } else if self.consume(&Token::Rename)? {
            // RENAME COLUMN from TO to
            let _ = self.consume(&Token::Column)?; // COLUMN keyword is optional
            let from = self.expect_column_ident()?;
            self.expect(Token::To)?;
            let to = self.expect_column_ident()?;
            Ok(AlterOperation::RenameColumn { from, to })
        } else if self.consume(&Token::Alter)? {
            let _ = self.consume(&Token::Column)?;
            let column = self.expect_column_ident()?;
            if self.consume(&Token::Set)? {
                if self.consume_ident_ci("DESCRIPTION")? {
                    Ok(AlterOperation::SetDescription {
                        column: Some(column),
                        description: self.parse_description()?,
                    })
                } else if self.match_not_null()? {
                    Ok(AlterOperation::SetColumnNotNull {
                        column,
                        not_null: true,
                    })
                } else if self.consume(&Token::Default)? {
                    let (default, default_current_timestamp) = self.parse_column_default_value()?;
                    Ok(AlterOperation::SetColumnDefault {
                        column,
                        default,
                        default_current_timestamp,
                    })
                } else if self.consume_ident_ci("MASKED")? {
                    let masking = self.parse_column_masking_after_keyword()?;
                    Ok(AlterOperation::SetColumnMasking { column, masking })
                } else {
                    Err(ParseError::expected(
                        vec!["DESCRIPTION", "NOT NULL", "DEFAULT", "MASKED"],
                        self.peek(),
                        self.position(),
                    ))
                }
            } else if self.consume(&Token::Add)? {
                if self.consume_ident_ci("MASKED")? {
                    let masking = self.parse_column_masking_after_keyword()?;
                    Ok(AlterOperation::SetColumnMasking { column, masking })
                } else {
                    Err(ParseError::expected(
                        vec!["MASKED"],
                        self.peek(),
                        self.position(),
                    ))
                }
            } else if self.consume(&Token::Drop)? {
                if self.match_not_null()? {
                    Ok(AlterOperation::SetColumnNotNull {
                        column,
                        not_null: false,
                    })
                } else if self.consume(&Token::Default)? {
                    Ok(AlterOperation::DropColumnDefault { column })
                } else if self.consume_ident_ci("MASKED")? {
                    Ok(AlterOperation::DropColumnMasking { column })
                } else {
                    Err(ParseError::expected(
                        vec!["NOT NULL", "DEFAULT", "MASKED"],
                        self.peek(),
                        self.position(),
                    ))
                }
            } else {
                Err(ParseError::expected(
                    vec!["SET", "ADD", "DROP"],
                    self.peek(),
                    self.position(),
                ))
            }
        } else if self.consume(&Token::Attach)? {
            // ATTACH PARTITION child FOR VALUES ...
            self.expect(Token::Partition)?;
            let child = self.expect_ident()?;
            self.expect(Token::For)?;
            // Accept `VALUES` as an ident since the grammar doesn't have it
            // as a reserved keyword everywhere. Collect the remaining tokens
            // as a raw bound string for round-trip persistence.
            if !self.consume_ident_ci("VALUES")? && !self.consume(&Token::Values)? {
                return Err(ParseError::expected(
                    vec!["VALUES"],
                    self.peek(),
                    self.position(),
                ));
            }
            let bound = self.collect_remaining_tokens_as_string()?;
            Ok(AlterOperation::AttachPartition { child, bound })
        } else if self.consume(&Token::Detach)? {
            // DETACH PARTITION child
            self.expect(Token::Partition)?;
            let child = self.expect_ident()?;
            Ok(AlterOperation::DetachPartition { child })
        } else if self.consume(&Token::Enable)? {
            // ENABLE EVENTS | ENABLE ROW LEVEL SECURITY | ENABLE TENANCY ON (col)
            if self.consume_ident_ci("EVENTS")? {
                Ok(AlterOperation::EnableEvents(
                    self.parse_subscription_descriptor(table_name.to_string())?,
                ))
            } else if self.consume_ident_ci("TENANCY")? {
                self.expect(Token::On)?;
                self.expect(Token::LParen)?;
                // Dotted paths allowed (`metadata.tenant`, `payload.org`).
                let mut path = self.expect_ident_or_keyword()?;
                while self.consume(&Token::Dot)? {
                    let next = self.expect_ident_or_keyword()?;
                    path = format!("{path}.{next}");
                }
                self.expect(Token::RParen)?;
                Ok(AlterOperation::EnableTenancy { column: path })
            } else {
                self.expect(Token::Row)?;
                self.expect(Token::Level)?;
                self.expect(Token::Security)?;
                Ok(AlterOperation::EnableRowLevelSecurity)
            }
        } else if self.consume(&Token::Disable)? {
            // DISABLE EVENTS | DISABLE ROW LEVEL SECURITY | DISABLE TENANCY
            if self.consume_ident_ci("EVENTS")? {
                Ok(AlterOperation::DisableEvents)
            } else if self.consume_ident_ci("TENANCY")? {
                Ok(AlterOperation::DisableTenancy)
            } else {
                self.expect(Token::Row)?;
                self.expect(Token::Level)?;
                self.expect(Token::Security)?;
                Ok(AlterOperation::DisableRowLevelSecurity)
            }
        } else if self.consume(&Token::Set)? || self.consume_ident_ci("SET")? {
            // SET APPEND_ONLY = true|false | SET VERSIONED = true|false
            // SET RETENTION <duration> (issue #580)
            if self.consume_ident_ci("DESCRIPTION")? {
                Ok(AlterOperation::SetDescription {
                    column: None,
                    description: self.parse_description()?,
                })
            } else if self.consume_ident_ci("APPEND_ONLY")? {
                let on = self.parse_bool_assign()?;
                Ok(AlterOperation::SetAppendOnly(on))
            } else if self.consume_ident_ci("FLEXIBLE")? {
                let on = self.parse_bool_assign()?;
                Ok(AlterOperation::SetSchemaMode(if on {
                    reddb_types::catalog::SchemaMode::SemiStructured
                } else {
                    reddb_types::catalog::SchemaMode::Strict
                }))
            } else if self.consume_ident_ci("STRICT")? {
                let on = self.parse_bool_assign()?;
                Ok(AlterOperation::SetSchemaMode(if on {
                    reddb_types::catalog::SchemaMode::Strict
                } else {
                    reddb_types::catalog::SchemaMode::SemiStructured
                }))
            } else if self.consume_ident_ci("SCHEMA_MODE")? {
                let _ = self.consume(&Token::Eq)?;
                Ok(AlterOperation::SetSchemaMode(
                    self.parse_schema_mode_option()?,
                ))
            } else if self.consume_ident_ci("VERSIONED")? {
                let on = self.parse_bool_assign()?;
                Ok(AlterOperation::SetVersioned(on))
            } else if self.consume(&Token::Retention)? {
                // `SET RETENTION <duration>` — reuse the same float+unit
                // grammar the timeseries CREATE clause uses so `7 DAYS`,
                // `30 m`, `1 h`, `90 d` all parse identically.
                let value = self.parse_float()?;
                let unit = self.parse_duration_unit()?;
                let column = self
                    .consume(&Token::On)?
                    .then(|| self.expect_ident_or_keyword())
                    .transpose()?;
                Ok(AlterOperation::SetRetention {
                    duration_ms: (value * unit) as u64,
                    column,
                })
            } else {
                Err(ParseError::expected(
                    vec![
                        "DESCRIPTION",
                        "APPEND_ONLY",
                        "FLEXIBLE",
                        "STRICT",
                        "SCHEMA_MODE",
                        "VERSIONED",
                        "RETENTION",
                    ],
                    self.peek(),
                    self.position(),
                ))
            }
        } else if self.consume_ident_ci("UNSET")? {
            // `UNSET RETENTION` — clears the declarative retention policy.
            if self.consume(&Token::Retention)? {
                Ok(AlterOperation::UnsetRetention)
            } else {
                Err(ParseError::expected(
                    vec!["RETENTION"],
                    self.peek(),
                    self.position(),
                ))
            }
        } else {
            Err(ParseError::expected(
                vec![
                    "ADD", "DROP", "RENAME", "ATTACH", "DETACH", "ENABLE", "DISABLE", "SET",
                    "UNSET",
                ],
                self.peek(),
                self.position(),
            ))
        }
    }

    fn parse_subscription_descriptor(
        &mut self,
        source: String,
    ) -> Result<SubscriptionDescriptor, ParseError> {
        let mut ops_filter = Vec::new();
        if self.consume(&Token::LParen)? {
            loop {
                let op = if self.consume(&Token::Insert)? {
                    SubscriptionOperation::Insert
                } else if self.consume(&Token::Update)? {
                    SubscriptionOperation::Update
                } else if self.consume(&Token::Delete)? {
                    SubscriptionOperation::Delete
                } else {
                    return Err(ParseError::expected(
                        vec!["INSERT", "UPDATE", "DELETE"],
                        self.peek(),
                        self.position(),
                    ));
                };
                ops_filter.push(op);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            self.expect(Token::RParen)?;
        }

        // The clauses may come in any order.
        let mut target_queue = None;
        let mut target_kind = SubscriptionTargetKind::Queue;
        let mut redact_fields = Vec::new();
        let mut where_filter = None;
        loop {
            if target_queue.is_none() && self.consume(&Token::To)? {
                if self.consume_ident_ci("STREAM")? {
                    target_kind = SubscriptionTargetKind::Stream;
                } else {
                    let _ = self.consume(&Token::Queue)?;
                }
                target_queue = Some(self.parse_collection_name()?);
            } else if target_queue.is_none() && self.consume_ident_ci("TARGET")? {
                if self.consume_ident_ci("STREAM")? {
                    target_kind = SubscriptionTargetKind::Stream;
                } else if self.consume(&Token::Queue)? {
                    target_kind = SubscriptionTargetKind::Queue;
                } else {
                    return Err(ParseError::expected(
                        vec!["STREAM", "QUEUE"],
                        self.peek(),
                        self.position(),
                    ));
                }
                target_queue = Some(self.parse_collection_name()?);
            } else if redact_fields.is_empty() && self.consume_ident_ci("REDACT")? {
                self.expect(Token::LParen)?;
                loop {
                    redact_fields.push(self.parse_dotted_redact_path()?);
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
                self.expect(Token::RParen)?;
            } else if where_filter.is_none() && self.consume(&Token::Where)? {
                where_filter = Some(self.parse_filter_text()?);
            } else {
                break;
            }
        }
        let target_queue = target_queue.unwrap_or_else(|| format!("{source}_events"));

        // ON ALL TENANTS: opt-in cluster-wide subscription (requires capability check at execution)
        let all_tenants = if self.consume(&Token::On)? {
            self.expect(Token::All)?;
            if !self.consume_ident_ci("TENANTS")? {
                return Err(ParseError::expected(
                    vec!["TENANTS"],
                    self.peek(),
                    self.position(),
                ));
            }
            true
        } else {
            false
        };

        // REQUIRES CAPABILITY '...' — parsed and discarded; enforcement is at execution time
        if self.consume_ident_ci("REQUIRES")? {
            self.consume_ident_ci("CAPABILITY")?;
            // consume the capability string literal token
            self.advance()?;
        }

        Ok(SubscriptionDescriptor {
            name: String::new(),
            source,
            target_queue,
            target_kind,
            ops_filter,
            where_filter,
            redact_fields,
            enabled: true,
            all_tenants,
        })
    }

    /// Parse a dotted redact path: `field`, `obj.field`, `obj.*.field`, etc.
    fn parse_dotted_redact_path(&mut self) -> Result<String, ParseError> {
        let mut parts = Vec::new();
        if self.consume(&Token::Star)? {
            parts.push("*".to_string());
        } else {
            parts.push(self.expect_ident_or_keyword()?);
        }
        while self.consume(&Token::Dot)? {
            if self.consume(&Token::Star)? {
                parts.push("*".to_string());
            } else {
                parts.push(self.expect_ident_or_keyword()?);
            }
        }
        Ok(parts.join("."))
    }

    /// Capture remaining tokens as a display-joined string.
    ///
    /// Used by `ATTACH PARTITION ... FOR VALUES <bound>` to round-trip the
    /// bound clause into storage without needing a dedicated per-kind AST.
    fn collect_remaining_tokens_as_string(&mut self) -> Result<String, ParseError> {
        let mut parts: Vec<String> = Vec::new();
        while !self.check(&Token::Eof) && !self.check(&Token::Comma) {
            parts.push(self.peek().to_string());
            self.advance()?;
        }
        Ok(parts.join(" "))
    }

    /// Parse a single column definition: name TYPE [NOT NULL] [DEFAULT=val] [COMPRESS:N] [UNIQUE] [PRIMARY KEY]
    fn parse_column_def(&mut self) -> Result<CreateColumnDef, ParseError> {
        let name = self.expect_column_ident()?;
        let sql_type = self.parse_column_type()?;
        let data_type = sql_type.to_string();

        let mut def = CreateColumnDef {
            name,
            description: None,
            data_type,
            sql_type: sql_type.clone(),
            not_null: false,
            default: None,
            default_current_timestamp: false,
            identity: None,
            generated: None,
            check: None,
            compress: None,
            unique: false,
            primary_key: false,
            enum_variants: sql_type.enum_variants().unwrap_or_default(),
            array_element: sql_type.array_element_type(),
            decimal_precision: sql_type.decimal_precision(),
            masking: None,
        };

        // Parse modifiers in any order
        let mut explicit_not_null = false;
        let mut explicit_null = false;
        loop {
            if self.match_not_null()? {
                if explicit_null {
                    return Err(ParseError::new(
                        "conflicting NULL and NOT NULL constraints on column",
                        self.position(),
                    ));
                }
                explicit_not_null = true;
                def.not_null = true;
            } else if self.consume(&Token::Null)? {
                if explicit_not_null {
                    return Err(ParseError::new(
                        "conflicting NOT NULL and NULL constraints on column",
                        self.position(),
                    ));
                }
                explicit_null = true;
            } else if self.consume(&Token::Default)? {
                self.consume(&Token::Eq)?;
                // BYTEA literal defaults are stored as UTF-8 by the catalog.
                // Only fold constant convert_to calls with that exact encoding.
                let (default, default_current_timestamp) =
                    if def.data_type.eq_ignore_ascii_case("BYTEA")
                        && self.consume_ident_ci("CONVERT_TO")?
                    {
                        self.expect(Token::LParen)?;
                        let value = self.parse_string()?;
                        self.expect(Token::Comma)?;
                        let encoding = self.parse_string()?;
                        if !encoding.eq_ignore_ascii_case("UTF8") {
                            return Err(ParseError::new(
                                "expected UTF8 encoding for BYTEA default",
                                self.position(),
                            ));
                        }
                        self.expect(Token::RParen)?;
                        (value, false)
                    } else {
                        self.parse_column_default_value()?
                    };
                def.default_current_timestamp = default_current_timestamp;
                def.default = Some(default);
            } else if self.consume(&Token::Compress)? {
                self.expect(Token::Colon)?;
                def.compress = Some(self.parse_integer()? as u8);
            } else if self.consume(&Token::Unique)? {
                def.unique = true;
            } else if self.consume_ident_ci("DESCRIPTION")? {
                def.description = Some(self.parse_description()?);
            } else if self.match_primary_key()? {
                def.primary_key = true;
            } else if self.consume_ident_ci("GENERATED")? {
                use crate::ast::IdentityGeneration;
                if def.generated.is_some() || def.identity.is_some() {
                    return Err(ParseError::new(
                        "duplicate GENERATED column clause",
                        self.position(),
                    ));
                }
                let generation = if self.consume_ident_ci("ALWAYS")? {
                    IdentityGeneration::Always
                } else {
                    self.expect(Token::By)?;
                    self.expect(Token::Default)?;
                    IdentityGeneration::ByDefault
                };
                self.expect(Token::As)?;
                if self.consume_ident_ci("IDENTITY")? {
                    def.identity = Some(generation);
                    def.not_null = true;
                    continue;
                }
                if generation == IdentityGeneration::ByDefault {
                    return Err(ParseError::new(
                        "GENERATED BY DEFAULT requires AS IDENTITY",
                        self.position(),
                    ));
                }
                let source = self.parse_schema_expression_source()?;
                let is_virtual = if self.consume_ident_ci("STORED")? {
                    false
                } else if self.consume_ident_ci("VIRTUAL")? {
                    true
                } else {
                    // PostgreSQL 18 default: VIRTUAL when storage kind is omitted.
                    true
                };
                let expr = if is_virtual {
                    crate::schema_expression::SchemaExpression::parse_virtual(source)
                } else {
                    crate::schema_expression::SchemaExpression::parse(source)
                }
                .map_err(|error| ParseError::new(error, self.position()))?;
                def.generated = Some(expr);
            } else if self.consume_ident_ci("CHECK")? {
                if def.check.is_some() {
                    return Err(ParseError::new(
                        "duplicate CHECK; combine predicates with AND",
                        self.position(),
                    ));
                }
                def.check = Some(self.parse_schema_expression()?);
            } else if self.consume_ident_ci("MASKED")? {
                if def.masking.is_some() {
                    return Err(ParseError::new(
                        "duplicate MASKED WITH clause on column",
                        self.position(),
                    ));
                }
                def.masking = Some(self.parse_column_masking_after_keyword()?);
            } else {
                break;
            }
        }

        // PostgreSQL SERIAL/BIGSERIAL/SMALLSERIAL columns are implicitly NOT NULL
        // and auto-incrementing (GENERATED BY DEFAULT AS IDENTITY).
        let is_serial = matches!(
            sql_type.base_name().as_str(),
            "SMALLSERIAL" | "SERIAL2" | "SERIAL" | "SERIAL4" | "BIGSERIAL" | "SERIAL8"
        );
        if is_serial {
            if explicit_null {
                return Err(ParseError::new(
                    "SERIAL column cannot be declared NULL",
                    self.position(),
                ));
            }
            def.not_null = true;
            if def.identity.is_none() && def.default.is_none() && def.generated.is_none() {
                def.identity = Some(crate::ast::IdentityGeneration::ByDefault);
            }
        }

        if def.identity.is_some() && def.default.is_some() {
            return Err(ParseError::new(
                "an identity column cannot have a separate DEFAULT",
                self.position(),
            ));
        }
        Ok(def)
    }

    /// Parse `WITH (FUNCTION = '...')` or concise RedDB shorthand (`WITH EMAIL`,
    /// `WITH PARTIAL(0, '***-**-', 4)`, `WITH LAST(4)`, `WITH DEFAULT`, `WITH PHONE`,
    /// `WITH HASH`, `WITH NULL`, `WITH REDACT`) after consuming `MASKED`.
    fn parse_column_masking_after_keyword(
        &mut self,
    ) -> Result<reddb_types::catalog::ColumnMaskingFunction, ParseError> {
        use reddb_types::catalog::ColumnMaskingFunction;

        self.expect(Token::With)?;
        if self.consume(&Token::LParen)? {
            if !self.consume_ident_ci("FUNCTION")? {
                return Err(ParseError::expected(
                    vec!["FUNCTION"],
                    self.peek(),
                    self.position(),
                ));
            }
            self.expect(Token::Eq)?;
            let spec = self.parse_string()?;
            self.expect(Token::RParen)?;
            return ColumnMaskingFunction::from_spec(&spec)
                .map_err(|err| ParseError::new(err, self.position()));
        }

        if self.consume(&Token::Default)? {
            if self.consume(&Token::LParen)? {
                self.expect(Token::RParen)?;
            }
            return Ok(ColumnMaskingFunction::Default);
        }
        if self.consume(&Token::Null)? {
            if self.consume(&Token::LParen)? {
                self.expect(Token::RParen)?;
            }
            return Ok(ColumnMaskingFunction::Nullify);
        }
        if self.consume(&Token::Hash)? {
            if self.consume(&Token::LParen)? {
                self.expect(Token::RParen)?;
            }
            return Ok(ColumnMaskingFunction::Hash);
        }
        if self.consume(&Token::Last)? {
            self.expect(Token::LParen)?;
            let n = self.parse_integer()?;
            self.expect(Token::RParen)?;
            if !(1..=64).contains(&n) {
                return Err(ParseError::new(
                    format!("LAST(n) length must be in 1..=64, got {n}"),
                    self.position(),
                ));
            }
            return Ok(ColumnMaskingFunction::Last(n as u16));
        }
        if self.consume_ident_ci("EMAIL")? {
            if self.consume(&Token::LParen)? {
                self.expect(Token::RParen)?;
            }
            return Ok(ColumnMaskingFunction::Email);
        }
        if self.consume_ident_ci("PHONE")? {
            if self.consume(&Token::LParen)? {
                self.expect(Token::RParen)?;
            }
            return Ok(ColumnMaskingFunction::Phone);
        }
        if self.consume_ident_ci("REDACT")? {
            if self.consume(&Token::LParen)? {
                self.expect(Token::RParen)?;
            }
            return Ok(ColumnMaskingFunction::Redact);
        }
        if self.consume_ident_ci("NULLIFY")? {
            if self.consume(&Token::LParen)? {
                self.expect(Token::RParen)?;
            }
            return Ok(ColumnMaskingFunction::Nullify);
        }
        if self.consume_ident_ci("PARTIAL")? {
            self.expect(Token::LParen)?;
            let prefix = self.parse_integer()?;
            self.expect(Token::Comma)?;
            let padding = self.parse_string()?;
            self.expect(Token::Comma)?;
            let suffix = self.parse_integer()?;
            self.expect(Token::RParen)?;
            if !(0..=64).contains(&prefix) || !(0..=64).contains(&suffix) {
                return Err(ParseError::new(
                    "PARTIAL prefix and suffix lengths must be in 0..=64",
                    self.position(),
                ));
            }
            if padding.len() > 128 {
                return Err(ParseError::new(
                    "PARTIAL padding cannot exceed 128 bytes",
                    self.position(),
                ));
            }
            return Ok(ColumnMaskingFunction::Partial {
                prefix: prefix as u16,
                padding,
                suffix: suffix as u16,
            });
        }
        Err(ParseError::expected(
            vec![
                "(FUNCTION = '...')",
                "DEFAULT",
                "EMAIL",
                "PHONE",
                "PARTIAL",
                "LAST",
                "HASH",
                "NULL",
                "REDACT",
            ],
            self.peek(),
            self.position(),
        ))
    }

    fn parse_description(&mut self) -> Result<String, ParseError> {
        let Token::String(value) = self.peek().clone() else {
            return Err(ParseError::expected(
                vec!["string literal"],
                self.peek(),
                self.position(),
            ));
        };
        self.advance()?;
        if value.trim().is_empty() || value.len() > 2048 {
            return Err(ParseError::new(
                "DESCRIPTION must contain 1 to 2048 bytes".to_string(),
                self.position(),
            ));
        }
        Ok(value)
    }

    fn parse_schema_expression(
        &mut self,
    ) -> Result<crate::schema_expression::SchemaExpression, ParseError> {
        let source = self.parse_schema_expression_source()?;
        crate::schema_expression::SchemaExpression::parse(source)
            .map_err(|error| ParseError::new(error, self.position()))
    }

    fn parse_schema_expression_source(&mut self) -> Result<String, ParseError> {
        self.expect(Token::LParen)?;
        let start = self.current.start.offset as usize;
        let mut depth = 1usize;
        let mut tokens = 0usize;
        loop {
            match self.peek() {
                Token::LParen => depth += 1,
                Token::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                Token::Eof => {
                    return Err(ParseError::new(
                        "unterminated schema expression",
                        self.position(),
                    ))
                }
                _ => {}
            }
            tokens += 1;
            if depth > 64 || tokens > 1024 {
                return Err(ParseError::new(
                    "schema expression exceeds depth or token limit",
                    self.position(),
                ));
            }
            self.advance()?;
        }
        let end = self.current.start.offset as usize;
        self.expect(Token::RParen)?;
        Ok(self.lexer.source()[start..end].to_string())
    }

    /// Parse a SQL scalar/multi-word type without trailing PostgreSQL `[]`
    /// array suffix: `TEXT`, `VARCHAR(255)`, `CHARACTER VARYING(255)`,
    /// `DOUBLE PRECISION`, `TIMESTAMP(0) WITHOUT TIME ZONE`,
    /// `TIMESTAMP WITH TIME ZONE`, `ENUM('a','b')`, `ARRAY(TEXT)`, `DECIMAL(10,2)`.
    pub(crate) fn parse_sql_base_type_name(&mut self) -> Result<SqlTypeName, ParseError> {
        let mut type_name = self.expect_ident_or_keyword()?;
        if type_name.eq_ignore_ascii_case("DOUBLE") && self.consume_ident_ci("PRECISION")? {
            type_name = "DOUBLE PRECISION".to_string();
        } else if type_name.eq_ignore_ascii_case("CHARACTER") && self.consume_ident_ci("VARYING")? {
            type_name = "CHARACTER VARYING".to_string();
        } else if type_name.eq_ignore_ascii_case("UNSIGNED") && self.consume_ident_ci("INTEGER")? {
            type_name = "UNSIGNED INTEGER".to_string();
        }

        let modifiers = if self.consume(&Token::LParen)? {
            let inner = self.parse_type_params()?;
            self.expect(Token::RParen)?;
            inner
        } else {
            Vec::new()
        };

        if type_name.eq_ignore_ascii_case("TIMESTAMP") || type_name.eq_ignore_ascii_case("TIME") {
            let tz_qualifier = if self.consume(&Token::With)? {
                Some("WITH")
            } else if self.consume_ident_ci("WITHOUT")? {
                Some("WITHOUT")
            } else {
                None
            };
            if let Some(qualifier) = tz_qualifier {
                if !self.consume_ident_ci("TIME")? {
                    return Err(ParseError::expected(
                        vec!["TIME"],
                        self.peek(),
                        self.position(),
                    ));
                }
                if !self.consume_ident_ci("ZONE")? {
                    return Err(ParseError::expected(
                        vec!["ZONE"],
                        self.peek(),
                        self.position(),
                    ));
                }
                type_name = format!("{type_name} {qualifier} TIME ZONE");
            }
        }

        let mut sql_type = SqlTypeName::new(type_name);
        if !modifiers.is_empty() {
            sql_type = sql_type.with_modifiers(modifiers);
        }
        Ok(sql_type)
    }

    /// Parse column type: TEXT, INTEGER, EMAIL, ENUM('a','b','c'), ARRAY(TEXT),
    /// DECIMAL(2), VARCHAR(255), TIMESTAMP(0) WITHOUT TIME ZONE, TEXT[].
    pub(crate) fn parse_column_type(&mut self) -> Result<SqlTypeName, ParseError> {
        let mut sql_type = self.parse_sql_base_type_name()?;
        if self.consume(&Token::LBracket)? {
            self.expect(Token::RBracket)?;
            sql_type = SqlTypeName::new("ARRAY")
                .with_modifiers(vec![TypeModifier::Type(Box::new(sql_type))]);
        }
        Ok(sql_type)
    }

    /// Parse type parameters inside parentheses: 'a','b' or TEXT or 2
    fn parse_type_params(&mut self) -> Result<Vec<TypeModifier>, ParseError> {
        let mut parts = Vec::new();
        loop {
            match self.peek().clone() {
                Token::String(s) => {
                    let s = s.clone();
                    self.advance()?;
                    parts.push(TypeModifier::StringLiteral(s));
                }
                Token::Integer(n) => {
                    self.advance()?;
                    parts.push(TypeModifier::Number(n as u32));
                }
                _ => {
                    parts.push(TypeModifier::Type(Box::new(self.parse_column_type()?)));
                }
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        Ok(parts)
    }

    /// Parse a DDL `DEFAULT` value: `CURRENT_TIMESTAMP[(p)]`, `NOW()`, or a
    /// scalar literal (optionally signed, parenthesized, and/or suffixed with
    /// PostgreSQL `::type` cast(s)).
    fn parse_column_default_value(&mut self) -> Result<(String, bool), ParseError> {
        if self.consume_ident_ci("CURRENT_TIMESTAMP")? {
            if self.consume(&Token::LParen)? {
                let _ = self.parse_integer()?;
                self.expect(Token::RParen)?;
            }
            return Ok(("CURRENT_TIMESTAMP".to_string(), true));
        }
        if self.consume_ident_ci("NOW")? {
            self.expect(Token::LParen)?;
            self.expect(Token::RParen)?;
            return Ok(("CURRENT_TIMESTAMP".to_string(), true));
        }
        if self.consume_ident_ci("UUIDV7")? || self.consume_ident_ci("UUID_V7")? {
            self.expect(Token::LParen)?;
            self.expect(Token::RParen)?;
            return Ok(("UUIDV7()".to_string(), false));
        }
        if self.consume_ident_ci("GEN_RANDOM_UUID")? {
            self.expect(Token::LParen)?;
            self.expect(Token::RParen)?;
            return Ok(("GEN_RANDOM_UUID()".to_string(), false));
        }
        Ok((self.parse_literal_string_for_ddl()?, false))
    }

    /// Parse a literal string value for DDL DEFAULT expressions
    fn parse_literal_string_for_ddl(&mut self) -> Result<String, ParseError> {
        let value = if self.consume(&Token::LParen)? {
            let inner = self.parse_literal_string_for_ddl()?;
            self.expect(Token::RParen)?;
            inner
        } else if self.consume(&Token::Dash)? || self.consume(&Token::Minus)? {
            match self.peek().clone() {
                Token::Integer(n) => {
                    self.advance()?;
                    n.checked_neg()
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| format!("-{n}"))
                }
                Token::Float(n) => {
                    self.advance()?;
                    (-n).to_string()
                }
                ref other => {
                    return Err(ParseError::expected(vec!["number"], other, self.position()));
                }
            }
        } else if self.consume(&Token::Plus)? {
            match self.peek().clone() {
                Token::Integer(n) => {
                    self.advance()?;
                    n.to_string()
                }
                Token::Float(n) => {
                    self.advance()?;
                    n.to_string()
                }
                ref other => {
                    return Err(ParseError::expected(vec!["number"], other, self.position()));
                }
            }
        } else {
            match self.peek().clone() {
                Token::String(s) => {
                    let s = s.clone();
                    self.advance()?;
                    s
                }
                Token::Integer(n) => {
                    self.advance()?;
                    n.to_string()
                }
                Token::Float(n) => {
                    self.advance()?;
                    n.to_string()
                }
                Token::True => {
                    self.advance()?;
                    "true".to_string()
                }
                Token::False => {
                    self.advance()?;
                    "false".to_string()
                }
                Token::Null => {
                    self.advance()?;
                    "null".to_string()
                }
                ref other => {
                    return Err(ParseError::expected(
                        vec!["string", "number", "true", "false", "null"],
                        other,
                        self.position(),
                    ));
                }
            }
        };
        // Consume optional PostgreSQL type casts such as `'[]'::jsonb` or
        // `''::character varying`.
        while self.consume(&Token::DoubleColon)? {
            let _ = self.parse_column_type()?;
        }
        Ok(value)
    }

    fn check_ttl_keyword(&self) -> bool {
        matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("ttl"))
    }

    /// Parse `= true` / `= false` after a `WITH <option>` keyword.
    /// Used for boolean table options like `WITH TIMESTAMPS = true`.
    fn parse_bool_assign(&mut self) -> Result<bool, ParseError> {
        self.expect(Token::Eq)?;
        match self.peek() {
            Token::True => {
                self.advance()?;
                Ok(true)
            }
            Token::False => {
                self.advance()?;
                Ok(false)
            }
            other => Err(ParseError::expected(
                vec!["true", "false"],
                other,
                self.position(),
            )),
        }
    }

    /// Parse a parenthesised list of string literals: `('a', 'b', ...)`.
    /// Used for the `fields` / `outputs` AI-policy options. Requires at
    /// least one entry.
    fn parse_ai_string_list(&mut self) -> Result<Vec<String>, ParseError> {
        self.expect(Token::LParen)?;
        let mut out = Vec::new();
        loop {
            out.push(self.parse_string()?);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        Ok(out)
    }

    /// Parse a bare `true` / `false` token (after the `=` is consumed).
    fn parse_ai_bool(&mut self) -> Result<bool, ParseError> {
        match self.peek() {
            Token::True => {
                self.advance()?;
                Ok(true)
            }
            Token::False => {
                self.advance()?;
                Ok(false)
            }
            other => Err(ParseError::expected(
                vec!["true", "false"],
                other,
                self.position(),
            )),
        }
    }

    /// Parse a single enum-ish word — either a quoted string or a bare
    /// identifier/keyword. Used for `degraded` / `on_reject` values.
    fn parse_ai_word(&mut self) -> Result<String, ParseError> {
        if matches!(self.peek(), Token::String(_)) {
            self.parse_string()
        } else {
            self.expect_ident_or_keyword()
        }
    }

    /// `EMBED (fields = (...), provider = '..', model = '..')`.
    fn parse_ai_embed_policy(&mut self) -> Result<reddb_types::catalog::EmbedPolicy, ParseError> {
        self.expect(Token::LParen)?;
        let mut fields: Vec<String> = Vec::new();
        let mut provider: Option<String> = None;
        let mut model: Option<String> = None;
        loop {
            let key = self.expect_ident_or_keyword()?.to_ascii_lowercase();
            self.expect(Token::Eq)?;
            match key.as_str() {
                "fields" => fields = self.parse_ai_string_list()?,
                "provider" => provider = Some(self.parse_string()?),
                "model" => model = Some(self.parse_string()?),
                other => {
                    return Err(ParseError::new(
                        format!(
                            "unsupported EMBED policy option {other:?}; supported: fields, provider, model"
                        ),
                        self.position(),
                    ));
                }
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        if fields.is_empty() {
            return Err(ParseError::new(
                "EMBED policy requires fields = ('<col>', ...)".to_string(),
                self.position(),
            ));
        }
        let provider = provider.ok_or_else(|| {
            ParseError::new(
                "EMBED policy requires provider = '<token>'".to_string(),
                self.position(),
            )
        })?;
        let model = model.ok_or_else(|| {
            ParseError::new(
                "EMBED policy requires model = '<name>'".to_string(),
                self.position(),
            )
        })?;
        Ok(reddb_types::catalog::EmbedPolicy {
            fields,
            provider,
            model,
        })
    }

    /// `MODERATE (fields = (...), provider, model, sync, degraded, on_reject)`.
    fn parse_ai_moderate_policy(
        &mut self,
    ) -> Result<reddb_types::catalog::ModeratePolicy, ParseError> {
        use reddb_types::catalog::{ModerateDegradedMode, ModerateRejectAction};
        self.expect(Token::LParen)?;
        let mut fields: Vec<String> = Vec::new();
        let mut provider: Option<String> = None;
        let mut model: Option<String> = None;
        let mut sync_gate = false;
        let mut degraded_mode = ModerateDegradedMode::default();
        let mut reject_action = ModerateRejectAction::default();
        let mut hard_delete_on_reject = false;
        loop {
            let key = self.expect_ident_or_keyword()?.to_ascii_lowercase();
            self.expect(Token::Eq)?;
            match key.as_str() {
                "fields" => fields = self.parse_ai_string_list()?,
                "provider" => provider = Some(self.parse_string()?),
                "model" => model = Some(self.parse_string()?),
                "sync" | "sync_gate" => sync_gate = self.parse_ai_bool()?,
                "hard_delete" | "hard_delete_on_reject" => {
                    hard_delete_on_reject = self.parse_ai_bool()?
                }
                "degraded" | "degraded_mode" => {
                    let word = self.parse_ai_word()?;
                    degraded_mode = ModerateDegradedMode::from_str(&word).ok_or_else(|| {
                        ParseError::new(
                            format!(
                                "unsupported MODERATE degraded mode {word:?}; supported: open, closed"
                            ),
                            self.position(),
                        )
                    })?;
                }
                "on_reject" | "reject_action" => {
                    let word = self.parse_ai_word()?;
                    reject_action = ModerateRejectAction::from_str(&word).ok_or_else(|| {
                        ParseError::new(
                            format!(
                                "unsupported MODERATE reject action {word:?}; supported: reject, flag, redact"
                            ),
                            self.position(),
                        )
                    })?;
                }
                other => {
                    return Err(ParseError::new(
                        format!(
                            "unsupported MODERATE policy option {other:?}; supported: fields, provider, model, sync, degraded, on_reject, hard_delete"
                        ),
                        self.position(),
                    ));
                }
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        if fields.is_empty() {
            return Err(ParseError::new(
                "MODERATE policy requires fields = ('<col>', ...)".to_string(),
                self.position(),
            ));
        }
        let provider = provider.ok_or_else(|| {
            ParseError::new(
                "MODERATE policy requires provider = '<token>'".to_string(),
                self.position(),
            )
        })?;
        let model = model.ok_or_else(|| {
            ParseError::new(
                "MODERATE policy requires model = '<name>'".to_string(),
                self.position(),
            )
        })?;
        Ok(reddb_types::catalog::ModeratePolicy {
            fields,
            provider,
            model,
            sync_gate,
            degraded_mode,
            reject_action,
            hard_delete_on_reject,
        })
    }

    /// `VISION (image_field = '..', outputs = (...), provider, model)`.
    fn parse_ai_vision_policy(&mut self) -> Result<reddb_types::catalog::VisionPolicy, ParseError> {
        self.expect(Token::LParen)?;
        let mut image_field: Option<String> = None;
        let mut output_kinds: Vec<String> = Vec::new();
        let mut provider: Option<String> = None;
        let mut model: Option<String> = None;
        loop {
            let key = self.expect_ident_or_keyword()?.to_ascii_lowercase();
            self.expect(Token::Eq)?;
            match key.as_str() {
                "image_field" => image_field = Some(self.parse_string()?),
                "outputs" | "output_kinds" => output_kinds = self.parse_ai_string_list()?,
                "provider" => provider = Some(self.parse_string()?),
                "model" => model = Some(self.parse_string()?),
                other => {
                    return Err(ParseError::new(
                        format!(
                            "unsupported VISION policy option {other:?}; supported: image_field, outputs, provider, model"
                        ),
                        self.position(),
                    ));
                }
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        let image_field = image_field.ok_or_else(|| {
            ParseError::new(
                "VISION policy requires image_field = '<col>'".to_string(),
                self.position(),
            )
        })?;
        if output_kinds.is_empty() {
            return Err(ParseError::new(
                "VISION policy requires outputs = ('<kind>', ...)".to_string(),
                self.position(),
            ));
        }
        let provider = provider.ok_or_else(|| {
            ParseError::new(
                "VISION policy requires provider = '<token>'".to_string(),
                self.position(),
            )
        })?;
        let model = model.ok_or_else(|| {
            ParseError::new(
                "VISION policy requires model = '<name>'".to_string(),
                self.position(),
            )
        })?;
        Ok(reddb_types::catalog::VisionPolicy {
            image_field,
            output_kinds,
            provider,
            model,
        })
    }

    fn expect_ident_ci_ddl(&mut self, expected: &str) -> Result<(), ParseError> {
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

    fn parse_create_table_ttl_clause(&mut self) -> Result<Option<u64>, ParseError> {
        let option_name = self.expect_ident_or_keyword()?;
        if !option_name.eq_ignore_ascii_case("ttl") {
            return Err(ParseError::new(
                // F-05: `option_name` is caller-controlled identifier text.
                // Render via `{:?}` so embedded CR/LF/NUL/quotes are escaped
                // before the message reaches downstream serialization sinks.
                format!(
                    "unsupported CREATE TABLE option {option_name:?}; supported options: TTL <duration> [ms|s|m|h|d] (e.g. `WITH TTL 30 m`)"
                ),
                self.position(),
            ));
        }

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
                    // reaching downstream serialization sinks.
                    format!(
                        "unsupported TTL unit {other:?}; supported units: ms, s, m, h, d (e.g. `WITH TTL 30 m`)"
                    ),
                    self.position(),
                ));
            }
        };

        if !ttl_value.is_finite() || ttl_value < 0.0 {
            return Err(ParseError::new(
                "TTL must be a finite, non-negative duration".to_string(),
                self.position(),
            ));
        }

        let ttl_ms = ttl_value * multiplier_ms;
        if ttl_ms > u64::MAX as f64 {
            return Err(ParseError::new(
                "TTL duration is too large".to_string(),
                self.position(),
            ));
        }
        if ttl_ms.fract().abs() >= f64::EPSILON {
            return Err(ParseError::new(
                "TTL duration must resolve to a whole number of milliseconds".to_string(),
                self.position(),
            ));
        }

        Ok(Some(ttl_ms as u64))
    }

    /// Try to match IF NOT EXISTS sequence
    pub(crate) fn match_if_not_exists(&mut self) -> Result<bool, ParseError> {
        if self.check(&Token::If) {
            self.advance()?;
            self.expect(Token::Not)?;
            self.expect(Token::Exists)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Try to match IF EXISTS sequence
    pub(crate) fn match_if_exists(&mut self) -> Result<bool, ParseError> {
        if self.check(&Token::If) {
            self.advance()?;
            self.expect(Token::Exists)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Try to match NOT NULL sequence
    fn match_not_null(&mut self) -> Result<bool, ParseError> {
        if self.check(&Token::Not) {
            // Peek ahead - only consume if followed by NULL
            // We need to be careful: save state and try
            self.advance()?; // consume NOT
            if self.check(&Token::Null) {
                self.advance()?; // consume NULL
                Ok(true)
            } else {
                // This is tricky - NOT was consumed but next isn't NULL.
                // In column modifier context, NOT should only appear before NULL.
                // Return error for clarity.
                Err(ParseError::expected(
                    vec!["NULL (after NOT)"],
                    self.peek(),
                    self.position(),
                ))
            }
        } else {
            Ok(false)
        }
    }

    /// Try to match PRIMARY KEY sequence
    fn match_primary_key(&mut self) -> Result<bool, ParseError> {
        if self.check(&Token::Primary) {
            self.advance()?;
            self.expect(Token::Key)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

/// Decode a 64-char lowercase/uppercase hex string into a 32-byte array.
/// Returns a human-readable error message on length or character violations.
/// Used by `SIGNED_BY` clause parsing (issue #520) to surface bad pubkeys
/// at parse-time rather than downstream in the engine.
fn decode_hex_32(s: &str) -> Result<[u8; 32], String> {
    if s.len() != 64 {
        return Err(format!("expected 64 hex chars, got {}", s.len()));
    }
    let mut out = [0u8; 32];
    let bytes = s.as_bytes();
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_nibble(c: u8) -> Result<u8, String> {
    match c {
        b'0'..=b'9' => Ok(c - b'0'),
        b'a'..=b'f' => Ok(c - b'a' + 10),
        b'A'..=b'F' => Ok(c - b'A' + 10),
        _ => Err(format!("non-hex char: {:?}", c as char)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_types::catalog::{AnalyticsOutput, CollectionModel, SubscriptionOperation};

    fn parser(input: &str) -> Parser<'_> {
        Parser::new(input).unwrap_or_else(|err| panic!("failed to lex {input:?}: {err:?}"))
    }

    #[test]
    fn table_unique_constraints_use_both_parser_entrypoints() {
        let body = "pairs (left_key INT, UNIQUE (left_key, right_key), right_key TEXT, CONSTRAINT named_pair UNIQUE (right_key, left_key))";
        for parsed in [
            parser(body).parse_create_table_body(),
            parser(&format!("CREATE TABLE {body}")).parse_create_table_query(),
        ] {
            let QueryExpr::CreateTable(table) = parsed.expect("table constraints") else {
                panic!("expected table");
            };
            assert_eq!(table.columns.len(), 2);
            assert_eq!(table.unique_constraints.len(), 2);
            assert_eq!(table.unique_constraints[0].name, None);
            assert_eq!(
                table.unique_constraints[0].columns,
                ["left_key", "right_key"]
            );
            assert_eq!(
                table.unique_constraints[1].name.as_deref(),
                Some("named_pair")
            );
        }
        for body in [
            "pairs (left_key INT, UNIQUE ())",
            "pairs (left_key INT, CONSTRAINT named_pair (left_key))",
            "pairs (left_key INT, UNIQUE (left_key,))",
        ] {
            assert!(parser(body).parse_create_table_body().is_err(), "{body}");
        }
    }

    #[test]
    fn parse_create_table_body_parenthesized_options_and_trailing_clauses() {
        let QueryExpr::CreateTable(table) = parser(
            "IF NOT EXISTS events (id INT, tenant_meta TEXT) \
             WITH (tenant_by = 'tenant_id', append_only = true, timestamps = false) \
             PARTITION BY HASH (id) TENANT BY (tenant_meta.tenant)",
        )
        .parse_create_table_body()
        .expect("create table body") else {
            panic!("Expected CreateTableQuery");
        };

        assert_eq!(table.name, "events");
        assert!(table.if_not_exists);
        assert!(table.append_only);
        assert!(!table.timestamps);
        assert_eq!(table.tenant_by.as_deref(), Some("tenant_id"));
        assert_eq!(
            table
                .partition_by
                .as_ref()
                .map(|spec| (spec.kind, spec.column.as_str())),
            Some((PartitionKind::Hash, "id"))
        );

        let err = parser("bad (id INT) WITH (tenant_by = 42)")
            .parse_create_table_body()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("WITH tenant_by expects a text literal"),
            "{err}"
        );
    }

    #[test]
    fn parse_create_table_with_durability_quoted_and_unquoted() {
        let QueryExpr::CreateTable(quoted) =
            parser("metrics_fast (id INT, v FLOAT) WITH (durability = 'async_window(250)')")
                .parse_create_table_body()
                .expect("quoted durability")
        else {
            panic!("Expected CreateTableQuery");
        };
        assert_eq!(quoted.durability.as_deref(), Some("async_window(250)"));

        let QueryExpr::CreateTable(unquoted) =
            parser("metrics_ring (id INT, v FLOAT) WITH (DURABILITY = ASYNC_WINDOW(500))")
                .parse_create_table_body()
                .expect("unquoted async_window")
        else {
            panic!("Expected CreateTableQuery");
        };
        assert_eq!(unquoted.durability.as_deref(), Some("ASYNC_WINDOW(500)"));

        let QueryExpr::CreateTable(everysec) =
            parser("cache_events (id INT) WITH (DURABILITY = EVERYSEC)")
                .parse_create_table_body()
                .expect("everysec durability")
        else {
            panic!("Expected CreateTableQuery");
        };
        assert_eq!(everysec.durability.as_deref(), Some("EVERYSEC"));
    }

    #[test]
    fn parse_create_table_ai_policy_round_trips_all_modalities() {
        use reddb_types::catalog::{ModerateDegradedMode, ModerateRejectAction};
        let QueryExpr::CreateTable(table) = parser(
            "posts (id INT, title TEXT, body TEXT, photo TEXT) WITH ( \
               EMBED (fields = ('title', 'body'), provider = 'openai', model = 'text-embedding-3-small'), \
               MODERATE (fields = ('body'), provider = 'openai', model = 'omni-moderation-latest', sync = true, degraded = closed, on_reject = flag, hard_delete = true), \
               VISION (image_field = 'photo', outputs = ('caption', 'tags'), provider = 'openai', model = 'gpt-4o') \
             )",
        )
        .parse_create_table_body()
        .expect("create table body with ai policy") else {
            panic!("Expected CreateTableQuery");
        };

        let policy = table.ai_policy.expect("ai policy present");

        let embed = policy.embed.expect("embed block");
        assert_eq!(embed.fields, vec!["title".to_string(), "body".to_string()]);
        assert_eq!(embed.provider, "openai");
        assert_eq!(embed.model, "text-embedding-3-small");

        let moderate = policy.moderate.expect("moderate block");
        assert_eq!(moderate.fields, vec!["body".to_string()]);
        assert!(moderate.sync_gate);
        assert_eq!(moderate.degraded_mode, ModerateDegradedMode::Closed);
        assert_eq!(moderate.reject_action, ModerateRejectAction::Flag);
        assert!(moderate.hard_delete_on_reject);

        let vision = policy.vision.expect("vision block");
        assert_eq!(vision.image_field, "photo");
        assert_eq!(
            vision.output_kinds,
            vec!["caption".to_string(), "tags".to_string()]
        );
        assert_eq!(vision.model, "gpt-4o");
    }

    #[test]
    fn parse_moderate_policy_aliases_and_error_branches() {
        use reddb_types::catalog::{ModerateDegradedMode, ModerateRejectAction};
        // Alias spellings hit the same match arms as the short forms.
        let QueryExpr::CreateTable(table) = parser(
            "t (id INT, body TEXT) WITH ( \
               MODERATE (fields = ('body'), provider = 'openai', model = 'm', \
                 sync_gate = true, degraded_mode = open, reject_action = redact, \
                 hard_delete_on_reject = true) \
             )",
        )
        .parse_create_table_body()
        .expect("alias spellings parse") else {
            panic!("Expected CreateTableQuery");
        };
        let moderate = table
            .ai_policy
            .expect("policy")
            .moderate
            .expect("moderate block");
        assert!(moderate.sync_gate);
        assert_eq!(moderate.degraded_mode, ModerateDegradedMode::Open);
        assert_eq!(moderate.reject_action, ModerateRejectAction::Redact);
        assert!(moderate.hard_delete_on_reject);

        // Each invalid MODERATE option surfaces a descriptive parse error.
        for (sql, needle) in [
            (
                "t (id INT, body TEXT) WITH (MODERATE (fields = ('body'), provider = 'o', model = 'm', bogus = 1))",
                "unsupported MODERATE policy option",
            ),
            (
                "t (id INT, body TEXT) WITH (MODERATE (fields = ('body'), provider = 'o', model = 'm', degraded = sideways))",
                "unsupported MODERATE degraded mode",
            ),
            (
                "t (id INT, body TEXT) WITH (MODERATE (fields = ('body'), provider = 'o', model = 'm', on_reject = explode))",
                "unsupported MODERATE reject action",
            ),
            (
                "t (id INT, body TEXT) WITH (MODERATE (provider = 'o', model = 'm'))",
                "MODERATE policy requires fields",
            ),
        ] {
            let err = parser(sql)
                .parse_create_table_body()
                .expect_err("moderate policy error");
            assert!(format!("{err}").contains(needle), "got: {err}");
        }
    }

    #[test]
    fn parse_embed_and_vision_policy_error_branches() {
        // EMBED + VISION unknown-option and missing-required-field arms each
        // surface a descriptive parse error.
        for (sql, needle) in [
            (
                "t (id INT, body TEXT) WITH (EMBED (fields = ('body'), provider = 'o', model = 'm', bogus = 1))",
                "unsupported EMBED policy option",
            ),
            (
                "t (id INT, body TEXT) WITH (EMBED (provider = 'o', model = 'm'))",
                "EMBED policy requires fields",
            ),
            (
                "t (id INT, body TEXT) WITH (EMBED (fields = ('body'), model = 'm'))",
                "EMBED policy requires provider",
            ),
            (
                "t (id INT, body TEXT) WITH (EMBED (fields = ('body'), provider = 'o'))",
                "EMBED policy requires model",
            ),
            (
                "t (id INT, photo TEXT) WITH (VISION (image_field = 'photo', provider = 'o', model = 'm', bogus = 1))",
                "unsupported VISION policy option",
            ),
            (
                "t (id INT, photo TEXT) WITH (VISION (provider = 'o', model = 'm'))",
                "VISION policy requires image_field",
            ),
        ] {
            let err = parser(sql)
                .parse_create_table_body()
                .expect_err("ai policy error");
            assert!(format!("{err}").contains(needle), "got: {err}");
        }

        // The `output_kinds` alias for VISION parses like `outputs`.
        let QueryExpr::CreateTable(table) = parser(
            "t (id INT, photo TEXT) WITH (VISION (image_field = 'photo', \
               output_kinds = ('caption'), provider = 'o', model = 'm'))",
        )
        .parse_create_table_body()
        .expect("vision output_kinds alias") else {
            panic!("Expected CreateTableQuery");
        };
        let vision = table
            .ai_policy
            .expect("policy")
            .vision
            .expect("vision block");
        assert_eq!(vision.output_kinds, vec!["caption".to_string()]);
    }

    #[test]
    fn parse_create_table_ai_policy_defaults_and_no_clause() {
        use reddb_types::catalog::{ModerateDegradedMode, ModerateRejectAction};
        // MODERATE with no sync/degraded/on_reject falls back to defaults.
        let QueryExpr::CreateTable(table) = parser(
            "msgs (id INT, body TEXT) WITH ( \
               MODERATE (fields = ('body'), provider = 'openai', model = 'omni-moderation-latest') \
             )",
        )
        .parse_create_table_body()
        .expect("create table body") else {
            panic!("Expected CreateTableQuery");
        };
        let moderate = table
            .ai_policy
            .expect("policy")
            .moderate
            .expect("moderate block");
        assert!(!moderate.sync_gate);
        assert_eq!(moderate.degraded_mode, ModerateDegradedMode::Open);
        assert_eq!(moderate.reject_action, ModerateRejectAction::Reject);
        assert!(!moderate.hard_delete_on_reject);

        // No AI clause leaves the policy entirely absent.
        let QueryExpr::CreateTable(plain) = parser("plain (id INT)")
            .parse_create_table_body()
            .expect("create table body")
        else {
            panic!("Expected CreateTableQuery");
        };
        assert!(plain.ai_policy.is_none());
    }

    #[test]
    fn parse_create_table_ai_policy_rejects_malformed_clauses() {
        // Missing provider.
        let err = parser("t (id INT) WITH (EMBED (fields = ('body'), model = 'm'))")
            .parse_create_table_body()
            .unwrap_err();
        assert!(
            err.to_string().contains("EMBED policy requires provider"),
            "{err}"
        );

        // Unknown option key inside a clause.
        let err = parser(
            "t (id INT) WITH (VISION (image_field = 'p', outputs = ('caption'), provider = 'openai', model = 'm', bogus = 1))",
        )
        .parse_create_table_body()
        .unwrap_err();
        assert!(
            err.to_string().contains("unsupported VISION policy option"),
            "{err}"
        );

        // Invalid moderation degraded mode.
        let err = parser(
            "t (id INT) WITH (MODERATE (fields = ('body'), provider = 'openai', model = 'm', degraded = maybe))",
        )
        .parse_create_table_body()
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("unsupported MODERATE degraded mode"),
            "{err}"
        );

        // Duplicate EMBED clause.
        let err = parser(
            "t (id INT) WITH (EMBED (fields = ('a'), provider = 'openai', model = 'm'), EMBED (fields = ('b'), provider = 'openai', model = 'm'))",
        )
        .parse_create_table_body()
        .unwrap_err();
        assert!(err.to_string().contains("duplicate EMBED clause"), "{err}");
    }

    #[test]
    fn parse_keyed_bodies_cover_vault_analytics_and_dotted_drop_names() {
        let QueryExpr::CreateTable(vault) =
            parser("IF NOT EXISTS tenant.secrets WITH OWN MASTER KEY")
                .parse_create_keyed_body(CollectionModel::VAULT)
                .expect("create vault")
        else {
            panic!("Expected CreateTableQuery");
        };
        assert_eq!(vault.collection_model, CollectionModel::VAULT);
        assert_eq!(vault.name, "tenant.secrets");
        assert!(vault.if_not_exists);
        assert!(vault.vault_own_master_key);

        let QueryExpr::CreateTable(graph) = parser(
            "g WITH ANALYTICS (centrality (using = pagerank, max_iterations = 12, tolerance = 0.001))",
        )
        .parse_create_keyed_body(CollectionModel::GRAPH)
        .expect("create graph")
        else {
            panic!("Expected CreateTableQuery");
        };
        assert_eq!(graph.analytics_config.len(), 1);
        let view = &graph.analytics_config[0];
        assert_eq!(view.output, AnalyticsOutput::Centrality);
        assert_eq!(view.algorithm.as_deref(), Some("pagerank"));
        assert_eq!(view.max_iterations, Some(12));
        assert_eq!(view.tolerance, Some(0.001));

        let err = parser("g WITH OTHER")
            .parse_create_keyed_body(CollectionModel::GRAPH)
            .unwrap_err();
        assert!(err.to_string().contains("expected: ANALYTICS"), "{err}");

        assert!(parser("CREATE KV cache WITH ANALYTICS (components)")
            .parse()
            .unwrap_err()
            .to_string()
            .contains("Unexpected token after query"));

        let QueryExpr::DropKv(drop) = parser("IF EXISTS tenant.cache.*")
            .parse_drop_keyed_body(CollectionModel::KV)
            .expect("drop kv")
        else {
            panic!("Expected DropKvQuery");
        };
        assert_eq!(drop.name, "tenant.cache.*");
        assert!(drop.if_exists);
        assert_eq!(drop.model, CollectionModel::KV);
    }

    #[test]
    fn parse_collection_signed_by_list_and_errors() {
        let pk_a = "aa".repeat(32);
        let pk_b = "BB".repeat(32);
        let QueryExpr::CreateCollection(collection) =
            parser(&format!("signed KIND graph SIGNED_BY ('{pk_a}', '{pk_b}')"))
                .parse_create_collection_body()
                .expect("create collection")
        else {
            panic!("Expected CreateCollectionQuery");
        };
        assert_eq!(collection.allowed_signers, vec![[0xaau8; 32], [0xBBu8; 32]]);

        let err = parser("signed KIND graph SIGNED_BY (42)")
            .parse_create_collection_body()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("string literal (ed25519 pubkey hex)"),
            "{err}"
        );

        let err = parser("signed KIND graph SIGNED_BY ('deadbeef')")
            .parse_create_collection_body()
            .unwrap_err();
        assert!(err.to_string().contains("expected 64 hex chars"), "{err}");
    }

    #[test]
    fn parse_alter_operations_cover_subscriptions_partitions_tenancy_and_signers() {
        let pk = "11".repeat(32);
        let QueryExpr::AlterTable(alter) = parser(&format!(
            "ALTER COLLECTION audit \
             ADD SUBSCRIPTION pii TO audit_events REDACT (payload.ssn, *.secret) WHERE level = 'warn', \
             DROP SUBSCRIPTION pii, \
             ADD SIGNER '{pk}', \
             REVOKE SIGNER '{pk}', \
             ATTACH PARTITION audit_2026 FOR VALUES FROM (2026) TO (2027), \
             DETACH PARTITION audit_2026, \
             ENABLE EVENTS (INSERT, UPDATE) TO table_events ON ALL TENANTS, \
             DISABLE EVENTS, \
             ENABLE TENANCY ON (metadata.tenant), \
             DISABLE TENANCY, \
             SET APPEND_ONLY = true, \
             SET VERSIONED = false, \
             SET RETENTION 2 h, \
             UNSET RETENTION"
        ))
        .parse_alter_table_query()
        .expect("alter collection")
        else {
            panic!("Expected AlterTableQuery");
        };

        assert_eq!(alter.name, "audit");
        assert_eq!(alter.operations.len(), 14);
        match &alter.operations[0] {
            AlterOperation::AddSubscription { name, descriptor } => {
                assert_eq!(name, "pii");
                assert_eq!(descriptor.target_queue, "audit_events");
                assert_eq!(descriptor.redact_fields, vec!["payload.ssn", "*.secret"]);
                assert_eq!(descriptor.where_filter.as_deref(), Some("level = 'warn'"));
            }
            other => panic!("expected AddSubscription, got {other:?}"),
        }
        assert!(matches!(
            &alter.operations[1],
            AlterOperation::DropSubscription { name } if name == "pii"
        ));
        assert!(matches!(
            &alter.operations[2],
            AlterOperation::AddSigner { pubkey } if *pubkey == [0x11; 32]
        ));
        assert!(matches!(
            &alter.operations[3],
            AlterOperation::RevokeSigner { pubkey } if *pubkey == [0x11; 32]
        ));
        assert!(matches!(
            &alter.operations[4],
            AlterOperation::AttachPartition { child, bound }
                if child == "audit_2026" && bound == "FROM ( 2026 ) TO ( 2027 )"
        ));
        assert!(matches!(
            &alter.operations[5],
            AlterOperation::DetachPartition { child } if child == "audit_2026"
        ));
        match &alter.operations[6] {
            AlterOperation::EnableEvents(descriptor) => {
                assert_eq!(
                    descriptor.ops_filter,
                    vec![SubscriptionOperation::Insert, SubscriptionOperation::Update]
                );
                assert_eq!(descriptor.target_queue, "table_events");
                assert!(descriptor.all_tenants);
            }
            other => panic!("expected EnableEvents, got {other:?}"),
        }
        assert!(matches!(
            &alter.operations[7],
            AlterOperation::DisableEvents
        ));
        assert!(matches!(
            &alter.operations[8],
            AlterOperation::EnableTenancy { column } if column == "METADATA.tenant"
        ));
        assert!(matches!(
            &alter.operations[9],
            AlterOperation::DisableTenancy
        ));
        assert!(matches!(
            &alter.operations[10],
            AlterOperation::SetAppendOnly(true)
        ));
        assert!(matches!(
            &alter.operations[11],
            AlterOperation::SetVersioned(false)
        ));
        assert!(matches!(
            &alter.operations[12],
            AlterOperation::SetRetention { duration_ms, column: None } if *duration_ms == 7_200_000
        ));
        assert!(matches!(
            &alter.operations[13],
            AlterOperation::UnsetRetention
        ));
    }

    #[test]
    fn parse_alter_graph_analytics_keyword_errors() {
        let err = parser("ALTER GRAPH g ADD centrality")
            .parse_alter_graph_query()
            .unwrap_err();
        assert!(err.to_string().contains("expected: ANALYTICS"), "{err}");

        let err = parser("ALTER GRAPH g DROP centrality")
            .parse_alter_graph_query()
            .unwrap_err();
        assert!(err.to_string().contains("expected: ANALYTICS"), "{err}");
    }

    #[test]
    fn decode_hex_32_reports_length_and_character_errors() {
        assert_eq!(decode_hex_32(&"0f".repeat(32)).unwrap(), [0x0f; 32]);
        assert_eq!(
            decode_hex_32("deadbeef").unwrap_err(),
            "expected 64 hex chars, got 8"
        );
        assert!(decode_hex_32(&"gg".repeat(32))
            .unwrap_err()
            .contains("non-hex char"));
    }

    #[test]
    fn descriptions_parse_for_collections_and_columns() {
        let QueryExpr::CreateTable(table) = reddb_rql_parse(
            "CREATE TABLE weather (sensor EMAIL DESCRIPTION 'Sensor address', amount MONEY) WITH (DESCRIPTION = 'Weather readings')",
        ) else { panic!("table") };
        assert_eq!(table.description.as_deref(), Some("Weather readings"));
        assert_eq!(
            table.columns[0].description.as_deref(),
            Some("Sensor address")
        );

        let QueryExpr::CreateTable(graph) =
            reddb_rql_parse("CREATE GRAPH routes DESCRIPTION 'Routes graph'")
        else {
            panic!("graph")
        };
        assert_eq!(graph.description.as_deref(), Some("Routes graph"));

        let QueryExpr::CreateCollection(document) =
            reddb_rql_parse("CREATE COLLECTION articles KIND document DESCRIPTION 'Articles'")
        else {
            panic!("document")
        };
        assert_eq!(document.description.as_deref(), Some("Articles"));

        let QueryExpr::AlterTable(alter) = reddb_rql_parse("ALTER COLLECTION weather SET DESCRIPTION 'Updated', ALTER COLUMN sensor SET DESCRIPTION 'Contact email'") else { panic!("alter") };
        assert!(
            matches!(&alter.operations[0], AlterOperation::SetDescription { column: None, description } if description == "Updated")
        );
        assert!(
            matches!(&alter.operations[1], AlterOperation::SetDescription { column: Some(column), description } if column == "sensor" && description == "Contact email")
        );
    }

    fn reddb_rql_parse(sql: &str) -> QueryExpr {
        crate::parser::parse(sql).expect("parse DDL").query
    }

    #[test]
    fn postgres_laravel_ddl_null_serial_types_defaults_indexes_and_alter() {
        let QueryExpr::CreateTable(table) = reddb_rql_parse(
            r#"CREATE TABLE laravel_posts (
                "id" bigserial not null primary key,
                "title" character varying(255) not null,
                "subtitle" varchar(255) null,
                "bio" text NULL,
                "score" double precision default -1.5,
                "offset" integer default -42,
                "meta" jsonb not null default '[]'::jsonb,
                "tags" text[] null,
                "published_at" timestamp(0) without time zone null,
                "created_at" timestamp(6) with time zone default now(),
                "updated_at" timestamp(0) without time zone default current_timestamp(0)
            )"#,
        ) else {
            panic!("expected CreateTable");
        };
        assert_eq!(table.columns.len(), 11);
        assert_eq!(table.columns[0].name, "id");
        assert!(table.columns[0].not_null);
        assert_eq!(
            table.columns[0].identity,
            Some(crate::ast::IdentityGeneration::ByDefault)
        );
        assert_eq!(table.columns[1].data_type, "CHARACTER VARYING(255)");
        assert!(!table.columns[2].not_null);
        assert!(!table.columns[3].not_null);
        assert_eq!(table.columns[4].data_type, "DOUBLE PRECISION");
        assert_eq!(table.columns[4].default.as_deref(), Some("-1.5"));
        assert_eq!(table.columns[5].default.as_deref(), Some("-42"));
        assert_eq!(table.columns[6].default.as_deref(), Some("[]"));
        assert_eq!(table.columns[7].data_type, "ARRAY(TEXT)");
        assert_eq!(table.columns[8].data_type, "TIMESTAMP WITHOUT TIME ZONE(0)");
        assert_eq!(table.columns[9].data_type, "TIMESTAMP WITH TIME ZONE(6)");
        assert!(table.columns[9].default_current_timestamp);
        assert!(table.columns[10].default_current_timestamp);

        // Conflicting NULL / NOT NULL must fail cleanly.
        assert!(crate::parser::parse("CREATE TABLE bad (a TEXT NOT NULL NULL)").is_err());
        assert!(crate::parser::parse("CREATE TABLE bad (a TEXT NULL NOT NULL)").is_err());
        assert!(crate::parser::parse("CREATE TABLE bad (id BIGSERIAL NULL)").is_err());

        // CREATE INDEX with PostgreSQL USING-before-columns and ASC/DESC.
        let QueryExpr::CreateIndex(idx) = reddb_rql_parse(
            "CREATE INDEX posts_created_idx ON laravel_posts USING btree (created_at DESC NULLS LAST, id ASC)",
        ) else {
            panic!("expected CreateIndex");
        };
        assert_eq!(idx.method, crate::ast::IndexMethod::BTree);
        assert_eq!(idx.columns, vec!["created_at", "id"]);
        // Duplicate USING is rejected.
        assert!(crate::parser::parse(
            "CREATE INDEX dup ON laravel_posts USING btree (id) USING hash"
        )
        .is_err());

        // ALTER TABLE ALTER [COLUMN] SET/DROP NOT NULL & DEFAULT.
        let QueryExpr::AlterTable(alter) = reddb_rql_parse(
            "ALTER TABLE laravel_posts ALTER COLUMN subtitle SET NOT NULL, ALTER bio DROP NOT NULL, ALTER COLUMN score SET DEFAULT -2.5, ALTER score DROP DEFAULT",
        ) else {
            panic!("expected AlterTable");
        };
        assert!(matches!(
            &alter.operations[0],
            AlterOperation::SetColumnNotNull { column, not_null: true } if column == "subtitle"
        ));
        assert!(matches!(
            &alter.operations[1],
            AlterOperation::SetColumnNotNull { column, not_null: false } if column == "bio"
        ));
        assert!(matches!(
            &alter.operations[2],
            AlterOperation::SetColumnDefault { column, default, default_current_timestamp: false }
                if column == "score" && default == "-2.5"
        ));
        assert!(matches!(
            &alter.operations[3],
            AlterOperation::DropColumnDefault { column } if column == "score"
        ));

        // Cast expressions with PostgreSQL type modifiers & multi-word names.
        assert!(crate::parser::parse(
            "SELECT CAST(title AS VARCHAR(255)), score::double precision, published_at::timestamp(0) without time zone FROM laravel_posts"
        )
        .is_ok());
    }

    #[test]
    fn parse_create_and_alter_table_schema_mode_clauses() {
        use reddb_types::catalog::SchemaMode;

        let parse_create = |sql: &str| match crate::parser::parse(sql).expect(sql).query {
            QueryExpr::CreateTable(t) => t,
            other => panic!("expected CreateTable for {sql}, got {other:?}"),
        };

        assert_eq!(parse_create("CREATE TABLE t (id INT)").schema_mode, None);
        assert_eq!(
            parse_create("CREATE TABLE t (id INT) FLEXIBLE").schema_mode,
            Some(SchemaMode::SemiStructured)
        );
        assert_eq!(
            parse_create("CREATE TABLE t (id INT) STRICT").schema_mode,
            Some(SchemaMode::Strict)
        );
        assert_eq!(
            parse_create("CREATE TABLE t (id INT) WITH (flexible = true)").schema_mode,
            Some(SchemaMode::SemiStructured)
        );
        assert_eq!(
            parse_create("CREATE TABLE t (id INT) WITH (flexible = false)").schema_mode,
            Some(SchemaMode::Strict)
        );
        assert_eq!(
            parse_create("CREATE TABLE t (id INT) WITH (strict = true)").schema_mode,
            Some(SchemaMode::Strict)
        );
        assert_eq!(
            parse_create("CREATE TABLE t (id INT) WITH (strict = false)").schema_mode,
            Some(SchemaMode::SemiStructured)
        );
        assert_eq!(
            parse_create("CREATE TABLE t (id INT) WITH (schema_mode = 'dynamic')").schema_mode,
            Some(SchemaMode::Dynamic)
        );
        assert_eq!(
            parse_create("CREATE TABLE t (id INT) WITH (schema_mode = STRICT)").schema_mode,
            Some(SchemaMode::Strict)
        );
        let combined = parse_create(
            "CREATE TABLE t (id INT, org TEXT) FLEXIBLE WITH (timestamps = true) APPEND ONLY TENANT BY (org)",
        );
        assert_eq!(combined.schema_mode, Some(SchemaMode::SemiStructured));
        assert!(combined.timestamps);
        assert!(combined.append_only);
        assert_eq!(combined.tenant_by.as_deref(), Some("org"));

        let combined_trailing =
            parse_create("CREATE TABLE t (id INT, org TEXT) APPEND ONLY STRICT TENANT BY (org)");
        assert_eq!(combined_trailing.schema_mode, Some(SchemaMode::Strict));
        assert!(combined_trailing.append_only);
        assert_eq!(combined_trailing.tenant_by.as_deref(), Some("org"));

        // Conflicting / unknown schema modes fail cleanly.
        assert!(crate::parser::parse(
            "CREATE TABLE t (id INT) WITH (strict = true, flexible = true)"
        )
        .is_err());
        assert!(
            crate::parser::parse("CREATE TABLE t (id INT) WITH (strict = true) FLEXIBLE").is_err()
        );
        assert!(
            crate::parser::parse("CREATE TABLE t (id INT) WITH (schema_mode = 'bogus')").is_err()
        );

        // ALTER TABLE SET FLEXIBLE / STRICT / SCHEMA_MODE.
        let QueryExpr::AlterTable(alter) = crate::parser::parse(
            "ALTER TABLE t SET FLEXIBLE = true, SET STRICT = true, SET FLEXIBLE = false, SET SCHEMA_MODE = 'dynamic', SET SCHEMA_MODE = semi_structured",
        )
        .expect("alter schema_mode")
        .query
        else {
            panic!("expected AlterTable");
        };
        assert_eq!(alter.operations.len(), 5);
        assert!(matches!(
            alter.operations[0],
            AlterOperation::SetSchemaMode(SchemaMode::SemiStructured)
        ));
        assert!(matches!(
            alter.operations[1],
            AlterOperation::SetSchemaMode(SchemaMode::Strict)
        ));
        assert!(matches!(
            alter.operations[2],
            AlterOperation::SetSchemaMode(SchemaMode::Strict)
        ));
        assert!(matches!(
            alter.operations[3],
            AlterOperation::SetSchemaMode(SchemaMode::Dynamic)
        ));
        assert!(matches!(
            alter.operations[4],
            AlterOperation::SetSchemaMode(SchemaMode::SemiStructured)
        ));
    }

    #[test]
    fn parse_dynamic_pii_masking_create_and_alter_table() {
        use reddb_types::catalog::ColumnMaskingFunction;

        let QueryExpr::CreateTable(create) = crate::parser::parse(
            "CREATE TABLE users (\
                id INT PRIMARY KEY, \
                email TEXT MASKED WITH (FUNCTION = 'email()'), \
                phone TEXT MASKED WITH PHONE, \
                ssn TEXT MASKED WITH (FUNCTION = 'partial(0, \"***-**-\", 4)'), \
                card TEXT MASKED WITH LAST(4), \
                token TEXT MASKED WITH HASH, \
                secret TEXT MASKED WITH DEFAULT, \
                note TEXT MASKED WITH NULL, \
                bio TEXT MASKED WITH REDACT, \
                code TEXT MASKED WITH PARTIAL(2, '***', 2)\
            )",
        )
        .expect("parse create table with masking")
        .query
        else {
            panic!("expected CreateTable");
        };

        assert_eq!(create.columns[0].masking, None);
        assert_eq!(
            create.columns[1].masking,
            Some(ColumnMaskingFunction::Email)
        );
        assert_eq!(
            create.columns[2].masking,
            Some(ColumnMaskingFunction::Phone)
        );
        assert_eq!(
            create.columns[3].masking,
            Some(ColumnMaskingFunction::Partial {
                prefix: 0,
                padding: "***-**-".to_string(),
                suffix: 4,
            })
        );
        assert_eq!(
            create.columns[4].masking,
            Some(ColumnMaskingFunction::Last(4))
        );
        assert_eq!(create.columns[5].masking, Some(ColumnMaskingFunction::Hash));
        assert_eq!(
            create.columns[6].masking,
            Some(ColumnMaskingFunction::Default)
        );
        assert_eq!(
            create.columns[7].masking,
            Some(ColumnMaskingFunction::Nullify)
        );
        assert_eq!(
            create.columns[8].masking,
            Some(ColumnMaskingFunction::Redact)
        );
        assert_eq!(
            create.columns[9].masking,
            Some(ColumnMaskingFunction::Partial {
                prefix: 2,
                padding: "***".to_string(),
                suffix: 2,
            })
        );

        // Duplicate MASKED WITH on the same column fails cleanly.
        assert!(crate::parser::parse(
            "CREATE TABLE bad (email TEXT MASKED WITH EMAIL MASKED WITH HASH)"
        )
        .is_err());

        // ALTER TABLE ADD/SET/DROP MASKED and ADD COLUMN ... MASKED WITH ...
        let QueryExpr::AlterTable(alter) = crate::parser::parse(
            "ALTER TABLE users \
             ALTER COLUMN email ADD MASKED WITH (FUNCTION = 'email()'), \
             ALTER COLUMN phone SET MASKED WITH LAST(4), \
             ALTER COLUMN ssn DROP MASKED, \
             ADD COLUMN backup_email TEXT MASKED WITH EMAIL",
        )
        .expect("parse alter table masking")
        .query
        else {
            panic!("expected AlterTable");
        };
        assert_eq!(alter.operations.len(), 4);
        assert!(matches!(
            &alter.operations[0],
            AlterOperation::SetColumnMasking { column, masking }
                if column == "email" && *masking == ColumnMaskingFunction::Email
        ));
        assert!(matches!(
            &alter.operations[1],
            AlterOperation::SetColumnMasking { column, masking }
                if column == "phone" && *masking == ColumnMaskingFunction::Last(4)
        ));
        assert!(matches!(
            &alter.operations[2],
            AlterOperation::DropColumnMasking { column } if column == "ssn"
        ));
        assert!(matches!(
            &alter.operations[3],
            AlterOperation::AddColumn(col)
                if col.name == "backup_email"
                    && col.masking == Some(ColumnMaskingFunction::Email)
        ));
    }

    #[test]
    fn parse_create_vector_partition_by_forms_and_rejections() {
        use reddb_types::distance::DistanceMetric;

        let parse_vector = |sql: &str| -> CreateVectorQuery {
            match crate::parser::parse(sql).expect(sql).query {
                QueryExpr::CreateVector(q) => q,
                other => panic!("expected CreateVector for {sql}, got {other:?}"),
            }
        };

        // Backward compatible without PARTITION BY.
        let plain = parse_vector("CREATE VECTOR embeddings DIM 4 METRIC cosine");
        assert_eq!(plain.name, "embeddings");
        assert_eq!(plain.dimension, 4);
        assert_eq!(plain.metric, DistanceMetric::Cosine);
        assert!(plain.partition_by.is_empty());

        // Multi-column PARTITION BY (col1, col2).
        let multi = parse_vector(
            "CREATE VECTOR agent_memories DIM 4 METRIC cosine PARTITION BY (org_id, space_id)",
        );
        assert_eq!(multi.name, "agent_memories");
        assert_eq!(multi.dimension, 4);
        assert_eq!(multi.metric, DistanceMetric::Cosine);
        assert_eq!(multi.partition_by, vec!["org_id", "space_id"]);

        // Single-column parenthesized, case-insensitive, without METRIC.
        let single_paren = parse_vector("CREATE VECTOR mem DIM 8 partition by (org_id)");
        assert_eq!(single_paren.metric, DistanceMetric::Cosine);
        assert_eq!(single_paren.partition_by, vec!["org_id"]);

        // Single-column bare identifier.
        let single_bare = parse_vector("CREATE VECTOR mem DIM 8 METRIC l2 PARTITION BY org_id");
        assert_eq!(single_bare.metric, DistanceMetric::L2);
        assert_eq!(single_bare.partition_by, vec!["org_id"]);

        // Reject empty list, trailing comma, missing BY, and duplicate columns (case-insensitive).
        for invalid in [
            "CREATE VECTOR v DIM 4 METRIC cosine PARTITION BY ()",
            "CREATE VECTOR v DIM 4 METRIC cosine PARTITION BY",
            "CREATE VECTOR v DIM 4 METRIC cosine PARTITION (org_id)",
            "CREATE VECTOR v DIM 4 METRIC cosine PARTITION BY (org_id, )",
            "CREATE VECTOR v DIM 4 METRIC cosine PARTITION BY (org_id, org_id)",
            "CREATE VECTOR v DIM 4 METRIC cosine PARTITION BY (org_id, ORG_ID)",
        ] {
            assert!(
                crate::parser::parse(invalid).is_err(),
                "expected parse error for: {invalid}"
            );
        }
    }
}
