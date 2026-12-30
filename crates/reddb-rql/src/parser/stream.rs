//! Parser for durable STREAM DDL and operational commands (ADR 0090).
//!
//! All `STREAM` keywords are matched contextually so existing identifiers named
//! `stream` (columns, tables, `ASK '...' STREAM`) continue to parse unchanged.

use super::error::ParseError;
use super::Parser;
use crate::ast::{
    AlterStreamQuery, CreateStreamQuery, DropStreamQuery, QueryExpr, StreamAppendEntry,
    StreamCleanupPolicy, StreamCommand, StreamOffsetSpec, StreamTrimMode, STREAM_BATCH_ENTRIES_MAX,
    STREAM_PARTITIONS_DEFAULT, STREAM_PARTITIONS_MAX, STREAM_READ_LIMIT_DEFAULT,
    STREAM_READ_LIMIT_MAX,
};
use crate::lexer::Token;
use reddb_types::Value;

impl<'a> Parser<'a> {
    /// Parse `CREATE STREAM [IF NOT EXISTS] name [clauses...]` after `CREATE STREAM`.
    pub fn parse_create_stream_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_not_exists = self.match_if_not_exists()?;
        let name = self.parse_collection_name()?;

        let mut partitions = STREAM_PARTITIONS_DEFAULT;
        let mut retention_ms = None;
        let mut max_events = None;
        let mut max_bytes = None;
        let mut cleanup_policy = StreamCleanupPolicy::Delete;
        let mut dedup_window_ms = None;
        let mut description = None;

        // Accept either bare clauses (`PARTITIONS 4 RETENTION 7 d`) or an
        // optional `WITH (...)` block (or a mix of both).
        loop {
            if self.consume(&Token::With)? {
                if self.consume(&Token::LParen)? {
                    loop {
                        self.parse_create_stream_clause(
                            &mut partitions,
                            &mut retention_ms,
                            &mut max_events,
                            &mut max_bytes,
                            &mut cleanup_policy,
                            &mut dedup_window_ms,
                            &mut description,
                            true,
                        )?;
                        if !self.consume(&Token::Comma)? {
                            break;
                        }
                    }
                    self.expect(Token::RParen)?;
                } else {
                    self.parse_create_stream_clause(
                        &mut partitions,
                        &mut retention_ms,
                        &mut max_events,
                        &mut max_bytes,
                        &mut cleanup_policy,
                        &mut dedup_window_ms,
                        &mut description,
                        false,
                    )?;
                }
                continue;
            }

            let consumed = self.try_parse_create_stream_clause(
                &mut partitions,
                &mut retention_ms,
                &mut max_events,
                &mut max_bytes,
                &mut cleanup_policy,
                &mut dedup_window_ms,
                &mut description,
            )?;
            if !consumed {
                break;
            }
        }

        Ok(QueryExpr::CreateStream(CreateStreamQuery {
            name,
            partitions,
            retention_ms,
            max_events,
            max_bytes,
            cleanup_policy,
            dedup_window_ms,
            description,
            if_not_exists,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn parse_create_stream_clause(
        &mut self,
        partitions: &mut u32,
        retention_ms: &mut Option<u64>,
        max_events: &mut Option<u64>,
        max_bytes: &mut Option<u64>,
        cleanup_policy: &mut StreamCleanupPolicy,
        dedup_window_ms: &mut Option<u64>,
        description: &mut Option<String>,
        allow_eq: bool,
    ) -> Result<(), ParseError> {
        let consumed = self.try_parse_create_stream_clause_inner(
            partitions,
            retention_ms,
            max_events,
            max_bytes,
            cleanup_policy,
            dedup_window_ms,
            description,
            allow_eq,
        )?;
        if !consumed {
            return Err(ParseError::expected(
                vec![
                    "PARTITIONS",
                    "RETENTION",
                    "MAX_EVENTS",
                    "MAX_BYTES",
                    "CLEANUP",
                    "DEDUP_WINDOW",
                    "DESCRIPTION",
                ],
                self.peek(),
                self.position(),
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn try_parse_create_stream_clause(
        &mut self,
        partitions: &mut u32,
        retention_ms: &mut Option<u64>,
        max_events: &mut Option<u64>,
        max_bytes: &mut Option<u64>,
        cleanup_policy: &mut StreamCleanupPolicy,
        dedup_window_ms: &mut Option<u64>,
        description: &mut Option<String>,
    ) -> Result<bool, ParseError> {
        self.try_parse_create_stream_clause_inner(
            partitions,
            retention_ms,
            max_events,
            max_bytes,
            cleanup_policy,
            dedup_window_ms,
            description,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn try_parse_create_stream_clause_inner(
        &mut self,
        partitions: &mut u32,
        retention_ms: &mut Option<u64>,
        max_events: &mut Option<u64>,
        max_bytes: &mut Option<u64>,
        cleanup_policy: &mut StreamCleanupPolicy,
        dedup_window_ms: &mut Option<u64>,
        description: &mut Option<String>,
        allow_eq: bool,
    ) -> Result<bool, ParseError> {
        if self.consume_ident_ci("PARTITIONS")? {
            if allow_eq {
                let _ = self.consume(&Token::Eq)?;
            }
            *partitions = self.parse_stream_partition_count()?;
            Ok(true)
        } else if self.consume(&Token::Retention)? || self.consume_ident_ci("RETENTION")? {
            if allow_eq {
                let _ = self.consume(&Token::Eq)?;
            }
            *retention_ms = Some(self.parse_stream_duration_ms()?);
            Ok(true)
        } else if self.consume_ident_ci("MAX_EVENTS")? || self.consume_ident_ci("MAXEVENTS")? {
            if allow_eq {
                let _ = self.consume(&Token::Eq)?;
            }
            *max_events = Some(self.parse_positive_u64("MAX_EVENTS")?);
            Ok(true)
        } else if self.consume_ident_ci("MAX_BYTES")? || self.consume_ident_ci("MAXBYTES")? {
            if allow_eq {
                let _ = self.consume(&Token::Eq)?;
            }
            *max_bytes = Some(self.parse_stream_byte_size("MAX_BYTES")?);
            Ok(true)
        } else if self.consume_ident_ci("CLEANUP")? || self.consume_ident_ci("CLEANUP_POLICY")? {
            if allow_eq {
                let _ = self.consume(&Token::Eq)?;
            }
            *cleanup_policy = self.parse_stream_cleanup_policy()?;
            Ok(true)
        } else if self.consume_ident_ci("DEDUP_WINDOW")? {
            if allow_eq {
                let _ = self.consume(&Token::Eq)?;
            }
            *dedup_window_ms = Some(self.parse_stream_duration_ms()?);
            Ok(true)
        } else if self.consume_ident_ci("DESCRIPTION")? {
            if allow_eq {
                let _ = self.consume(&Token::Eq)?;
            }
            *description = Some(self.parse_string()?);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Parse `ALTER STREAM name SET ... | UNSET ...` after `ALTER STREAM`.
    pub fn parse_alter_stream_body(&mut self) -> Result<QueryExpr, ParseError> {
        let name = self.parse_collection_name()?;
        let mut alter = AlterStreamQuery {
            name,
            ..Default::default()
        };
        let mut parsed_any = false;

        loop {
            if self.consume(&Token::Set)? || self.consume_ident_ci("SET")? {
                let mut parsed_in_set = false;
                loop {
                    if self.try_parse_alter_stream_set_clause(&mut alter)? {
                        parsed_in_set = true;
                        parsed_any = true;
                        let _ = self.consume(&Token::Comma)?;
                    } else {
                        break;
                    }
                }
                if !parsed_in_set {
                    return Err(ParseError::expected(
                        vec![
                            "PARTITIONS",
                            "RETENTION",
                            "MAX_EVENTS",
                            "MAX_BYTES",
                            "CLEANUP",
                            "DEDUP_WINDOW",
                            "DESCRIPTION",
                        ],
                        self.peek(),
                        self.position(),
                    ));
                }
            } else if self.consume_ident_ci("UNSET")? {
                let mut parsed_in_unset = false;
                loop {
                    if self.try_parse_alter_stream_unset_clause(&mut alter)? {
                        parsed_in_unset = true;
                        parsed_any = true;
                        let _ = self.consume(&Token::Comma)?;
                    } else {
                        break;
                    }
                }
                if !parsed_in_unset {
                    return Err(ParseError::expected(
                        vec!["RETENTION", "MAX_EVENTS", "MAX_BYTES", "DEDUP_WINDOW"],
                        self.peek(),
                        self.position(),
                    ));
                }
            } else {
                break;
            }
        }

        if !parsed_any {
            return Err(ParseError::expected(
                vec!["SET", "UNSET"],
                self.peek(),
                self.position(),
            ));
        }

        Ok(QueryExpr::AlterStream(alter))
    }

    fn try_parse_alter_stream_set_clause(
        &mut self,
        alter: &mut AlterStreamQuery,
    ) -> Result<bool, ParseError> {
        if self.consume_ident_ci("PARTITIONS")? {
            let _ = self.consume(&Token::Eq)?;
            alter.partitions = Some(self.parse_stream_partition_count()?);
            Ok(true)
        } else if self.consume(&Token::Retention)? || self.consume_ident_ci("RETENTION")? {
            let _ = self.consume(&Token::Eq)?;
            alter.retention_ms = Some(Some(self.parse_stream_duration_ms()?));
            Ok(true)
        } else if self.consume_ident_ci("MAX_EVENTS")? || self.consume_ident_ci("MAXEVENTS")? {
            let _ = self.consume(&Token::Eq)?;
            alter.max_events = Some(Some(self.parse_positive_u64("MAX_EVENTS")?));
            Ok(true)
        } else if self.consume_ident_ci("MAX_BYTES")? || self.consume_ident_ci("MAXBYTES")? {
            let _ = self.consume(&Token::Eq)?;
            alter.max_bytes = Some(Some(self.parse_stream_byte_size("MAX_BYTES")?));
            Ok(true)
        } else if self.consume_ident_ci("CLEANUP")? || self.consume_ident_ci("CLEANUP_POLICY")? {
            let _ = self.consume(&Token::Eq)?;
            alter.cleanup_policy = Some(self.parse_stream_cleanup_policy()?);
            Ok(true)
        } else if self.consume_ident_ci("DEDUP_WINDOW")? {
            let _ = self.consume(&Token::Eq)?;
            alter.dedup_window_ms = Some(Some(self.parse_stream_duration_ms()?));
            Ok(true)
        } else if self.consume_ident_ci("DESCRIPTION")? {
            let _ = self.consume(&Token::Eq)?;
            alter.description = Some(self.parse_string()?);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn try_parse_alter_stream_unset_clause(
        &mut self,
        alter: &mut AlterStreamQuery,
    ) -> Result<bool, ParseError> {
        if self.consume(&Token::Retention)? || self.consume_ident_ci("RETENTION")? {
            alter.retention_ms = Some(None);
            Ok(true)
        } else if self.consume_ident_ci("MAX_EVENTS")? || self.consume_ident_ci("MAXEVENTS")? {
            alter.max_events = Some(None);
            Ok(true)
        } else if self.consume_ident_ci("MAX_BYTES")? || self.consume_ident_ci("MAXBYTES")? {
            alter.max_bytes = Some(None);
            Ok(true)
        } else if self.consume_ident_ci("DEDUP_WINDOW")? {
            alter.dedup_window_ms = Some(None);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Parse `DROP STREAM [IF EXISTS] name` after `DROP STREAM`.
    pub fn parse_drop_stream_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::DropStream(DropStreamQuery { name, if_exists }))
    }

    /// Parse `STREAM <subcommand> ...` starting at the leading `STREAM` identifier.
    pub fn parse_stream_command(&mut self) -> Result<QueryExpr, ParseError> {
        if !self.consume_ident_ci("STREAM")? {
            return Err(ParseError::expected(
                vec!["STREAM"],
                self.peek(),
                self.position(),
            ));
        }

        if self.consume_ident_ci("APPEND")? {
            self.parse_stream_append_command()
        } else if self.consume_ident_ci("READ")? {
            self.parse_stream_read_command()
        } else if self.consume(&Token::Commit)? || self.consume_ident_ci("COMMIT")? {
            let _ = self.consume(&Token::Offset)?;
            self.parse_stream_commit_offset_command()
        } else if self.consume_ident_ci("SAVE")? {
            self.expect(Token::Offset)?;
            self.parse_stream_commit_offset_command()
        } else if self.consume_ident_ci("GET")? {
            self.expect(Token::Offset)?;
            self.parse_stream_get_offset_command()
        } else if self.consume_ident_ci("SEEK")? {
            self.parse_stream_seek_command()
        } else if self.consume(&Token::Group)? || self.consume_ident_ci("GROUP")? {
            self.parse_stream_group_command()
        } else if self.consume_ident_ci("TRIM")? {
            self.parse_stream_trim_command()
        } else if self.consume_ident_ci("LEN")? {
            let stream = self.parse_collection_name()?;
            let partition = if self.consume(&Token::Partition)? {
                Some(self.parse_stream_partition_index()?)
            } else {
                None
            };
            Ok(QueryExpr::StreamCommand(StreamCommand::Len {
                stream,
                partition,
            }))
        } else {
            Err(ParseError::expected(
                vec![
                    "APPEND", "READ", "COMMIT", "SAVE", "GET", "SEEK", "GROUP", "TRIM", "LEN",
                ],
                self.peek(),
                self.position(),
            ))
        }
    }

    fn parse_stream_append_command(&mut self) -> Result<QueryExpr, ParseError> {
        if self.consume_ident_ci("BATCH")? {
            return self.parse_stream_append_batch_command();
        }
        let stream = self.parse_collection_name()?;
        let mut partition = None;
        let mut key = None;
        let mut headers = None;
        let mut dedup_key = None;
        let mut timestamp_ms = None;

        self.parse_stream_append_clauses(
            &mut partition,
            &mut key,
            &mut headers,
            &mut dedup_key,
            &mut timestamp_ms,
        )?;

        let payload = self.parse_stream_payload()?;

        self.parse_stream_append_clauses(
            &mut partition,
            &mut key,
            &mut headers,
            &mut dedup_key,
            &mut timestamp_ms,
        )?;

        Ok(QueryExpr::StreamCommand(StreamCommand::Append {
            stream,
            partition,
            key,
            headers,
            dedup_key,
            timestamp_ms,
            payload,
        }))
    }

    fn parse_stream_append_batch_command(&mut self) -> Result<QueryExpr, ParseError> {
        let stream = self.parse_collection_name()?;
        let mut default_partition = None;
        let mut default_key = None;
        let mut default_headers = None;
        let mut default_dedup = None;
        let mut default_timestamp = None;

        self.parse_stream_append_clauses(
            &mut default_partition,
            &mut default_key,
            &mut default_headers,
            &mut default_dedup,
            &mut default_timestamp,
        )?;
        if default_dedup.is_some() {
            return Err(ParseError::new(
                "STREAM APPEND BATCH does not accept a stream-level DEDUP key; attach DEDUP per entry"
                    .to_string(),
                self.position(),
            ));
        }

        self.expect(Token::LParen)?;
        if matches!(self.peek(), Token::RParen) {
            return Err(ParseError::new(
                "STREAM APPEND BATCH requires at least 1 entry".to_string(),
                self.position(),
            ));
        }

        let mut entries = Vec::new();
        loop {
            if entries.len() >= STREAM_BATCH_ENTRIES_MAX {
                return Err(ParseError::new(
                    format!(
                        "STREAM APPEND BATCH supports at most {STREAM_BATCH_ENTRIES_MAX} entries"
                    ),
                    self.position(),
                ));
            }
            let mut entry_partition = default_partition;
            let mut entry_key = default_key.clone();
            let mut entry_headers = default_headers.clone();
            let mut entry_dedup = None;
            let mut entry_timestamp = default_timestamp;

            self.parse_stream_append_clauses(
                &mut entry_partition,
                &mut entry_key,
                &mut entry_headers,
                &mut entry_dedup,
                &mut entry_timestamp,
            )?;
            let payload = self.parse_stream_payload()?;
            self.parse_stream_append_clauses(
                &mut entry_partition,
                &mut entry_key,
                &mut entry_headers,
                &mut entry_dedup,
                &mut entry_timestamp,
            )?;

            entries.push(StreamAppendEntry {
                partition: entry_partition,
                key: entry_key,
                headers: entry_headers,
                dedup_key: entry_dedup,
                timestamp_ms: entry_timestamp,
                payload,
            });
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;

        Ok(QueryExpr::StreamCommand(StreamCommand::AppendBatch {
            stream,
            entries,
        }))
    }

    /// Parse any stream event payload literal:
    /// - `VECTOR(0.1, 0.2, 0.3)` or `VECTOR([0.1, 0.2, 0.3])` -> `Value::Vector`
    /// - `X'deadbeef'` / `BLOB('deadbeef')` / `BYTES('deadbeef')` / `HEX('deadbeef')` -> `Value::Blob`
    /// - JSON objects `{...}`, arrays `[...]`, strings `'...'`, numbers, booleans, `NULL`
    fn parse_stream_payload(&mut self) -> Result<Value, ParseError> {
        let is_vector = matches!(self.peek(), Token::Vector)
            || matches!(self.peek(), Token::Ident(name) if name.eq_ignore_ascii_case("VECTOR"));
        if is_vector {
            self.advance()?;
            self.expect(Token::LParen)?;
            let mut components = Vec::new();
            let bracketed = self.consume(&Token::LBracket)?;
            if !self.check(&Token::RParen) && !self.check(&Token::RBracket) {
                loop {
                    let neg = if self.consume(&Token::Minus)? || self.consume(&Token::Dash)? {
                        true
                    } else {
                        let _ = self.consume(&Token::Plus)?;
                        false
                    };
                    let val = match self.peek().clone() {
                        Token::Float(f) => {
                            self.advance()?;
                            f as f32
                        }
                        Token::Integer(i) => {
                            self.advance()?;
                            i as f32
                        }
                        ref other => {
                            return Err(ParseError::expected(
                                vec!["number"],
                                other,
                                self.position(),
                            ));
                        }
                    };
                    components.push(if neg { -val } else { val });
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
            }
            if bracketed {
                self.expect(Token::RBracket)?;
            }
            self.expect(Token::RParen)?;
            return Ok(Value::Vector(components));
        }

        if let Token::Ident(name) = self.peek().clone() {
            if name.eq_ignore_ascii_case("X") {
                // `X'deadbeef'` hex binary literal (only when immediately followed by a string).
                if matches!(self.peek_next()?, Token::String(_)) {
                    self.advance()?;
                    let hex_str = self.parse_string()?;
                    let bytes = decode_hex_blob(&hex_str, self.position())?;
                    return Ok(Value::Blob(bytes));
                }
            }

            if name.eq_ignore_ascii_case("BLOB")
                || name.eq_ignore_ascii_case("BYTES")
                || name.eq_ignore_ascii_case("HEX")
            {
                self.advance()?;
                self.expect(Token::LParen)?;
                let hex_str = self.parse_string()?;
                self.expect(Token::RParen)?;
                let bytes = decode_hex_blob(&hex_str, self.position())?;
                return Ok(Value::Blob(bytes));
            }
        }
        self.parse_value()
    }

    fn parse_stream_append_clauses(
        &mut self,
        partition: &mut Option<u32>,
        key: &mut Option<String>,
        headers: &mut Option<Value>,
        dedup_key: &mut Option<String>,
        timestamp_ms: &mut Option<u64>,
    ) -> Result<(), ParseError> {
        loop {
            if self.consume(&Token::Partition)? {
                if partition.is_some() {
                    return Err(ParseError::new(
                        "duplicate PARTITION clause".to_string(),
                        self.position(),
                    ));
                }
                *partition = Some(self.parse_stream_partition_index()?);
            } else if self.consume(&Token::Key)? {
                if key.is_some() {
                    return Err(ParseError::new(
                        "duplicate KEY clause".to_string(),
                        self.position(),
                    ));
                }
                *key = Some(self.parse_string()?);
            } else if self.consume_ident_ci("HEADERS")? {
                if headers.is_some() {
                    return Err(ParseError::new(
                        "duplicate HEADERS clause".to_string(),
                        self.position(),
                    ));
                }
                *headers = Some(self.parse_value()?);
            } else if self.consume_ident_ci("DEDUP")? {
                if dedup_key.is_some() {
                    return Err(ParseError::new(
                        "duplicate DEDUP clause".to_string(),
                        self.position(),
                    ));
                }
                *dedup_key = Some(self.parse_string()?);
            } else if self.consume_ident_ci("TIMESTAMP")? {
                if timestamp_ms.is_some() {
                    return Err(ParseError::new(
                        "duplicate TIMESTAMP clause".to_string(),
                        self.position(),
                    ));
                }
                *timestamp_ms = Some(self.parse_non_negative_u64("TIMESTAMP")?);
            } else {
                break;
            }
        }
        Ok(())
    }

    fn parse_stream_read_command(&mut self) -> Result<QueryExpr, ParseError> {
        let stream = self.parse_collection_name()?;
        let mut partition = None;
        let mut from = None;
        let mut group = None;
        let mut consumer = None;
        let mut limit = STREAM_READ_LIMIT_DEFAULT;
        let mut limit_set = false;
        let mut max_bytes = None;
        let mut wait_ms = None;
        let mut auto_commit = false;

        loop {
            if self.consume(&Token::Partition)? {
                if partition.is_some() {
                    return Err(ParseError::new(
                        "duplicate PARTITION clause".to_string(),
                        self.position(),
                    ));
                }
                partition = Some(self.parse_stream_partition_index()?);
            } else if self.consume(&Token::From)? {
                if from.is_some() {
                    return Err(ParseError::new(
                        "duplicate FROM clause".to_string(),
                        self.position(),
                    ));
                }
                from = Some(self.parse_stream_offset_spec()?);
            } else if self.consume(&Token::Group)? {
                if group.is_some() {
                    return Err(ParseError::new(
                        "duplicate GROUP clause".to_string(),
                        self.position(),
                    ));
                }
                group = Some(self.expect_string_or_ident()?);
            } else if self.consume_ident_ci("CONSUMER")? {
                if consumer.is_some() {
                    return Err(ParseError::new(
                        "duplicate CONSUMER clause".to_string(),
                        self.position(),
                    ));
                }
                consumer = Some(self.expect_string_or_ident()?);
            } else if self.consume(&Token::Limit)? || self.consume(&Token::Count)? {
                if limit_set {
                    return Err(ParseError::new(
                        "duplicate LIMIT/COUNT clause".to_string(),
                        self.position(),
                    ));
                }
                let raw = self.parse_positive_u64("LIMIT")?;
                let bounded = usize::try_from(raw)
                    .ok()
                    .filter(|n| *n <= STREAM_READ_LIMIT_MAX)
                    .ok_or_else(|| {
                        ParseError::new(
                            format!(
                                "STREAM READ LIMIT must be between 1 and {STREAM_READ_LIMIT_MAX}"
                            ),
                            self.position(),
                        )
                    })?;
                limit = bounded;
                limit_set = true;
            } else if self.consume_ident_ci("MAX_BYTES")? || self.consume_ident_ci("MAXBYTES")? {
                if max_bytes.is_some() {
                    return Err(ParseError::new(
                        "duplicate MAX_BYTES clause".to_string(),
                        self.position(),
                    ));
                }
                max_bytes = Some(self.parse_stream_byte_size("MAX_BYTES")?);
            } else if self.consume_ident_ci("WAIT")? {
                if wait_ms.is_some() {
                    return Err(ParseError::new(
                        "duplicate WAIT clause".to_string(),
                        self.position(),
                    ));
                }
                wait_ms = Some(self.parse_stream_duration_ms()?);
            } else if self.consume_ident_ci("AUTO_COMMIT")? {
                auto_commit = true;
            } else {
                break;
            }
        }

        if consumer.is_some() && group.is_none() {
            return Err(ParseError::new(
                "STREAM READ CONSUMER requires a GROUP clause".to_string(),
                self.position(),
            ));
        }
        if auto_commit && group.is_none() {
            return Err(ParseError::new(
                "STREAM READ AUTO_COMMIT requires a GROUP clause".to_string(),
                self.position(),
            ));
        }

        Ok(QueryExpr::StreamCommand(StreamCommand::Read {
            stream,
            partition,
            from,
            group,
            consumer,
            limit,
            max_bytes,
            wait_ms,
            auto_commit,
        }))
    }

    fn parse_stream_commit_offset_command(&mut self) -> Result<QueryExpr, ParseError> {
        let stream = self.parse_collection_name()?;
        let _ = self.consume(&Token::Group)?;
        let group = self.expect_string_or_ident()?;
        let mut partition = None;
        if self.consume(&Token::Partition)? {
            partition = Some(self.parse_stream_partition_index()?);
        }
        let _ = self.consume(&Token::Offset)?;
        let offset = self.parse_non_negative_u64("OFFSET")?;
        if partition.is_none() && self.consume(&Token::Partition)? {
            partition = Some(self.parse_stream_partition_index()?);
        }
        Ok(QueryExpr::StreamCommand(StreamCommand::CommitOffset {
            stream,
            group,
            partition,
            offset,
        }))
    }

    fn parse_stream_get_offset_command(&mut self) -> Result<QueryExpr, ParseError> {
        let stream = self.parse_collection_name()?;
        let _ = self.consume(&Token::Group)?;
        let group = self.expect_string_or_ident()?;
        let partition = if self.consume(&Token::Partition)? {
            Some(self.parse_stream_partition_index()?)
        } else {
            None
        };
        Ok(QueryExpr::StreamCommand(StreamCommand::GetOffset {
            stream,
            group,
            partition,
        }))
    }

    fn parse_stream_seek_command(&mut self) -> Result<QueryExpr, ParseError> {
        let stream = self.parse_collection_name()?;
        let _ = self.consume(&Token::Group)?;
        let group = self.expect_string_or_ident()?;
        let partition = if self.consume(&Token::Partition)? {
            Some(self.parse_stream_partition_index()?)
        } else {
            None
        };
        self.expect(Token::To)?;
        let target = self.parse_stream_offset_spec()?;
        Ok(QueryExpr::StreamCommand(StreamCommand::Seek {
            stream,
            group,
            partition,
            target,
        }))
    }

    fn parse_stream_group_command(&mut self) -> Result<QueryExpr, ParseError> {
        if self.consume(&Token::Create)? {
            let stream = self.parse_collection_name()?;
            let group = self.expect_string_or_ident()?;
            let from = if self.consume(&Token::From)? {
                self.parse_stream_offset_spec()?
            } else {
                StreamOffsetSpec::Earliest
            };
            Ok(QueryExpr::StreamCommand(StreamCommand::GroupCreate {
                stream,
                group,
                from,
            }))
        } else if self.consume(&Token::Drop)? {
            let stream = self.parse_collection_name()?;
            let group = self.expect_string_or_ident()?;
            Ok(QueryExpr::StreamCommand(StreamCommand::GroupDrop {
                stream,
                group,
            }))
        } else {
            Err(ParseError::expected(
                vec!["CREATE", "DROP"],
                self.peek(),
                self.position(),
            ))
        }
    }

    fn parse_stream_trim_command(&mut self) -> Result<QueryExpr, ParseError> {
        let stream = self.parse_collection_name()?;
        let partition = if self.consume(&Token::Partition)? {
            Some(self.parse_stream_partition_index()?)
        } else {
            None
        };
        let mode = if self.consume_ident_ci("MIN_OFFSET")? || self.consume_ident_ci("MINOFFSET")? {
            StreamTrimMode::MinOffset(self.parse_non_negative_u64("MIN_OFFSET")?)
        } else if self.consume_ident_ci("MAX_EVENTS")? || self.consume_ident_ci("MAXEVENTS")? {
            StreamTrimMode::MaxEvents(self.parse_non_negative_u64("MAX_EVENTS")?)
        } else if self.consume_ident_ci("MAX_BYTES")? || self.consume_ident_ci("MAXBYTES")? {
            StreamTrimMode::MaxBytes(self.parse_stream_byte_size("MAX_BYTES")?)
        } else if self.consume_ident_ci("COMPACT")? {
            StreamTrimMode::Compact
        } else {
            return Err(ParseError::expected(
                vec!["MIN_OFFSET", "MAX_EVENTS", "MAX_BYTES", "COMPACT"],
                self.peek(),
                self.position(),
            ));
        };
        Ok(QueryExpr::StreamCommand(StreamCommand::Trim {
            stream,
            partition,
            mode,
        }))
    }

    fn parse_stream_offset_spec(&mut self) -> Result<StreamOffsetSpec, ParseError> {
        if self.consume_ident_ci("EARLIEST")? || self.consume_ident_ci("BEGINNING")? {
            Ok(StreamOffsetSpec::Earliest)
        } else if self.consume_ident_ci("LATEST")? || self.consume_ident_ci("END")? {
            Ok(StreamOffsetSpec::Latest)
        } else if self.consume_ident_ci("TIMESTAMP")? {
            Ok(StreamOffsetSpec::TimestampMs(
                self.parse_non_negative_u64("TIMESTAMP")?,
            ))
        } else {
            let _ = self.consume(&Token::Offset)?;
            Ok(StreamOffsetSpec::Offset(
                self.parse_non_negative_u64("OFFSET")?,
            ))
        }
    }

    fn parse_stream_partition_count(&mut self) -> Result<u32, ParseError> {
        let raw = self.parse_integer()?;
        let count = u32::try_from(raw)
            .ok()
            .filter(|n| (1..=STREAM_PARTITIONS_MAX).contains(n))
            .ok_or_else(|| {
                ParseError::new(
                    format!("PARTITIONS must be an integer between 1 and {STREAM_PARTITIONS_MAX}"),
                    self.position(),
                )
            })?;
        Ok(count)
    }

    fn parse_stream_partition_index(&mut self) -> Result<u32, ParseError> {
        let raw = self.parse_integer()?;
        let index = u32::try_from(raw)
            .ok()
            .filter(|n| *n < STREAM_PARTITIONS_MAX)
            .ok_or_else(|| {
                ParseError::new(
                    format!(
                        "PARTITION index must be between 0 and {}",
                        STREAM_PARTITIONS_MAX - 1
                    ),
                    self.position(),
                )
            })?;
        Ok(index)
    }

    fn parse_non_negative_u64(&mut self, label: &str) -> Result<u64, ParseError> {
        let raw = self.parse_integer()?;
        u64::try_from(raw).map_err(|_| {
            ParseError::new(
                format!("{label} must be a non-negative integer"),
                self.position(),
            )
        })
    }

    fn parse_positive_u64(&mut self, label: &str) -> Result<u64, ParseError> {
        let raw = self.parse_integer()?;
        u64::try_from(raw).ok().filter(|n| *n > 0).ok_or_else(|| {
            ParseError::new(
                format!("{label} must be a positive integer"),
                self.position(),
            )
        })
    }

    fn parse_stream_cleanup_policy(&mut self) -> Result<StreamCleanupPolicy, ParseError> {
        let raw = match self.peek().clone() {
            Token::Delete => {
                self.advance()?;
                "delete".to_string()
            }
            Token::String(s) => {
                self.advance()?;
                s
            }
            Token::Ident(s) => {
                self.advance()?;
                s
            }
            _ => {
                return Err(ParseError::expected(
                    vec!["DELETE", "COMPACT", "COMPACT_DELETE"],
                    self.peek(),
                    self.position(),
                ));
            }
        };
        StreamCleanupPolicy::from_str(&raw).ok_or_else(|| {
            ParseError::new(
                format!(
                    "unsupported stream cleanup policy {:?}; expected DELETE, COMPACT, or COMPACT_DELETE",
                    raw
                ),
                self.position(),
            )
        })
    }

    fn parse_stream_duration_ms(&mut self) -> Result<u64, ParseError> {
        if let Token::String(raw) = self.peek().clone() {
            self.advance()?;
            return parse_duration_string_ms(&raw).ok_or_else(|| {
                ParseError::new(
                    format!(
                        "invalid stream duration {:?}; expected e.g. '500ms', '5s', '30m', '24h', '7d'",
                        raw
                    ),
                    self.position(),
                )
            });
        }
        let value = self.parse_float()?;
        if !value.is_finite() || value < 0.0 {
            return Err(ParseError::new(
                "duration must be a non-negative finite number".to_string(),
                self.position(),
            ));
        }
        let unit = self.parse_stream_duration_unit()?;
        let ms = value * unit;
        if !ms.is_finite() || ms > u64::MAX as f64 {
            return Err(ParseError::new(
                "duration overflows 64-bit milliseconds".to_string(),
                self.position(),
            ));
        }
        Ok(ms as u64)
    }

    fn parse_stream_duration_unit(&mut self) -> Result<f64, ParseError> {
        match self.peek().clone() {
            Token::Min => {
                self.advance()?;
                Ok(60_000.0)
            }
            Token::Ident(ref unit) => {
                let mult = match unit.to_ascii_lowercase().as_str() {
                    "ms" | "millis" | "millisecond" | "milliseconds" => 1.0,
                    "s" | "sec" | "secs" | "second" | "seconds" => 1_000.0,
                    "m" | "min" | "mins" | "minute" | "minutes" => 60_000.0,
                    "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000.0,
                    "d" | "day" | "days" => 86_400_000.0,
                    other => {
                        return Err(ParseError::new(
                            format!(
                                "unknown duration unit {:?}; expected ms, s, m, h, or d",
                                other
                            ),
                            self.position(),
                        ));
                    }
                };
                self.advance()?;
                Ok(mult)
            }
            _ => Err(ParseError::expected(
                vec!["ms", "s", "m", "h", "d"],
                self.peek(),
                self.position(),
            )),
        }
    }

    fn parse_stream_byte_size(&mut self, label: &str) -> Result<u64, ParseError> {
        if let Token::String(raw) = self.peek().clone() {
            self.advance()?;
            return parse_byte_size_string(&raw).ok_or_else(|| {
                ParseError::new(
                    format!(
                        "invalid byte size {:?} for {label}; expected e.g. '64KB', '10MB', '1GB'",
                        raw
                    ),
                    self.position(),
                )
            });
        }
        let amount = self.parse_positive_u64(label)?;
        let mult: u64 = match self.peek() {
            Token::Ident(unit) => match unit.to_ascii_uppercase().as_str() {
                "B" | "BYTE" | "BYTES" => {
                    self.advance()?;
                    1
                }
                "KB" | "KIB" => {
                    self.advance()?;
                    1024
                }
                "MB" | "MIB" => {
                    self.advance()?;
                    1024 * 1024
                }
                "GB" | "GIB" => {
                    self.advance()?;
                    1024 * 1024 * 1024
                }
                "TB" | "TIB" => {
                    self.advance()?;
                    1024 * 1024 * 1024 * 1024
                }
                _ => 1,
            },
            _ => 1,
        };
        amount.checked_mul(mult).ok_or_else(|| {
            ParseError::new(format!("{label} byte size overflows u64"), self.position())
        })
    }
}

fn parse_duration_string_ms(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(trimmed.len());
    let (num_part, unit_part) = trimmed.split_at(split);
    let value: f64 = num_part.trim().parse().ok()?;
    if !value.is_finite() || value < 0.0 {
        return None;
    }
    let mult = match unit_part.trim().to_ascii_lowercase().as_str() {
        "ms" | "millis" | "millisecond" | "milliseconds" => 1.0,
        "s" | "sec" | "secs" | "second" | "seconds" => 1_000.0,
        "m" | "min" | "mins" | "minute" | "minutes" => 60_000.0,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000.0,
        "d" | "day" | "days" => 86_400_000.0,
        _ => return None,
    };
    let ms = value * mult;
    if !ms.is_finite() || ms > u64::MAX as f64 {
        return None;
    }
    Some(ms as u64)
}

fn parse_byte_size_string(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (num_part, unit_part) = trimmed.split_at(split);
    let amount: u64 = num_part.trim().parse().ok()?;
    if amount == 0 {
        return None;
    }
    let mult: u64 = match unit_part.trim().to_ascii_uppercase().as_str() {
        "" | "B" | "BYTE" | "BYTES" => 1,
        "KB" | "KIB" => 1024,
        "MB" | "MIB" => 1024 * 1024,
        "GB" | "GIB" => 1024 * 1024 * 1024,
        "TB" | "TIB" => 1024 * 1024 * 1024 * 1024,
        _ => return None,
    };
    amount.checked_mul(mult)
}

fn decode_hex_blob(input: &str, pos: crate::lexer::Position) -> Result<Vec<u8>, ParseError> {
    let trimmed = input
        .strip_prefix("0x")
        .or_else(|| input.strip_prefix("0X"))
        .or_else(|| input.strip_prefix("\\x"))
        .unwrap_or(input);
    if !trimmed.len().is_multiple_of(2) {
        return Err(ParseError::new(
            format!(
                "binary hex literal must have an even number of hex digits, got {}",
                trimmed.len()
            ),
            pos,
        ));
    }
    let mut out = Vec::with_capacity(trimmed.len() / 2);
    let raw = trimmed.as_bytes();
    let mut i = 0;
    while i < raw.len() {
        let pair = &trimmed[i..i + 2];
        let byte = u8::from_str_radix(pair, 16).map_err(|_| {
            ParseError::new(
                format!("invalid hex byte '{pair}' in binary stream payload"),
                pos,
            )
        })?;
        out.push(byte);
        i += 2;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use crate::ast::{
        QueryExpr, StreamCleanupPolicy, StreamCommand, StreamOffsetSpec, StreamTrimMode,
    };
    use crate::parser::parse;
    use reddb_types::Value;

    #[test]
    fn parses_create_alter_drop_and_show_stream() {
        let q = parse(
            "CREATE STREAM IF NOT EXISTS order_events PARTITIONS 8 RETENTION 7 d \
             MAX_EVENTS 100000 MAX_BYTES 2 GB CLEANUP COMPACT_DELETE \
             DEDUP_WINDOW 5 m DESCRIPTION 'billing stream'",
        )
        .expect("parse create stream")
        .query;
        let QueryExpr::CreateStream(cs) = q else {
            panic!("expected CreateStream, got {q:?}");
        };
        assert!(cs.if_not_exists);
        assert_eq!(cs.name, "order_events");
        assert_eq!(cs.partitions, 8);
        assert_eq!(cs.retention_ms, Some(7 * 86_400_000));
        assert_eq!(cs.max_events, Some(100_000));
        assert_eq!(cs.max_bytes, Some(2 * 1024 * 1024 * 1024));
        assert_eq!(cs.cleanup_policy, StreamCleanupPolicy::CompactDelete);
        assert_eq!(cs.dedup_window_ms, Some(5 * 60_000));
        assert_eq!(cs.description.as_deref(), Some("billing stream"));

        let alt =
            parse("ALTER STREAM order_events SET PARTITIONS 16, CLEANUP COMPACT UNSET MAX_EVENTS")
                .expect("parse alter stream")
                .query;
        let QueryExpr::AlterStream(a) = alt else {
            panic!("expected AlterStream, got {alt:?}");
        };
        assert_eq!(a.name, "order_events");
        assert_eq!(a.partitions, Some(16));
        assert_eq!(a.cleanup_policy, Some(StreamCleanupPolicy::Compact));
        assert_eq!(a.max_events, Some(None));

        let drop = parse("DROP STREAM IF EXISTS order_events")
            .expect("parse drop stream")
            .query;
        assert!(matches!(
            drop,
            QueryExpr::DropStream(d) if d.name == "order_events" && d.if_exists
        ));

        let show = parse("SHOW STREAMS").expect("parse show streams").query;
        assert!(matches!(show, QueryExpr::Table(t) if t.table == "red.streams"));
    }

    #[test]
    fn parses_stream_append_read_commit_seek_group_trim_len() {
        let append = parse(
            "STREAM APPEND order_events KEY 'ord-42' HEADERS '{\"trace\":\"t1\"}' \
             DEDUP 'req-9' TIMESTAMP 1700000000000 '{\"status\":\"paid\"}'",
        )
        .expect("parse append")
        .query;
        let QueryExpr::StreamCommand(StreamCommand::Append {
            stream,
            key,
            dedup_key,
            timestamp_ms,
            payload,
            ..
        }) = append
        else {
            panic!("expected Append");
        };
        assert_eq!(stream, "order_events");
        assert_eq!(key.as_deref(), Some("ord-42"));
        assert_eq!(dedup_key.as_deref(), Some("req-9"));
        assert_eq!(timestamp_ms, Some(1_700_000_000_000));
        assert_eq!(payload, Value::text("{\"status\":\"paid\"}"));

        let batch =
            parse("STREAM APPEND BATCH order_events (KEY 'k1' 'p1', KEY 'k2' DEDUP 'd2' 'p2')")
                .expect("parse append batch")
                .query;
        let QueryExpr::StreamCommand(StreamCommand::AppendBatch { stream, entries }) = batch else {
            panic!("expected AppendBatch");
        };
        assert_eq!(stream, "order_events");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].key.as_deref(), Some("k1"));
        assert_eq!(entries[1].dedup_key.as_deref(), Some("d2"));

        let read = parse(
            "STREAM READ order_events GROUP billing CONSUMER worker_1 \
             PARTITION 2 FROM 10 LIMIT 50 MAX_BYTES 1 MB WAIT 5 s AUTO_COMMIT",
        )
        .expect("parse read")
        .query;
        let QueryExpr::StreamCommand(StreamCommand::Read {
            stream,
            partition,
            from,
            group,
            consumer,
            limit,
            max_bytes,
            wait_ms,
            auto_commit,
        }) = read
        else {
            panic!("expected Read");
        };
        assert_eq!(stream, "order_events");
        assert_eq!(partition, Some(2));
        assert_eq!(from, Some(StreamOffsetSpec::Offset(10)));
        assert_eq!(group.as_deref(), Some("billing"));
        assert_eq!(consumer.as_deref(), Some("worker_1"));
        assert_eq!(limit, 50);
        assert_eq!(max_bytes, Some(1024 * 1024));
        assert_eq!(wait_ms, Some(5_000));
        assert!(auto_commit);

        let commit = parse("STREAM COMMIT OFFSET order_events GROUP billing PARTITION 2 OFFSET 42")
            .expect("parse commit")
            .query;
        assert!(matches!(
            commit,
            QueryExpr::StreamCommand(StreamCommand::CommitOffset {
                stream,
                group,
                partition: Some(2),
                offset: 42,
            }) if stream == "order_events" && group == "billing"
        ));

        let save = parse("STREAM SAVE OFFSET order_events billing 42")
            .expect("parse save alias")
            .query;
        assert!(matches!(
            save,
            QueryExpr::StreamCommand(StreamCommand::CommitOffset {
                stream,
                group,
                partition: None,
                offset: 42,
            }) if stream == "order_events" && group == "billing"
        ));

        let get = parse("STREAM GET OFFSET order_events GROUP billing PARTITION 2")
            .expect("parse get offset")
            .query;
        assert!(matches!(
            get,
            QueryExpr::StreamCommand(StreamCommand::GetOffset {
                stream,
                group,
                partition: Some(2),
            }) if stream == "order_events" && group == "billing"
        ));

        let seek = parse("STREAM SEEK order_events GROUP billing TO TIMESTAMP 1700000000000")
            .expect("parse seek")
            .query;
        assert!(matches!(
            seek,
            QueryExpr::StreamCommand(StreamCommand::Seek {
                target: StreamOffsetSpec::TimestampMs(1_700_000_000_000),
                ..
            })
        ));

        let grp = parse("STREAM GROUP CREATE order_events analytics FROM LATEST")
            .expect("parse group create")
            .query;
        assert!(matches!(
            grp,
            QueryExpr::StreamCommand(StreamCommand::GroupCreate {
                from: StreamOffsetSpec::Latest,
                ..
            })
        ));

        let trim = parse("STREAM TRIM order_events PARTITION 0 COMPACT")
            .expect("parse trim compact")
            .query;
        assert!(matches!(
            trim,
            QueryExpr::StreamCommand(StreamCommand::Trim {
                partition: Some(0),
                mode: StreamTrimMode::Compact,
                ..
            })
        ));

        let len = parse("STREAM LEN order_events").expect("parse len").query;
        assert!(matches!(
            len,
            QueryExpr::StreamCommand(StreamCommand::Len {
                stream,
                partition: None,
            }) if stream == "order_events"
        ));
    }

    #[test]
    fn rejects_invalid_stream_bounds_and_clauses() {
        assert!(parse("CREATE STREAM s PARTITIONS 0").is_err());
        assert!(parse("CREATE STREAM s PARTITIONS 2000").is_err());
        assert!(parse("CREATE STREAM s CLEANUP bogus").is_err());
        assert!(parse("STREAM READ s CONSUMER c1").is_err());
        assert!(parse("STREAM READ s AUTO_COMMIT").is_err());
        assert!(parse("STREAM APPEND BATCH s ()").is_err());
        // Contextual keyword safety: plain identifier `stream` still works in SQL.
        assert!(parse("SELECT stream FROM logs WHERE stream = 'a'").is_ok());
    }

    #[test]
    fn parses_universal_stream_payload_types() {
        let vec_q = parse("STREAM APPEND emb_stream KEY 'doc-1' VECTOR(0.1, -0.5, 2)")
            .expect("parse vector payload")
            .query;
        assert!(matches!(
            vec_q,
            QueryExpr::StreamCommand(StreamCommand::Append {
                payload: Value::Vector(ref v),
                ..
            }) if v.len() == 3 && (v[0] - 0.1).abs() < 1e-6 && (v[1] + 0.5).abs() < 1e-6 && (v[2] - 2.0).abs() < 1e-6
        ));

        let vec_bracket = parse("STREAM APPEND emb_stream VECTOR([1.0, 2.5])")
            .expect("parse bracketed vector payload")
            .query;
        assert!(matches!(
            vec_bracket,
            QueryExpr::StreamCommand(StreamCommand::Append {
                payload: Value::Vector(ref v),
                ..
            }) if v.len() == 2
        ));

        let hex_q = parse("STREAM APPEND bin_stream X'DEADBEEF'")
            .expect("parse X hex blob")
            .query;
        assert!(matches!(
            hex_q,
            QueryExpr::StreamCommand(StreamCommand::Append {
                payload: Value::Blob(ref b),
                ..
            }) if b == &[0xDE, 0xAD, 0xBE, 0xEF]
        ));

        let blob_q = parse("STREAM APPEND bin_stream BLOB('0x010203')")
            .expect("parse BLOB()")
            .query;
        assert!(matches!(
            blob_q,
            QueryExpr::StreamCommand(StreamCommand::Append {
                payload: Value::Blob(ref b),
                ..
            }) if b == &[1, 2, 3]
        ));

        let json_q = parse("STREAM APPEND row_stream {order_id: 7, active: true}")
            .expect("parse JSON object payload")
            .query;
        assert!(matches!(
            json_q,
            QueryExpr::StreamCommand(StreamCommand::Append {
                payload: Value::Json(_),
                ..
            })
        ));
    }
}
