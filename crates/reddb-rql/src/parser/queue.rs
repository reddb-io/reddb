//! Parser for QUEUE commands and CREATE/DROP QUEUE

use super::error::ParseError;
use super::Parser;
use crate::ast::{
    AlterQueueQuery, CreateQueueQuery, DropQueueQuery, QueryExpr, QueueAvailability, QueueCommand,
    QueueGroupSeekTarget, QueueLeaseDurability, QueueMode, QueueSide,
    DEFAULT_QUEUE_IN_FLIGHT_CAP_PER_GROUP, DEFAULT_QUEUE_LOCK_DEADLINE_MS,
    DEFAULT_QUEUE_MAX_ATTEMPTS,
};
use crate::lexer::Token;

impl<'a> Parser<'a> {
    /// Parse CREATE QUEUE body (after CREATE QUEUE consumed)
    pub fn parse_create_queue_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_not_exists = self.match_if_not_exists()?;
        let name = self.parse_collection_name()?;

        let mut mode = QueueMode::Work;
        let mut priority = false;
        let mut max_size = None;
        let mut ttl_ms = None;
        let mut dlq = None;
        let mut max_attempts = DEFAULT_QUEUE_MAX_ATTEMPTS;
        let mut lock_deadline_ms = DEFAULT_QUEUE_LOCK_DEADLINE_MS;
        let mut in_flight_cap_per_group = DEFAULT_QUEUE_IN_FLIGHT_CAP_PER_GROUP;
        let mut retry_delay_ms: Option<u64> = None;
        let mut dedup_window_ms: Option<u64> = None;
        let mut lease_durability = QueueLeaseDurability::Durable;

        // Parse optional clauses in any order
        loop {
            if let Some(parsed_mode) = self.consume_queue_mode()? {
                mode = parsed_mode;
            } else if self.consume(&Token::Priority)? {
                priority = true;
            } else if self.consume_ident_ci("MAX_SIZE")? || self.consume_ident_ci("MAXSIZE")? {
                max_size = Some(self.parse_positive_integer("MAX_SIZE")? as usize);
            } else if self.consume_ident_ci("MAX_ATTEMPTS")?
                || self.consume_ident_ci("MAXATTEMPTS")?
            {
                max_attempts = self.parse_integer()?.max(1) as u32;
            } else if self.consume_ident_ci("LOCK_DEADLINE_MS")? {
                lock_deadline_ms = self.parse_integer()?.max(1) as u64;
            } else if self.consume_ident_ci("IN_FLIGHT_CAP_PER_GROUP")? {
                in_flight_cap_per_group = self.parse_integer()?.max(1) as u32;
            } else if self.consume_ident_ci("RETRY_DELAY")? {
                let value = self.parse_float()?;
                let unit = self.parse_queue_duration_unit()?;
                retry_delay_ms = Some((value * unit).max(0.0) as u64);
            } else if self.consume_ident_ci("DEDUP_WINDOW")? {
                let value = self.parse_float()?;
                let unit = self.parse_queue_duration_unit()?;
                dedup_window_ms = Some((value * unit).max(0.0) as u64);
            } else if self.consume_ident_ci("LEASE_DURABILITY")? {
                lease_durability = self.parse_queue_lease_durability()?;
            } else if self.consume(&Token::With)? {
                if self.consume_ident_ci("EVENTS")? {
                    return Err(ParseError::new(
                        "queues cannot have event subscriptions".to_string(),
                        self.position(),
                    ));
                } else if self.consume_ident_ci("TTL")? {
                    let value = self.parse_float()?;
                    let unit = self.parse_queue_duration_unit()?;
                    ttl_ms = Some((value * unit) as u64);
                } else if self.consume_ident_ci("DLQ")? {
                    dlq = Some(self.parse_collection_name()?);
                }
            } else {
                break;
            }
        }

        Ok(QueryExpr::CreateQueue(CreateQueueQuery {
            name,
            mode,
            priority,
            max_size,
            ttl_ms,
            dlq,
            max_attempts,
            lock_deadline_ms,
            in_flight_cap_per_group,
            if_not_exists,
            retry_delay_ms,
            dedup_window_ms,
            lease_durability,
        }))
    }

    /// Parse ALTER QUEUE body (after ALTER QUEUE consumed)
    ///
    /// Syntax: `ALTER QUEUE <name> SET <clause>` where `<clause>` is one of
    ///   `MODE <WORK|STANDARD|FIFO|FANOUT>`
    ///   `MAX_ATTEMPTS <int>`
    ///   `LOCK_DEADLINE_MS <int>`
    ///   `IN_FLIGHT_CAP_PER_GROUP <int>`
    ///   `DLQ <ident>`
    pub fn parse_alter_queue_body(&mut self) -> Result<QueryExpr, ParseError> {
        let name = self.parse_collection_name()?;
        if !self.consume(&Token::Set)? && !self.consume_ident_ci("SET")? {
            return Err(ParseError::expected(
                vec!["SET"],
                self.peek(),
                self.position(),
            ));
        }

        let mut alter = AlterQueueQuery {
            name,
            ..Default::default()
        };

        if self.consume(&Token::Mode)? || self.consume_ident_ci("MODE")? {
            alter.mode = Some(self.parse_queue_mode()?);
        } else if self.consume_ident_ci("MAX_ATTEMPTS")? || self.consume_ident_ci("MAXATTEMPTS")? {
            alter.max_attempts = Some(self.parse_integer()?.max(1) as u32);
        } else if self.consume_ident_ci("LOCK_DEADLINE_MS")? {
            alter.lock_deadline_ms = Some(self.parse_integer()?.max(1) as u64);
        } else if self.consume_ident_ci("IN_FLIGHT_CAP_PER_GROUP")? {
            alter.in_flight_cap_per_group = Some(self.parse_integer()?.max(1) as u32);
        } else if self.consume_ident_ci("DLQ")? {
            alter.dlq = Some(self.parse_collection_name()?);
        } else if self.consume_ident_ci("RETRY_DELAY")? {
            let value = self.parse_float()?;
            let unit = self.parse_queue_duration_unit()?;
            alter.retry_delay_ms = Some((value * unit).max(0.0) as u64);
        } else if self.consume_ident_ci("DEDUP_WINDOW")? {
            let value = self.parse_float()?;
            let unit = self.parse_queue_duration_unit()?;
            alter.dedup_window_ms = Some((value * unit).max(0.0) as u64);
        } else if self.consume_ident_ci("LEASE_DURABILITY")? {
            alter.lease_durability = Some(self.parse_queue_lease_durability()?);
        } else {
            return Err(ParseError::expected(
                vec![
                    "MODE",
                    "MAX_ATTEMPTS",
                    "LOCK_DEADLINE_MS",
                    "IN_FLIGHT_CAP_PER_GROUP",
                    "DLQ",
                    "RETRY_DELAY",
                    "DEDUP_WINDOW",
                    "LEASE_DURABILITY",
                ],
                self.peek(),
                self.position(),
            ));
        }

        Ok(QueryExpr::AlterQueue(alter))
    }

    fn parse_u64_seek_value(&mut self, label: &str) -> Result<u64, ParseError> {
        match self.peek().clone() {
            Token::Integer(n) => {
                self.advance()?;
                if n < 0 {
                    return Err(ParseError::new(
                        format!("QUEUE GROUP SEEK {label} must be non-negative"),
                        self.position(),
                    ));
                }
                Ok(n as u64)
            }
            Token::String(s) => {
                self.advance()?;
                s.trim().parse::<u64>().map_err(|_| {
                    ParseError::new(
                        format!("QUEUE GROUP SEEK {label} must be a non-negative 64-bit integer"),
                        self.position(),
                    )
                })
            }
            other => Err(ParseError::expected(
                vec!["non-negative integer or quoted u64"],
                &other,
                self.position(),
            )),
        }
    }

    fn parse_queue_lease_durability(&mut self) -> Result<QueueLeaseDurability, ParseError> {
        if self.consume_ident_ci("VOLATILE")? {
            Ok(QueueLeaseDurability::Volatile)
        } else if self.consume_ident_ci("DURABLE")? {
            Ok(QueueLeaseDurability::Durable)
        } else {
            Err(ParseError::expected(
                vec!["DURABLE", "VOLATILE"],
                self.peek(),
                self.position(),
            ))
        }
    }

    /// Parse DROP QUEUE body (after DROP QUEUE consumed)
    pub fn parse_drop_queue_body(&mut self) -> Result<QueryExpr, ParseError> {
        let if_exists = self.match_if_exists()?;
        let name = self.parse_drop_collection_name()?;
        Ok(QueryExpr::DropQueue(DropQueueQuery { name, if_exists }))
    }

    /// Parse QUEUE subcommand (after QUEUE token consumed)
    pub fn parse_queue_command(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Queue)?;

        match self.peek().clone() {
            Token::Push => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                if self.consume_ident_ci("BATCH")? {
                    return self.parse_push_batch_command(queue, QueueSide::Right, true);
                }
                let value = self.parse_value()?;
                let (priority, key, available, dedup_key) = self.parse_push_tail_clauses()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Push {
                    queue,
                    value,
                    side: QueueSide::Right,
                    priority,
                    key,
                    available,
                    dedup_key,
                }))
            }
            Token::Pop => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                let count = if self.consume(&Token::Count)? {
                    self.parse_integer()? as usize
                } else {
                    1
                };
                self.reject_wait_clause("POP")?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Pop {
                    queue,
                    side: QueueSide::Left,
                    count,
                }))
            }
            Token::Peek => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                // Accept either `PEEK <q> COUNT <n>` or a bare `PEEK <q> <n>`.
                // `consume` has a side effect (advances past COUNT), so the
                // short-circuit order matters: only peek for a bare integer
                // when the COUNT keyword was absent.
                let count =
                    if self.consume(&Token::Count)? || matches!(self.peek(), Token::Integer(_)) {
                        self.parse_integer()? as usize
                    } else {
                        1
                    };
                self.reject_wait_clause("PEEK")?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Peek { queue, count }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("LEN") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Len { queue }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("MOVE") => {
                self.advance()?;
                self.expect(Token::From)?;
                let source = self.parse_collection_name()?;
                self.expect(Token::To)?;
                let destination = self.parse_collection_name()?;
                let filter = if self.consume(&Token::Where)? {
                    Some(self.parse_filter()?)
                } else {
                    None
                };
                let limit = if self.consume(&Token::Limit)? {
                    self.parse_positive_integer("LIMIT")? as usize
                } else if filter.is_some() {
                    return Err(ParseError::expected(
                        vec!["LIMIT"],
                        self.peek(),
                        self.position(),
                    ));
                } else {
                    1
                };
                Ok(QueryExpr::QueueCommand(QueueCommand::Move {
                    source,
                    destination,
                    filter,
                    limit,
                }))
            }
            Token::Purge => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Purge { queue }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("LPOP") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Pop {
                    queue,
                    side: QueueSide::Left,
                    count: 1,
                }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("RPOP") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Pop {
                    queue,
                    side: QueueSide::Right,
                    count: 1,
                }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("LPUSH") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                if self.consume_ident_ci("BATCH")? {
                    return self.parse_push_batch_command(queue, QueueSide::Left, false);
                }
                let value = self.parse_value()?;
                let (_priority, key, available, dedup_key) = self.parse_push_tail_clauses()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Push {
                    queue,
                    value,
                    side: QueueSide::Left,
                    priority: None,
                    key,
                    available,
                    dedup_key,
                }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("RPUSH") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                if self.consume_ident_ci("BATCH")? {
                    return self.parse_push_batch_command(queue, QueueSide::Right, true);
                }
                let value = self.parse_value()?;
                let (priority, key, available, dedup_key) = self.parse_push_tail_clauses()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Push {
                    queue,
                    value,
                    side: QueueSide::Right,
                    priority,
                    key,
                    available,
                    dedup_key,
                }))
            }
            Token::Group => {
                self.advance()?;
                if self.consume(&Token::Create)? {
                    let queue = self.parse_collection_name()?;
                    let group = self.expect_ident()?;
                    Ok(QueryExpr::QueueCommand(QueueCommand::GroupCreate {
                        queue,
                        group,
                    }))
                } else if self.consume_ident_ci("SEEK")? {
                    let queue = self.parse_collection_name()?;
                    let group = self.expect_ident()?;
                    let _ = self.consume(&Token::To)?;
                    let target = if self.consume_ident_ci("EARLIEST")?
                        || self.consume_ident_ci("BEGINNING")?
                    {
                        QueueGroupSeekTarget::Earliest
                    } else if self.consume_ident_ci("LATEST")? || self.consume_ident_ci("END")? {
                        QueueGroupSeekTarget::Latest
                    } else if self.consume(&Token::Offset)? {
                        let raw = self.parse_u64_seek_value("OFFSET")?;
                        QueueGroupSeekTarget::Offset(raw)
                    } else if self.consume_ident_ci("POSITION")? {
                        let raw = self.parse_u64_seek_value("POSITION")?;
                        QueueGroupSeekTarget::Position(raw)
                    } else {
                        return Err(ParseError::expected(
                            vec![
                                "EARLIEST",
                                "BEGINNING",
                                "LATEST",
                                "END",
                                "OFFSET",
                                "POSITION",
                            ],
                            self.peek(),
                            self.position(),
                        ));
                    };
                    Ok(QueryExpr::QueueCommand(QueueCommand::GroupSeek {
                        queue,
                        group,
                        target,
                    }))
                } else {
                    Err(ParseError::expected(
                        vec!["CREATE", "SEEK"],
                        self.peek(),
                        self.position(),
                    ))
                }
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("READ") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                let group = if self.consume(&Token::Group)? {
                    Some(self.expect_ident()?)
                } else {
                    None
                };
                // CONSUMER consumer_name
                if !self.consume_ident_ci("CONSUMER")? {
                    return Err(ParseError::expected(
                        vec!["CONSUMER"],
                        self.peek(),
                        self.position(),
                    ));
                }
                let consumer = self.expect_ident()?;
                let count = if self.consume(&Token::Count)? {
                    self.parse_integer()? as usize
                } else {
                    1
                };
                let wait_ms = self.parse_optional_wait_clause()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::GroupRead {
                    queue,
                    group,
                    consumer,
                    count,
                    wait_ms,
                }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("PENDING") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                self.expect(Token::Group)?;
                let group = self.expect_ident()?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Pending {
                    queue,
                    group,
                }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("CLAIM") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                self.expect(Token::Group)?;
                let group = self.expect_ident()?;
                if !self.consume_ident_ci("CONSUMER")? {
                    return Err(ParseError::expected(
                        vec!["CONSUMER"],
                        self.peek(),
                        self.position(),
                    ));
                }
                let consumer = self.expect_ident()?;
                if !self.consume_ident_ci("MIN_IDLE")? {
                    return Err(ParseError::expected(
                        vec!["MIN_IDLE"],
                        self.peek(),
                        self.position(),
                    ));
                }
                let min_idle_ms = self.parse_integer()?.max(0) as u64;
                Ok(QueryExpr::QueueCommand(QueueCommand::Claim {
                    queue,
                    group,
                    consumer,
                    min_idle_ms,
                }))
            }
            Token::Ack => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                if self.consume_ident_ci("BATCH")? {
                    self.expect(Token::Group)?;
                    let group = self.expect_ident()?;
                    self.expect(Token::LParen)?;
                    let mut message_ids = vec![self.parse_string()?];
                    while self.consume(&Token::Comma)? {
                        if message_ids.len() >= 256 {
                            return Err(ParseError::new(
                                "QUEUE ACK BATCH supports at most 256 messages".to_string(),
                                self.position(),
                            ));
                        }
                        message_ids.push(self.parse_string()?);
                    }
                    self.expect(Token::RParen)?;
                    return Ok(QueryExpr::QueueCommand(QueueCommand::AckBatch {
                        queue,
                        group,
                        message_ids,
                    }));
                }
                let (group, message_id, delivery_id, _delay_ms) =
                    self.parse_ack_nack_handle(false)?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Ack {
                    queue,
                    group,
                    message_id,
                    delivery_id,
                }))
            }
            Token::Ident(ref name) if name.eq_ignore_ascii_case("EXTEND") => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                self.expect(Token::With)?;
                if !self.consume_ident_ci("delivery_id")? {
                    return Err(ParseError::expected(
                        vec!["delivery_id"],
                        self.peek(),
                        self.position(),
                    ));
                }
                self.expect(Token::Eq)?;
                let delivery_id = self.parse_string()?;
                if delivery_id.is_empty() {
                    return Err(ParseError::new(
                        "QUEUE EXTEND delivery_id must be non-empty".to_string(),
                        self.position(),
                    ));
                }
                Ok(QueryExpr::QueueCommand(QueueCommand::Extend {
                    queue,
                    delivery_id,
                }))
            }
            Token::Nack => {
                self.advance()?;
                let queue = self.parse_collection_name()?;
                let (group, message_id, delivery_id, delay_ms) =
                    self.parse_ack_nack_handle(true)?;
                Ok(QueryExpr::QueueCommand(QueueCommand::Nack {
                    queue,
                    group,
                    message_id,
                    delivery_id,
                    delay_ms,
                }))
            }
            _ => Err(ParseError::expected(
                vec![
                    "PUSH", "POP", "PEEK", "LEN", "PURGE", "GROUP", "READ", "ACK", "NACK", "LPUSH",
                    "RPUSH", "LPOP", "RPOP", "PENDING", "CLAIM", "MOVE", "EXTEND",
                ],
                self.peek(),
                self.position(),
            )),
        }
    }

    /// Parse the tuple/`delivery_id` handle that follows `ACK <queue>` /
    /// `NACK <queue>`. Returns `(group, message_id, delivery_id)`:
    ///
    /// - `GROUP <group> '<message_id>'`               → legacy tuple, no delivery_id
    /// - `GROUP <group> '<message_id>' WITH delivery_id = '<base32>'` → both, delivery_id wins (ADR 0026)
    /// - `WITH delivery_id = '<base32>'`              → delivery_id only; group / message_id empty
    ///
    /// Refusing both is a parse error — at least one handle is required.
    fn parse_ack_nack_handle(
        &mut self,
        allow_delay: bool,
    ) -> Result<(String, String, Option<String>, Option<u64>), ParseError> {
        let (group, message_id) = if matches!(self.peek(), Token::Group) {
            self.advance()?;
            let group = self.expect_ident()?;
            let message_id = self.parse_string()?;
            (group, message_id)
        } else {
            (String::new(), String::new())
        };
        // After the optional `GROUP <g> '<mid>'`, we can have any
        // combination of `WITH delivery_id = '<id>'` and (for NACK only)
        // `WITH DELAY <duration>` — in any order. Each clause may appear
        // at most once. A bare `WITH` followed by neither keyword is a
        // parse error.
        let mut delivery_id: Option<String> = None;
        let mut delay_ms: Option<u64> = None;
        while self.consume(&Token::With)? {
            if self.consume_ident_ci("delivery_id")? {
                if delivery_id.is_some() {
                    return Err(ParseError::new(
                        "duplicate WITH delivery_id clause".to_string(),
                        self.position(),
                    ));
                }
                if !self.consume(&Token::Eq)? {
                    return Err(ParseError::expected(
                        vec!["="],
                        self.peek(),
                        self.position(),
                    ));
                }
                delivery_id = Some(self.parse_string()?);
            } else if allow_delay && self.consume_ident_ci("DELAY")? {
                if delay_ms.is_some() {
                    return Err(ParseError::new(
                        "duplicate WITH DELAY clause".to_string(),
                        self.position(),
                    ));
                }
                let value = self.parse_float()?;
                let unit = self.parse_queue_duration_unit()?;
                delay_ms = Some((value * unit).max(0.0) as u64);
            } else {
                let mut expected = vec!["delivery_id"];
                if allow_delay {
                    expected.push("DELAY");
                }
                return Err(ParseError::expected(expected, self.peek(), self.position()));
            }
        }
        if group.is_empty() && delivery_id.is_none() {
            let mut expected = vec!["GROUP", "WITH delivery_id"];
            if allow_delay {
                expected.push("WITH DELAY");
            }
            return Err(ParseError::expected(expected, self.peek(), self.position()));
        }
        Ok((group, message_id, delivery_id, delay_ms))
    }

    /// Parse the optional `PRIORITY <int>`, `KEY '<key>'`, `DEDUP '<key>'`,
    /// `DELAY <duration>`, and `AVAILABLE AT <unix_ms>` tail of a
    /// `QUEUE PUSH` / `RPUSH` / `LPUSH`
    /// (issue #722). Clauses may appear in any order; each may appear at
    /// most once. `AVAILABLE AT` and `DELAY` are mutually exclusive — both
    /// produce a per-message availability instant, so accepting both
    /// would force the parser to pick a winner silently.
    fn parse_push_tail_clauses(
        &mut self,
    ) -> Result<
        (
            Option<i32>,
            Option<String>,
            Option<QueueAvailability>,
            Option<String>,
        ),
        ParseError,
    > {
        let mut priority: Option<i32> = None;
        let mut key: Option<String> = None;
        let mut available: Option<QueueAvailability> = None;
        let mut dedup_key: Option<String> = None;
        loop {
            if self.consume(&Token::Priority)? {
                if priority.is_some() {
                    return Err(ParseError::new(
                        "duplicate PRIORITY clause".to_string(),
                        self.position(),
                    ));
                }
                priority = Some(self.parse_integer()? as i32);
            } else if self.consume(&Token::Key)? {
                if key.is_some() {
                    return Err(ParseError::new(
                        "duplicate KEY clause".to_string(),
                        self.position(),
                    ));
                }
                if available.is_some() {
                    return Err(ParseError::new(
                        "QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT".to_string(),
                        self.position(),
                    ));
                }
                key = Some(self.parse_string()?);
            } else if self.consume_ident_ci("DEDUP")? {
                if dedup_key.is_some() {
                    return Err(ParseError::new(
                        "duplicate DEDUP clause".to_string(),
                        self.position(),
                    ));
                }
                dedup_key = Some(self.parse_string()?);
            } else if self.peek_ident_ci("DELAY") {
                self.advance()?;
                if available.is_some() {
                    return Err(ParseError::new(
                        "QUEUE PUSH accepts at most one of DELAY / AVAILABLE AT".to_string(),
                        self.position(),
                    ));
                }
                if key.is_some() {
                    return Err(ParseError::new(
                        "QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT".to_string(),
                        self.position(),
                    ));
                }
                let value = self.parse_float()?;
                let unit = self.parse_queue_duration_unit()?;
                available = Some(QueueAvailability::DelayMs((value * unit).max(0.0) as u64));
            } else if self.peek_ident_ci("AVAILABLE") {
                self.advance()?;
                if !self.consume_ident_ci("AT")? {
                    return Err(ParseError::expected(
                        vec!["AT"],
                        self.peek(),
                        self.position(),
                    ));
                }
                if available.is_some() {
                    return Err(ParseError::new(
                        "QUEUE PUSH accepts at most one of DELAY / AVAILABLE AT".to_string(),
                        self.position(),
                    ));
                }
                if key.is_some() {
                    return Err(ParseError::new(
                        "QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT".to_string(),
                        self.position(),
                    ));
                }
                let unix_ms = self.parse_integer()?.max(0) as u64;
                available = Some(QueueAvailability::AtUnixMs(unix_ms));
            } else {
                break;
            }
        }
        Ok((priority, key, available, dedup_key))
    }

    fn parse_push_batch_command(
        &mut self,
        queue: String,
        side: QueueSide,
        allow_priority: bool,
    ) -> Result<QueryExpr, ParseError> {
        self.expect(Token::LParen)?;
        if matches!(self.peek(), Token::RParen) {
            return Err(ParseError::new(
                "QUEUE PUSH BATCH requires at least 1 message".to_string(),
                self.position(),
            ));
        }
        let mut values = vec![self.parse_value()?];
        while self.consume(&Token::Comma)? {
            if values.len() >= 256 {
                return Err(ParseError::new(
                    "QUEUE PUSH BATCH supports at most 256 messages".to_string(),
                    self.position(),
                ));
            }
            values.push(self.parse_value()?);
        }
        self.expect(Token::RParen)?;
        let (priority, key, available, dedup_key) = self.parse_push_tail_clauses()?;
        if dedup_key.is_some() {
            return Err(ParseError::new(
                "QUEUE PUSH BATCH does not support a single DEDUP key across multiple messages"
                    .to_string(),
                self.position(),
            ));
        }
        Ok(QueryExpr::QueueCommand(QueueCommand::PushBatch {
            queue,
            values,
            side,
            priority: if allow_priority { priority } else { None },
            key,
            available,
        }))
    }

    /// Parse an optional `WAIT <duration>` tail (slice A of PRD #718).
    ///
    /// Returns `None` if the next token is not the `WAIT` keyword. When
    /// `WAIT` is present, a duration literal is mandatory — a bare
    /// `WAIT` with no number errors with a clear "expected: number"
    /// message bubbled up from `parse_float`.
    fn parse_optional_wait_clause(&mut self) -> Result<Option<u64>, ParseError> {
        if !self.peek_ident_ci("WAIT") {
            return Ok(None);
        }
        self.advance()?;
        let value = self.parse_float()?;
        let unit = self.parse_queue_duration_unit()?;
        Ok(Some((value * unit).max(0.0) as u64))
    }

    /// Reject a stray `WAIT …` tail after a command form that does not
    /// support blocking reads (`POP`, `PEEK`). The error names the
    /// command so the operator sees why their statement was refused.
    fn reject_wait_clause(&mut self, command: &'static str) -> Result<(), ParseError> {
        if self.peek_ident_ci("WAIT") {
            return Err(ParseError::new(
                format!("QUEUE {command} does not support WAIT; use QUEUE READ … WAIT <duration>"),
                self.position(),
            ));
        }
        Ok(())
    }

    fn peek_ident_ci(&self, name: &str) -> bool {
        matches!(self.peek(), Token::Ident(id) if id.eq_ignore_ascii_case(name))
    }

    fn consume_queue_mode(&mut self) -> Result<Option<QueueMode>, ParseError> {
        match self.peek() {
            Token::Work => {
                self.advance()?;
                Ok(Some(QueueMode::Work))
            }
            Token::Ident(name) => {
                if let Some(mode) = QueueMode::parse(name) {
                    self.advance()?;
                    Ok(Some(mode))
                } else {
                    Ok(None)
                }
            }
            _ => Ok(None),
        }
    }

    fn parse_queue_mode(&mut self) -> Result<QueueMode, ParseError> {
        match self.consume_queue_mode()? {
            Some(mode) => Ok(mode),
            None => Err(ParseError::expected(
                vec!["FANOUT", "WORK", "STANDARD", "FIFO"],
                self.peek(),
                self.position(),
            )),
        }
    }

    /// Parse duration unit for queue TTL
    fn parse_queue_duration_unit(&mut self) -> Result<f64, ParseError> {
        match self.peek().clone() {
            Token::Min => {
                self.advance()?;
                Ok(60_000.0)
            }
            Token::Ident(ref unit) => {
                let mult = match unit.to_ascii_lowercase().as_str() {
                    "ms" => 1.0,
                    "s" | "sec" | "secs" => 1_000.0,
                    "m" | "min" | "mins" => 60_000.0,
                    "h" | "hr" | "hrs" => 3_600_000.0,
                    "d" | "day" | "days" => 86_400_000.0,
                    _ => return Ok(1_000.0),
                };
                self.advance()?;
                Ok(mult)
            }
            _ => Ok(1_000.0),
        }
    }
}
