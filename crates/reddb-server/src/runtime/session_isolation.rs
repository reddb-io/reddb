//! `SET`, `SHOW` and `RESET` of what a transaction begins with, its isolation
//! level and access mode, and `SET TRANSACTION` for the open one.

use super::execution_context::current_connection_id;
use super::request_connection::is_request_connection;
use super::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::storage::transaction::IsolationLevel;
use crate::{RedDBError, RedDBResult};
use reddb_engine::transaction::state::CharacteristicsError;
use reddb_rql::{Lexer, Token};
use reddb_types::Value;

const DEFAULT_LEVEL: &str = "default_transaction_isolation";
const CURRENT_LEVEL: &str = "transaction_isolation";
const DEFAULT_ACCESS: &str = "default_transaction_read_only";
const CURRENT_ACCESS: &str = "transaction_read_only";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IsolationCommand {
    /// `None` is `DEFAULT` or `RESET`.
    Choose {
        level: Option<IsolationLevel>,
        local: bool,
    },
    /// Change the open transaction. `None` keeps what it has.
    Open {
        level: Option<IsolationLevel>,
        read_only: Option<bool>,
    },
    /// Whether the connection can write. `None` is what it began with. Only a
    /// PostgreSQL connection has this setting.
    ReadOnlySession {
        read_only: Option<bool>,
        local: bool,
    },
    ShowDefault,
    ShowCurrent,
    ResetAll,
}

impl IsolationCommand {
    /// The column of the answer, for a `SHOW`.
    pub(crate) fn column(self) -> Option<&'static str> {
        match self {
            Self::ShowDefault => Some(DEFAULT_LEVEL),
            Self::ShowCurrent => Some(CURRENT_LEVEL),
            Self::Choose { .. }
            | Self::Open { .. }
            | Self::ReadOnlySession { .. }
            | Self::ResetAll => None,
        }
    }
}

/// The name PostgreSQL gives a level.
pub(crate) fn level_name(level: IsolationLevel) -> &'static str {
    match level {
        IsolationLevel::ReadUncommitted => "read uncommitted",
        IsolationLevel::ReadCommitted => "read committed",
        IsolationLevel::SnapshotIsolation => "repeatable read",
        IsolationLevel::Serializable => "serializable",
    }
}

/// The level with this name, in the words that `BEGIN ISOLATION LEVEL` takes.
pub(crate) fn parse_level(name: &str) -> RedDBResult<IsolationLevel> {
    parse_level_of(DEFAULT_LEVEL, name)
}

fn parse_level_of(parameter: &str, name: &str) -> RedDBResult<IsolationLevel> {
    let words: Vec<_> = name.split_ascii_whitespace().collect();
    match words.join(" ").to_ascii_lowercase().as_str() {
        "read uncommitted" => Ok(IsolationLevel::ReadUncommitted),
        "read committed" => Ok(IsolationLevel::ReadCommitted),
        "repeatable read" | "snapshot" => Ok(IsolationLevel::SnapshotIsolation),
        "serializable" => Ok(IsolationLevel::Serializable),
        _ => Err(RedDBError::Query(format!(
            "invalid value for parameter \"{parameter}\": \"{name}\". Use 'read uncommitted', \
             'read committed', 'repeatable read' or 'serializable'"
        ))),
    }
}

/// `Ok(None)` if `query` is another statement.
pub(crate) fn parse_isolation_command(query: &str) -> RedDBResult<Option<IsolationCommand>> {
    let first = query.split_ascii_whitespace().next().unwrap_or("");
    let [set, show, reset] = ["SET", "SHOW", "RESET"].map(|word| first.eq_ignore_ascii_case(word));
    if !(set || show || reset) {
        return Ok(None);
    }
    let Ok(tokens) = Lexer::new(query).tokenize() else {
        return Ok(None);
    };
    let words: Vec<String> = tokens
        .iter()
        .skip(1)
        .filter(|token| !matches!(token.token, Token::Eof | Token::Semi))
        .map(|token| match &token.token {
            Token::Ident(text) | Token::QuotedIdent(text) | Token::String(text) => text.clone(),
            other => other.to_string(),
        })
        .collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    if show {
        return Ok(if is(&words, &[DEFAULT_LEVEL]) {
            Some(IsolationCommand::ShowDefault)
        } else if is(&words, &[CURRENT_LEVEL]) || is(&words, &["TRANSACTION", "ISOLATION", "LEVEL"])
        {
            Some(IsolationCommand::ShowCurrent)
        } else {
            None
        });
    }
    if reset {
        return Ok(if is(&words, &[DEFAULT_LEVEL]) {
            Some(IsolationCommand::Choose {
                level: None,
                local: false,
            })
        } else if is(&words, &[DEFAULT_ACCESS]) {
            Some(IsolationCommand::ReadOnlySession {
                read_only: None,
                local: false,
            })
        } else if is(&words, &["ALL"]) {
            Some(IsolationCommand::ResetAll)
        } else {
            None
        });
    }
    if starts(&words, &["SESSION", "CHARACTERISTICS"]) {
        if !starts(&words, &["SESSION", "CHARACTERISTICS", "AS", "TRANSACTION"]) {
            return Err(syntax("SET SESSION CHARACTERISTICS"));
        }
        return session_characteristics(&words[4..]).map(Some);
    }
    if starts(&words, &["TRANSACTION"]) {
        let (level, read_only) = modes(&words[1..], "SET TRANSACTION")?;
        return Ok(Some(IsolationCommand::Open { level, read_only }));
    }
    let local = starts(&words, &["LOCAL"]);
    let words = if local || starts(&words, &["SESSION"]) {
        &words[1..]
    } else {
        &words[..]
    };
    let [name, separator, value @ ..] = words else {
        return Ok(None);
    };
    let Some(name) = [DEFAULT_LEVEL, CURRENT_LEVEL, DEFAULT_ACCESS, CURRENT_ACCESS]
        .into_iter()
        .find(|known| name.eq_ignore_ascii_case(known))
    else {
        return Ok(None);
    };
    if !(*separator == "=" || separator.eq_ignore_ascii_case("TO")) {
        return Err(syntax(&format!("SET {name}")));
    }
    let value = value.join(" ");
    let default = value.eq_ignore_ascii_case("DEFAULT");
    Ok(Some(match name {
        DEFAULT_LEVEL if default => IsolationCommand::Choose { level: None, local },
        DEFAULT_LEVEL => IsolationCommand::Choose {
            level: Some(parse_level(&value)?),
            local,
        },
        DEFAULT_ACCESS => IsolationCommand::ReadOnlySession {
            read_only: (!default)
                .then(|| parse_switch(DEFAULT_ACCESS, &value))
                .transpose()?,
            local,
        },
        CURRENT_LEVEL => IsolationCommand::Open {
            level: Some(parse_level_of(CURRENT_LEVEL, &value)?),
            read_only: None,
        },
        _ => IsolationCommand::Open {
            level: None,
            read_only: Some(parse_switch(CURRENT_ACCESS, &value)?),
        },
    }))
}

fn syntax(command: &str) -> RedDBError {
    RedDBError::Query(format!("invalid {command} command"))
}

fn parse_switch(name: &str, value: &str) -> RedDBResult<bool> {
    match value.to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Ok(true),
        "off" | "false" | "no" | "0" => Ok(false),
        _ => Err(RedDBError::Query(format!(
            "invalid value for parameter \"{name}\": \"{value}\". Use on or off"
        ))),
    }
}

fn starts(words: &[&str], expected: &[&str]) -> bool {
    words.len() >= expected.len()
        && words
            .iter()
            .zip(expected)
            .all(|(word, expected)| word.eq_ignore_ascii_case(expected))
}

fn is(words: &[&str], expected: &[&str]) -> bool {
    words.len() == expected.len() && starts(words, expected)
}

/// What follows `SET SESSION CHARACTERISTICS AS TRANSACTION`.
fn session_characteristics(words: &[&str]) -> RedDBResult<IsolationCommand> {
    let command = "SET SESSION CHARACTERISTICS";
    match modes(words, command)? {
        (None, None) => Err(syntax(command)),
        (None, read_only) => Ok(IsolationCommand::ReadOnlySession {
            read_only,
            local: false,
        }),
        // Every transaction is `READ WRITE` unless its session says otherwise.
        (level, None | Some(false)) => Ok(IsolationCommand::Choose {
            level,
            local: false,
        }),
        (Some(_), Some(true)) => Err(RedDBError::Query(format!(
            "{command} does not support READ ONLY together with ISOLATION LEVEL. Send two \
             statements"
        ))),
    }
}

/// The modes of a transaction, in any order and with or without commas. The
/// last one of each kind counts.
fn modes(words: &[&str], command: &str) -> RedDBResult<(Option<IsolationLevel>, Option<bool>)> {
    let (mut level, mut read_only, mut found) = (None, None, false);
    let mut rest = words;
    while !rest.is_empty() {
        rest = if let Some(name) = after(rest, &["ISOLATION", "LEVEL"]) {
            let length = if starts(name, &["SERIALIZABLE"]) || starts(name, &["SNAPSHOT"]) {
                1
            } else {
                name.len().min(2)
            };
            let (name, rest) = name.split_at(length);
            level = Some(parse_level_of(CURRENT_LEVEL, &name.join(" "))?);
            rest
        } else if let Some(rest) = after(rest, &["READ", "ONLY"]) {
            read_only = Some(true);
            rest
        } else if let Some(rest) = after(rest, &["READ", "WRITE"]) {
            read_only = Some(false);
            rest
        } else if let Some(rest) = after(rest, &["NOT", "DEFERRABLE"]) {
            rest
        } else {
            return Err(RedDBError::Query(format!(
                "{command} does not support {}",
                rest.join(" ")
            )));
        };
        found = true;
        if let [",", more @ ..] = rest {
            if more.is_empty() {
                return Err(syntax(command));
            }
            rest = more;
        }
    }
    if !found {
        return Err(syntax(command));
    }
    Ok((level, read_only))
}

fn after<'a, 'b>(words: &'b [&'a str], expected: &[&str]) -> Option<&'b [&'a str]> {
    starts(words, expected).then(|| &words[expected.len()..])
}

impl RedDBRuntime {
    /// The level of a transaction that this connection begins without naming one.
    pub(crate) fn default_isolation(&self) -> IsolationLevel {
        self.inner
            .transaction_state
            .chosen_isolation(current_connection_id())
            .unwrap_or(IsolationLevel::SnapshotIsolation)
    }

    pub(crate) fn execute_isolation_command(
        &self,
        query: &str,
        command: IsolationCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        let connection = current_connection_id();
        let state = &self.inner.transaction_state;
        if let Some(column) = command.column() {
            let default = self.default_isolation();
            let level = if command == IsolationCommand::ShowCurrent {
                self.transaction_characteristics()
                    .map_or(default, |(level, _)| level)
            } else {
                default
            };
            let mut result = UnifiedResult::with_columns(vec![column.into()]);
            let mut record = UnifiedRecord::new();
            record.set(column, Value::text(level_name(level)));
            result.push(record);
            return Ok(RuntimeQueryResult {
                query: query.to_string(),
                mode: reddb_rql::modes::QueryMode::Sql,
                statement: "show_setting",
                engine: "runtime-session",
                result,
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            });
        }
        if let IsolationCommand::Open { level, read_only } = command {
            return self.change_open_transaction(query, level, read_only);
        }
        if is_request_connection(connection) {
            return Err(RedDBError::InvalidOperation(
                "a session setting has no effect here: it ends with its connection, and each HTTP \
                 or gRPC request has one of its own. Send BEGIN ISOLATION LEVEL ..., or use \
                 RedWire or the PostgreSQL port"
                    .to_string(),
            ));
        }
        let (level, local) = match command {
            IsolationCommand::Choose { level, local } => (level, local),
            IsolationCommand::ReadOnlySession { .. } => {
                return Err(RedDBError::InvalidOperation(
                    "only a connection to the PostgreSQL port can be read-only. Send BEGIN READ \
                     ONLY for one transaction"
                        .to_string(),
                ));
            }
            _ => {
                state.choose_isolation(connection, None);
                // A login that belongs to a tenant keeps it.
                if self.check_set_tenant_privilege(None).is_ok() {
                    super::execution_context::clear_current_tenant();
                }
                return Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    "session settings reset",
                    "reset_settings",
                ));
            }
        };
        if !local {
            state.choose_isolation(connection, level);
        } else if state.in_transaction(connection) {
            state.choose_local_isolation(connection, level);
        } else {
            return Err(RedDBError::Query(format!(
                "SET LOCAL {DEFAULT_LEVEL} requires an active transaction"
            )));
        }
        let level = level_name(self.default_isolation());
        let first = query.split_ascii_whitespace().next();
        let reset = first.is_some_and(|word| word.eq_ignore_ascii_case("RESET"));
        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("{DEFAULT_LEVEL} set: {level}"),
            if reset {
                "reset_settings"
            } else {
                "set_setting"
            },
        ))
    }

    /// `SET TRANSACTION`: as if the transaction had begun with these.
    fn change_open_transaction(
        &self,
        query: &str,
        level: Option<IsolationLevel>,
        read_only: Option<bool>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let state = &self.inner.transaction_state;
        state
            .set_characteristics(current_connection_id(), level, read_only)
            .map_err(|error| {
                RedDBError::Query(
                    match error {
                        CharacteristicsError::NoTransaction => {
                            "SET TRANSACTION requires an active transaction"
                        }
                        CharacteristicsError::Used => {
                            "SET TRANSACTION must be called before any query of the transaction"
                        }
                        CharacteristicsError::InSavepoint => {
                            "SET TRANSACTION must not be called after SAVEPOINT"
                        }
                    }
                    .to_string(),
                )
            })?;
        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            "transaction changed",
            "set_setting",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::super::execution_context::set_current_connection_id;
    use super::super::request_connection::RequestConnection;
    use super::*;
    use crate::api::RedDBOptions;

    fn show(runtime: &RedDBRuntime, name: &str) -> String {
        let result = runtime.execute_query(&format!("SHOW {name}")).expect(name);
        let record = &result.result.records[0];
        let level = [DEFAULT_LEVEL, CURRENT_LEVEL]
            .iter()
            .find_map(|column| record.get(column));
        match level {
            Some(Value::Text(level)) => level.to_string(),
            other => panic!("SHOW {name}: {other:?}"),
        }
    }

    /// The level of a transaction that a plain `BEGIN` starts now.
    fn begins(runtime: &RedDBRuntime) -> IsolationLevel {
        runtime.execute_query("BEGIN").expect("begin");
        let level = runtime.transaction_characteristics().expect("open").0;
        assert_eq!(show(runtime, CURRENT_LEVEL), level_name(level));
        runtime.execute_query("ROLLBACK").expect("rollback");
        level
    }

    #[test]
    fn a_plain_begin_uses_the_level_of_its_session() {
        use IsolationLevel::{ReadCommitted, ReadUncommitted, Serializable, SnapshotIsolation};
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        set_current_connection_id(1_029_001);
        assert_eq!(show(&runtime, DEFAULT_LEVEL), "repeatable read");
        assert_eq!(begins(&runtime), SnapshotIsolation);
        for (sql, level) in [
            (
                "SET default_transaction_isolation = 'read committed'",
                ReadCommitted,
            ),
            (
                "set session default_transaction_isolation to serializable;",
                Serializable,
            ),
            (
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
                ReadUncommitted,
            ),
            (
                "SET default_transaction_isolation TO DEFAULT",
                SnapshotIsolation,
            ),
            (
                "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE, ISOLATION LEVEL SERIALIZABLE",
                Serializable,
            ),
            ("RESET default_transaction_isolation", SnapshotIsolation),
            (
                "SET default_transaction_isolation = 'Repeatable  Read'",
                SnapshotIsolation,
            ),
            (
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED READ WRITE",
                ReadCommitted,
            ),
            ("RESET ALL", SnapshotIsolation),
            (
                "SET default_transaction_isolation = 'read committed'",
                ReadCommitted,
            ),
        ] {
            runtime.execute_query(sql).expect(sql);
            assert_eq!(show(&runtime, DEFAULT_LEVEL), level_name(level), "{sql}");
            assert_eq!(
                show(&runtime, "TRANSACTION ISOLATION LEVEL"),
                level_name(level),
                "{sql}"
            );
            assert_eq!(begins(&runtime), level, "{sql}");
        }

        // A named level wins, and the next plain BEGIN has the one of the session.
        runtime
            .execute_query("BEGIN ISOLATION LEVEL SERIALIZABLE")
            .expect("begin");
        assert_eq!(show(&runtime, CURRENT_LEVEL), "serializable");
        assert_eq!(show(&runtime, DEFAULT_LEVEL), "read committed");
        runtime
            .execute_query("SET LOCAL default_transaction_isolation = 'serializable'")
            .expect("local");
        assert_eq!(show(&runtime, DEFAULT_LEVEL), "serializable");
        runtime.execute_query("COMMIT").expect("commit");
        assert_eq!(begins(&runtime), ReadCommitted);

        // The next user of the connection number does not get it.
        set_current_connection_id(1_029_002);
        assert_eq!(begins(&runtime), SnapshotIsolation);
        set_current_connection_id(1_029_001);
        runtime.end_connection(1_029_001);
        assert_eq!(begins(&runtime), SnapshotIsolation);
        set_current_connection_id(0);
    }

    #[test]
    fn a_wrong_level_is_an_error_and_changes_nothing() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        set_current_connection_id(1_029_003);
        runtime
            .execute_query("SET default_transaction_isolation = 'read committed'")
            .expect("set");
        for sql in [
            "SET default_transaction_isolation = 'chaos'",
            "SET default_transaction_isolation = ''",
            "SET default_transaction_isolation =",
            "SET default_transaction_isolation = 3",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY",
            "SET LOCAL default_transaction_isolation = 'serializable'",
        ] {
            runtime.execute_query(sql).expect_err(sql);
            assert_eq!(show(&runtime, DEFAULT_LEVEL), "read committed", "{sql}");
        }
        runtime.end_connection(1_029_003);
        set_current_connection_id(0);
    }

    /// Two transactions read both rows and each changes another one. As
    /// `SERIALIZABLE` one of them must fail.
    #[test]
    fn set_transaction_changes_the_level_of_the_open_transaction() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let run = |connection: u64, sql: &str| {
            set_current_connection_id(connection);
            runtime.execute_query(sql).map(|_| ())
        };
        let (first, second) = (1_069_001, 1_069_002);
        run(
            first,
            "CREATE TABLE duty (id INTEGER PRIMARY KEY, n INTEGER)",
        )
        .expect("table");
        run(first, "INSERT INTO duty (id, n) VALUES (1, 1), (2, 1)").expect("rows");
        for (level, both) in [("REPEATABLE READ", true), ("SERIALIZABLE", false)] {
            for connection in [first, second] {
                run(connection, "BEGIN").expect("begin");
                let set = format!("SET TRANSACTION ISOLATION LEVEL {level}");
                run(connection, &set).expect(&set);
                run(connection, "SELECT id, n FROM duty").expect("read");
            }
            run(first, "UPDATE duty SET n = 2 WHERE id = 1").expect("first");
            run(second, "UPDATE duty SET n = 2 WHERE id = 2").expect("second");
            let done = [run(first, "COMMIT").is_ok(), run(second, "COMMIT").is_ok()];
            assert_eq!(done == [true, true], both, "{level}: {done:?}");
            for connection in [first, second] {
                let _ = run(connection, "ROLLBACK");
            }
        }
        set_current_connection_id(0);
    }

    #[test]
    fn a_setting_without_effect_is_an_error() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        set_current_connection_id(1_069_003);
        for sql in [
            // No transaction.
            "SET TRANSACTION READ ONLY",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET transaction_read_only = on",
            // Only for the PostgreSQL port.
            "SET default_transaction_read_only = on",
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
            // Not known.
            "SET TRANSACTION",
            "SET TRANSACTION READ",
            "SET TRANSACTION READ ONLY,",
            "SET TRANSACTION DEFERRABLE",
            "SET TRANSACTION SNAPSHOT '1'",
            "SET SESSION CHARACTERISTICS READ ONLY",
            "SET SESSION CHARACTERISTICS AS TRANSACTION NOT DEFERRABLE",
            "SET transaction_read_only = perhaps",
            "SET transaction_isolation 'serializable'",
        ] {
            runtime.execute_query(sql).expect_err(sql);
        }
        runtime.end_connection(1_069_003);
        set_current_connection_id(0);
    }

    #[test]
    fn a_request_without_a_session_refuses_the_setting() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let _request = RequestConnection::enter(&runtime);
        let error = runtime
            .execute_query("SET default_transaction_isolation = 'read committed'")
            .expect_err("no session")
            .to_string();
        assert!(error.contains("BEGIN ISOLATION LEVEL"), "{error}");
        assert_eq!(show(&runtime, DEFAULT_LEVEL), "repeatable read");
    }

    #[test]
    fn other_statements_are_left_alone() {
        for sql in [
            "SET CONFIG red.transaction_isolation = 'x'",
            "SET TENANT 'default_transaction_isolation'",
            "SET TRANSACTIONS = 'x'",
            "SET CONFIG red.transaction_read_only = 'on'",
            "SHOW CONFIG default_transaction_isolation",
            "SHOW TABLES",
            "RESET TENANT",
            "RESET HARD TO main",
            "SELECT 'SET default_transaction_isolation'",
        ] {
            assert!(
                matches!(parse_isolation_command(sql), Ok(None)),
                "{sql}: {:?}",
                parse_isolation_command(sql)
            );
        }
    }
}
