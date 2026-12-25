//! `SET`, `SHOW` and `RESET` of the isolation level for the transactions that a
//! connection begins without naming one.

use super::execution_context::current_connection_id;
use super::request_connection::is_request_connection;
use super::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::storage::transaction::IsolationLevel;
use crate::{RedDBError, RedDBResult};
use reddb_rql::{Lexer, Token};
use reddb_types::Value;

const DEFAULT_LEVEL: &str = "default_transaction_isolation";
const CURRENT_LEVEL: &str = "transaction_isolation";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IsolationCommand {
    /// `None` is `DEFAULT` or `RESET`.
    Choose {
        level: Option<IsolationLevel>,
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
            Self::Choose { .. } | Self::ResetAll => None,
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
    let words: Vec<_> = name.split_ascii_whitespace().collect();
    match words.join(" ").to_ascii_lowercase().as_str() {
        "read uncommitted" => Ok(IsolationLevel::ReadUncommitted),
        "read committed" => Ok(IsolationLevel::ReadCommitted),
        "repeatable read" | "snapshot" => Ok(IsolationLevel::SnapshotIsolation),
        "serializable" => Ok(IsolationLevel::Serializable),
        _ => Err(RedDBError::Query(format!(
            "invalid value for parameter \"{DEFAULT_LEVEL}\": \"{name}\". Use 'read uncommitted', \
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
        } else if is(&words, &["ALL"]) {
            Some(IsolationCommand::ResetAll)
        } else {
            None
        });
    }
    if starts(&words, &["SESSION", "CHARACTERISTICS", "AS", "TRANSACTION"]) {
        return session_characteristics(&words[4..]);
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
    if !name.eq_ignore_ascii_case(DEFAULT_LEVEL)
        || !(*separator == "=" || separator.eq_ignore_ascii_case("TO"))
    {
        return Ok(None);
    }
    let value = value.join(" ");
    let level = if value.eq_ignore_ascii_case("DEFAULT") {
        None
    } else {
        Some(parse_level(&value)?)
    };
    Ok(Some(IsolationCommand::Choose { level, local }))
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

/// What follows `SET SESSION CHARACTERISTICS AS TRANSACTION`. Without a level
/// it is not for this module.
fn session_characteristics(modes: &[&str]) -> RedDBResult<Option<IsolationCommand>> {
    let modes: Vec<&str> = modes.iter().copied().filter(|word| *word != ",").collect();
    let Some(start) =
        (0..modes.len()).find(|&start| starts(&modes[start..], &["ISOLATION", "LEVEL"]))
    else {
        return Ok(None);
    };
    let level = &modes[start + 2..];
    let length = if starts(level, &["SERIALIZABLE"]) || starts(level, &["SNAPSHOT"]) {
        1
    } else {
        level.len().min(2)
    };
    let (level, after) = level.split_at(length);
    let level = parse_level(&level.join(" "))?;
    for rest in [&modes[..start], after] {
        // Every transaction is `READ WRITE` unless its session says otherwise.
        if !rest.is_empty() && !is(rest, &["READ", "WRITE"]) {
            return Err(RedDBError::Query(format!(
                "SET SESSION CHARACTERISTICS does not support {} together with ISOLATION LEVEL",
                rest.join(" ")
            )));
        }
    }
    Ok(Some(IsolationCommand::Choose {
        level: Some(level),
        local: false,
    }))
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
        if is_request_connection(connection) {
            return Err(RedDBError::InvalidOperation(
                "a session setting has no effect here: it ends with its connection, and each HTTP \
                 or gRPC request has one of its own. Send BEGIN ISOLATION LEVEL ..., or use \
                 RedWire or the PostgreSQL port"
                    .to_string(),
            ));
        }
        let IsolationCommand::Choose { level, local } = command else {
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
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
            "SET default_transaction_read_only = on",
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
