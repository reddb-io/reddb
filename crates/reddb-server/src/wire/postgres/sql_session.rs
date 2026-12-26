use super::protocol::{write_frame, BackendMessage, PgWireError, TransactionStatus};
use super::returning::column_descriptor;
use super::server::send_error;
use super::session::SESSION;
use super::types::PgOid;
use crate::runtime::session_isolation::{parse_isolation_command, IsolationCommand};
use reddb_rql::{Lexer, Token};
use tokio::io::AsyncWrite;

pub(super) async fn settings<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &crate::runtime::RedDBRuntime,
    auth: Option<&super::server::PgAuthContext>,
    sql: &str,
) -> Result<bool, PgWireError> {
    let first = sql.split_ascii_whitespace().next().unwrap_or("");
    if !["SET", "SHOW", "RESET"]
        .iter()
        .any(|word| first.eq_ignore_ascii_case(word))
    {
        return Ok(false);
    }
    let tokens = match Lexer::new(sql).tokenize() {
        Ok(tokens) => tokens,
        Err(_) => return Ok(false),
    };
    let (_, tokens) = tokens.split_last().expect("lexer emits EOF");
    let [_, rest @ ..] = tokens else {
        return Ok(false);
    };
    let [name, args @ ..] = rest else {
        return Ok(false);
    };
    let (name, args, local) = if first.eq_ignore_ascii_case("SET")
        && (word(&name.token, "SESSION") || word(&name.token, "LOCAL"))
    {
        let [setting, arguments @ ..] = args else {
            return Ok(false);
        };
        (&setting.token, arguments, word(&name.token, "LOCAL"))
    } else {
        (&name.token, args, false)
    };
    if first.eq_ignore_ascii_case("SHOW") && args.is_empty() {
        let read_only = runtime
            .transaction_characteristics()
            .is_some_and(|(_, read_only)| read_only);
        let session_read_only = SESSION.with(super::session::Session::is_read_only);
        let setting = if word(name, "transaction_read_only") {
            Some((
                "transaction_read_only",
                if read_only || session_read_only {
                    "on"
                } else {
                    "off"
                },
            ))
        } else if word(name, "default_transaction_read_only") {
            Some((
                "default_transaction_read_only",
                if session_read_only { "on" } else { "off" },
            ))
        } else {
            None
        };
        if let Some((column, value)) = setting {
            show_text_setting(stream, column, value).await?;
            return Ok(true);
        }
    }
    if first.eq_ignore_ascii_case("SET")
        && SESSION.with(super::session::Session::is_read_only)
        && (word(name, "TRANSACTION") || word(name, "CHARACTERISTICS"))
    {
        let has_read_write = rest
            .windows(2)
            .any(|pair| word(&pair[0].token, "READ") && word(&pair[1].token, "WRITE"));
        if has_read_write {
            send_error(
                stream,
                "25006",
                "read-only violation: cannot switch to read-write mode in a read-only session",
            )
            .await?;
            return Ok(true);
        }
    }
    match parse_isolation_command(sql) {
        Ok(None) => {}
        Ok(Some(IsolationCommand::ResetAll))
            if SESSION.with(|session| session.status()) != TransactionStatus::Idle =>
        {
            send_error(
                stream,
                "0A000",
                "RESET ALL inside a transaction is not supported",
            )
            .await?;
            return Ok(true);
        }
        command => {
            let result = super::server::execute_with_pg_auth_context(auth, || {
                runtime
                    .execute_query(sql)
                    .and_then(|result| runtime.own_query_result(result))
            });
            match result {
                Ok(result) => {
                    if matches!(command, Ok(Some(IsolationCommand::ResetAll))) {
                        reset_settings(stream).await?;
                    }
                    super::server::emit_success_result(stream, (runtime, auth), &result).await?;
                }
                Err(error) => {
                    let message = error.to_string();
                    let code = super::server::classify_sqlstate(&message);
                    send_error(stream, code, &message).await?;
                }
            }
            return Ok(true);
        }
    }
    if word(name, "default_transaction_read_only") {
        let reset = first.eq_ignore_ascii_case("RESET");
        let target = match args {
            [] if reset => SESSION.with(super::session::Session::initial_read_only),
            [separator, value]
                if first.eq_ignore_ascii_case("SET")
                    && matches!(separator.token, Token::Eq | Token::To) =>
            {
                match &value.token {
                    Token::Default => SESSION.with(super::session::Session::initial_read_only),
                    Token::On | Token::True | Token::Integer(1) => true,
                    Token::False | Token::Integer(0) => false,
                    Token::String(s) | Token::Ident(s) => {
                        if s.eq_ignore_ascii_case("on")
                            || s.eq_ignore_ascii_case("true")
                            || s.eq_ignore_ascii_case("1")
                            || s.eq_ignore_ascii_case("yes")
                        {
                            true
                        } else if s.eq_ignore_ascii_case("off")
                            || s.eq_ignore_ascii_case("false")
                            || s.eq_ignore_ascii_case("0")
                            || s.eq_ignore_ascii_case("no")
                        {
                            false
                        } else {
                            send_error(
                                stream,
                                "22023",
                                "invalid value for parameter \"default_transaction_read_only\"",
                            )
                            .await?;
                            return Ok(true);
                        }
                    }
                    _ => {
                        send_error(
                            stream,
                            "22023",
                            "invalid value for parameter \"default_transaction_read_only\"",
                        )
                        .await?;
                        return Ok(true);
                    }
                }
            }
            _ => {
                send_error(
                    stream,
                    "42601",
                    "invalid default_transaction_read_only command",
                )
                .await?;
                return Ok(true);
            }
        };
        if !target && SESSION.with(super::session::Session::initial_read_only) {
            send_error(
                stream,
                "25006",
                "read-only violation: cannot disable default_transaction_read_only on a read-only session",
            )
            .await?;
            return Ok(true);
        }
        if local || SESSION.with(|session| session.status()) != TransactionStatus::Idle {
            send_error(
                stream,
                "0A000",
                "transactional default_transaction_read_only changes are not supported",
            )
            .await?;
            return Ok(true);
        }
        SESSION.with(|session| session.set_read_only(target));
        crate::runtime::execution_context::set_session_read_only(target);
        write_frame(
            stream,
            &BackendMessage::ParameterStatus {
                name: "default_transaction_read_only".into(),
                value: if target { "on" } else { "off" }.into(),
            },
        )
        .await?;
        write_frame(
            stream,
            &BackendMessage::CommandComplete(if reset { "RESET" } else { "SET" }.into()),
        )
        .await?;
        return Ok(true);
    }
    if !word(name, "application_name") {
        return Ok(false);
    }
    if first.eq_ignore_ascii_case("SHOW") && args.is_empty() {
        let value = SESSION.with(|session| session.application_name(None));
        show_text_setting(stream, "application_name", &value).await?;
        return Ok(true);
    }
    let reset = first.eq_ignore_ascii_case("RESET");
    let value = match args {
        [] if reset => None,
        [separator, value]
            if first.eq_ignore_ascii_case("SET")
                && matches!(separator.token, Token::Eq | Token::To) =>
        {
            match &value.token {
                Token::Default => None,
                Token::String(name) | Token::Ident(name) => Some(name.as_str()),
                _ => {
                    send_error(stream, "42601", "invalid application_name value").await?;
                    return Ok(true);
                }
            }
        }
        _ => {
            send_error(stream, "42601", "invalid application_name command").await?;
            return Ok(true);
        }
    };
    if local || SESSION.with(|session| session.status()) != TransactionStatus::Idle {
        send_error(
            stream,
            "0A000",
            "transactional application_name changes are not supported",
        )
        .await?;
        return Ok(true);
    }
    let value = SESSION.with(|session| session.application_name(Some(value)));
    write_frame(
        stream,
        &BackendMessage::ParameterStatus {
            name: "application_name".into(),
            value,
        },
    )
    .await?;
    write_frame(
        stream,
        &BackendMessage::CommandComplete(if reset { "RESET" } else { "SET" }.into()),
    )
    .await?;
    Ok(true)
}

/// The settings that only a PostgreSQL connection has, back to those it began with.
async fn reset_settings<S: AsyncWrite + Unpin>(stream: &mut S) -> Result<(), PgWireError> {
    let (application_name, read_only) = SESSION.with(|session| {
        session.set_read_only(session.initial_read_only());
        (
            session.application_name(Some(None)),
            session.initial_read_only(),
        )
    });
    crate::runtime::execution_context::set_session_read_only(read_only);
    for (name, value) in [
        ("application_name", application_name),
        (
            "default_transaction_read_only",
            if read_only { "on" } else { "off" }.into(),
        ),
    ] {
        write_frame(
            stream,
            &BackendMessage::ParameterStatus {
                name: name.into(),
                value,
            },
        )
        .await?;
    }
    Ok(())
}

/// The part of `DISCARD ALL` that is not a prepared statement: the connection
/// is then as it was when it began.
pub(super) async fn discard_session<S: AsyncWrite + Unpin>(
    stream: &mut S,
) -> Result<(), PgWireError> {
    clear_cursors();
    SESSION.with(super::session::Session::discard);
    reset_settings(stream).await
}

async fn show_text_setting<S: AsyncWrite + Unpin>(
    stream: &mut S,
    name: &str,
    value: &str,
) -> Result<(), PgWireError> {
    let columns = vec![column_descriptor(name, PgOid::Text.as_u32())];
    write_frame(stream, &BackendMessage::RowDescription(columns)).await?;
    write_frame(
        stream,
        &BackendMessage::DataRow(vec![Some(value.as_bytes().to_vec())]),
    )
    .await?;
    write_frame(stream, &BackendMessage::CommandComplete("SHOW".into())).await
}

const MAX_SQL_CURSORS: usize = 128;

pub(super) struct SqlCursor {
    result: crate::runtime::OwnedQueryResult,
    position: usize,
}

pub(super) fn clear_cursors() {
    SESSION.with(|session| session.cursors.lock().expect("PG SQL cursors").clear());
}

fn word(token: &Token, expected: &str) -> bool {
    match token {
        Token::Ident(name) => name.eq_ignore_ascii_case(expected),
        token => token.to_string().eq_ignore_ascii_case(expected),
    }
}

fn identifier(token: &Token) -> Option<String> {
    match token {
        Token::Ident(name) => Some(name.to_ascii_lowercase()),
        Token::QuotedIdent(name) => Some(name.clone()),
        _ => None,
    }
}

enum CursorReply {
    CursorDeclared,
    CursorClosed,
    Fetch {
        result: crate::runtime::OwnedQueryResult,
        offset: usize,
        count: usize,
        moving: bool,
    },
}

pub(super) async fn cursors<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &crate::runtime::RedDBRuntime,
    auth: Option<&super::server::PgAuthContext>,
    sql: &str,
) -> Result<bool, PgWireError> {
    use super::server::{classify_sqlstate, execute_with_pg_auth_context, run_runtime_blocking};
    let command = sql
        .split_ascii_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    if !matches!(command.as_str(), "DECLARE" | "FETCH" | "MOVE" | "CLOSE") {
        return Ok(false);
    }
    let request = (|| -> Result<CursorReply, (&'static str, String)> {
        let syntax = || ("42601", format!("unsupported {command} syntax"));
        let tokens = Lexer::new(sql)
            .tokenize()
            .map_err(|e| ("42601", e.to_string()))?;
        let [_, rest @ .., _] = tokens.as_slice() else {
            return Err(syntax());
        };
        match command.as_str() {
            "DECLARE" => {
                let [name, cursor, for_kw, first, ..] = rest else {
                    return Err(syntax());
                };
                if !word(&cursor.token, "CURSOR")
                    || for_kw.token != Token::For
                    || first.token != Token::Select
                {
                    return Err(syntax());
                }
                if SESSION.with(|session| session.status()) != TransactionStatus::InTransaction {
                    return Err((
                        "25P01",
                        "DECLARE CURSOR can only be used in transaction blocks".into(),
                    ));
                }
                let name = identifier(&name.token).ok_or_else(syntax)?;
                SESSION.with(|session| {
                    let cursors = session.cursors.lock().expect("PG SQL cursors");
                    if cursors.contains_key(&name) {
                        return Err(("42P03", format!("cursor {name:?} already exists")));
                    }
                    if cursors.len() >= MAX_SQL_CURSORS {
                        return Err(("54000", "SQL cursor limit reached".into()));
                    }
                    Ok(())
                })?;
                let query = &sql[first.start.offset as usize..];
                let result = run_runtime_blocking(|| {
                    execute_with_pg_auth_context(auth, || {
                        runtime
                            .execute_query_under_commit_policy(query)
                            .and_then(|result| runtime.own_query_result(result))
                    })
                })
                .map_err(|error| {
                    let message = error.to_string();
                    (classify_sqlstate(&message), message)
                })?;
                SESSION.with(|session| {
                    session.cursors.lock().expect("PG SQL cursors").insert(
                        name,
                        SqlCursor {
                            result,
                            position: 0,
                        },
                    );
                });
                Ok(CursorReply::CursorDeclared)
            }
            "CLOSE" => {
                let [name] = rest else { return Err(syntax()) };
                if name.token == Token::All {
                    clear_cursors();
                    return Ok(CursorReply::CursorClosed);
                }
                let name = identifier(&name.token).ok_or_else(syntax)?;
                SESSION
                    .with(|session| {
                        session
                            .cursors
                            .lock()
                            .expect("PG SQL cursors")
                            .remove(&name)
                    })
                    .ok_or_else(|| ("34000", format!("cursor {name:?} does not exist")))?;
                Ok(CursorReply::CursorClosed)
            }
            _ => {
                let [prefix @ .., from, name] = rest else {
                    return Err(syntax());
                };
                if !matches!(from.token, Token::From | Token::In) {
                    return Err(syntax());
                }
                let name = identifier(&name.token).ok_or_else(syntax)?;
                let prefix = match prefix {
                    [forward, rest @ ..] if word(&forward.token, "FORWARD") => rest,
                    rest => rest,
                };
                let requested = match prefix {
                    [] => 1,
                    [token] if token.token == Token::All => usize::MAX,
                    [token] if word(&token.token, "NEXT") => 1,
                    [token] => match token.token {
                        Token::Integer(n) if n >= 0 => usize::try_from(n).unwrap_or(usize::MAX),
                        _ => return Err(syntax()),
                    },
                    _ => return Err(syntax()),
                };
                SESSION.with(|session| {
                    let mut cursors = session.cursors.lock().expect("PG SQL cursors");
                    let cursor = cursors
                        .get_mut(&name)
                        .ok_or_else(|| ("34000", format!("cursor {name:?} does not exist")))?;
                    let offset = cursor.position;
                    let count =
                        requested.min(cursor.result.result.records.len().saturating_sub(offset));
                    cursor.position += count;
                    Ok(CursorReply::Fetch {
                        result: cursor.result.clone(),
                        offset,
                        count,
                        moving: command == "MOVE",
                    })
                })
            }
        }
    })();
    match request {
        Ok(CursorReply::CursorDeclared) => {
            write_frame(
                stream,
                &BackendMessage::CommandComplete("DECLARE CURSOR".into()),
            )
            .await?
        }
        Ok(CursorReply::CursorClosed) => {
            write_frame(
                stream,
                &BackendMessage::CommandComplete("CLOSE CURSOR".into()),
            )
            .await?
        }
        Ok(CursorReply::Fetch {
            result,
            offset,
            count,
            moving,
        }) => {
            if !moving {
                super::server::emit_result_row_description(stream, (runtime, auth), &result)
                    .await?;
                super::server::emit_result_data_rows_range(stream, &result.result, offset, count)
                    .await?;
            }
            write_frame(
                stream,
                &BackendMessage::CommandComplete(format!("{command} {count}")),
            )
            .await?;
        }
        Err((code, message)) => send_error(stream, code, &message).await?,
    }
    Ok(true)
}

pub(super) async fn send_notifications<S: AsyncWrite + Unpin>(
    stream: &mut S,
) -> Result<(), PgWireError> {
    for notification in SESSION.with(super::session::Session::take_notifications) {
        write_frame(
            stream,
            &BackendMessage::NotificationResponse {
                pid: notification.pid,
                channel: notification.channel,
                payload: notification.payload,
            },
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn notifications<S: AsyncWrite + Unpin>(
    stream: &mut S,
    sql: &str,
) -> Result<bool, PgWireError> {
    let command = sql
        .split_ascii_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    if !matches!(command.as_str(), "LISTEN" | "NOTIFY" | "UNLISTEN") {
        return Ok(false);
    }
    let request = (|| -> Result<(), (&'static str, String)> {
        let invalid = || ("42601", format!("invalid {command} syntax"));
        let tokens = Lexer::new(sql)
            .tokenize()
            .map_err(|e| ("42601", e.to_string()))?;
        let [_, name, rest @ .., _] = tokens.as_slice() else {
            return Err(invalid());
        };
        if SESSION.with(|session| session.status()) != TransactionStatus::Idle {
            return Err((
                "0A000",
                "transactional LISTEN/NOTIFY is not supported".into(),
            ));
        }
        if command == "UNLISTEN" && rest.is_empty() && name.token.to_string() == "*" {
            SESSION.with(|session| session.unlisten(None));
            return Ok(());
        }
        let mut channel = identifier(&name.token).ok_or_else(invalid)?;
        let mut end = channel.len().min(63);
        while !channel.is_char_boundary(end) {
            end -= 1;
        }
        channel.truncate(end);
        let limit = || {
            (
                "54000",
                "PG notification queue or channel limit reached".into(),
            )
        };
        match (command.as_str(), rest) {
            ("LISTEN", []) => SESSION
                .with(|session| session.listen(channel))
                .then_some(())
                .ok_or_else(limit),
            ("UNLISTEN", []) => {
                SESSION.with(|session| session.unlisten(Some(&channel)));
                Ok(())
            }
            ("NOTIFY", args) => {
                let payload = match args {
                    [] => "",
                    [comma, token] if comma.token == Token::Comma => match &token.token {
                        Token::String(value) => value,
                        _ => return Err(invalid()),
                    },
                    _ => return Err(invalid()),
                };
                if payload.len() >= 8000 {
                    return Err(("22023", "payload string too long".into()));
                }
                SESSION
                    .with(|session| session.publish(&channel, payload))
                    .then_some(())
                    .ok_or_else(limit)
            }
            _ => Err(invalid()),
        }
    })();
    match request {
        Ok(()) => write_frame(stream, &BackendMessage::CommandComplete(command)).await?,
        Err((code, message)) => send_error(stream, code, &message).await?,
    }
    Ok(true)
}
