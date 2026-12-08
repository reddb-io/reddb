//! Startup and introspection of a PostgreSQL logical replication connection.
pub(super) mod output;
mod subscription_catalog;
use super::protocol::{write_frame, BackendMessage, ColumnDescriptor, PgWireError, StartupParams};
use super::server::{send_error, PgAuthContext};
use crate::auth::policies::{Decision, ResourceRef};
use crate::auth::UserId;
use crate::runtime::RedDBRuntime;
use tokio::io::AsyncWrite;

fn may_stream(runtime: &RedDBRuntime, auth: Option<&PgAuthContext>) -> bool {
    let Some((store, auth)) = runtime.auth_store().zip(auth) else {
        return false;
    };
    let principal = UserId::from_parts(auth.tenant.as_deref(), &auth.username);
    let outcome = store.simulate(
        &principal,
        "cluster:replication:stream",
        &ResourceRef::new("cluster", "replication"),
        Default::default(),
    );
    matches!(
        outcome.decision,
        Decision::Allow { .. } | Decision::AdminBypass
    )
}

fn publication_identifier(token: &reddb_rql::lexer::Token) -> Option<String> {
    use reddb_rql::lexer::Token;
    let name = match token {
        Token::Ident(name) => name.to_ascii_lowercase(),
        Token::QuotedIdent(name) => name.clone(),
        _ => return None,
    };
    (!name.is_empty() && name.len() <= 63 && !name.contains('\0')).then_some(name)
}

pub(super) async fn publication_ddl<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    sql: &str,
    status: super::protocol::TransactionStatus,
) -> Result<bool, PgWireError> {
    use reddb_rql::lexer::{Lexer, Token};
    let mut words = sql.split_ascii_whitespace();
    let create = match words.next() {
        Some(word) if word.eq_ignore_ascii_case("CREATE") => true,
        Some(word) if word.eq_ignore_ascii_case("DROP") => false,
        _ => return Ok(false),
    };
    if !words
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("PUBLICATION"))
    {
        return Ok(false);
    }
    if !may_stream(runtime, auth)
        || !auth.is_some_and(|a| a.role == crate::auth::Role::Admin && a.tenant.is_none())
    {
        send_error(
            stream,
            "42501",
            "publication DDL requires a cluster administrator",
        )
        .await?;
        return Ok(true);
    }
    if runtime.check_transaction_write().is_err() {
        send_error(
            stream,
            "25006",
            "cannot execute publication DDL in a read-only transaction",
        )
        .await?;
        return Ok(true);
    }
    if status != super::protocol::TransactionStatus::Idle {
        send_error(stream, "25001", "publication DDL requires autocommit").await?;
        return Ok(true);
    }
    let parse = || -> Option<(String, Vec<String>)> {
        let body = sql.trim_end().trim_end_matches(';');
        let tokens = Lexer::new(body).tokenize().ok()?;
        let mut iter = tokens.iter().map(|span| &span.token).skip(2);
        let name = publication_identifier(iter.next()?)?;
        let mut tables = Vec::new();
        if create {
            if !iter.next()?.to_string().eq_ignore_ascii_case("FOR")
                || iter.next()? != &Token::Table
            {
                return None;
            }
            loop {
                let mut table = publication_identifier(iter.next()?)?;
                if table == "public" && iter.clone().next() == Some(&Token::Dot) {
                    iter.next();
                    table = publication_identifier(iter.next()?)?;
                }
                if !table
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    || table.starts_with("__")
                    || table.eq_ignore_ascii_case("red")
                    || tables.contains(&table)
                {
                    return None;
                }
                tables.push(table);
                if iter.clone().next() != Some(&Token::Comma) {
                    break;
                }
                iter.next();
            }
        }
        (iter.next() == Some(&Token::Eof) && iter.next().is_none()).then_some((name, tables))
    };
    let Some((name, tables)) = parse() else {
        send_error(
            stream,
            "42601",
            "expected a publication name and explicit tables",
        )
        .await?;
        return Ok(true);
    };
    match super::server::run_runtime_blocking(|| {
        runtime
            .db()
            .change_pg_publication(&name, create.then_some(tables.as_slice()))
            .map_err(|e| e.to_string())
    }) {
        Ok(()) => {
            write_frame(
                stream,
                &BackendMessage::CommandComplete(
                    if create {
                        "CREATE PUBLICATION"
                    } else {
                        "DROP PUBLICATION"
                    }
                    .into(),
                ),
            )
            .await?
        }
        Err(error) => {
            let code = match error.as_str() {
                "publication already exists" => "42710",
                "publication does not exist" => "42704",
                _ => "55000",
            };
            send_error(stream, code, &error).await?;
        }
    }
    Ok(true)
}

pub(super) fn database<'a>(
    params: &'a StartupParams,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
) -> Result<Option<&'a str>, (&'static str, &'static str)> {
    let Some(mode) = params.get("replication") else {
        return Ok(None);
    };
    match mode.to_ascii_lowercase().as_str() {
        "false" | "off" | "no" | "0" => return Ok(None),
        "true" | "on" | "yes" | "1" => {
            return Err(("0A000", "PostgreSQL physical replication is unsupported"))
        }
        "database" => (),
        _ => return Err(("22023", "invalid value for parameter replication")),
    }
    if !may_stream(runtime, auth) {
        return Err(("42501", "permission denied to start logical replication"));
    }
    if runtime.db().replication.is_none() {
        return Err(("55000", "logical replication requires a RedDB primary"));
    }
    Ok(Some(
        params
            .get("database")
            .or_else(|| params.get("user"))
            .unwrap_or("reddb"),
    ))
}

async fn rows<S: AsyncWrite + Unpin>(
    stream: &mut S,
    fields: &[&str],
    rows: &[Vec<Option<String>>],
) -> Result<(), PgWireError> {
    write_frame(
        stream,
        &BackendMessage::RowDescription(
            fields
                .iter()
                .map(|field| ColumnDescriptor {
                    name: (*field).into(),
                    table_oid: 0,
                    column_attr: 0,
                    type_oid: 25,
                    type_size: -1,
                    type_mod: -1,
                    format: 0,
                })
                .collect(),
        ),
    )
    .await?;
    for row in rows {
        write_frame(
            stream,
            &BackendMessage::DataRow(
                row.iter()
                    .map(|value| value.as_ref().map(|s| s.as_bytes().to_vec()))
                    .collect(),
            ),
        )
        .await?;
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct SyncSnapshot {
    pub(super) read_only: bool,
    fence: Option<u64>,
}

pub(super) async fn command<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    database: &str,
    snapshot: &mut SyncSnapshot,
    sql: &str,
) -> Result<bool, PgWireError> {
    let body = sql.trim_end().strip_suffix(';').unwrap_or(sql).trim_end();
    let first = body.split_ascii_whitespace().next().unwrap_or("");
    let norm = body
        .split_ascii_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    if norm == "select pg_catalog.set_config('search_path', '', false)" {
        rows(stream, &["set_config"], &[vec![Some(String::new())]]).await?;
        write_frame(stream, &BackendMessage::CommandComplete("SELECT 1".into())).await?;
        return Ok(true);
    }
    if norm == "show data_directory_mode" {
        // libpq uses this mode to choose restrictive permissions for local output files.
        rows(
            stream,
            &["data_directory_mode"],
            &[vec![Some("0700".into())]],
        )
        .await?;
        write_frame(stream, &BackendMessage::CommandComplete("SHOW".into())).await?;
        return Ok(true);
    }
    if norm == "begin read only isolation level repeatable read" {
        let db = runtime.db();
        let store = db.store();
        let result = super::server::run_runtime_blocking(|| {
            let _publication = store.vault_publication_lock.lock();
            runtime.recover_transactional_replication()?;
            super::server::execute_with_pg_auth_context(auth, || {
                runtime.execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
            })?;
            Ok::<_, crate::RedDBError>(
                db.replication
                    .as_ref()
                    .expect("primary")
                    .current_logical_lsn(),
            )
        });
        match result {
            Ok(lsn) => {
                snapshot.read_only = true;
                snapshot.fence = Some(lsn);
                write_frame(stream, &BackendMessage::CommandComplete("BEGIN".into())).await?;
            }
            Err(err) => send_error(stream, "55000", &err.to_string()).await?,
        }
        return Ok(true);
    }
    if !first.eq_ignore_ascii_case("CREATE_REPLICATION_SLOT") {
        snapshot.fence = None;
    }
    if subscription_catalog::query(stream, runtime, auth, body, &norm).await? {
        return Ok(true);
    }
    if first.eq_ignore_ascii_case("IDENTIFY_SYSTEM") {
        if !body.eq_ignore_ascii_case("IDENTIFY_SYSTEM") {
            send_error(stream, "42601", "unexpected argument to IDENTIFY_SYSTEM").await?;
        } else if !may_stream(runtime, auth) {
            send_error(stream, "42501", "permission denied to identify publisher").await?;
        } else {
            let db = runtime.db();
            let primary = db
                .replication
                .as_ref()
                .expect("replication startup checked the primary");
            match super::server::run_runtime_blocking(|| primary.pg_identify_system()) {
                Ok((system, timeline, head)) => {
                    let fields = [
                        ("systemid", 25, -1),
                        ("timeline", 20, 8),
                        ("xlogpos", 25, -1),
                        ("dbname", 25, -1),
                    ];
                    let descriptors = fields
                        .into_iter()
                        .map(|(name, type_oid, type_size)| ColumnDescriptor {
                            name: name.into(),
                            table_oid: 0,
                            column_attr: 0,
                            type_oid,
                            type_size,
                            type_mod: -1,
                            format: 0,
                        })
                        .collect();
                    write_frame(stream, &BackendMessage::RowDescription(descriptors)).await?;
                    let values = [
                        system.to_string(),
                        timeline.to_string(),
                        output::format_lsn(output::wire_lsn(head)),
                        database.into(),
                    ];
                    write_frame(
                        stream,
                        &BackendMessage::DataRow(
                            values.into_iter().map(|v| Some(v.into_bytes())).collect(),
                        ),
                    )
                    .await?;
                    write_frame(
                        stream,
                        &BackendMessage::CommandComplete("IDENTIFY_SYSTEM".into()),
                    )
                    .await?;
                }
                Err(error) => {
                    tracing::warn!(%error, "could not read durable PG publisher identity");
                    send_error(stream, "58030", "could not read durable publisher identity")
                        .await?;
                }
            }
        }
        return Ok(true);
    }
    if first.eq_ignore_ascii_case("CREATE_REPLICATION_SLOT")
        || first.eq_ignore_ascii_case("DROP_REPLICATION_SLOT")
    {
        if !may_stream(runtime, auth) {
            send_error(stream, "42501", "replication slot permission denied").await?;
            return Ok(true);
        }
        let words: Vec<_> = body.split_ascii_whitespace().collect();
        let name = words.get(1).copied().unwrap_or("").trim_matches('"');
        if name.is_empty()
            || name.len() > 63
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            send_error(stream, "42602", "invalid replication slot name").await?;
            return Ok(true);
        }
        let db = runtime.db();
        let primary = db.replication.as_ref().expect("startup checked primary");
        let create = first.eq_ignore_ascii_case("CREATE_REPLICATION_SLOT");
        let result = if create {
            let options = words[4.min(words.len())..].join(" ").to_ascii_lowercase();
            if words
                .get(2)
                .is_none_or(|w| !w.eq_ignore_ascii_case("LOGICAL"))
                || words
                    .get(3)
                    .is_none_or(|w| w.trim_matches('"') != "pgoutput")
                || !matches!(
                    options.trim_matches(['(', ')']).trim(),
                    "snapshot 'nothing'" | "noexport_snapshot" | "snapshot 'use'" | "use_snapshot"
                )
            {
                send_error(
                    stream,
                    "0A000",
                    "this slot requires LOGICAL pgoutput and SNAPSHOT 'nothing'",
                )
                .await?;
                return Ok(true);
            }
            let fence = if matches!(
                options.trim_matches(['(', ')']).trim(),
                "snapshot 'use'" | "use_snapshot"
            ) {
                let Some(fence) = snapshot.fence.take() else {
                    send_error(
                        stream,
                        "25001",
                        "snapshot use requires a fresh repeatable-read transaction",
                    )
                    .await?;
                    return Ok(true);
                };
                Some(fence)
            } else {
                None
            };
            super::server::run_runtime_blocking(|| primary.create_pg_slot(name, database, fence))
                .map(Some)
        } else {
            if words.len() != 2 && !(words.len() == 3 && words[2].eq_ignore_ascii_case("WAIT")) {
                send_error(stream, "42601", "invalid DROP_REPLICATION_SLOT options").await?;
                return Ok(true);
            }
            super::server::run_runtime_blocking(|| primary.drop_pg_slot(name, database))
                .map(|()| None)
        };
        match result {
            Ok(lsn) => {
                if let Some(lsn) = lsn {
                    let fields = [
                        "slot_name",
                        "consistent_point",
                        "snapshot_name",
                        "output_plugin",
                    ];
                    let values = [
                        Some(name.to_string()),
                        Some(output::format_lsn(output::wire_lsn(lsn))),
                        None,
                        Some("pgoutput".into()),
                    ];
                    rows(stream, &fields, &[values.to_vec()]).await?;
                }
                write_frame(
                    stream,
                    &BackendMessage::CommandComplete(first.to_ascii_uppercase()),
                )
                .await?;
            }
            Err(error) => {
                let code = match error.kind() {
                    std::io::ErrorKind::AlreadyExists => "42710",
                    std::io::ErrorKind::NotFound => "42704",
                    std::io::ErrorKind::WouldBlock => "55006",
                    _ => "58030",
                };
                send_error(stream, code, &error.to_string()).await?;
            }
        }
        return Ok(true);
    }
    if [
        "ALTER_REPLICATION_SLOT",
        "START_REPLICATION",
        "READ_REPLICATION_SLOT",
        "BASE_BACKUP",
        "TIMELINE_HISTORY",
        "UPLOAD_MANIFEST",
    ]
    .iter()
    .any(|cmd| first.eq_ignore_ascii_case(cmd))
    {
        send_error(
            stream,
            "0A000",
            "PostgreSQL replication command is unsupported",
        )
        .await?;
        return Ok(true);
    }
    if snapshot.read_only {
        use reddb_rql::ast::QueryExpr;
        use reddb_rql::stored_function::FunctionEffect;
        let allowed = reddb_rql::modes::parse_multi(body).is_ok_and(|query| {
            matches!(query, QueryExpr::TransactionControl(_))
                || crate::runtime::validate_statement_effect(&query, FunctionEffect::Read).is_ok()
        });
        if !allowed {
            send_error(
                stream,
                "25006",
                "cannot execute a write in a read-only synchronization transaction",
            )
            .await?;
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;

    #[test]
    fn ordinary_startup_and_replication_modes_are_distinct() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let startup = |mode: &str| StartupParams {
            version: super::super::protocol::PG_PROTOCOL_V3,
            params: vec![("replication".into(), mode.into())],
        };
        assert_eq!(database(&startup("off"), &runtime, None), Ok(None));
        assert_eq!(
            database(&startup("database"), &runtime, None)
                .expect_err("anonymous stream")
                .0,
            "42501"
        );
        assert_eq!(
            database(&startup("yes"), &runtime, None)
                .expect_err("physical stream")
                .0,
            "0A000"
        );
        assert_eq!(
            database(&startup("invalid"), &runtime, None)
                .expect_err("invalid mode")
                .0,
            "22023"
        );
    }
}
