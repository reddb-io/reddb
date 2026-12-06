//! Startup and introspection of a PostgreSQL logical replication connection.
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

pub(super) async fn command<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    database: &str,
    sql: &str,
) -> Result<bool, PgWireError> {
    let body = sql.trim_end().strip_suffix(';').unwrap_or(sql).trim_end();
    let first = body.split_ascii_whitespace().next().unwrap_or("");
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
                        format!("{:X}/{:X}", head >> 32, head as u32),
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
    if [
        "CREATE_REPLICATION_SLOT",
        "ALTER_REPLICATION_SLOT",
        "DROP_REPLICATION_SLOT",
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
