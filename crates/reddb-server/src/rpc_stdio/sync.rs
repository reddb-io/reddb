//! Apply one authorized snapshot to the local embedded database. This method
//! never opens a remote connection or holds a transaction over network I/O.

use super::{
    error_code, ParamValue, QueryRequest, QueryRequestExecutor, RedDBRuntime, Session, Value,
};
use reddb_wire::sync::{reconcile_row, RowStep};

pub(super) fn reconcile(
    runtime: &RedDBRuntime,
    session: &Session,
    params: &Value,
) -> Result<Value, (&'static str, String)> {
    if session.current_tx.is_some()
        || runtime
            .connection_in_transaction(crate::runtime::execution_context::current_connection_id())
    {
        return Err((
            error_code::TX_ALREADY_OPEN,
            "sync requires autocommit".into(),
        ));
    }
    let step = reconcile_row(params).map_err(|e| (error_code::INVALID_PARAMS, e.to_string()))?;
    let status = match step {
        RowStep::Unchanged => "synced",
        RowStep::Upload => "upload",
        RowStep::Conflict => "conflict",
        RowStep::Apply {
            drafts,
            id,
            revision,
            body,
            expected,
        } => {
            let text = |s: &str| ParamValue::Text(s.to_owned());
            // Only the validated local identifier is interpolated. A stale
            // response must fail if either revision changed during the fetch.
            let mut values = vec![
                text(id),
                text(revision),
                body.map_or(ParamValue::Null, text),
            ];
            let sql = if let Some((base, local)) = expected {
                values.extend([text(base), text(local)]);
                format!(
                    "UPDATE {drafts} SET base_rev = $2, revision = $2, body = $3 \
                    WHERE id = $1 AND base_rev = $4 AND revision = $5"
                )
            } else {
                format!(
                    "INSERT INTO {drafts} (id, base_rev, revision, body) VALUES ($1, $2, $2, $3)"
                )
            };
            let result = QueryRequestExecutor::new(runtime, &session.prepared)
                .execute(QueryRequest::sql(sql, values))
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            if result.affected_rows != 1 {
                return Err((
                    error_code::QUERY_ERROR,
                    "The local row changed. Reload before retrying.".into(),
                ));
            }
            "synced"
        }
    };
    Ok(Value::String(status.to_owned()))
}
