//! Selective reconciliation of one revisioned text row. The caller fetches
//! the server row through the authenticated query path. Missing rows are never
//! tombstones. A server can omit unchanged text by projecting NULL at base_rev.

use reddb_types::json::Value;

pub const ROW_V1: &str = "sync.row.v1";

#[derive(Debug, PartialEq)]
pub enum RowStep<'a> {
    Unchanged,
    Upload,
    Conflict,
    Apply {
        drafts: &'a str,
        id: &'a str,
        revision: &'a str,
        body: Option<&'a str>,
        /// The two local revisions observed before the request, or a first pull.
        expected: Option<(&'a str, &'a str)>,
    },
}

fn token<'a>(row: &'a Value, field: &str) -> Result<&'a str, &'static str> {
    row.get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or("expected a nonempty sync identifier or revision")
}

fn body(row: &Value) -> Result<Option<&str>, &'static str> {
    match row.get("body") {
        Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        _ => Err("expected text or an explicit null tombstone"),
    }
}

/// Decide whether to upload, preserve both versions, or atomically install
/// the observed server revision. A lost acknowledgement is safe to replay.
pub fn reconcile_row(params: &Value) -> Result<RowStep<'_>, &'static str> {
    let drafts = token(params, "drafts")?;
    if drafts.len() > 63
        || !drafts.starts_with(|c: char| c.is_ascii_lowercase())
        || !drafts
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err("invalid local draft table");
    }
    let id = token(params, "id")?;
    let server = params.get("server").ok_or("missing server row")?;
    if token(server, "id")? != id {
        return Err("unexpected server row");
    }
    let revision = token(server, "revision")?;
    let remote_body = body(server)?;
    let expected = match params.get("draft").ok_or("missing draft")? {
        Value::Null => None,
        draft => {
            if token(draft, "id")? != id {
                return Err("unexpected local row");
            }
            let base = token(draft, "base_rev")?;
            let local = token(draft, "revision")?;
            let local_body = body(draft)?;
            if revision == base {
                return Ok(if local == base {
                    RowStep::Unchanged
                } else {
                    RowStep::Upload
                });
            }
            if local != base && (local != revision || local_body != remote_body) {
                return Ok(RowStep::Conflict);
            }
            Some((base, local))
        }
    };
    Ok(RowStep::Apply {
        drafts,
        id,
        revision,
        body: remote_body,
        expected,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_types::json::from_str;

    #[test]
    fn validate_before_reconciling() {
        let request = |server: &str| {
            from_str::<Value>(&format!(
                r#"{{"drafts":"drafts","id":"a","draft":null,"server":{server}}}"#
            ))
            .expect("valid test JSON")
        };
        for invalid in [
            "null",
            r#"{"id":"b","revision":"r1","body":null}"#,
            r#"{"id":"a","revision":"","body":"text"}"#,
            r#"{"id":"a","revision":"r1"}"#,
            r#"{"id":"a","revision":"r1","body":false}"#,
        ] {
            assert!(reconcile_row(&request(invalid)).is_err());
        }
        assert!(matches!(
            reconcile_row(&request(r#"{"id":"a","revision":"r1","body":null}"#)),
            Ok(RowStep::Apply {
                body: None,
                expected: None,
                ..
            })
        ));
    }

    #[test]
    fn retry_requires_the_same_revision_and_contents() {
        let request = |revision: &str, text: &str| {
            from_str::<Value>(&format!(
                r#"{{
                "drafts":"drafts","id":"a",
                "draft":{{"id":"a","base_rev":"r1","revision":"r2","body":"local"}},
                "server":{{"id":"a","revision":"{revision}","body":"{text}"}}
            }}"#
            ))
            .expect("valid test JSON")
        };
        assert_eq!(reconcile_row(&request("r1", "base")), Ok(RowStep::Upload));
        assert_eq!(
            reconcile_row(&request("r3", "local")),
            Ok(RowStep::Conflict)
        );
        assert_eq!(
            reconcile_row(&request("r2", "different")),
            Ok(RowStep::Conflict)
        );
        assert!(matches!(
            reconcile_row(&request("r2", "local")),
            Ok(RowStep::Apply {
                expected: Some(("r1", "r2")),
                ..
            })
        ));
    }
}
