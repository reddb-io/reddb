use super::*;

use serde_json::{Map as JsonMap, Value as JsonValue};

pub const SERVERLESS_SNAPSHOT_HEAD_FORMAT_VERSION: u64 = 1;
/// Head format that points at a physical generation plus the archived WAL
/// stream. Binaries that only know format 1 refuse it instead of hydrating the
/// generation's data file without its WAL.
pub const SERVERLESS_GENERATION_HEAD_FORMAT_VERSION: u64 = 2;

/// Canonical pointer for lease-fenced serverless snapshot publication.
///
/// Snapshot payloads are immutable. Writers compete only on this small head
/// object with backend CAS, so a writer from an older lease generation may
/// finish its payload upload but cannot make that payload current.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessSnapshotHead {
    pub database_key: String,
    pub holder_id: String,
    pub term: u64,
    pub lease_generation: u64,
    pub publication_sequence: u64,
    pub snapshot_key: String,
    /// Physical generation and WAL stream ownership (format 2). `None` for a
    /// single-file snapshot head (format 1).
    pub generation: Option<ServerlessGenerationRef>,
    /// Random id of the claim that owns this head. The data folder of the
    /// owner keeps it too. `None` when an older version wrote the head: it
    /// drops fields it doesn't know.
    pub claim_id: Option<String>,
}

impl ServerlessSnapshotHead {
    pub fn fencing_token(&self) -> (u64, u64) {
        (self.term, self.lease_generation)
    }
}

pub fn serverless_snapshot_head_key(database_key: &str) -> String {
    format!("{database_key}.serverless/HEAD.json")
}

pub fn serverless_snapshot_key(
    database_key: &str,
    lease_generation: u64,
    publication_sequence: u64,
) -> String {
    format!("{database_key}.serverless/snapshots/{lease_generation}/{publication_sequence}.rdb")
}

pub fn encode_serverless_snapshot_head_json(
    head: &ServerlessSnapshotHead,
) -> RdbFileResult<Vec<u8>> {
    let mut object = JsonMap::new();
    let format_version = if head.generation.is_some() {
        SERVERLESS_GENERATION_HEAD_FORMAT_VERSION
    } else {
        SERVERLESS_SNAPSHOT_HEAD_FORMAT_VERSION
    };
    object.insert(
        "format_version".to_string(),
        JsonValue::Number(format_version.into()),
    );
    object.insert(
        "database_key".to_string(),
        JsonValue::String(head.database_key.clone()),
    );
    object.insert(
        "holder_id".to_string(),
        JsonValue::String(head.holder_id.clone()),
    );
    object.insert("term".to_string(), JsonValue::Number(head.term.into()));
    object.insert(
        "lease_generation".to_string(),
        JsonValue::Number(head.lease_generation.into()),
    );
    object.insert(
        "publication_sequence".to_string(),
        JsonValue::Number(head.publication_sequence.into()),
    );
    object.insert(
        "snapshot_key".to_string(),
        JsonValue::String(head.snapshot_key.clone()),
    );
    if let Some(claim_id) = &head.claim_id {
        object.insert("claim_id".to_string(), JsonValue::String(claim_id.clone()));
    }
    if let Some(generation) = &head.generation {
        super::wal_archive::encode_generation_ref(&mut object, generation);
    }
    serde_json::to_vec(&JsonValue::Object(object)).map_err(|err| {
        RdbFileError::InvalidOperation(format!("encode serverless snapshot head: {err}"))
    })
}

pub fn decode_serverless_snapshot_head_json(bytes: &[u8]) -> RdbFileResult<ServerlessSnapshotHead> {
    let value: JsonValue = serde_json::from_slice(bytes).map_err(|err| {
        RdbFileError::InvalidOperation(format!("decode serverless snapshot head: {err}"))
    })?;
    let object = value.as_object().ok_or_else(|| {
        RdbFileError::InvalidOperation("serverless snapshot head is not an object".into())
    })?;
    let format_version = required_u64(object, "format_version")?;
    let generation = match format_version {
        SERVERLESS_SNAPSHOT_HEAD_FORMAT_VERSION => None,
        SERVERLESS_GENERATION_HEAD_FORMAT_VERSION => {
            Some(super::wal_archive::decode_generation_ref(object)?)
        }
        _ => {
            return Err(RdbFileError::InvalidOperation(format!(
                "unsupported serverless snapshot head version {format_version}"
            )));
        }
    };
    Ok(ServerlessSnapshotHead {
        database_key: required_string(object, "database_key")?,
        holder_id: required_string(object, "holder_id")?,
        term: required_u64(object, "term")?,
        lease_generation: required_u64(object, "lease_generation")?,
        publication_sequence: required_u64(object, "publication_sequence")?,
        snapshot_key: required_string(object, "snapshot_key")?,
        generation,
        claim_id: object
            .get("claim_id")
            .and_then(JsonValue::as_str)
            .map(ToString::to_string),
    })
}

fn required_string(object: &JsonMap<String, JsonValue>, field: &str) -> RdbFileResult<String> {
    object
        .get(field)
        .and_then(JsonValue::as_str)
        .map(ToString::to_string)
        .ok_or_else(|| RdbFileError::InvalidOperation(format!("missing {field}")))
}

fn required_u64(object: &JsonMap<String, JsonValue>, field: &str) -> RdbFileResult<u64> {
    object
        .get(field)
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| RdbFileError::InvalidOperation(format!("missing {field}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_head_round_trips_with_fencing_token() {
        let head = ServerlessSnapshotHead {
            database_key: "databases/main.rdb".to_string(),
            holder_id: "writer-a".to_string(),
            term: 3,
            lease_generation: 7,
            publication_sequence: 11,
            snapshot_key: "databases/main.rdb.serverless/snapshots/7/11.rdb".to_string(),
            generation: None,
            claim_id: Some("claim-a".to_string()),
        };

        let decoded = decode_serverless_snapshot_head_json(
            &encode_serverless_snapshot_head_json(&head).expect("encode head"),
        )
        .expect("decode head");

        assert_eq!(decoded, head);
        assert_eq!(decoded.fencing_token(), (3, 7));
    }

    #[test]
    fn generation_head_uses_format_two_and_round_trips() {
        let head = ServerlessSnapshotHead {
            database_key: "databases/main.rdb".to_string(),
            holder_id: "writer-b".to_string(),
            term: 1,
            lease_generation: 2,
            publication_sequence: 5,
            snapshot_key: "databases/main.rdb.serverless/generations/x/data".to_string(),
            generation: Some(ServerlessGenerationRef {
                manifest_key: "databases/main.rdb.serverless/generations/x/MANIFEST.json".into(),
                wal_lsn: 40,
                wal_epochs: vec![
                    ServerlessWalEpoch {
                        epoch: 1,
                        start_lsn: 1,
                    },
                    ServerlessWalEpoch {
                        epoch: 5,
                        start_lsn: 41,
                    },
                ],
            }),
            claim_id: None,
        };
        let bytes = encode_serverless_snapshot_head_json(&head).expect("encode head");
        let text = String::from_utf8(bytes.clone()).expect("utf8");
        assert!(text.contains("\"format_version\":2"), "{text}");
        assert_eq!(
            decode_serverless_snapshot_head_json(&bytes).expect("decode head"),
            head
        );
    }
}
