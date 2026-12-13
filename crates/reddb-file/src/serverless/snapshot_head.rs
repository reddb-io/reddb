use super::*;

use serde_json::{json, Value as JsonValue};

pub const SERVERLESS_SNAPSHOT_HEAD_FORMAT_VERSION: u64 = 1;
pub const SERVERLESS_GENERATION_HEAD_FORMAT_VERSION: u64 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessSnapshotHead {
    pub database_key: String,
    pub holder_id: String,
    pub term: u64,
    pub lease_generation: u64,
    pub publication_sequence: u64,
    pub snapshot_key: String,
    pub generation: Option<ServerlessGenerationRef>,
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
    let format_version = if head.generation.is_some() {
        SERVERLESS_GENERATION_HEAD_FORMAT_VERSION
    } else {
        SERVERLESS_SNAPSHOT_HEAD_FORMAT_VERSION
    };
    let mut value = json!({
        "format_version": format_version,
        "database_key": head.database_key,
        "holder_id": head.holder_id,
        "term": head.term,
        "lease_generation": head.lease_generation,
        "publication_sequence": head.publication_sequence,
        "snapshot_key": head.snapshot_key,
    });
    if let Some(generation) = &head.generation {
        super::wal_archive::encode_generation_ref(value.as_object_mut().unwrap(), generation);
    }
    serde_json::to_vec(&value)
        .map_err(|err| invalid(format!("encode serverless snapshot head: {err}")))
}

pub fn decode_serverless_snapshot_head_json(bytes: &[u8]) -> RdbFileResult<ServerlessSnapshotHead> {
    let value: JsonValue = serde_json::from_slice(bytes)
        .map_err(|err| invalid(format!("decode serverless snapshot head: {err}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid("serverless snapshot head is not an object"))?;
    let format_version = json_req_u64(object, "format_version")?;
    let generation = match format_version {
        SERVERLESS_SNAPSHOT_HEAD_FORMAT_VERSION => None,
        SERVERLESS_GENERATION_HEAD_FORMAT_VERSION => {
            Some(super::wal_archive::decode_generation_ref(object)?)
        }
        _ => {
            return Err(invalid(format!(
                "unsupported serverless snapshot head version {format_version}"
            )));
        }
    };
    Ok(ServerlessSnapshotHead {
        database_key: json_req_str(object, "database_key")?,
        holder_id: json_req_str(object, "holder_id")?,
        term: json_req_u64(object, "term")?,
        lease_generation: json_req_u64(object, "lease_generation")?,
        publication_sequence: json_req_u64(object, "publication_sequence")?,
        snapshot_key: json_req_str(object, "snapshot_key")?,
        generation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_and_generation_heads_round_trip() {
        let head = ServerlessSnapshotHead {
            database_key: "databases/main.rdb".to_string(),
            holder_id: "writer-a".to_string(),
            term: 3,
            lease_generation: 7,
            publication_sequence: 11,
            snapshot_key: "databases/main.rdb.serverless/snapshots/7/11.rdb".to_string(),
            generation: None,
        };
        let decoded = decode_serverless_snapshot_head_json(
            &encode_serverless_snapshot_head_json(&head).unwrap(),
        )
        .unwrap();
        assert_eq!(decoded, head);
        assert_eq!(decoded.fencing_token(), (3, 7));

        let gen_head = ServerlessSnapshotHead {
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
            ..head
        };
        let bytes = encode_serverless_snapshot_head_json(&gen_head).unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        assert!(text.contains("\"format_version\":2"), "{text}");
        assert_eq!(
            decode_serverless_snapshot_head_json(&bytes).unwrap(),
            gen_head
        );
    }
}
