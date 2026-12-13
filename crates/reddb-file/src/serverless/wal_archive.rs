//! Remote WAL archive and physical generation codecs for serverless writers.

use serde_json::{json, Map as JsonMap, Value as JsonValue};
use sha2::{Digest, Sha256};

use super::{invalid, json_req_str, json_req_u64};
use crate::embedded::RdbFileResult;

pub const SERVERLESS_WAL_SEGMENT_MAGIC: &[u8; 8] = b"RDBWSEG1";
pub const SERVERLESS_WAL_SEGMENT_VERSION: u16 = 1;
pub const SERVERLESS_GENERATION_MANIFEST_FORMAT_VERSION: u64 = 1;
const SEGMENT_HEADER_BYTES: usize = 8 + 2 + 2 + 8 + 8 + 8 + 8 + 1 + 32 + 8;
const SEGMENT_TRAILER_BYTES: usize = 32;
const MAX_ARCHIVED_FRAME_BYTES: u32 = 1 << 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerlessWalEpoch {
    pub epoch: u64,
    pub start_lsn: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessGenerationRef {
    pub manifest_key: String,
    pub wal_lsn: u64,
    pub wal_epochs: Vec<ServerlessWalEpoch>,
}

impl ServerlessGenerationRef {
    pub fn owner_of(&self, lsn: u64) -> Option<u64> {
        self.wal_epochs
            .iter()
            .rev()
            .find(|claim| claim.start_lsn <= lsn)
            .map(|claim| claim.epoch)
    }

    pub fn owned_end(&self, epoch: u64) -> Option<u64> {
        let index = self.wal_epochs.iter().position(|e| e.epoch == epoch)?;
        self.wal_epochs.get(index + 1).map(|next| next.start_lsn)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessWalSegmentHeader {
    pub wal_format_version: u8,
    pub epoch: u64,
    pub first_lsn: u64,
    pub last_lsn: u64,
    pub prev_sha256: Option<[u8; 32]>,
}

#[derive(Debug, Clone)]
pub struct ServerlessWalSegment {
    pub header: ServerlessWalSegmentHeader,
    pub frames: Vec<Vec<u8>>,
    pub sha256: [u8; 32],
}

pub fn encode_serverless_wal_segment(
    header: &ServerlessWalSegmentHeader,
    frame_count: u64,
    payload: &[u8],
) -> RdbFileResult<(Vec<u8>, [u8; 32])> {
    if frame_count == 0 || header.last_lsn < header.first_lsn {
        return Err(invalid("archived WAL segment must contain frames"));
    }
    if header.last_lsn - header.first_lsn + 1 != frame_count {
        return Err(invalid(
            "archived WAL segment LSN range differs from frame count",
        ));
    }
    let mut out = Vec::with_capacity(SEGMENT_HEADER_BYTES + payload.len() + SEGMENT_TRAILER_BYTES);
    out.extend_from_slice(SERVERLESS_WAL_SEGMENT_MAGIC);
    out.extend_from_slice(&SERVERLESS_WAL_SEGMENT_VERSION.to_le_bytes());
    out.extend_from_slice(&u16::from(header.wal_format_version).to_le_bytes());
    for v in [header.epoch, header.first_lsn, header.last_lsn, frame_count] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    match header.prev_sha256 {
        Some(prev) => {
            out.push(1);
            out.extend_from_slice(&prev);
        }
        None => {
            out.push(0);
            out.extend_from_slice(&[0u8; 32]);
        }
    }
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(payload);
    let digest: [u8; 32] = Sha256::digest(&out).into();
    out.extend_from_slice(&digest);
    Ok((out, digest))
}

pub fn decode_serverless_wal_segment(bytes: &[u8]) -> RdbFileResult<ServerlessWalSegment> {
    if bytes.len() < SEGMENT_HEADER_BYTES + SEGMENT_TRAILER_BYTES {
        return Err(invalid("archived WAL segment is truncated"));
    }
    let (body, trailer) = bytes.split_at(bytes.len() - SEGMENT_TRAILER_BYTES);
    let digest: [u8; 32] = Sha256::digest(body).into();
    if digest.as_slice() != trailer {
        return Err(invalid("archived WAL segment checksum mismatch"));
    }
    if &body[0..8] != SERVERLESS_WAL_SEGMENT_MAGIC {
        return Err(invalid("archived WAL segment magic mismatch"));
    }
    let version = u16::from_le_bytes([body[8], body[9]]);
    if version != SERVERLESS_WAL_SEGMENT_VERSION {
        return Err(invalid(format!(
            "unsupported archived WAL segment version {version}"
        )));
    }
    let flags = u16::from_le_bytes([body[10], body[11]]);
    let wal_format_version =
        u8::try_from(flags).map_err(|_| invalid("archived WAL segment flags are invalid"))?;
    let epoch = read_u64(body, 12);
    let first_lsn = read_u64(body, 20);
    let last_lsn = read_u64(body, 28);
    let frame_count = read_u64(body, 36);
    let prev_present = body[44];
    let prev: [u8; 32] = body[45..77].try_into().unwrap();
    let payload_len = read_u64(body, 77);
    let payload = &body[SEGMENT_HEADER_BYTES..];
    if payload.len() as u64 != payload_len {
        return Err(invalid("archived WAL segment payload length mismatch"));
    }
    if frame_count == 0 || last_lsn < first_lsn || last_lsn - first_lsn + 1 != frame_count {
        return Err(invalid("archived WAL segment LSN range is inconsistent"));
    }
    let mut frames = Vec::with_capacity(usize::try_from(frame_count).unwrap_or(0).min(1 << 20));
    let mut cursor = 0usize;
    while cursor < payload.len() {
        let len_slice = payload
            .get(cursor..cursor + 4)
            .ok_or_else(|| invalid("archived WAL segment frame header is truncated"))?;
        let len = u32::from_le_bytes(len_slice.try_into().unwrap());
        if len == 0 || len > MAX_ARCHIVED_FRAME_BYTES {
            return Err(invalid("archived WAL segment frame length is invalid"));
        }
        cursor += 4;
        let end = cursor
            .checked_add(len as usize)
            .filter(|end| *end <= payload.len())
            .ok_or_else(|| invalid("archived WAL segment frame is truncated"))?;
        frames.push(payload[cursor..end].to_vec());
        cursor = end;
    }
    if frames.len() as u64 != frame_count {
        return Err(invalid("archived WAL segment frame count mismatch"));
    }
    Ok(ServerlessWalSegment {
        header: ServerlessWalSegmentHeader {
            wal_format_version,
            epoch,
            first_lsn,
            last_lsn,
            prev_sha256: (prev_present == 1).then_some(prev),
        },
        frames,
        sha256: digest,
    })
}

pub fn push_serverless_wal_segment_frame(payload: &mut Vec<u8>, frame: &[u8]) {
    payload.extend_from_slice(&(frame.len() as u32).to_le_bytes());
    payload.extend_from_slice(frame);
}

pub fn serverless_root_key(database_key: &str) -> String {
    format!("{database_key}.serverless/")
}

pub fn serverless_wal_prefix(database_key: &str) -> String {
    format!("{database_key}.serverless/wal/")
}

pub fn serverless_wal_epoch_prefix(database_key: &str, epoch: u64) -> String {
    format!("{database_key}.serverless/wal/{epoch:020}/")
}

pub fn serverless_wal_segment_key(
    database_key: &str,
    epoch: u64,
    first_lsn: u64,
    last_lsn: u64,
) -> String {
    format!(
        "{}{first_lsn:020}-{last_lsn:020}.seg",
        serverless_wal_epoch_prefix(database_key, epoch)
    )
}

pub fn parse_serverless_wal_segment_key(key: &str) -> Option<(u64, u64, u64)> {
    let rest = &key[key.rfind(".serverless/wal/")? + ".serverless/wal/".len()..];
    let (epoch, file) = rest.split_once('/')?;
    let (first, last) = file.strip_suffix(".seg")?.split_once('-')?;
    if epoch.len() != 20 || first.len() != 20 || last.len() != 20 {
        return None;
    }
    Some((epoch.parse().ok()?, first.parse().ok()?, last.parse().ok()?))
}

pub fn serverless_generation_prefix(
    database_key: &str,
    epoch: u64,
    sequence: u64,
    nonce: &str,
) -> String {
    format!("{database_key}.serverless/generations/{epoch:020}/{sequence:020}-{nonce}/")
}

pub fn serverless_generations_root(database_key: &str) -> String {
    format!("{database_key}.serverless/generations/")
}

pub fn serverless_generation_manifest_key(generation_prefix: &str) -> String {
    format!("{generation_prefix}MANIFEST.json")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerlessGenerationFileRole {
    Data,
    Wal,
    Support,
    Operational,
    MetadataJson,
    MetadataBinary,
}

impl ServerlessGenerationFileRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::Wal => "wal",
            Self::Support => "support",
            Self::Operational => "ops",
            Self::MetadataJson => "meta-json",
            Self::MetadataBinary => "meta-binary",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "data" => Self::Data,
            "wal" => Self::Wal,
            "support" => Self::Support,
            "ops" => Self::Operational,
            "meta-json" => Self::MetadataJson,
            "meta-binary" => Self::MetadataBinary,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessGenerationFile {
    pub role: ServerlessGenerationFileRole,
    pub relative_path: String,
    pub key: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessGenerationManifest {
    pub database_key: String,
    pub epoch: u64,
    pub sequence: u64,
    pub wal_lsn: u64,
    pub wal_prev_sha256: Option<[u8; 32]>,
    pub created_at_ms: u64,
    pub files: Vec<ServerlessGenerationFile>,
}

impl ServerlessGenerationManifest {
    pub fn total_bytes(&self) -> u64 {
        self.files.iter().map(|file| file.size).sum()
    }
}

pub fn validate_serverless_generation_relative_path(path: &str) -> RdbFileResult<()> {
    if path.is_empty() {
        return Ok(());
    }
    let bad = path.starts_with('/')
        || path.contains('\\')
        || path.contains('\0')
        || path
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..");
    if bad {
        return Err(invalid(format!(
            "generation file path '{path}' is not a safe relative path"
        )));
    }
    Ok(())
}

pub fn encode_serverless_generation_manifest_json(
    manifest: &ServerlessGenerationManifest,
) -> RdbFileResult<Vec<u8>> {
    let wal_prev = manifest.wal_prev_sha256.map(|s| serverless_sha256_hex(&s));
    let files: Vec<_> = manifest
        .files
        .iter()
        .map(|f| {
            json!({
                "role": f.role.as_str(),
                "path": f.relative_path,
                "key": f.key,
                "size": f.size,
                "sha256": f.sha256,
            })
        })
        .collect();
    let value = json!({
        "format_version": SERVERLESS_GENERATION_MANIFEST_FORMAT_VERSION,
        "database_key": manifest.database_key,
        "epoch": manifest.epoch,
        "sequence": manifest.sequence,
        "wal_lsn": manifest.wal_lsn,
        "wal_prev_sha256": wal_prev,
        "created_at_ms": manifest.created_at_ms,
        "files": files,
    });
    serde_json::to_vec(&value).map_err(|err| invalid(format!("encode generation manifest: {err}")))
}

pub fn decode_serverless_generation_manifest_json(
    bytes: &[u8],
) -> RdbFileResult<ServerlessGenerationManifest> {
    let value: JsonValue = serde_json::from_slice(bytes)
        .map_err(|err| invalid(format!("decode generation manifest: {err}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid("generation manifest is not an object"))?;
    let version = json_req_u64(object, "format_version")?;
    if version != SERVERLESS_GENERATION_MANIFEST_FORMAT_VERSION {
        return Err(invalid(format!(
            "unsupported generation manifest version {version}"
        )));
    }
    let wal_prev_sha256 = match object.get("wal_prev_sha256") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::String(raw)) => Some(parse_serverless_sha256_hex(raw)?),
        Some(_) => return Err(invalid("generation manifest wal_prev_sha256 is invalid")),
    };
    let mut files = Vec::new();
    for entry in object
        .get("files")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| invalid("generation manifest has no files"))?
    {
        let entry = entry
            .as_object()
            .ok_or_else(|| invalid("generation manifest file is not an object"))?;
        let role_raw = json_req_str(entry, "role")?;
        let role = ServerlessGenerationFileRole::parse(&role_raw)
            .ok_or_else(|| invalid(format!("unknown generation file role '{role_raw}'")))?;
        let relative_path = json_req_str(entry, "path")?;
        validate_serverless_generation_relative_path(&relative_path)?;
        let sha256 = json_req_str(entry, "sha256")?;
        parse_serverless_sha256_hex(&sha256)?;
        files.push(ServerlessGenerationFile {
            role,
            relative_path,
            key: json_req_str(entry, "key")?,
            size: json_req_u64(entry, "size")?,
            sha256,
        });
    }
    if files
        .iter()
        .filter(|file| file.role == ServerlessGenerationFileRole::Data)
        .count()
        != 1
    {
        return Err(invalid(
            "generation manifest must name exactly one data file",
        ));
    }
    Ok(ServerlessGenerationManifest {
        database_key: json_req_str(object, "database_key")?,
        epoch: json_req_u64(object, "epoch")?,
        sequence: json_req_u64(object, "sequence")?,
        wal_lsn: json_req_u64(object, "wal_lsn")?,
        wal_prev_sha256,
        created_at_ms: json_req_u64(object, "created_at_ms")?,
        files,
    })
}

pub fn serverless_sha256_hex(bytes: &[u8]) -> String {
    hex::encode(bytes)
}

pub fn parse_serverless_sha256_hex(raw: &str) -> RdbFileResult<[u8; 32]> {
    invalid_if!(raw.len() != 64, "sha256 digest must be 64 hex characters");
    let mut out = [0u8; 32];
    hex::decode_to_slice(raw, &mut out).map_err(|_| invalid("sha256 digest is not hex"))?;
    Ok(out)
}

pub(super) fn encode_generation_ref(
    object: &mut JsonMap<String, JsonValue>,
    generation: &ServerlessGenerationRef,
) {
    let epochs: Vec<_> = generation
        .wal_epochs
        .iter()
        .map(|claim| json!({ "epoch": claim.epoch, "start_lsn": claim.start_lsn }))
        .collect();
    object.insert(
        "generation_manifest_key".into(),
        JsonValue::from(generation.manifest_key.as_str()),
    );
    object.insert(
        "generation_wal_lsn".into(),
        JsonValue::from(generation.wal_lsn),
    );
    object.insert("wal_epochs".into(), JsonValue::Array(epochs));
}

pub(super) fn decode_generation_ref(
    object: &JsonMap<String, JsonValue>,
) -> RdbFileResult<ServerlessGenerationRef> {
    let mut wal_epochs = Vec::new();
    for entry in object
        .get("wal_epochs")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| invalid("missing wal_epochs"))?
    {
        let entry = entry
            .as_object()
            .ok_or_else(|| invalid("wal epoch is not an object"))?;
        wal_epochs.push(ServerlessWalEpoch {
            epoch: json_req_u64(entry, "epoch")?,
            start_lsn: json_req_u64(entry, "start_lsn")?,
        });
    }
    invalid_if!(wal_epochs.is_empty(), "wal_epochs must not be empty");
    invalid_if!(
        wal_epochs
            .windows(2)
            .any(|p| p[1].epoch <= p[0].epoch || p[1].start_lsn < p[0].start_lsn),
        "wal_epochs must increase monotonically"
    );
    Ok(ServerlessGenerationRef {
        manifest_key: json_req_str(object, "generation_manifest_key")?,
        wal_lsn: json_req_u64(object, "generation_wal_lsn")?,
        wal_epochs,
    })
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment(first: u64, frames: &[&[u8]], prev: Option<[u8; 32]>) -> (Vec<u8>, [u8; 32]) {
        let mut payload = Vec::new();
        for frame in frames {
            push_serverless_wal_segment_frame(&mut payload, frame);
        }
        encode_serverless_wal_segment(
            &ServerlessWalSegmentHeader {
                wal_format_version: 3,
                epoch: 3,
                first_lsn: first,
                last_lsn: first + frames.len() as u64 - 1,
                prev_sha256: prev,
            },
            frames.len() as u64,
            &payload,
        )
        .expect("encode segment")
    }

    #[test]
    fn segment_round_trips_links_digest_and_fails_closed_on_corruption() {
        let (first, first_sha) = segment(1, &[b"alpha", b"beta"], None);
        let (second, _) = segment(3, &[b"gamma"], Some(first_sha));
        let d1 = decode_serverless_wal_segment(&first).unwrap();
        assert_eq!(d1.frames, vec![b"alpha".to_vec(), b"beta".to_vec()]);
        assert_eq!(d1.sha256, first_sha);
        let d2 = decode_serverless_wal_segment(&second).unwrap();
        assert_eq!(
            (d2.header.prev_sha256, d2.header.first_lsn),
            (Some(first_sha), 3)
        );

        let mut bad = first;
        let mid = bad.len() / 2;
        bad[mid] ^= 0x40;
        assert!(decode_serverless_wal_segment(&bad)
            .unwrap_err()
            .to_string()
            .contains("checksum"));
        let (short, _) = segment(1, &[b"alpha"], None);
        assert!(decode_serverless_wal_segment(&short[..short.len() - 1]).is_err());
    }

    #[test]
    fn keys_manifest_and_epoch_ownership_behave_canonically() {
        let key = serverless_wal_segment_key("db/main.rdb", 7, 11, 42);
        assert_eq!(parse_serverless_wal_segment_key(&key), Some((7, 11, 42)));
        assert!(key < serverless_wal_segment_key("db/main.rdb", 7, 43, 50));
        assert_eq!(
            parse_serverless_wal_segment_key("db/main.rdb.serverless/wal/x/y.seg"),
            None
        );

        let manifest = ServerlessGenerationManifest {
            database_key: "db/main.rdb".into(),
            epoch: 2,
            sequence: 9,
            wal_lsn: 120,
            wal_prev_sha256: Some([7u8; 32]),
            created_at_ms: 1,
            files: vec![
                ServerlessGenerationFile {
                    role: ServerlessGenerationFileRole::Data,
                    relative_path: String::new(),
                    key: "k/data".into(),
                    size: 10,
                    sha256: serverless_sha256_hex(&[1u8; 32]),
                },
                ServerlessGenerationFile {
                    role: ServerlessGenerationFileRole::Support,
                    relative_path: "snapshots/v.tv".into(),
                    key: "k/support/snapshots/v.tv".into(),
                    size: 3,
                    sha256: serverless_sha256_hex(&[2u8; 32]),
                },
            ],
        };
        let encoded = encode_serverless_generation_manifest_json(&manifest).unwrap();
        assert_eq!(
            decode_serverless_generation_manifest_json(&encoded).unwrap(),
            manifest
        );
        for bad_path in ["../x", "/etc/passwd", "a//b"] {
            assert!(validate_serverless_generation_relative_path(bad_path).is_err());
        }

        let generation = ServerlessGenerationRef {
            manifest_key: "m".into(),
            wal_lsn: 0,
            wal_epochs: vec![
                ServerlessWalEpoch {
                    epoch: 1,
                    start_lsn: 1,
                },
                ServerlessWalEpoch {
                    epoch: 4,
                    start_lsn: 501,
                },
            ],
        };
        assert_eq!(
            (generation.owner_of(500), generation.owner_of(501)),
            (Some(1), Some(4))
        );
        assert_eq!(
            (generation.owned_end(1), generation.owned_end(4)),
            (Some(501), None)
        );
    }
}
