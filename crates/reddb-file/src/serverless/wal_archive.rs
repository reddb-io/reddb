//! Remote WAL archive and physical generation codecs for serverless writers.
//!
//! A serverless writer keeps data and WAL on its local disk. The bucket holds
//! recovery copies only:
//!
//! * immutable, numbered **WAL segments** — batches of logical WAL frames
//!   copied from the local commit WAL, numbered by a monotonic *stream LSN*
//!   that survives local checkpoints;
//! * immutable **generations** — checkpoint-consistent copies of every file
//!   needed to reopen the store, plus the stream LSN they include;
//! * the CAS-guarded `HEAD.json` naming the current generation and the
//!   epochs (writer claims) that own each stream LSN range.
//!
//! Restore downloads a generation, then replays only the segments after the
//! generation's stream LSN. Every segment carries a SHA-256 trailer and the
//! digest of the previous segment so a corrupted, missing, or foreign segment
//! is detected before the store opens.

use serde_json::{Map as JsonMap, Value as JsonValue};
use sha2::{Digest, Sha256};

use crate::embedded::{RdbFileError, RdbFileResult};

pub const SERVERLESS_WAL_SEGMENT_MAGIC: &[u8; 8] = b"RDBWSEG1";
pub const SERVERLESS_WAL_SEGMENT_VERSION: u16 = 1;
pub const SERVERLESS_GENERATION_MANIFEST_FORMAT_VERSION: u64 = 1;
const SEGMENT_HEADER_BYTES: usize = 8 + 2 + 2 + 8 + 8 + 8 + 8 + 1 + 32 + 8;
const SEGMENT_TRAILER_BYTES: usize = 32;
/// Hard cap for one archived frame. The local WAL rejects larger frames long
/// before this; the cap only keeps a corrupted length from allocating.
const MAX_ARCHIVED_FRAME_BYTES: u32 = 1 << 30;

/// One writer claim's ownership of the archive stream. A claim owns every
/// stream LSN from `start_lsn` up to the next claim's `start_lsn`. Segments a
/// stale writer uploads after a successor claimed the head are therefore never
/// selected by restore, even though their object keys are distinct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerlessWalEpoch {
    pub epoch: u64,
    pub start_lsn: u64,
}

/// Generation pointer carried by a format-2 `HEAD.json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessGenerationRef {
    pub manifest_key: String,
    /// Last stream LSN whose effects the generation's files contain.
    pub wal_lsn: u64,
    /// Ordered claim history, oldest first.
    pub wal_epochs: Vec<ServerlessWalEpoch>,
}

impl ServerlessGenerationRef {
    /// Owner epoch for one stream LSN, or `None` when no claim covers it.
    pub fn owner_of(&self, lsn: u64) -> Option<u64> {
        self.wal_epochs
            .iter()
            .rev()
            .find(|claim| claim.start_lsn <= lsn)
            .map(|claim| claim.epoch)
    }

    /// First LSN past the range owned by `epoch`, or `None` when it is the
    /// current (open-ended) owner.
    pub fn owned_end(&self, epoch: u64) -> Option<u64> {
        let index = self.wal_epochs.iter().position(|e| e.epoch == epoch)?;
        self.wal_epochs.get(index + 1).map(|next| next.start_lsn)
    }
}

/// Decoded header of one archived WAL segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessWalSegmentHeader {
    /// Version byte of the local WAL file the frames were copied from. Frames
    /// are only replayable into a WAL file with the same version.
    pub wal_format_version: u8,
    pub epoch: u64,
    pub first_lsn: u64,
    pub last_lsn: u64,
    pub prev_sha256: Option<[u8; 32]>,
}

/// A verified segment: header, raw WAL frames in stream order, and the
/// segment's own SHA-256 (the value the next segment links to).
#[derive(Debug, Clone)]
pub struct ServerlessWalSegment {
    pub header: ServerlessWalSegmentHeader,
    pub frames: Vec<Vec<u8>>,
    pub sha256: [u8; 32],
}

/// Encode an archived segment. `payload` is the concatenation of
/// `u32 little-endian length || frame bytes` entries, exactly as the
/// archive tap accumulates them; `frame_count` must equal the number of
/// entries and `last_lsn - first_lsn + 1`.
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
    out.extend_from_slice(&header.epoch.to_le_bytes());
    out.extend_from_slice(&header.first_lsn.to_le_bytes());
    out.extend_from_slice(&header.last_lsn.to_le_bytes());
    out.extend_from_slice(&frame_count.to_le_bytes());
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

/// Decode and verify one archived segment. Fails closed on a bad magic,
/// version, trailer digest, frame count, or truncated frame.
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
        return Err(invalid(&format!(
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
    let mut prev = [0u8; 32];
    prev.copy_from_slice(&body[45..77]);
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
        if payload.len() - cursor < 4 {
            return Err(invalid("archived WAL segment frame header is truncated"));
        }
        let len = u32::from_le_bytes([
            payload[cursor],
            payload[cursor + 1],
            payload[cursor + 2],
            payload[cursor + 3],
        ]);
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

/// Append one frame to an archive payload buffer.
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

/// Parse `(epoch, first_lsn, last_lsn)` from a segment key produced by
/// [`serverless_wal_segment_key`]. Any other object under the prefix returns
/// `None` and is ignored by restore.
pub fn parse_serverless_wal_segment_key(key: &str) -> Option<(u64, u64, u64)> {
    let rest = &key[key.rfind(".serverless/wal/")? + ".serverless/wal/".len()..];
    let (epoch, file) = rest.split_once('/')?;
    let range = file.strip_suffix(".seg")?;
    let (first, last) = range.split_once('-')?;
    if epoch.len() != 20 || first.len() != 20 || last.len() != 20 {
        return None;
    }
    Some((epoch.parse().ok()?, first.parse().ok()?, last.parse().ok()?))
}

/// Prefix for one generation's objects. `nonce` keeps a retry after a crash
/// between upload and head claim from colliding with its own leftovers.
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

/// What a generation file is, so restore can place it next to a data path
/// whose file name differs from the writer's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerlessGenerationFileRole {
    /// The paged main data file.
    Data,
    /// The local commit WAL as of the generation cut (logical frames only).
    Wal,
    /// A file below the `<data>.red/` support directory.
    Support,
    /// A file below the `<data>.ops/` operational directory.
    Operational,
    /// The physical metadata JSON sidecar.
    MetadataJson,
    /// The physical metadata binary sidecar.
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
    /// Path relative to the role's directory; empty for single-file roles.
    pub relative_path: String,
    pub key: String,
    pub size: u64,
    pub sha256: String,
}

/// Immutable description of one physical generation.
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

/// Reject relative paths that could escape the restore directory.
pub fn validate_serverless_generation_relative_path(path: &str) -> RdbFileResult<()> {
    if path.is_empty() {
        return Ok(());
    }
    let bad = path.starts_with('/')
        || path.contains('\\')
        || path.contains('\0')
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..");
    if bad {
        return Err(invalid(&format!(
            "generation file path '{path}' is not a safe relative path"
        )));
    }
    Ok(())
}

pub fn encode_serverless_generation_manifest_json(
    manifest: &ServerlessGenerationManifest,
) -> RdbFileResult<Vec<u8>> {
    let mut object = JsonMap::new();
    object.insert(
        "format_version".into(),
        JsonValue::Number(SERVERLESS_GENERATION_MANIFEST_FORMAT_VERSION.into()),
    );
    object.insert(
        "database_key".into(),
        JsonValue::String(manifest.database_key.clone()),
    );
    object.insert("epoch".into(), JsonValue::Number(manifest.epoch.into()));
    object.insert(
        "sequence".into(),
        JsonValue::Number(manifest.sequence.into()),
    );
    object.insert("wal_lsn".into(), JsonValue::Number(manifest.wal_lsn.into()));
    object.insert(
        "wal_prev_sha256".into(),
        manifest
            .wal_prev_sha256
            .map(|sha| JsonValue::String(serverless_sha256_hex(&sha)))
            .unwrap_or(JsonValue::Null),
    );
    object.insert(
        "created_at_ms".into(),
        JsonValue::Number(manifest.created_at_ms.into()),
    );
    let files = manifest
        .files
        .iter()
        .map(|file| {
            let mut entry = JsonMap::new();
            entry.insert("role".into(), JsonValue::String(file.role.as_str().into()));
            entry.insert("path".into(), JsonValue::String(file.relative_path.clone()));
            entry.insert("key".into(), JsonValue::String(file.key.clone()));
            entry.insert("size".into(), JsonValue::Number(file.size.into()));
            entry.insert("sha256".into(), JsonValue::String(file.sha256.clone()));
            JsonValue::Object(entry)
        })
        .collect();
    object.insert("files".into(), JsonValue::Array(files));
    serde_json::to_vec(&JsonValue::Object(object))
        .map_err(|err| invalid(&format!("encode generation manifest: {err}")))
}

pub fn decode_serverless_generation_manifest_json(
    bytes: &[u8],
) -> RdbFileResult<ServerlessGenerationManifest> {
    let value: JsonValue = serde_json::from_slice(bytes)
        .map_err(|err| invalid(&format!("decode generation manifest: {err}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid("generation manifest is not an object"))?;
    let version = required_u64(object, "format_version")?;
    if version != SERVERLESS_GENERATION_MANIFEST_FORMAT_VERSION {
        return Err(invalid(&format!(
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
        let role_raw = required_string(entry, "role")?;
        let role = ServerlessGenerationFileRole::parse(&role_raw)
            .ok_or_else(|| invalid(&format!("unknown generation file role '{role_raw}'")))?;
        let relative_path = required_string(entry, "path")?;
        validate_serverless_generation_relative_path(&relative_path)?;
        let sha256 = required_string(entry, "sha256")?;
        parse_serverless_sha256_hex(&sha256)?;
        files.push(ServerlessGenerationFile {
            role,
            relative_path,
            key: required_string(entry, "key")?,
            size: required_u64(entry, "size")?,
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
        database_key: required_string(object, "database_key")?,
        epoch: required_u64(object, "epoch")?,
        sequence: required_u64(object, "sequence")?,
        wal_lsn: required_u64(object, "wal_lsn")?,
        wal_prev_sha256,
        created_at_ms: required_u64(object, "created_at_ms")?,
        files,
    })
}

pub fn serverless_sha256_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

pub fn parse_serverless_sha256_hex(raw: &str) -> RdbFileResult<[u8; 32]> {
    if raw.len() != 64 {
        return Err(invalid("sha256 digest must be 64 hex characters"));
    }
    let mut out = [0u8; 32];
    for (index, chunk) in raw.as_bytes().chunks(2).enumerate() {
        let text = std::str::from_utf8(chunk).map_err(|_| invalid("sha256 digest is not hex"))?;
        out[index] =
            u8::from_str_radix(text, 16).map_err(|_| invalid("sha256 digest is not hex"))?;
    }
    Ok(out)
}

pub(super) fn encode_generation_ref(
    object: &mut JsonMap<String, JsonValue>,
    generation: &ServerlessGenerationRef,
) {
    object.insert(
        "generation_manifest_key".into(),
        JsonValue::String(generation.manifest_key.clone()),
    );
    object.insert(
        "generation_wal_lsn".into(),
        JsonValue::Number(generation.wal_lsn.into()),
    );
    object.insert(
        "wal_epochs".into(),
        JsonValue::Array(
            generation
                .wal_epochs
                .iter()
                .map(|claim| {
                    let mut entry = JsonMap::new();
                    entry.insert("epoch".into(), JsonValue::Number(claim.epoch.into()));
                    entry.insert(
                        "start_lsn".into(),
                        JsonValue::Number(claim.start_lsn.into()),
                    );
                    JsonValue::Object(entry)
                })
                .collect(),
        ),
    );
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
            epoch: required_u64(entry, "epoch")?,
            start_lsn: required_u64(entry, "start_lsn")?,
        });
    }
    if wal_epochs.is_empty() {
        return Err(invalid("wal_epochs must not be empty"));
    }
    if wal_epochs
        .windows(2)
        .any(|pair| pair[1].epoch <= pair[0].epoch || pair[1].start_lsn < pair[0].start_lsn)
    {
        return Err(invalid("wal_epochs must increase monotonically"));
    }
    Ok(ServerlessGenerationRef {
        manifest_key: required_string(object, "generation_manifest_key")?,
        wal_lsn: required_u64(object, "generation_wal_lsn")?,
        wal_epochs,
    })
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    let mut raw = [0u8; 8];
    raw.copy_from_slice(&bytes[offset..offset + 8]);
    u64::from_le_bytes(raw)
}

fn required_string(object: &JsonMap<String, JsonValue>, field: &str) -> RdbFileResult<String> {
    object
        .get(field)
        .and_then(JsonValue::as_str)
        .map(ToString::to_string)
        .ok_or_else(|| invalid(&format!("missing {field}")))
}

fn required_u64(object: &JsonMap<String, JsonValue>, field: &str) -> RdbFileResult<u64> {
    object
        .get(field)
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| invalid(&format!("missing {field}")))
}

fn invalid(message: &str) -> RdbFileError {
    RdbFileError::InvalidOperation(message.to_string())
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
    fn segment_round_trips_and_links_previous_digest() {
        let (first, first_sha) = segment(1, &[b"alpha", b"beta"], None);
        let (second, _) = segment(3, &[b"gamma"], Some(first_sha));
        let decoded_first = decode_serverless_wal_segment(&first).expect("decode first");
        assert_eq!(
            decoded_first.frames,
            vec![b"alpha".to_vec(), b"beta".to_vec()]
        );
        assert_eq!(decoded_first.sha256, first_sha);
        let decoded_second = decode_serverless_wal_segment(&second).expect("decode second");
        assert_eq!(decoded_second.header.prev_sha256, Some(first_sha));
        assert_eq!(decoded_second.header.first_lsn, 3);
    }

    #[test]
    fn corrupted_segment_fails_closed() {
        let (mut bytes, _) = segment(1, &[b"alpha", b"beta"], None);
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0x40;
        let err = decode_serverless_wal_segment(&bytes).expect_err("corruption detected");
        assert!(err.to_string().contains("checksum"), "{err}");
        let (bytes, _) = segment(1, &[b"alpha"], None);
        assert!(decode_serverless_wal_segment(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn segment_keys_sort_and_parse() {
        let key = serverless_wal_segment_key("db/main.rdb", 7, 11, 42);
        assert_eq!(parse_serverless_wal_segment_key(&key), Some((7, 11, 42)));
        let later = serverless_wal_segment_key("db/main.rdb", 7, 43, 50);
        assert!(key < later, "zero padding keeps lexical == numeric order");
        assert_eq!(
            parse_serverless_wal_segment_key("db/main.rdb.serverless/wal/x/y.seg"),
            None
        );
    }

    #[test]
    fn generation_manifest_round_trips_and_rejects_escape() {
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
        let decoded = decode_serverless_generation_manifest_json(
            &encode_serverless_generation_manifest_json(&manifest).expect("encode"),
        )
        .expect("decode");
        assert_eq!(decoded, manifest);
        assert!(validate_serverless_generation_relative_path("../x").is_err());
        assert!(validate_serverless_generation_relative_path("/etc/passwd").is_err());
        assert!(validate_serverless_generation_relative_path("a//b").is_err());
    }

    #[test]
    fn epoch_ownership_selects_the_latest_claim() {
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
        assert_eq!(generation.owner_of(500), Some(1));
        assert_eq!(generation.owner_of(501), Some(4));
        assert_eq!(generation.owned_end(1), Some(501));
        assert_eq!(generation.owned_end(4), None);
    }
}
