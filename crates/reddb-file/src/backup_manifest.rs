//! Backup, snapshot, and archived WAL manifest contracts.
//!
//! `reddb-server` owns when artifacts are uploaded or restored. This module
//! owns the persisted manifest structs, JSON field names, sidecar key names,
//! checksum formatting, and snapshot hash computation.

use serde_json::{Map, Value as JsonValue};
use sha2::{Digest, Sha256};
use std::io;
use std::path::{Path, PathBuf};

pub const BACKUP_MANIFEST_FORMAT_VERSION: u32 = 2;

macro_rules! json_map {
    ($($k:literal => $v:expr),* $(,)?) => {{
        let mut object = Map::new();
        $(object.insert($k.into(), JsonValue::from($v));)*
        object
    }};
}

fn insert_opt<T: Into<JsonValue>>(map: &mut Map<String, JsonValue>, key: &str, value: Option<T>) {
    if let Some(v) = value {
        map.insert(key.into(), v.into());
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSegmentMeta {
    pub key: String,
    pub lsn_start: u64,
    pub lsn_end: u64,
    pub created_at: u64,
    pub size_bytes: u64,
    pub sha256: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupHead {
    pub timeline_id: String,
    pub snapshot_key: String,
    pub snapshot_id: u64,
    pub snapshot_time: u64,
    pub current_lsn: u64,
    pub last_archived_lsn: u64,
    pub wal_prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotManifest {
    pub timeline_id: String,
    pub snapshot_key: String,
    pub snapshot_id: u64,
    pub snapshot_time: u64,
    pub base_lsn: u64,
    pub schema_version: u32,
    pub format_version: u32,
    pub snapshot_sha256: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSegmentManifest {
    pub key: String,
    pub lsn_start: u64,
    pub lsn_end: u64,
    pub size_bytes: u64,
    pub created_at: u64,
    pub sha256: Option<String>,
    pub prev_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivedLogicalWalRecord {
    pub lsn: u64,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnifiedManifest {
    pub version: String,
    pub engine_version: String,
    pub latest_lsn: u64,
    pub snapshots: Vec<UnifiedSnapshotEntry>,
    pub wal_segments: Vec<UnifiedWalEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnifiedSnapshotEntry {
    pub id: u64,
    pub lsn: u64,
    pub ts: u64,
    pub bytes: u64,
    pub key: String,
    pub checksum: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnifiedWalEntry {
    pub lsn_start: u64,
    pub lsn_end: u64,
    pub key: String,
    pub bytes: u64,
    pub checksum: Option<String>,
    pub prev_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupJsonArtifact {
    pub key: String,
    pub body: Vec<u8>,
}

impl SnapshotManifest {
    pub fn compute_snapshot_sha256(snapshot_path: &Path) -> io::Result<String> {
        sha256_file_hex(snapshot_path)
    }
}

impl WalSegmentManifest {
    pub fn from_meta(meta: &WalSegmentMeta, prev_hash: Option<String>) -> Self {
        Self {
            key: meta.key.clone(),
            lsn_start: meta.lsn_start,
            lsn_end: meta.lsn_end,
            size_bytes: meta.size_bytes,
            created_at: meta.created_at,
            sha256: meta.sha256.clone(),
            prev_hash,
        }
    }
}

impl UnifiedManifest {
    pub const VERSION: &'static str = "1.0";

    pub fn new(snapshots: Vec<UnifiedSnapshotEntry>, wal_segments: Vec<UnifiedWalEntry>) -> Self {
        Self::new_with_engine_version(env!("CARGO_PKG_VERSION"), snapshots, wal_segments)
    }

    pub fn new_with_engine_version(
        engine_version: impl Into<String>,
        snapshots: Vec<UnifiedSnapshotEntry>,
        wal_segments: Vec<UnifiedWalEntry>,
    ) -> Self {
        let latest_lsn = wal_segments
            .iter()
            .map(|w| w.lsn_end)
            .chain(snapshots.iter().map(|s| s.lsn))
            .max()
            .unwrap_or(0);
        Self {
            version: Self::VERSION.to_string(),
            engine_version: engine_version.into(),
            latest_lsn,
            snapshots,
            wal_segments,
        }
    }
}

pub fn snapshot_manifest_key(snapshot_key: &str) -> String {
    format!("{snapshot_key}.manifest.json")
}

pub fn wal_segment_manifest_key(segment_key: &str) -> String {
    format!("{segment_key}.manifest.json")
}

pub fn is_backup_manifest_sidecar_key(key: &str) -> bool {
    key.ends_with(".manifest.json")
}

pub fn unified_manifest_key(prefix: &str) -> String {
    join_prefix(prefix, "MANIFEST.json")
}

pub fn backup_head_key(root_prefix: &str) -> String {
    format!(
        "{}manifests/head.json",
        normalize_backup_root_prefix(root_prefix)
    )
}

pub fn unified_manifest_artifact(
    prefix: &str,
    manifest: &UnifiedManifest,
) -> io::Result<BackupJsonArtifact> {
    Ok(BackupJsonArtifact {
        key: unified_manifest_key(prefix),
        body: encode_unified_manifest_json(manifest)?,
    })
}

pub fn wal_segment_manifest_artifact(
    manifest: &WalSegmentManifest,
) -> io::Result<BackupJsonArtifact> {
    Ok(BackupJsonArtifact {
        key: wal_segment_manifest_key(&manifest.key),
        body: encode_wal_segment_manifest_json(manifest)?,
    })
}

pub fn snapshot_manifest_artifact(manifest: &SnapshotManifest) -> io::Result<BackupJsonArtifact> {
    Ok(BackupJsonArtifact {
        key: snapshot_manifest_key(&manifest.snapshot_key),
        body: encode_snapshot_manifest_json(manifest)?,
    })
}

pub fn backup_head_artifact(head_key: &str, head: &BackupHead) -> io::Result<BackupJsonArtifact> {
    Ok(BackupJsonArtifact {
        key: head_key.to_string(),
        body: encode_backup_head_json(head)?,
    })
}

pub fn backup_snapshot_prefix(root_prefix: &str) -> String {
    format!("{}snapshots/", normalize_backup_root_prefix(root_prefix))
}

pub fn backup_wal_prefix(root_prefix: &str) -> String {
    format!("{}wal/", normalize_backup_root_prefix(root_prefix))
}

pub fn backup_snapshot_dir(root: impl AsRef<Path>) -> PathBuf {
    root.as_ref().join("snapshots")
}

pub fn backup_wal_dir(root: impl AsRef<Path>) -> PathBuf {
    root.as_ref().join("wal")
}

pub fn backup_snapshot_dir_prefix(root: impl AsRef<Path>) -> String {
    path_prefix(backup_snapshot_dir(root))
}

pub fn backup_wal_dir_prefix(root: impl AsRef<Path>) -> String {
    path_prefix(backup_wal_dir(root))
}

pub fn remote_database_key(root_prefix: &str) -> String {
    join_prefix(root_prefix, "data.rdb")
}

pub fn backup_root_from_snapshot_prefix(snapshot_prefix: &str) -> String {
    let trimmed = snapshot_prefix.trim_end_matches('/');
    if let Some(idx) = trimmed.rfind("/snapshots") {
        let head = &trimmed[..idx];
        if head.is_empty() {
            String::new()
        } else {
            format!("{head}/")
        }
    } else if trimmed == "snapshots" || trimmed.is_empty() {
        String::new()
    } else {
        normalize_backup_root_prefix(trimmed)
    }
}

pub fn archived_snapshot_key(prefix: &str, snapshot_id: u64, timestamp_ms: u64) -> String {
    format!("{prefix}{snapshot_id:012}-{timestamp_ms}.snapshot")
}

pub fn parse_archived_snapshot_key(key: &str) -> Option<(u64, u64)> {
    parse_key_u64_pair(key, ".snapshot")
}

pub fn is_archived_snapshot_key(key: &str) -> bool {
    parse_archived_snapshot_key(key).is_some()
}

pub fn archived_wal_segment_key(prefix: &str, lsn_start: u64, lsn_end: u64) -> String {
    format!("{prefix}{lsn_start:012}-{lsn_end:012}.wal")
}

pub fn parse_archived_wal_segment_key(key: &str) -> Option<(u64, u64)> {
    parse_key_u64_pair(key, ".wal")
}

pub fn is_archived_wal_segment_key(key: &str) -> bool {
    parse_archived_wal_segment_key(key).is_some()
}

fn join_prefix(prefix: &str, file: &str) -> String {
    let trimmed = prefix.trim_end_matches('/');
    if trimmed.is_empty() {
        file.to_string()
    } else {
        format!("{trimmed}/{file}")
    }
}

fn parse_key_u64_pair(key: &str, suffix: &str) -> Option<(u64, u64)> {
    let file_name = Path::new(key).file_name()?.to_str()?;
    let (a, b) = file_name.strip_suffix(suffix)?.split_once('-')?;
    Some((a.parse().ok()?, b.parse().ok()?))
}

fn normalize_backup_root_prefix(prefix: &str) -> String {
    let trimmed = prefix.trim_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else {
        format!("{trimmed}/")
    }
}

fn path_prefix(path: PathBuf) -> String {
    let mut value = path.to_string_lossy().to_string();
    if !value.ends_with(std::path::MAIN_SEPARATOR) {
        value.push(std::path::MAIN_SEPARATOR);
    }
    value
}

pub fn encode_backup_head_json(head: &BackupHead) -> io::Result<Vec<u8>> {
    encode_value(&backup_head_to_json(head))
}

pub fn decode_backup_head_json(bytes: &[u8]) -> io::Result<BackupHead> {
    backup_head_from_json(&decode_value(bytes)?)
}

pub fn encode_snapshot_manifest_json(manifest: &SnapshotManifest) -> io::Result<Vec<u8>> {
    encode_value(&snapshot_manifest_to_json(manifest))
}

pub fn decode_snapshot_manifest_json(bytes: &[u8]) -> io::Result<SnapshotManifest> {
    snapshot_manifest_from_json(&decode_value(bytes)?)
}

pub fn encode_wal_segment_manifest_json(manifest: &WalSegmentManifest) -> io::Result<Vec<u8>> {
    encode_value(&wal_segment_manifest_to_json(manifest))
}

pub fn decode_wal_segment_manifest_json(bytes: &[u8]) -> io::Result<WalSegmentManifest> {
    wal_segment_manifest_from_json(&decode_value(bytes)?)
}

pub fn encode_archived_logical_wal_records(records: &[(u64, Vec<u8>)]) -> io::Result<Vec<u8>> {
    let values = records
        .iter()
        .map(|(lsn, data)| {
            JsonValue::Object(json_map!(
                "lsn" => *lsn,
                "data" => hex::encode(data),
            ))
        })
        .collect();
    encode_value(&JsonValue::Array(values))
}

pub fn decode_archived_logical_wal_records(
    bytes: &[u8],
) -> io::Result<Vec<ArchivedLogicalWalRecord>> {
    let value = decode_value(bytes)?;
    let entries = value
        .as_array()
        .ok_or_else(|| invalid_data("archived logical wal must be a JSON array"))?;
    let mut out = Vec::new();
    for entry in entries {
        let Some(data_hex) = entry.get("data").and_then(JsonValue::as_str) else {
            continue;
        };
        out.push(ArchivedLogicalWalRecord {
            lsn: u64_field(entry, "lsn").unwrap_or(0),
            data: hex::decode(data_hex)
                .map_err(|err| invalid_data(format!("decode hex: {err}")))?,
        });
    }
    Ok(out)
}

pub fn encode_unified_manifest_json(manifest: &UnifiedManifest) -> io::Result<Vec<u8>> {
    encode_value(&unified_manifest_to_json(manifest))
}

pub fn decode_unified_manifest_json(bytes: &[u8]) -> io::Result<UnifiedManifest> {
    unified_manifest_from_json(&decode_value(bytes)?)
}

pub fn sha256_file_hex(path: &Path) -> io::Result<String> {
    use std::io::Read;
    let mut hasher = Sha256::new();
    let mut file = std::fs::File::open(path)?;
    let mut buf = [0u8; 8 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

pub fn sha256_bytes_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn backup_head_to_json(head: &BackupHead) -> JsonValue {
    JsonValue::Object(json_map!(
        "timeline_id" => head.timeline_id.clone(),
        "snapshot_key" => head.snapshot_key.clone(),
        "snapshot_id" => head.snapshot_id,
        "snapshot_time" => head.snapshot_time,
        "current_lsn" => head.current_lsn,
        "last_archived_lsn" => head.last_archived_lsn,
        "wal_prefix" => head.wal_prefix.clone(),
    ))
}

fn backup_head_from_json(value: &JsonValue) -> io::Result<BackupHead> {
    Ok(BackupHead {
        timeline_id: string_field(value, "timeline_id").unwrap_or_else(|| "main".to_string()),
        snapshot_key: required_string(value, "snapshot_key", "backup head missing snapshot_key")?,
        snapshot_id: required_u64(value, "snapshot_id", "backup head missing snapshot_id")?,
        snapshot_time: required_u64(value, "snapshot_time", "backup head missing snapshot_time")?,
        current_lsn: u64_field(value, "current_lsn").unwrap_or(0),
        last_archived_lsn: u64_field(value, "last_archived_lsn").unwrap_or(0),
        wal_prefix: string_field(value, "wal_prefix").unwrap_or_else(|| "wal/".to_string()),
    })
}

fn snapshot_manifest_to_json(manifest: &SnapshotManifest) -> JsonValue {
    let mut object = json_map!(
        "timeline_id" => manifest.timeline_id.clone(),
        "snapshot_key" => manifest.snapshot_key.clone(),
        "snapshot_id" => manifest.snapshot_id,
        "snapshot_time" => manifest.snapshot_time,
        "base_lsn" => manifest.base_lsn,
        "schema_version" => manifest.schema_version,
        "format_version" => manifest.format_version,
    );
    insert_opt(
        &mut object,
        "snapshot_sha256",
        manifest.snapshot_sha256.clone(),
    );
    JsonValue::Object(object)
}

fn snapshot_manifest_from_json(value: &JsonValue) -> io::Result<SnapshotManifest> {
    Ok(SnapshotManifest {
        timeline_id: string_field(value, "timeline_id").unwrap_or_else(|| "main".to_string()),
        snapshot_key: required_string(
            value,
            "snapshot_key",
            "snapshot manifest missing snapshot_key",
        )?,
        snapshot_id: required_u64(
            value,
            "snapshot_id",
            "snapshot manifest missing snapshot_id",
        )?,
        snapshot_time: required_u64(
            value,
            "snapshot_time",
            "snapshot manifest missing snapshot_time",
        )?,
        base_lsn: u64_field(value, "base_lsn").unwrap_or(0),
        schema_version: u64_field(value, "schema_version")
            .unwrap_or(BACKUP_MANIFEST_FORMAT_VERSION as u64) as u32,
        format_version: u64_field(value, "format_version")
            .unwrap_or(BACKUP_MANIFEST_FORMAT_VERSION as u64) as u32,
        snapshot_sha256: string_field(value, "snapshot_sha256"),
    })
}

fn wal_segment_manifest_to_json(manifest: &WalSegmentManifest) -> JsonValue {
    let mut object = json_map!(
        "key" => manifest.key.clone(),
        "lsn_start" => manifest.lsn_start,
        "lsn_end" => manifest.lsn_end,
        "size_bytes" => manifest.size_bytes,
        "created_at" => manifest.created_at,
    );
    insert_opt(&mut object, "sha256", manifest.sha256.clone());
    insert_opt(&mut object, "prev_hash", manifest.prev_hash.clone());
    JsonValue::Object(object)
}

fn wal_segment_manifest_from_json(value: &JsonValue) -> io::Result<WalSegmentManifest> {
    Ok(WalSegmentManifest {
        key: required_string(value, "key", "wal segment manifest missing key")?,
        lsn_start: u64_field(value, "lsn_start").unwrap_or(0),
        lsn_end: u64_field(value, "lsn_end").unwrap_or(0),
        size_bytes: u64_field(value, "size_bytes").unwrap_or(0),
        created_at: u64_field(value, "created_at").unwrap_or(0),
        sha256: string_field(value, "sha256"),
        prev_hash: string_field(value, "prev_hash"),
    })
}

fn unified_manifest_to_json(manifest: &UnifiedManifest) -> JsonValue {
    let snapshots: Vec<JsonValue> = manifest
        .snapshots
        .iter()
        .map(unified_snapshot_to_json)
        .collect();
    let wal_segments: Vec<JsonValue> = manifest
        .wal_segments
        .iter()
        .map(unified_wal_to_json)
        .collect();
    JsonValue::Object(json_map!(
        "version" => manifest.version.clone(),
        "engine_version" => manifest.engine_version.clone(),
        "latest_lsn" => manifest.latest_lsn,
        "snapshots" => snapshots,
        "wal_segments" => wal_segments,
    ))
}

fn unified_manifest_from_json(value: &JsonValue) -> io::Result<UnifiedManifest> {
    let object = value
        .as_object()
        .ok_or_else(|| invalid_data("unified manifest must be a JSON object"))?;
    let snapshots = object
        .get("snapshots")
        .and_then(JsonValue::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(|e| unified_snapshot_from_json(e).ok())
                .collect()
        })
        .unwrap_or_default();
    let wal_segments = object
        .get("wal_segments")
        .and_then(JsonValue::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(|e| unified_wal_from_json(e).ok())
                .collect()
        })
        .unwrap_or_default();
    Ok(UnifiedManifest {
        version: string_field(value, "version").unwrap_or_else(|| "1.0".to_string()),
        engine_version: string_field(value, "engine_version")
            .unwrap_or_else(|| "unknown".to_string()),
        latest_lsn: u64_field(value, "latest_lsn").unwrap_or(0),
        snapshots,
        wal_segments,
    })
}

fn unified_snapshot_to_json(entry: &UnifiedSnapshotEntry) -> JsonValue {
    let mut object = json_map!(
        "id" => entry.id,
        "lsn" => entry.lsn,
        "ts" => entry.ts,
        "bytes" => entry.bytes,
        "key" => entry.key.clone(),
    );
    insert_opt(
        &mut object,
        "checksum",
        entry.checksum.as_ref().map(|c| format!("sha256:{c}")),
    );
    JsonValue::Object(object)
}

fn unified_snapshot_from_json(value: &JsonValue) -> io::Result<UnifiedSnapshotEntry> {
    invalid_data_if!(!value.is_object(), "snapshot entry must be a JSON object");
    Ok(UnifiedSnapshotEntry {
        id: u64_field(value, "id").unwrap_or(0),
        lsn: u64_field(value, "lsn").unwrap_or(0),
        ts: u64_field(value, "ts").unwrap_or(0),
        bytes: u64_field(value, "bytes").unwrap_or(0),
        key: required_string(value, "key", "snapshot entry missing key")?,
        checksum: string_field(value, "checksum").map(|s| strip_sha256_prefix(&s)),
    })
}

fn unified_wal_to_json(entry: &UnifiedWalEntry) -> JsonValue {
    let mut object = json_map!(
        "lsn_start" => entry.lsn_start,
        "lsn_end" => entry.lsn_end,
        "key" => entry.key.clone(),
        "bytes" => entry.bytes,
    );
    insert_opt(
        &mut object,
        "checksum",
        entry.checksum.as_ref().map(|c| format!("sha256:{c}")),
    );
    insert_opt(
        &mut object,
        "prev_hash",
        entry.prev_hash.as_ref().map(|h| format!("sha256:{h}")),
    );
    JsonValue::Object(object)
}

fn unified_wal_from_json(value: &JsonValue) -> io::Result<UnifiedWalEntry> {
    invalid_data_if!(
        !value.is_object(),
        "wal segment entry must be a JSON object"
    );
    Ok(UnifiedWalEntry {
        lsn_start: u64_field(value, "lsn_start").unwrap_or(0),
        lsn_end: u64_field(value, "lsn_end").unwrap_or(0),
        key: required_string(value, "key", "wal segment entry missing key")?,
        bytes: u64_field(value, "bytes").unwrap_or(0),
        checksum: string_field(value, "checksum").map(|s| strip_sha256_prefix(&s)),
        prev_hash: string_field(value, "prev_hash").map(|s| strip_sha256_prefix(&s)),
    })
}

fn encode_value(value: &JsonValue) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|err| invalid_data(format!("encode manifest json: {err}")))
}

fn decode_value(bytes: &[u8]) -> io::Result<JsonValue> {
    serde_json::from_slice(bytes)
        .map_err(|err| invalid_data(format!("decode manifest json: {err}")))
}

fn required_string(value: &JsonValue, field: &str, message: &'static str) -> io::Result<String> {
    string_field(value, field).ok_or_else(|| invalid_data(message))
}

fn required_u64(value: &JsonValue, field: &str, message: &'static str) -> io::Result<u64> {
    u64_field(value, field).ok_or_else(|| invalid_data(message))
}

fn string_field(value: &JsonValue, field: &str) -> Option<String> {
    value
        .get(field)
        .and_then(JsonValue::as_str)
        .map(ToOwned::to_owned)
}

fn u64_field(value: &JsonValue, field: &str) -> Option<u64> {
    value.get(field).and_then(JsonValue::as_u64)
}

fn strip_sha256_prefix(value: &str) -> String {
    value.strip_prefix("sha256:").unwrap_or(value).to_string()
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_head() -> BackupHead {
        BackupHead {
            timeline_id: "main".into(),
            snapshot_key: "snapshots/1.snapshot".into(),
            snapshot_id: 1,
            snapshot_time: 2,
            current_lsn: 3,
            last_archived_lsn: 4,
            wal_prefix: "wal/".into(),
        }
    }

    fn sample_snapshot() -> SnapshotManifest {
        SnapshotManifest {
            timeline_id: "main".into(),
            snapshot_key: "snapshots/1.snapshot".into(),
            snapshot_id: 1,
            snapshot_time: 2,
            base_lsn: 3,
            schema_version: BACKUP_MANIFEST_FORMAT_VERSION,
            format_version: BACKUP_MANIFEST_FORMAT_VERSION,
            snapshot_sha256: Some("abc".into()),
        }
    }

    fn sample_wal() -> WalSegmentManifest {
        WalSegmentManifest {
            key: "wal/000000000010-000000000020.wal".into(),
            lsn_start: 10,
            lsn_end: 20,
            size_bytes: 128,
            created_at: 30,
            sha256: Some("abc".into()),
            prev_hash: Some("def".into()),
        }
    }

    #[test]
    fn backup_manifest_json_round_trips() {
        let head = sample_head();
        assert_eq!(
            decode_backup_head_json(&encode_backup_head_json(&head).unwrap()).unwrap(),
            head
        );
        let snapshot = sample_snapshot();
        assert_eq!(
            decode_snapshot_manifest_json(&encode_snapshot_manifest_json(&snapshot).unwrap())
                .unwrap(),
            snapshot
        );
    }

    #[test]
    fn wal_segment_manifest_json_round_trips() {
        let manifest = sample_wal();
        assert_eq!(
            decode_wal_segment_manifest_json(&encode_wal_segment_manifest_json(&manifest).unwrap())
                .unwrap(),
            manifest
        );
        let key = "wal/000000000010-000000000020.wal";
        let sidecar = "wal/000000000010-000000000020.wal.manifest.json";
        assert_eq!(wal_segment_manifest_key(&manifest.key), sidecar);
        assert_eq!(archived_wal_segment_key("wal/", 10, 20), key);
        assert_eq!(parse_archived_wal_segment_key(key), Some((10, 20)));
        assert!(is_archived_wal_segment_key(key));
        assert!(is_backup_manifest_sidecar_key(sidecar));
        assert_eq!(
            parse_archived_wal_segment_key("wal/not-a-segment.wal"),
            None
        );
    }

    #[test]
    fn backup_json_artifacts_pair_keys_with_encoded_bodies() {
        let snapshot = sample_snapshot();
        let artifact = snapshot_manifest_artifact(&snapshot).unwrap();
        assert_eq!(artifact.key, "snapshots/1.snapshot.manifest.json");
        assert_eq!(
            decode_snapshot_manifest_json(&artifact.body).unwrap(),
            snapshot
        );

        let wal = sample_wal();
        let artifact = wal_segment_manifest_artifact(&wal).unwrap();
        assert_eq!(
            artifact.key,
            "wal/000000000010-000000000020.wal.manifest.json"
        );
        assert_eq!(
            decode_wal_segment_manifest_json(&artifact.body).unwrap(),
            wal
        );

        let head = sample_head();
        let artifact = backup_head_artifact("manifests/head.json", &head).unwrap();
        assert_eq!(artifact.key, "manifests/head.json");
        assert_eq!(decode_backup_head_json(&artifact.body).unwrap(), head);

        let unified = UnifiedManifest::new(
            vec![UnifiedSnapshotEntry {
                id: 1,
                lsn: 3,
                ts: 2,
                bytes: 100,
                key: "snapshots/1.snapshot".into(),
                checksum: Some("abc".into()),
            }],
            vec![UnifiedWalEntry {
                lsn_start: 10,
                lsn_end: 20,
                key: "wal/000000000010-000000000020.wal".into(),
                bytes: 128,
                checksum: Some("def".into()),
                prev_hash: None,
            }],
        );
        let artifact = unified_manifest_artifact("tenant/db/", &unified).unwrap();
        assert_eq!(artifact.key, "tenant/db/MANIFEST.json");
        assert_eq!(
            decode_unified_manifest_json(&artifact.body).unwrap(),
            unified
        );
    }

    #[test]
    fn backup_artifact_keys_and_prefixes_are_canonical() {
        for (input, expected) in [
            ("tenant/db/", "tenant/db/manifests/head.json"),
            ("/tenant/db/", "tenant/db/manifests/head.json"),
            ("", "manifests/head.json"),
        ] {
            assert_eq!(backup_head_key(input), expected);
        }
        assert_eq!(backup_snapshot_prefix("tenant/db"), "tenant/db/snapshots/");
        assert_eq!(backup_wal_prefix("tenant/db"), "tenant/db/wal/");
        let base = Path::new("/tmp/reddb");
        assert_eq!(backup_snapshot_dir(base), Path::new("/tmp/reddb/snapshots"));
        assert_eq!(backup_wal_dir(base), Path::new("/tmp/reddb/wal"));
        let sep = std::path::MAIN_SEPARATOR;
        assert_eq!(
            backup_snapshot_dir_prefix(base),
            format!("{}{sep}", base.join("snapshots").display())
        );
        assert_eq!(
            backup_wal_dir_prefix(base),
            format!("{}{sep}", base.join("wal").display())
        );
        for (input, expected) in [
            ("tenant/db/", "tenant/db/data.rdb"),
            ("/var/lib/reddb", "/var/lib/reddb/data.rdb"),
            ("", "data.rdb"),
        ] {
            assert_eq!(remote_database_key(input), expected);
        }
        let snap_key = "tenant/db/snapshots/000000000007-1730000000000.snapshot";
        assert_eq!(
            archived_snapshot_key("tenant/db/snapshots/", 7, 1730000000000),
            snap_key
        );
        assert_eq!(
            parse_archived_snapshot_key(snap_key),
            Some((7, 1730000000000))
        );
        assert!(is_archived_snapshot_key(snap_key));
        assert!(!is_archived_snapshot_key(&format!(
            "{snap_key}.manifest.json"
        )));
        for (input, expected) in [
            ("tenant/db/snapshots/", "tenant/db/"),
            ("tenant/db/snapshots/hourly/", "tenant/db/"),
            ("snapshots/", ""),
            ("tenant/db", "tenant/db/"),
        ] {
            assert_eq!(backup_root_from_snapshot_prefix(input), expected);
        }
    }

    #[test]
    fn archived_logical_wal_records_json_round_trip() {
        let records = vec![(7, vec![0, 1, 2, 250, 255]), (9, b"wal".to_vec())];
        let body = encode_archived_logical_wal_records(&records).unwrap();
        let text = String::from_utf8(body.clone()).unwrap();
        assert!(text.contains("\"lsn\":7"));
        assert!(text.contains("\"data\":\"000102faff\""));
        assert_eq!(
            decode_archived_logical_wal_records(&body).unwrap(),
            vec![
                ArchivedLogicalWalRecord {
                    lsn: 7,
                    data: vec![0, 1, 2, 250, 255]
                },
                ArchivedLogicalWalRecord {
                    lsn: 9,
                    data: b"wal".to_vec()
                },
            ]
        );
    }

    #[test]
    fn archived_logical_wal_records_decode_skips_entries_without_data() {
        assert_eq!(
            decode_archived_logical_wal_records(br#"[{"lsn":1},{"lsn":2,"data":"0a"}]"#).unwrap(),
            vec![ArchivedLogicalWalRecord {
                lsn: 2,
                data: vec![10]
            }]
        );
    }

    #[test]
    fn unified_manifest_json_prefixes_checksums_on_wire() {
        let manifest = UnifiedManifest::new_with_engine_version(
            "server",
            vec![UnifiedSnapshotEntry {
                id: 7,
                lsn: 100,
                ts: 1730000000000,
                bytes: 4096,
                key: "snapshots/000007-1730000000000.snapshot".into(),
                checksum: Some("9f8b".into()),
            }],
            vec![UnifiedWalEntry {
                lsn_start: 100,
                lsn_end: 250,
                key: "wal/000000000100-000000000250.wal".into(),
                bytes: 1024,
                checksum: Some("c1d2".into()),
                prev_hash: Some("9f8b".into()),
            }],
        );
        let body = String::from_utf8(encode_unified_manifest_json(&manifest).unwrap()).unwrap();
        assert!(body.contains("\"checksum\":\"sha256:9f8b\""));
        assert!(body.contains("\"prev_hash\":\"sha256:9f8b\""));
        assert_eq!(
            decode_unified_manifest_json(body.as_bytes()).unwrap(),
            manifest
        );
    }
}
