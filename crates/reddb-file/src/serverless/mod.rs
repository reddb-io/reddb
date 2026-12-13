//! Serverless file planning and boot artifact codecs.
//!
//! Serverless storage optimizes for cold start, hot restart, and object-store
//! friendliness. The planner in this module deliberately returns deterministic
//! artifact names so a runtime can fetch only the bytes required to boot, then
//! lazily hydrate heavier packs.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Map as JsonMap, Value as JsonValue};

use crate::embedded::{RdbFileError, RdbFileResult};

mod boot;
mod cache;
mod extent;
mod hydrate;
mod lease;
mod manifest;
mod plan;
mod pointer;
mod secondary;
mod snapshot_head;
mod wal_archive;

pub use boot::*;
pub use cache::*;
pub use extent::*;
pub use hydrate::*;
pub use lease::*;
pub use manifest::*;
pub use plan::*;
pub use pointer::*;
pub use secondary::*;
pub use snapshot_head::*;
pub use wal_archive::*;

const SERVERLESS_MANIFEST_MAGIC: &[u8; 8] = b"RDPKMNF1";
const SERVERLESS_BOOT_INDEX_MAGIC: &[u8; 8] = b"RDPKBIX1";
const SERVERLESS_GENERATION_POINTER_MAGIC: &[u8; 8] = b"RDPKCUR1";
const SERVERLESS_EXTENT_INDEX_MAGIC: &[u8; 8] = b"RDPKEXT1";
const SERVERLESS_SECONDARY_INDEX_MAGIC: &[u8; 8] = b"RDPKSIX1";
const SERVERLESS_ARTIFACT_VERSION: u16 = 1;
const CHECKSUM_LEN: usize = 4;
const CONTENT_HASH_LEN: usize = 32;
const SERVERLESS_CRASH_INJECT_ENV: &str = "REDDB_SERVERLESS_CRASH_AT";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ServerlessPackKind {
    Manifest,
    BootIndex,
    ExtentIndex,
    HotSnapshot,
    WalTail,
    CollectionData,
    SecondaryIndex,
    ColdArchive,
}

impl ServerlessPackKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Manifest => "manifest",
            Self::BootIndex => "boot-index",
            Self::ExtentIndex => "extent-index",
            Self::HotSnapshot => "hot-snapshot",
            Self::WalTail => "wal-tail",
            Self::CollectionData => "collection-data",
            Self::SecondaryIndex => "secondary-index",
            Self::ColdArchive => "cold-archive",
        }
    }
}

impl TryFrom<u8> for ServerlessPackKind {
    type Error = RdbFileError;

    fn try_from(value: u8) -> RdbFileResult<Self> {
        match value {
            1 => Ok(Self::Manifest),
            2 => Ok(Self::BootIndex),
            3 => Ok(Self::ExtentIndex),
            4 => Ok(Self::HotSnapshot),
            5 => Ok(Self::WalTail),
            6 => Ok(Self::CollectionData),
            7 => Ok(Self::SecondaryIndex),
            8 => Ok(Self::ColdArchive),
            other => Err(invalid(format!("unknown serverless pack kind {other}"))),
        }
    }
}

impl From<ServerlessPackKind> for u8 {
    fn from(value: ServerlessPackKind) -> Self {
        match value {
            ServerlessPackKind::Manifest => 1,
            ServerlessPackKind::BootIndex => 2,
            ServerlessPackKind::ExtentIndex => 3,
            ServerlessPackKind::HotSnapshot => 4,
            ServerlessPackKind::WalTail => 5,
            ServerlessPackKind::CollectionData => 6,
            ServerlessPackKind::SecondaryIndex => 7,
            ServerlessPackKind::ColdArchive => 8,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ServerlessContentHash(pub [u8; CONTENT_HASH_LEN]);

impl ServerlessContentHash {
    pub const ZERO: Self = Self([0; CONTENT_HASH_LEN]);

    pub fn from_bytes(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    pub fn is_zero(self) -> bool {
        self.0 == [0; CONTENT_HASH_LEN]
    }
}

fn invalid(msg: impl Into<String>) -> RdbFileError {
    RdbFileError::InvalidOperation(msg.into())
}

fn json_req_str(object: &JsonMap<String, JsonValue>, field: &str) -> RdbFileResult<String> {
    object
        .get(field)
        .and_then(JsonValue::as_str)
        .map(ToString::to_string)
        .ok_or_else(|| invalid(format!("missing {field}")))
}

fn json_req_u64(object: &JsonMap<String, JsonValue>, field: &str) -> RdbFileResult<u64> {
    object
        .get(field)
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| invalid(format!("missing {field}")))
}

fn remove_file_if_exists(path: impl AsRef<Path>) -> RdbFileResult<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn kind_for_artifact_path(path: &Path) -> ServerlessPackKind {
    match path.file_stem().and_then(|stem| stem.to_str()) {
        Some("manifest") => ServerlessPackKind::Manifest,
        Some("boot-index") => ServerlessPackKind::BootIndex,
        Some("extent-index") => ServerlessPackKind::ExtentIndex,
        Some("hot-snapshot") => ServerlessPackKind::HotSnapshot,
        Some("wal-tail") => ServerlessPackKind::WalTail,
        Some("collection-data") => ServerlessPackKind::CollectionData,
        Some("secondary-index") => ServerlessPackKind::SecondaryIndex,
        _ => ServerlessPackKind::ColdArchive,
    }
}

fn relative_to_generation_dir(path: &Path) -> PathBuf {
    path.file_name()
        .map(PathBuf::from)
        .unwrap_or_else(|| path.to_path_buf())
}

fn write_atomic_bytes(
    path: impl AsRef<Path>,
    bytes: &[u8],
    points: [&str; 4],
) -> RdbFileResult<()> {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_path = crate::layout::atomic_temp_path(path);
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        crash_inject(points[0]);
        file.sync_all()?;
        crash_inject(points[1]);
    }
    fs::rename(&tmp_path, path)?;
    crash_inject(points[2]);
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    crash_inject(points[3]);
    Ok(())
}

fn write_bytes(path: impl AsRef<Path>, bytes: &[u8]) -> RdbFileResult<()> {
    write_atomic_bytes(
        path,
        bytes,
        [
            "serverless_pack_after_tmp_write",
            "serverless_pack_after_tmp_sync",
            "serverless_pack_after_rename",
            "serverless_pack_after_dir_sync",
        ],
    )
}

fn write_current_pointer_bytes(path: impl AsRef<Path>, bytes: &[u8]) -> RdbFileResult<()> {
    write_atomic_bytes(
        path,
        bytes,
        [
            "current_pointer_after_tmp_write",
            "current_pointer_after_tmp_sync",
            "current_pointer_after_rename",
            "current_pointer_after_dir_sync",
        ],
    )
}

fn crash_inject(point: &str) {
    if std::env::var(SERVERLESS_CRASH_INJECT_ENV).ok().as_deref() == Some(point)
        || crate::buggify!(SERVERLESS_CRASH_INJECT_ENV, point)
    {
        std::process::exit(173);
    }
}

fn validate_relative_path(path: &Path, label: &str) -> RdbFileResult<()> {
    if path.is_absolute() {
        return Err(invalid(format!("{label} must be relative")));
    }
    if path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(invalid(format!(
            "{label} must not contain parent components"
        )));
    }
    Ok(())
}

fn validate_payload_integrity(
    label: &str,
    payload: &[u8],
    expected_bytes: u64,
    expected_crc: u32,
    expected_hash: ServerlessContentHash,
    allow_zero_hash: bool,
) -> RdbFileResult<()> {
    if payload.len() as u64 != expected_bytes {
        return Err(invalid(format!(
            "{label} has {} bytes, expected {expected_bytes}",
            payload.len()
        )));
    }
    let computed_crc = crc32(payload);
    if computed_crc != expected_crc {
        return Err(invalid(format!(
            "{label} checksum mismatch: stored {expected_crc:#010x}, computed {computed_crc:#010x}"
        )));
    }
    if (!allow_zero_hash || !expected_hash.is_zero())
        && ServerlessContentHash::from_bytes(payload) != expected_hash
    {
        return Err(invalid(format!("{label} content hash mismatch")));
    }
    Ok(())
}

fn begin_frame(magic: &[u8; 8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(magic);
    put_u16(&mut out, SERVERLESS_ARTIFACT_VERSION);
    out
}

fn finish_frame(mut out: Vec<u8>) -> Vec<u8> {
    let checksum = crc32(&out);
    put_u32(&mut out, checksum);
    out
}

fn decode_frame_header(bytes: &[u8], magic: &[u8; 8], label: &str) -> RdbFileResult<usize> {
    verify_checksum(bytes)?;
    let mut cursor = 0usize;
    expect_magic(bytes, &mut cursor, magic)?;
    let version = take_u16(bytes, &mut cursor)?;
    if version != SERVERLESS_ARTIFACT_VERSION {
        return Err(invalid(format!("unsupported {label} version {version}")));
    }
    Ok(cursor)
}

fn verify_checksum(bytes: &[u8]) -> RdbFileResult<()> {
    let checksum_offset = bytes
        .len()
        .checked_sub(CHECKSUM_LEN)
        .ok_or_else(|| invalid("serverless artifact too short"))?;
    let stored = u32::from_le_bytes(bytes[checksum_offset..].try_into().unwrap());
    let computed = crc32(&bytes[..checksum_offset]);
    if stored != computed {
        return Err(invalid(format!(
            "serverless artifact checksum mismatch: stored {stored:#010x}, computed {computed:#010x}"
        )));
    }
    Ok(())
}

fn crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

fn expect_magic(bytes: &[u8], cursor: &mut usize, magic: &[u8]) -> RdbFileResult<()> {
    if take_bytes(bytes, cursor, magic.len())? != magic {
        return Err(invalid("invalid serverless artifact magic"));
    }
    Ok(())
}

fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_string(out: &mut Vec<u8>, value: &str) {
    put_bytes(out, value.as_bytes());
}

fn put_bytes(out: &mut Vec<u8>, value: &[u8]) {
    put_u32(out, value.len() as u32);
    out.extend_from_slice(value);
}

fn put_content_hash(out: &mut Vec<u8>, value: ServerlessContentHash) {
    out.extend_from_slice(&value.0);
}

fn take_bytes<'a>(bytes: &'a [u8], cursor: &mut usize, len: usize) -> RdbFileResult<&'a [u8]> {
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| invalid("serverless cursor overflow"))?;
    if end > bytes.len().saturating_sub(CHECKSUM_LEN) {
        return Err(invalid("serverless artifact truncated"));
    }
    let value = &bytes[*cursor..end];
    *cursor = end;
    Ok(value)
}

fn reject_trailing_bytes(bytes: &[u8], cursor: usize) -> RdbFileResult<()> {
    if cursor != bytes.len().saturating_sub(CHECKSUM_LEN) {
        return Err(invalid("serverless artifact has trailing bytes"));
    }
    Ok(())
}

fn take_u8(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u8> {
    Ok(take_bytes(bytes, cursor, 1)?[0])
}

fn take_u16(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u16> {
    Ok(u16::from_le_bytes(
        take_bytes(bytes, cursor, 2)?.try_into().unwrap(),
    ))
}

fn take_u32(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u32> {
    Ok(u32::from_le_bytes(
        take_bytes(bytes, cursor, 4)?.try_into().unwrap(),
    ))
}

fn take_u64(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u64> {
    Ok(u64::from_le_bytes(
        take_bytes(bytes, cursor, 8)?.try_into().unwrap(),
    ))
}

fn take_string(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<String> {
    let len = take_u32(bytes, cursor)? as usize;
    std::str::from_utf8(take_bytes(bytes, cursor, len)?)
        .map(ToString::to_string)
        .map_err(|err| invalid(format!("invalid utf-8 string: {err}")))
}

fn take_vec_bytes(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<Vec<u8>> {
    let len = take_u32(bytes, cursor)? as usize;
    Ok(take_bytes(bytes, cursor, len)?.to_vec())
}

fn take_content_hash(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<ServerlessContentHash> {
    Ok(ServerlessContentHash(
        take_bytes(bytes, cursor, CONTENT_HASH_LEN)?
            .try_into()
            .unwrap(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ext(
        coll: &str,
        start: &[u8],
        end: &[u8],
        path: &str,
        off: u64,
        payload: &[u8],
        hot: bool,
    ) -> ServerlessExtentRef {
        ServerlessExtentRef::new(coll, start.to_vec(), end.to_vec(), path, off, payload, hot)
            .expect("extent")
    }

    fn idx(generation: u64, extents: Vec<ServerlessExtentRef>) -> ServerlessExtentIndex {
        let mut index = ServerlessExtentIndex::new(generation);
        for e in extents {
            index.push(e);
        }
        index
    }

    fn ptr(ns: &str, generation: u64, rel: &str, bytes: &[u8]) -> ServerlessGenerationPointer {
        ServerlessGenerationPointer {
            namespace: ns.to_string(),
            generation,
            manifest_relative_path: PathBuf::from(rel),
            manifest_bytes: bytes.len() as u64,
            manifest_checksum: crc32(bytes),
            manifest_content_hash: ServerlessContentHash::from_bytes(bytes),
        }
    }

    fn single_published(
        generation: u64,
    ) -> (
        tempfile::TempDir,
        ServerlessFilePlan,
        ServerlessGenerationPointer,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let plan = ServerlessFilePlan::new(dir.path(), "db", generation);
        let index = idx(
            generation,
            vec![ext(
                "events",
                b"a",
                b"z",
                "collection-data.redpack",
                0,
                b"collection-bytes",
                true,
            )],
        );
        let pointer = plan
            .publish_core_generation(&index, b"collection-bytes", b"secondary-bytes")
            .expect("publish complete generation");
        (dir, plan, pointer)
    }

    #[test]
    fn serverless_paths_and_boot_plans_are_deterministic() {
        let plan = ServerlessFilePlan::new("/tmp/reddb", "tenant-a/db", 42);
        assert_eq!(
            plan.manifest_path(),
            PathBuf::from("/tmp/reddb/tenant-a/db/g00000000000000000042/manifest.redpack")
        );
        assert_eq!(
            plan.boot_index_path(),
            PathBuf::from("/tmp/reddb/tenant-a/db/g00000000000000000042/boot-index.redpack")
        );
        assert!(ServerlessFilePlan::is_generation_dir(Path::new(
            "g00000000000000000042"
        )));
        assert!(!ServerlessFilePlan::is_generation_dir(Path::new("g42")));

        let p7 = ServerlessFilePlan::new("/tmp/reddb", "db", 7);
        let boot = ServerlessBootPlan::cold(&p7);
        assert_eq!(
            boot.required_first,
            vec![
                p7.manifest_path(),
                p7.boot_index_path(),
                p7.extent_index_path(),
                p7.hot_snapshot_path(),
                p7.wal_tail_path()
            ]
        );
        assert_eq!(boot.lazy_after_open.len(), 3);

        let p9 = ServerlessFilePlan::new("/tmp/reddb", "db", 9);
        let bi = ServerlessBootIndex::from_plan(&p9);
        assert_eq!(
            bi.required_first(),
            [
                "manifest.redpack",
                "boot-index.redpack",
                "extent-index.redpack",
                "hot-snapshot.redpack",
                "wal-tail.redpack"
            ]
            .map(PathBuf::from)
        );
        assert_eq!(
            bi.lazy_after_open(),
            [
                "collection-data.redpack",
                "secondary-index.redpack",
                "cold-archive.redpack"
            ]
            .map(PathBuf::from)
        );
        assert_eq!(
            ServerlessBootIndex::decode(&bi.encode()).expect("decode boot index"),
            bi
        );

        let payload = b"collection snapshot bytes";
        let extent = p9
            .collection_data_extent_ref("events", 12, payload, true)
            .expect("extent ref");
        assert_eq!(
            (
                extent.collection.as_str(),
                extent.relative_path.as_path(),
                extent.offset,
                extent.bytes,
                extent.hot
            ),
            (
                "events",
                Path::new("collection-data.redpack"),
                12,
                payload.len() as u64,
                true
            )
        );
    }

    #[test]
    fn manifest_and_pointer_codecs_verify_crc_and_trailing_bytes() {
        let mut manifest = ServerlessManifest::new("tenant/db", 11);
        manifest.push(ServerlessManifestEntry::from_bytes(
            ServerlessPackKind::WalTail,
            "wal-tail.redpack",
            b"wal tail payload",
        ));
        manifest.push(ServerlessManifestEntry::from_bytes(
            ServerlessPackKind::BootIndex,
            "boot-index.redpack",
            b"boot index payload",
        ));

        let encoded = manifest.encode();
        let decoded = ServerlessManifest::decode(&encoded).expect("decode manifest");
        assert_eq!(decoded, manifest);
        assert!(!decoded.entries[0].content_hash.is_zero());

        let mut corrupt = encoded;
        let last_payload_byte = corrupt.len() - CHECKSUM_LEN - 1;
        corrupt[last_payload_byte] ^= 0x01;
        assert!(ServerlessManifest::decode(&corrupt)
            .unwrap_err()
            .to_string()
            .contains("checksum mismatch"));

        let mut trailing = ServerlessManifest::new("tenant/db", 11).encode();
        trailing.truncate(trailing.len() - CHECKSUM_LEN);
        trailing.push(0xAA);
        let c = crc32(&trailing);
        put_u32(&mut trailing, c);
        assert!(ServerlessManifest::decode(&trailing)
            .unwrap_err()
            .to_string()
            .contains("trailing bytes"));

        let plan = ServerlessFilePlan::new("/tmp/reddb", "tenant/db", 19);
        let mut m19 = ServerlessManifest::new("tenant/db", 19);
        m19.push(ServerlessManifestEntry::from_bytes(
            ServerlessPackKind::HotSnapshot,
            "hot-snapshot.redpack",
            b"snapshot",
        ));
        let pointer = ServerlessGenerationPointer::from_manifest(&plan, &m19);
        assert_eq!(pointer.generation, 19);
        assert_eq!(
            pointer.manifest_relative_path,
            PathBuf::from("g00000000000000000019/manifest.redpack")
        );
        assert!(!pointer.manifest_content_hash.is_zero());
        assert_eq!(
            ServerlessGenerationPointer::decode(&pointer.encode()).expect("decode pointer"),
            pointer
        );
    }

    #[test]
    fn extent_and_secondary_indexes_build_key_range_hot_and_collection_plans() {
        let index = idx(
            21,
            vec![
                ext(
                    "orders",
                    b"a",
                    b"m",
                    "orders-000.redpack",
                    0,
                    b"orders-a-m",
                    true,
                ),
                ext(
                    "orders",
                    b"m",
                    b"z",
                    "orders-001.redpack",
                    0,
                    b"orders-m-z",
                    false,
                ),
            ],
        );
        let matches = index.extents_for_key("orders", b"b");
        assert_eq!(matches.len(), 1);
        assert_eq!(
            matches[0].relative_path,
            PathBuf::from("orders-000.redpack")
        );
        assert_eq!(
            index.hot_prefetch_paths(),
            vec![PathBuf::from("orders-000.redpack")]
        );
        assert_eq!(
            ServerlessExtentIndex::decode(&index.encode()).expect("decode extent index"),
            index
        );

        let idx22 = idx(
            22,
            vec![
                ext(
                    "orders",
                    b"a",
                    b"m",
                    "orders-000.redpack",
                    64,
                    b"orders-a-m",
                    true,
                ),
                ext(
                    "orders",
                    b"m",
                    b"z",
                    "orders-001.redpack",
                    128,
                    b"orders-m-z",
                    false,
                ),
            ],
        );
        let plan = idx22.hydration_plan_for_key("orders", b"n");
        assert_eq!(plan.requests.len(), 1);
        assert_eq!(
            (
                plan.requests[0].relative_path.as_path(),
                plan.requests[0].offset,
                plan.total_bytes()
            ),
            (
                Path::new("orders-001.redpack"),
                128,
                b"orders-m-z".len() as u64
            )
        );
        let hot = idx22.hot_hydration_plan();
        assert_eq!(hot.requests.len(), 1);
        assert_eq!(
            hot.requests[0].relative_path,
            PathBuf::from("orders-000.redpack")
        );

        let idx27 = idx(
            27,
            vec![
                ext(
                    "orders",
                    b"a",
                    b"f",
                    "orders-000.redpack",
                    0,
                    b"orders-a-f",
                    true,
                ),
                ext(
                    "orders",
                    b"f",
                    b"p",
                    "orders-001.redpack",
                    64,
                    b"orders-f-p",
                    false,
                ),
                ext(
                    "orders",
                    b"p",
                    b"z",
                    "orders-002.redpack",
                    128,
                    b"orders-p-z",
                    false,
                ),
                ext(
                    "users",
                    b"a",
                    b"z",
                    "users-000.redpack",
                    0,
                    b"users-a-z",
                    false,
                ),
            ],
        );
        let rplan = idx27
            .hydration_plan_for_range("orders", b"e", b"q")
            .expect("range plan");
        assert_eq!(
            rplan
                .requests
                .iter()
                .map(|r| r.relative_path.clone())
                .collect::<Vec<_>>(),
            [
                "orders-000.redpack",
                "orders-001.redpack",
                "orders-002.redpack"
            ]
            .map(PathBuf::from)
        );
        assert!(idx27
            .hydration_plan_for_range("orders", b"q", b"e")
            .unwrap_err()
            .to_string()
            .contains("range_start"));

        let idx29 = idx(
            29,
            vec![
                ext(
                    "orders",
                    b"a",
                    b"m",
                    "collection-data.redpack",
                    0,
                    b"orders-left",
                    true,
                ),
                ext(
                    "orders",
                    b"m",
                    b"z",
                    "collection-data.redpack",
                    11,
                    b"orders-right",
                    false,
                ),
                ext(
                    "users",
                    b"a",
                    b"z",
                    "collection-data.redpack",
                    23,
                    b"users",
                    false,
                ),
            ],
        );
        let secondary = ServerlessSecondaryIndex::from_extent_index(&idx29);
        let decoded =
            ServerlessSecondaryIndex::decode(&secondary.encode()).expect("decode secondary index");
        assert_eq!(decoded, secondary);
        let hydration = decoded.hydration_plan_for_collection("orders");
        assert_eq!(
            (
                hydration.generation,
                hydration.requests.len(),
                hydration.total_bytes()
            ),
            (29, 2, 23)
        );
        assert!(hydration.requests[0].content_hash != ServerlessContentHash::ZERO);
    }

    #[test]
    fn hydrate_local_plan_reads_validates_and_prefetches_hot_extents() {
        let dir = tempfile::tempdir().unwrap();
        let plan = ServerlessFilePlan::new(dir.path(), "db", 23);
        let index = idx(
            23,
            vec![ext(
                "orders",
                b"a",
                b"m",
                "collection-data.redpack",
                4,
                b"bbbb",
                true,
            )],
        );
        plan.publish_core_generation(&index, b"aaaabbbbcccc", b"secondary")
            .unwrap();
        let hydration = index.hydration_plan_for_key("orders", b"b");
        let hydrated = plan.hydrate_local_plan(&hydration).unwrap();
        assert_eq!(hydrated.len(), 1);
        assert_eq!(
            (
                hydrated[0].payload.as_slice(),
                hydrated[0].request.offset,
                hydrated[0].request.bytes
            ),
            (&b"bbbb"[..], 4, 4)
        );

        fs::write(plan.collection_data_path(), b"aaaaBBBBcccc").unwrap();
        assert!(plan
            .hydrate_local_plan(&hydration)
            .unwrap_err()
            .to_string()
            .contains("checksum mismatch"));
        let mut oob = hydration;
        oob.requests[0].offset = 11;
        assert!(plan
            .hydrate_local_plan(&oob)
            .unwrap_err()
            .to_string()
            .contains("exceeds pack"));

        let plan25 = ServerlessFilePlan::new(dir.path(), "db2", 25);
        let idx25 = idx(
            25,
            vec![
                ext(
                    "orders",
                    b"a",
                    b"m",
                    "collection-data.redpack",
                    0,
                    b"hot!",
                    true,
                ),
                ext(
                    "orders",
                    b"m",
                    b"z",
                    "collection-data.redpack",
                    4,
                    b"cold",
                    false,
                ),
            ],
        );
        plan25
            .publish_core_generation(&idx25, b"hot!cold", b"secondary")
            .unwrap();
        let hot = plan25.prefetch_hot_extents(&idx25).unwrap();
        assert_eq!(hot.len(), 1);
        assert_eq!(hot[0].payload, b"hot!");
    }

    #[test]
    fn cached_hydration_repairs_corrupt_cache_and_enforces_eviction_policy() {
        let dir = tempfile::tempdir().unwrap();
        let plan = ServerlessFilePlan::new(dir.path(), "db", 29);
        let cache = ServerlessLocalCache::new(dir.path().join("cache"), 29);
        let index = idx(
            29,
            vec![
                ext(
                    "orders",
                    b"a",
                    b"m",
                    "collection-data.redpack",
                    0,
                    b"hot!",
                    true,
                ),
                ext(
                    "orders",
                    b"m",
                    b"z",
                    "collection-data.redpack",
                    4,
                    b"cold",
                    false,
                ),
            ],
        );
        plan.publish_core_generation(&index, b"hot!cold", b"secondary")
            .unwrap();
        let hot_req = index.hydration_plan_for_key("orders", b"b").requests[0].clone();
        let cold_req = index.hydration_plan_for_key("orders", b"n").requests[0].clone();
        let prefetched = plan.prefetch_hot_extents_cached(&index, &cache).unwrap();
        assert_eq!(prefetched.len(), 1);
        assert_eq!(prefetched[0].payload, b"hot!");
        assert_eq!(fs::read(cache.path_for_request(&hot_req)).unwrap(), b"hot!");
        assert!(!cache.path_for_request(&cold_req).exists());

        // Repair corrupt cache entry from pack.
        let cache_path = cache.path_for_request(&hot_req);
        fs::write(&cache_path, b"xxxx").unwrap();
        let repaired = plan.hydrate_local_request_cached(&hot_req, &cache).unwrap();
        assert_eq!(repaired.payload, b"hot!");
        assert_eq!(fs::read(&cache_path).unwrap(), b"hot!");

        // Multi-range cached hydration + budget enforcement.
        let plan28 = ServerlessFilePlan::new(dir.path(), "db28", 28);
        let cache28 = ServerlessLocalCache::new(dir.path().join("cache28"), 28);
        let idx28 = idx(
            28,
            vec![
                ext(
                    "orders",
                    b"a",
                    b"m",
                    "collection-data.redpack",
                    0,
                    b"left",
                    true,
                ),
                ext(
                    "orders",
                    b"m",
                    b"z",
                    "collection-data.redpack",
                    4,
                    b"right",
                    false,
                ),
            ],
        );
        plan28
            .publish_core_generation(&idx28, b"leftright", b"secondary")
            .unwrap();
        let h28 = idx28
            .hydration_plan_for_range("orders", b"b", b"y")
            .unwrap();
        let res28 = plan28.hydrate_local_plan_cached(&h28, &cache28).unwrap();
        assert_eq!(
            (
                res28.len(),
                res28[0].payload.as_slice(),
                res28[1].payload.as_slice()
            ),
            (2, &b"left"[..], &b"right"[..])
        );
        for r in res28 {
            assert!(cache28.path_for_request(&r.request).exists());
        }

        let budgeted = ServerlessFilePlan::new(dir.path(), "db-budget", 29).with_cache_policy(
            ServerlessCachePolicy {
                max_hot_bytes: 5,
                ..ServerlessCachePolicy::default()
            },
        );
        let bcache = ServerlessLocalCache::new(dir.path().join("bcache"), 29);
        let bidx = idx(
            29,
            vec![
                ext(
                    "orders",
                    b"a",
                    b"m",
                    "collection-data.redpack",
                    0,
                    b"left",
                    true,
                ),
                ext(
                    "orders",
                    b"m",
                    b"z",
                    "collection-data.redpack",
                    4,
                    b"right",
                    true,
                ),
            ],
        );
        budgeted
            .publish_core_generation(&bidx, b"leftright", b"secondary")
            .unwrap();
        let bh = bidx.hydration_plan_for_range("orders", b"a", b"z").unwrap();
        let bres = budgeted.hydrate_local_plan_cached(&bh, &bcache).unwrap();
        assert_eq!(
            (
                bres.len(),
                bres[0].payload.as_slice(),
                bres[1].payload.as_slice()
            ),
            (2, &b"left"[..], &b"right"[..])
        );
        let cached_bytes: u64 = bcache
            .cached_entries()
            .unwrap()
            .iter()
            .map(|e| e.bytes)
            .sum();
        assert!(cached_bytes <= 5, "got {cached_bytes}");

        let evict = ServerlessCacheEvictionPlan::plan(
            &[
                ServerlessCacheEntry::new("cold-old.redpack", 100, false, 10),
                ServerlessCacheEntry::new("hot-old.redpack", 100, true, 1),
                ServerlessCacheEntry::new("cold-new.redpack", 100, false, 20),
            ],
            150,
        );
        assert_eq!(
            evict.evict,
            [
                PathBuf::from("cold-old.redpack"),
                PathBuf::from("cold-new.redpack")
            ]
        );
        assert_eq!(evict.bytes_after_eviction, 100);
    }

    #[test]
    fn disk_roundtrips_and_publish_core_generation_validate_packs() {
        let dir = tempfile::tempdir().unwrap();
        let p5 = ServerlessFilePlan::new(dir.path(), "db5", 5);
        let ei = idx(
            5,
            vec![ext(
                "events",
                b"2026-01",
                b"2026-02",
                "events-2026-01.redpack",
                128,
                b"payload",
                true,
            )],
        );
        ei.write_to_path(p5.extent_index_path()).unwrap();
        assert_eq!(
            ServerlessExtentIndex::read_from_path(p5.extent_index_path()).unwrap(),
            ei
        );

        let p1 = ServerlessFilePlan::new(dir.path(), "db1", 1);
        let mut m = ServerlessManifest::new("db1", 1);
        m.push(ServerlessManifestEntry::new(
            ServerlessPackKind::Manifest,
            "manifest.redpack",
            128,
            0xCAFE_BABE,
        ));
        m.write_to_path(p1.manifest_path()).unwrap();
        let bi = ServerlessBootIndex::from_plan(&p1);
        bi.write_to_path(p1.boot_index_path()).unwrap();
        assert_eq!(
            ServerlessManifest::read_from_path(p1.manifest_path()).unwrap(),
            m
        );
        assert_eq!(
            ServerlessBootIndex::read_from_path(p1.boot_index_path()).unwrap(),
            bi
        );

        let (_d12, p12, ptr12) = single_published(12);
        assert_eq!(ptr12.generation, 12);
        assert_eq!(p12.read_current_pointer().unwrap(), ptr12);
        assert_eq!(p12.read_current_pointer_verified().unwrap(), ptr12);
        for p in [
            p12.boot_index_path(),
            p12.extent_index_path(),
            p12.collection_data_path(),
            p12.secondary_index_path(),
        ] {
            assert!(p.exists());
        }
        let manifest = ServerlessManifest::read_from_path(p12.manifest_path()).unwrap();
        p12.validate_complete_generation(&manifest).unwrap();
        for kind in [
            ServerlessPackKind::ExtentIndex,
            ServerlessPackKind::CollectionData,
            ServerlessPackKind::SecondaryIndex,
        ] {
            assert!(manifest.entries.iter().any(|e| e.kind == kind));
        }

        let mut wrong_bytes = manifest.clone();
        wrong_bytes.entries[0].bytes += 1;
        assert!(p12
            .validate_complete_generation(&wrong_bytes)
            .unwrap_err()
            .to_string()
            .contains("expected"));
        let mut wrong_hash = manifest.clone();
        wrong_hash.entries[0].content_hash = ServerlessContentHash([1; CONTENT_HASH_LEN]);
        assert!(p12
            .validate_complete_generation(&wrong_hash)
            .unwrap_err()
            .to_string()
            .contains("content hash mismatch"));
        let mut wrong_ns = manifest;
        wrong_ns.namespace = "other".to_string();
        assert!(p12
            .validate_complete_generation(&wrong_ns)
            .unwrap_err()
            .to_string()
            .contains("manifest on disk"));
    }

    #[test]
    fn current_pointer_verification_rejects_corruption_incompleteness_and_identity_mismatch() {
        let (_d14, p14, ptr14) = single_published(14);
        assert_eq!(p14.read_current_pointer_verified().unwrap(), ptr14);
        fs::remove_file(p14.collection_data_path()).unwrap();
        let err = p14.read_current_pointer_verified().unwrap_err();
        assert!(
            matches!(&err, RdbFileError::Io(io) if io.kind() == std::io::ErrorKind::NotFound),
            "{err}"
        );

        let (_d15, p15, _) = single_published(15);
        fs::write(p15.manifest_path(), b"corrupt-manifest").unwrap();
        let err = p15.read_current_pointer_verified().unwrap_err().to_string();
        assert!(
            err.contains("manifest")
                && (err.contains("bytes") || err.contains("checksum") || err.contains("hash")),
            "{err}"
        );

        let dir = tempfile::tempdir().unwrap();
        let p13 = ServerlessFilePlan::new(dir.path(), "db", 13);
        let mut incomplete = ServerlessManifest::new("db", 13);
        incomplete.push(ServerlessManifestEntry::from_bytes(
            ServerlessPackKind::BootIndex,
            "boot-index.redpack",
            b"boot",
        ));
        incomplete.write_to_path(p13.manifest_path()).unwrap();
        assert!(p13
            .publish_generation_pointer(&incomplete)
            .unwrap_err()
            .to_string()
            .contains("missing required"));
        assert!(!p13.current_pointer_path().exists());

        let i13 = idx(
            13,
            vec![ext(
                "events",
                b"a",
                b"z",
                "collection-data.redpack",
                0,
                b"collection-bytes",
                true,
            )],
        );
        let first_ptr = p13
            .publish_core_generation(&i13, b"collection-bytes", b"secondary-bytes")
            .unwrap();
        fs::write(p13.collection_data_path(), b"collection-ByTes").unwrap();
        let m13 = ServerlessManifest::read_from_path(p13.manifest_path()).unwrap();
        assert!(p13
            .publish_generation_pointer(&m13)
            .unwrap_err()
            .to_string()
            .contains("checksum mismatch"));

        // Incomplete next generation preserves existing pointer.
        let p14_next = p13.for_generation(14);
        let mut inc2 = ServerlessManifest::new("db", 14);
        inc2.push(ServerlessManifestEntry::from_bytes(
            ServerlessPackKind::BootIndex,
            "boot-index.redpack",
            b"boot",
        ));
        inc2.write_to_path(p14_next.manifest_path()).unwrap();
        assert!(p14_next
            .publish_generation_pointer(&inc2)
            .unwrap_err()
            .to_string()
            .contains("missing required"));
        assert_eq!(p13.read_current_pointer().unwrap(), first_ptr);

        // Identity mismatches before publish and during verified read.
        let p10 = ServerlessFilePlan::new(dir.path(), "db10", 10);
        assert!(p10
            .publish_generation_pointer(&ServerlessManifest::new("other", 10))
            .unwrap_err()
            .to_string()
            .contains("namespace"));
        assert!(p10
            .publish_generation_pointer(&ServerlessManifest::new("db10", 11))
            .unwrap_err()
            .to_string()
            .contains("generation"));
        assert!(!p10.current_pointer_path().exists());

        let m10_bytes = ServerlessManifest::new("db10", 10).encode();
        for (bad_ptr, expected) in [
            (
                ptr(
                    "other",
                    10,
                    "g00000000000000000010/manifest.redpack",
                    &m10_bytes,
                ),
                "namespace",
            ),
            (
                ptr(
                    "db10",
                    10,
                    "g00000000000000000010/boot-index.redpack",
                    &m10_bytes,
                ),
                "manifest path",
            ),
        ] {
            bad_ptr.write_to_path(p10.current_pointer_path()).unwrap();
            assert!(p10
                .read_current_pointer_verified()
                .unwrap_err()
                .to_string()
                .contains(expected));
        }

        let wrong_ns_m = ServerlessManifest::new("other", 10);
        wrong_ns_m.write_to_path(p10.manifest_path()).unwrap();
        ServerlessGenerationPointer::from_manifest(&p10, &wrong_ns_m)
            .write_to_path(p10.current_pointer_path())
            .unwrap();
        assert!(p10
            .read_current_pointer_verified()
            .unwrap_err()
            .to_string()
            .contains("manifest namespace"));

        let wrong_gen_bytes = ServerlessManifest::new("db10", 11).encode();
        fs::write(p10.manifest_path(), &wrong_gen_bytes).unwrap();
        ptr(
            "db10",
            10,
            "g00000000000000000010/manifest.redpack",
            &wrong_gen_bytes,
        )
        .write_to_path(p10.current_pointer_path())
        .unwrap();
        assert!(p10
            .read_current_pointer_verified()
            .unwrap_err()
            .to_string()
            .contains("manifest generation"));
    }

    #[test]
    fn file_plan_derives_cache_generation_hot_boot_and_writer_lease_contracts() {
        let plan = ServerlessFilePlan::for_data_path("/tmp/reddb/main.rdb", 41);
        assert_eq!(
            (plan.root.as_path(), plan.namespace.as_str()),
            (Path::new("/tmp/reddb/main.serverless"), "main")
        );

        let next = plan
            .for_generation(42)
            .with_cache_policy(ServerlessCachePolicy {
                keep_boot_index_local: true,
                keep_hot_snapshot_local: true,
                max_hot_bytes: 4096,
            });
        assert_eq!(
            (&next.root, &next.namespace, next.generation),
            (&plan.root, &plan.namespace, 42)
        );
        let cache = next.local_cache();
        assert_eq!(
            (cache.root.as_path(), cache.generation),
            (Path::new("/tmp/reddb/main.serverless/main/cache"), 42)
        );

        let hot = ServerlessBootPlan::hot(&next);
        assert_eq!(
            hot.required_first,
            vec![
                next.boot_index_path(),
                next.hot_snapshot_path(),
                next.wal_tail_path()
            ]
        );
        assert_eq!(
            hot.lazy_after_open,
            vec![
                next.manifest_path(),
                next.collection_data_path(),
                next.secondary_index_path()
            ]
        );

        let lease = ServerlessWriterLease {
            database_key: "main".to_string(),
            holder_id: "writer-a".to_string(),
            term: 7,
            generation: 3,
            acquired_at_ms: 100,
            expires_at_ms: 200,
        };
        let decoded = decode_serverless_writer_lease_json(
            &encode_serverless_writer_lease_json(&lease).unwrap(),
        )
        .unwrap();
        assert_eq!(decoded, lease);
        assert_eq!(decoded.fencing_token(), (7, 3));
        assert!(!decoded.is_expired(199));
        assert!(decoded.is_expired(200));
        assert!(decoded.fenced_by_term(8));

        let legacy = decode_serverless_writer_lease_json(
            br#"{"database_key":"main","holder_id":"writer-a","generation":3,"acquired_at_ms":100,"expires_at_ms":200}"#,
        )
        .unwrap();
        assert_eq!(legacy.term, SERVERLESS_WRITER_LEASE_DEFAULT_TERM);

        assert_eq!(
            serverless_writer_lease_key("leases/", "main"),
            "leases/main.lease.json"
        );
        assert_eq!(
            serverless_writer_lease_temp_path("write", 10, 20, 30)
                .file_name()
                .and_then(|n| n.to_str()),
            Some("reddb-lease-write-10-20-30.json")
        );
        let temp = ServerlessWriterLeaseTempFile::with_clock("write", 10, 20, 30);
        assert_eq!(
            temp.path().file_name().and_then(|n| n.to_str()),
            Some("reddb-lease-write-10-20-30.json")
        );
        temp.write_bytes(b"{\"lease\":true}").unwrap();
        assert_eq!(temp.read_bytes().unwrap(), b"{\"lease\":true}");
        temp.cleanup().unwrap();
        assert!(!temp.path().exists());
    }
}
