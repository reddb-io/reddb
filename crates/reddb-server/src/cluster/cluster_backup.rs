use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::server_ports::RedDBRuntimeServerExt;
use reddb_engine::hlc::HlcTimestamp;
use reddb_wire::replication::{
    decode_change_batch_binary, encode_change_record_fragments, frame_change_record_fragments,
    ChangeRecord,
};
use serde::{Deserialize, Serialize};

use crate::api::{RedDBError, RedDBResult};
use crate::cluster::archive_recovery::{ArchivedRangeReplica, RestoredArchiveReplica};
use crate::cluster::live_coordinator::{
    sanitize_archive_segment, write_file_atomic, ClusterCatalogEvent, LiveClusterCoordinator,
    PhysicalRangeBackupHeader, RangeRestoreOutcome, WireRangeOwnership, WireRangePartitionMeta,
    RANGE_BACKUP_MAGIC, RANGE_BACKUP_VERSION,
};
use crate::cluster::ownership::{CollectionId, RangeId, RangeOwnership};
use crate::cluster::ownership_transition::CommitWatermark;
use crate::cluster::partitioning::{
    CompositePartitionScheme, PartitionCatalog, PartitionRangeMapping, PartitionSpec,
};
use crate::cluster::placement_policy::PlacementPolicyStore;
use crate::replication::logical::{RANGE_METRICS_FORMAT, RANGE_METRICS_KIND};
use crate::storage::UnifiedStore;

pub const CLUSTER_BACKUP_FORMAT_VERSION: u32 = 1;
pub const ENV_CLUSTER_BACKUP_ROOT: &str = "REDDB_CLUSTER_BACKUP_ROOT";
pub const CLUSTER_BACKUP_MANIFEST_FILENAME: &str = "manifest.json";
pub const CLUSTER_BACKUP_RANGES_DIR: &str = "ranges";

const RDAR_HEADER_PREFIX_LEN: usize = 9;
const RDAR_PAYLOAD_LEN_BYTES: usize = 8;
const RDAR_MIN_FILE_BYTES: usize = RDAR_HEADER_PREFIX_LEN + RDAR_PAYLOAD_LEN_BYTES;
const ZSTD_BACKUP_COMPRESSION_LEVEL: i32 = 3;

const _: () = assert!(CLUSTER_BACKUP_FORMAT_VERSION == 1);
const _: () = assert!(RDAR_MIN_FILE_BYTES == 17);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WireHlcTimestamp {
    pub physical_ms: u64,
    pub logical: u32,
}

impl From<HlcTimestamp> for WireHlcTimestamp {
    fn from(ts: HlcTimestamp) -> Self {
        Self {
            physical_ms: ts.physical_ms,
            logical: ts.logical,
        }
    }
}

impl From<WireHlcTimestamp> for HlcTimestamp {
    fn from(ts: WireHlcTimestamp) -> Self {
        Self::new(ts.physical_ms, ts.logical)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackupDdl {
    pub sql: String,
    pub shard_column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_bucket_ns: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionBackupEntry {
    pub spec: PartitionSpec,
    pub mappings: Vec<PartitionRangeMapping>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composite_scheme: Option<CompositePartitionScheme>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackupCatalogRange {
    pub ownership: WireRangeOwnership,
    pub partition_meta: WireRangePartitionMeta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackupRangeFile {
    pub collection: String,
    pub range_id: u64,
    pub relative_path: String,
    pub size_bytes: u64,
    pub blake3_hex: String,
    pub records_count: u64,
    pub filtered_post_hlc_records: u64,
    pub raw_bytes_len: u64,
    pub raw_crc32: u32,
    pub compressed_bytes_len: u64,
    pub compressed_crc32: u32,
    pub watermark_term: u64,
    pub watermark_lsn: u64,
    pub ownership_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_safe_hlc: Option<WireHlcTimestamp>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackupManifest {
    pub format_version: u32,
    pub backup_id: String,
    pub cluster_id: String,
    pub created_at_ms: u64,
    pub catalog_version: u64,
    pub entity_format_version: u32,
    pub backup_hlc: WireHlcTimestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_safe_hlc: Option<WireHlcTimestamp>,
    pub ddls: BTreeMap<String, ClusterBackupDdl>,
    pub placement_policies_json: String,
    pub partition_specs: BTreeMap<String, PartitionBackupEntry>,
    pub catalog_ranges: Vec<ClusterBackupCatalogRange>,
    pub range_files: Vec<ClusterBackupRangeFile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackupManifestEnvelope {
    pub manifest: ClusterBackupManifest,
    pub manifest_blake3_hex: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackupOutcome {
    pub backup_id: String,
    pub cluster_id: String,
    pub backup_dir: String,
    pub manifest_path: String,
    pub manifest_blake3_hex: String,
    pub format_version: u32,
    pub created_at_ms: u64,
    pub catalog_version: u64,
    pub entity_format_version: u32,
    pub backup_hlc: WireHlcTimestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_safe_hlc: Option<WireHlcTimestamp>,
    pub ranges_backed_up: usize,
    pub total_records: u64,
    pub filtered_post_hlc_records: u64,
    pub total_bytes: u64,
    pub ddls_count: usize,
    pub partition_specs_count: usize,
}

fn default_repair_all_replicas() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterRestoreOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_hlc: Option<WireHlcTimestamp>,
    #[serde(default)]
    pub force_with_rpo_evidence: bool,
    #[serde(default = "default_repair_all_replicas")]
    pub repair_all_replicas: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_reason: Option<String>,
}

impl Default for ClusterRestoreOptions {
    fn default() -> Self {
        Self {
            target_hlc: None,
            force_with_rpo_evidence: false,
            repair_all_replicas: true,
            operator_reason: None,
        }
    }
}

impl ClusterRestoreOptions {
    pub fn with_target_hlc(mut self, target_hlc: HlcTimestamp) -> Self {
        self.target_hlc = Some(WireHlcTimestamp::from(target_hlc));
        self
    }

    pub fn with_force_with_rpo_evidence(mut self, force: bool) -> Self {
        self.force_with_rpo_evidence = force;
        self
    }

    pub fn with_repair_all_replicas(mut self, repair: bool) -> Self {
        self.repair_all_replicas = repair;
        self
    }

    pub fn with_operator_reason(mut self, reason: impl Into<String>) -> Self {
        self.operator_reason = Some(reason.into());
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterRestoreRequest {
    pub backup_dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_hlc_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_hlc_logical: Option<u32>,
    #[serde(default)]
    pub force_with_rpo_evidence: bool,
    #[serde(default = "default_repair_all_replicas")]
    pub repair_all_replicas: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_reason: Option<String>,
}

impl ClusterRestoreRequest {
    pub fn into_options(&self) -> RedDBResult<ClusterRestoreOptions> {
        let target_hlc = match (self.target_hlc_ms, self.target_hlc_logical) {
            (Some(physical_ms), logical) => Some(WireHlcTimestamp {
                physical_ms,
                logical: logical.unwrap_or(0),
            }),
            (None, Some(_)) => {
                return Err(RedDBError::InvalidOperation(
                    "target_hlc_logical requires target_hlc_ms".to_string(),
                ));
            }
            (None, None) => None,
        };
        Ok(ClusterRestoreOptions {
            target_hlc,
            force_with_rpo_evidence: self.force_with_rpo_evidence,
            repair_all_replicas: self.repair_all_replicas,
            operator_reason: self.operator_reason.clone(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterRestoreOutcome {
    pub backup_id: String,
    pub cluster_id: String,
    pub backup_dir: String,
    pub backup_hlc: WireHlcTimestamp,
    pub effective_hlc: WireHlcTimestamp,
    pub is_pitr: bool,
    pub ranges_restored: usize,
    pub collections_reestablished: usize,
    pub ddls_restored: usize,
    pub partition_specs_restored: usize,
    pub total_records_restored: u64,
    pub pitr_filtered_records: u64,
    pub range_outcomes: Vec<RangeRestoreOutcome>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackupInspectOutcome {
    pub valid: bool,
    pub backup_dir: String,
    pub format_version: u32,
    pub backup_id: String,
    pub cluster_id: String,
    pub created_at_ms: u64,
    pub catalog_version: u64,
    pub entity_format_version: u32,
    pub backup_hlc: WireHlcTimestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_safe_hlc: Option<WireHlcTimestamp>,
    pub manifest_blake3_hex: String,
    pub ranges_count: usize,
    pub total_records: u64,
    pub filtered_post_hlc_records: u64,
    pub total_bytes: u64,
    pub ddls_count: usize,
    pub partition_specs_count: usize,
    pub range_files: Vec<ClusterBackupRangeFile>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FilteredRdcbPayload {
    pub compressed_payload: Vec<u8>,
    pub raw_bytes_len: u64,
    pub raw_crc32: u32,
    pub compressed_bytes_len: u64,
    pub compressed_crc32: u32,
    pub records_count: u64,
    pub filtered_post_hlc_records: u64,
}

struct RangeBackupContext<'a> {
    canonical_backup_dir: &'a Path,
    backup_id: &'a str,
    backup_hlc: HlcTimestamp,
    entity_format_version: u32,
    created_at_ms: u64,
}

struct VerifiedRangeRestore {
    collection: String,
    range_id: u64,
    header: PhysicalRangeBackupHeader,
    restored: RestoredArchiveReplica,
    pitr_filtered_records: u64,
}

struct VerifiedBackupPreflight {
    canonical_dir: PathBuf,
    manifest: ClusterBackupManifest,
    policies: PlacementPolicyStore,
    effective_hlc: HlcTimestamp,
    ranges: Vec<VerifiedRangeRestore>,
    pitr_filtered_records: u64,
}

pub fn validate_backup_dir_path(backup_dir: &Path) -> RedDBResult<PathBuf> {
    let root_env = std::env::var(ENV_CLUSTER_BACKUP_ROOT)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    validate_backup_dir_path_with_root(backup_dir, root_env.as_deref().map(Path::new))
}

pub(crate) fn validate_backup_dir_path_with_root(
    backup_dir: &Path,
    allowed_root: Option<&Path>,
) -> RedDBResult<PathBuf> {
    let raw = backup_dir.to_string_lossy();
    if raw.trim().is_empty() {
        return Err(RedDBError::InvalidOperation(
            "cluster backup_dir must not be empty".to_string(),
        ));
    }
    if raw.contains('\0') {
        return Err(RedDBError::InvalidOperation(
            "cluster backup_dir must not contain NUL bytes".to_string(),
        ));
    }
    if has_parent_dir_traversal(backup_dir, &raw) {
        return Err(RedDBError::InvalidOperation(
            "cluster backup_dir must not contain parent-directory traversal (`..`)".to_string(),
        ));
    }
    let Some(root) = allowed_root else {
        return Ok(backup_dir.to_path_buf());
    };
    let root_raw = root.to_string_lossy();
    if root_raw.contains('\0') {
        return Err(RedDBError::InvalidOperation(format!(
            "{ENV_CLUSTER_BACKUP_ROOT} must not contain NUL bytes"
        )));
    }
    let canonical_root = std::fs::canonicalize(root).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "{ENV_CLUSTER_BACKUP_ROOT} `{}` cannot be resolved: {err}",
            root.display()
        ))
    })?;
    let candidate = if backup_dir.is_absolute() {
        backup_dir.to_path_buf()
    } else {
        canonical_root.join(backup_dir)
    };
    let resolved = resolve_path_preserving_missing(&candidate)?;
    if !resolved.starts_with(&canonical_root) {
        return Err(RedDBError::InvalidOperation(format!(
            "cluster backup_dir `{}` escapes configured {ENV_CLUSTER_BACKUP_ROOT} `{}`",
            backup_dir.display(),
            canonical_root.display()
        )));
    }
    Ok(resolved)
}

fn has_parent_dir_traversal(path: &Path, raw: &str) -> bool {
    path.components()
        .any(|component| matches!(component, Component::ParentDir))
        || raw.split(['/', '\\']).any(|segment| segment == "..")
}

fn resolve_path_preserving_missing(path: &Path) -> RedDBResult<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|err| RedDBError::Internal(format!("resolve current directory: {err}")))?
            .join(path)
    };
    let mut cursor = absolute.as_path();
    let mut missing_tail = Vec::new();
    while !cursor.exists() {
        if std::fs::symlink_metadata(cursor).is_ok() {
            return Err(RedDBError::InvalidOperation(format!(
                "cluster backup path `{}` contains a dangling symlink",
                path.display()
            )));
        }
        let Some(name) = cursor.file_name() else {
            return Err(RedDBError::InvalidOperation(format!(
                "cluster backup path `{}` has no existing ancestor directory",
                path.display()
            )));
        };
        missing_tail.push(name.to_os_string());
        let Some(parent) = cursor.parent() else {
            return Err(RedDBError::InvalidOperation(format!(
                "cluster backup path `{}` has no existing ancestor directory",
                path.display()
            )));
        };
        cursor = parent;
    }
    let mut resolved = std::fs::canonicalize(cursor).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "canonicalize backup path ancestor `{}`: {err}",
            cursor.display()
        ))
    })?;
    for segment in missing_tail.into_iter().rev() {
        resolved.push(segment);
    }
    Ok(resolved)
}

pub(crate) fn validate_range_relative_path(
    canonical_backup_dir: &Path,
    relative_path: &str,
) -> RedDBResult<PathBuf> {
    if relative_path.is_empty() || relative_path.contains('\0') {
        return Err(RedDBError::InvalidOperation(
            "range backup relative_path must be non-empty and free of NUL bytes".to_string(),
        ));
    }
    let Some(file_name) = relative_path.strip_prefix("ranges/") else {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup relative_path `{relative_path}` must start with `ranges/`"
        )));
    };
    if file_name.is_empty()
        || file_name.contains('/')
        || file_name.contains('\\')
        || file_name.contains("..")
        || !file_name.ends_with(".rdar")
    {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup relative_path `{relative_path}` has an invalid filename"
        )));
    }
    sanitize_archive_segment(file_name, "range backup filename")
        .map_err(RedDBError::InvalidOperation)?;
    let ranges_dir = canonical_backup_dir.join(CLUSTER_BACKUP_RANGES_DIR);
    let ranges_meta = std::fs::symlink_metadata(&ranges_dir).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "range backup directory `{}` unavailable: {err}",
            ranges_dir.display()
        ))
    })?;
    if ranges_meta.file_type().is_symlink() || !ranges_meta.is_dir() {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup directory `{}` must be a regular directory",
            ranges_dir.display()
        )));
    }
    let canonical_ranges_dir = std::fs::canonicalize(&ranges_dir).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "canonicalize range backup directory `{}`: {err}",
            ranges_dir.display()
        ))
    })?;
    if !canonical_ranges_dir.starts_with(canonical_backup_dir) {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup directory `{}` escapes backup_dir",
            ranges_dir.display()
        )));
    }
    let candidate = canonical_ranges_dir.join(file_name);
    let file_meta = std::fs::symlink_metadata(&candidate).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "range backup file `{relative_path}` unavailable: {err}"
        ))
    })?;
    if file_meta.file_type().is_symlink() || !file_meta.is_file() {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup file `{relative_path}` must be a regular file (symlinks rejected)"
        )));
    }
    let canonical_file = std::fs::canonicalize(&candidate).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "canonicalize range backup file `{relative_path}`: {err}"
        ))
    })?;
    if !canonical_file.starts_with(&canonical_ranges_dir)
        || !canonical_file.starts_with(canonical_backup_dir)
    {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup file `{relative_path}` escapes backup_dir"
        )));
    }
    Ok(canonical_file)
}

pub(crate) fn filter_rdcb_payload_at_hlc(
    raw_rdcb_bytes: &[u8],
    original_compressed_payload: &[u8],
    original_raw_crc32: u32,
    cutoff_hlc: HlcTimestamp,
    entity_format_version: u32,
) -> RedDBResult<FilteredRdcbPayload> {
    let records = decode_change_batch_binary(raw_rdcb_bytes).map_err(|err| {
        RedDBError::Internal(format!("decode RDCB payload for HLC cut failed: {err}"))
    })?;
    let total_records = records.len();
    let mut retained: Vec<ChangeRecord> = Vec::with_capacity(total_records);
    let mut filtered_count = 0u64;
    for record in records {
        if record_visible_at_hlc(&record, cutoff_hlc, entity_format_version)? {
            retained.push(record);
        } else {
            filtered_count = filtered_count.saturating_add(1);
        }
    }
    let retained_count = u64::try_from(retained.len()).map_err(|_| {
        RedDBError::Internal("retained RDCB record count overflowed u64".to_string())
    })?;
    if filtered_count == 0 {
        let raw_bytes_len = u64::try_from(raw_rdcb_bytes.len()).map_err(|_| {
            RedDBError::Internal("raw RDCB payload length overflowed u64".to_string())
        })?;
        let compressed_bytes_len =
            u64::try_from(original_compressed_payload.len()).map_err(|_| {
                RedDBError::Internal("compressed payload length overflowed u64".to_string())
            })?;
        return Ok(FilteredRdcbPayload {
            compressed_payload: original_compressed_payload.to_vec(),
            raw_bytes_len,
            raw_crc32: original_raw_crc32,
            compressed_bytes_len,
            compressed_crc32: crc32fast::hash(original_compressed_payload),
            records_count: retained_count,
            filtered_post_hlc_records: 0,
        });
    }
    let retained_u32 = u32::try_from(retained.len()).map_err(|_| {
        RedDBError::Internal(format!(
            "retained RDCB record count {} exceeds u32::MAX",
            retained.len()
        ))
    })?;
    let fragments = encode_change_record_fragments(&retained);
    let new_raw_bytes =
        frame_change_record_fragments(retained_u32, &[fragments.as_slice()], usize::MAX);
    let new_raw_crc32 = crc32fast::hash(&new_raw_bytes);
    let new_compressed_payload =
        zstd::bulk::compress(&new_raw_bytes, ZSTD_BACKUP_COMPRESSION_LEVEL).map_err(|err| {
            RedDBError::Internal(format!("zstd compress HLC-filtered payload failed: {err}"))
        })?;
    let new_compressed_crc32 = crc32fast::hash(&new_compressed_payload);
    let raw_bytes_len = u64::try_from(new_raw_bytes.len())
        .map_err(|_| RedDBError::Internal("filtered RDCB length overflowed u64".to_string()))?;
    let compressed_bytes_len = u64::try_from(new_compressed_payload.len()).map_err(|_| {
        RedDBError::Internal("filtered compressed length overflowed u64".to_string())
    })?;
    Ok(FilteredRdcbPayload {
        compressed_payload: new_compressed_payload,
        raw_bytes_len,
        raw_crc32: new_raw_crc32,
        compressed_bytes_len,
        compressed_crc32: new_compressed_crc32,
        records_count: retained_count,
        filtered_post_hlc_records: filtered_count,
    })
}

fn record_visible_at_hlc(
    record: &ChangeRecord,
    cutoff_hlc: HlcTimestamp,
    entity_format_version: u32,
) -> RedDBResult<bool> {
    let Some(entity_bytes) = record.entity_bytes.as_deref() else {
        return Ok(true);
    };
    let version = if record.range_id.is_some() && record.entity_kind == RANGE_METRICS_KIND {
        RANGE_METRICS_FORMAT
    } else {
        entity_format_version
    };
    let entity = UnifiedStore::deserialize_entity(entity_bytes, version).map_err(|err| {
        RedDBError::Internal(format!(
            "deserialize entity {} in collection `{}` for HLC filter failed: {err}",
            record.entity_id, record.collection
        ))
    })?;
    Ok(entity.commit_hlc().is_none_or(|ts| ts <= cutoff_hlc))
}

pub fn compute_manifest_blake3_hex(manifest: &ClusterBackupManifest) -> RedDBResult<String> {
    let canonical_bytes = serde_json::to_vec(manifest).map_err(|err| {
        RedDBError::Internal(format!(
            "serialize cluster backup manifest for BLAKE3 digest: {err}"
        ))
    })?;
    Ok(blake3::hash(&canonical_bytes).to_hex().to_string())
}

pub async fn backup_cluster_to_dir(
    coord: &Arc<LiveClusterCoordinator>,
    backup_dir: &Path,
    backup_id: Option<String>,
) -> RedDBResult<ClusterBackupOutcome> {
    let validated_dir = validate_backup_dir_path(backup_dir)?;
    coord.sync_from_supervisor_log();
    let backup_hlc = coord
        .hlc()
        .now()
        .map_err(|err| RedDBError::Internal(format!("stamp cluster backup HLC: {err}")))?;
    let created_at_ms = current_unix_ms();
    let resolved_backup_id = resolve_backup_id(backup_id, created_at_ms, backup_hlc)?;
    let cluster_id = coord.cluster_id().as_str().to_string();
    let entity_format_version = coord.store_format_version()?;
    let catalog = coord.catalog_snapshot();
    let catalog_version = catalog.topology_snapshot().version().value();
    let placement_policies_json = encode_placement_policies_json(coord)?;
    let (ddls, partition_specs) = snapshot_ddls_and_partitions(coord);
    let catalog_ranges = snapshot_sorted_catalog_ranges(&catalog);
    let keys: Vec<(String, u64)> = catalog_ranges
        .iter()
        .map(|entry| (entry.ownership.collection.clone(), entry.ownership.range_id))
        .collect();
    let cluster_safe_hlc = coord
        .hlc_safe_time()
        .global_closed_hlc(&keys)
        .map(WireHlcTimestamp::from);
    let ranges_dir = validated_dir.join(CLUSTER_BACKUP_RANGES_DIR);
    std::fs::create_dir_all(&ranges_dir).map_err(|err| {
        RedDBError::Internal(format!(
            "create cluster backup ranges directory `{}`: {err}",
            ranges_dir.display()
        ))
    })?;
    // Pair-assert containment after directory creation to catch TOCTOU symlink swaps.
    let canonical_dir = canonicalize_existing_backup_dir(&validated_dir)?;
    let canonical_dir = validate_backup_dir_path(&canonical_dir)?;
    let range_ctx = RangeBackupContext {
        canonical_backup_dir: &canonical_dir,
        backup_id: &resolved_backup_id,
        backup_hlc,
        entity_format_version,
        created_at_ms,
    };
    let mut range_files = Vec::with_capacity(catalog_ranges.len());
    let mut total_records = 0u64;
    let mut total_filtered_post_hlc = 0u64;
    let mut total_bytes = 0u64;
    for catalog_range in &catalog_ranges {
        let collection = &catalog_range.ownership.collection;
        let range_id = catalog_range.ownership.range_id;
        let range_file =
            export_and_write_range_file(coord, &range_ctx, collection, range_id).await?;
        total_records = total_records.saturating_add(range_file.records_count);
        total_filtered_post_hlc =
            total_filtered_post_hlc.saturating_add(range_file.filtered_post_hlc_records);
        total_bytes = total_bytes.saturating_add(range_file.size_bytes);
        range_files.push(range_file);
    }
    assert_eq!(
        range_files.len(),
        catalog_ranges.len(),
        "invariant: every catalog range must have a written backup file"
    );
    let manifest = ClusterBackupManifest {
        format_version: CLUSTER_BACKUP_FORMAT_VERSION,
        backup_id: resolved_backup_id.clone(),
        cluster_id: cluster_id.clone(),
        created_at_ms,
        catalog_version,
        entity_format_version,
        backup_hlc: WireHlcTimestamp::from(backup_hlc),
        cluster_safe_hlc,
        ddls,
        placement_policies_json,
        partition_specs,
        catalog_ranges,
        range_files,
    };
    let manifest_blake3_hex = compute_manifest_blake3_hex(&manifest)?;
    let envelope = ClusterBackupManifestEnvelope {
        manifest,
        manifest_blake3_hex: manifest_blake3_hex.clone(),
    };
    let envelope_bytes = serde_json::to_vec_pretty(&envelope).map_err(|err| {
        RedDBError::Internal(format!("serialize cluster backup manifest envelope: {err}"))
    })?;
    let manifest_path = canonical_dir.join(CLUSTER_BACKUP_MANIFEST_FILENAME);
    write_file_atomic(&manifest_path, &envelope_bytes).map_err(RedDBError::Internal)?;
    coord.record_cluster_backup_completed();
    Ok(ClusterBackupOutcome {
        backup_id: resolved_backup_id,
        cluster_id,
        backup_dir: canonical_dir.to_string_lossy().into_owned(),
        manifest_path: manifest_path.to_string_lossy().into_owned(),
        manifest_blake3_hex,
        format_version: CLUSTER_BACKUP_FORMAT_VERSION,
        created_at_ms,
        catalog_version,
        entity_format_version,
        backup_hlc: WireHlcTimestamp::from(backup_hlc),
        cluster_safe_hlc,
        ranges_backed_up: envelope.manifest.range_files.len(),
        total_records,
        filtered_post_hlc_records: total_filtered_post_hlc,
        total_bytes,
        ddls_count: envelope.manifest.ddls.len(),
        partition_specs_count: envelope.manifest.partition_specs.len(),
    })
}

async fn export_and_write_range_file(
    coord: &Arc<LiveClusterCoordinator>,
    ctx: &RangeBackupContext<'_>,
    collection: &str,
    range_id: u64,
) -> RedDBResult<ClusterBackupRangeFile> {
    let exported = coord
        .fetch_authoritative_range_archive(collection, range_id)
        .await?;
    let raw_bytes =
        zstd::stream::decode_all(exported.compressed_payload.as_slice()).map_err(|err| {
            RedDBError::Internal(format!(
                "decompress exported range {collection}/{range_id}: {err}"
            ))
        })?;
    let computed_raw_crc32 = crc32fast::hash(&raw_bytes);
    if computed_raw_crc32 != exported.raw_crc32 {
        return Err(RedDBError::Internal(format!(
            "exported range {collection}/{range_id} raw CRC32 mismatch: expected {:#010x}, computed {:#010x}",
            exported.raw_crc32, computed_raw_crc32
        )));
    }
    let filtered = filter_rdcb_payload_at_hlc(
        &raw_bytes,
        &exported.compressed_payload,
        exported.raw_crc32,
        ctx.backup_hlc,
        ctx.entity_format_version,
    )?;
    let sanitized_coll = safe_collection_filename_segment(collection);
    let file_name = format!("{sanitized_coll}__r{range_id}.rdar");
    sanitize_archive_segment(&file_name, "range backup filename")
        .map_err(RedDBError::InvalidOperation)?;
    let relative_path = format!("{CLUSTER_BACKUP_RANGES_DIR}/{file_name}");
    let header = PhysicalRangeBackupHeader {
        archive_id: format!("{}-{sanitized_coll}-r{range_id}", ctx.backup_id),
        collection: collection.to_string(),
        range_id,
        shard_column: exported.shard_column,
        ddl_sql: exported.ddl_sql,
        records_count: filtered.records_count,
        watermark_term: exported.watermark_term,
        watermark_lsn: exported.watermark_lsn,
        ownership_epoch: exported.ownership_epoch,
        raw_bytes_len: filtered.raw_bytes_len,
        raw_crc32: filtered.raw_crc32,
        compressed_crc32: filtered.compressed_crc32,
        created_at_ms: ctx.created_at_ms,
    };
    let envelope = encode_rdar_v1(&header, &filtered.compressed_payload)?;
    let blake3_hex = blake3::hash(&envelope).to_hex().to_string();
    let size_bytes = u64::try_from(envelope.len())
        .map_err(|_| RedDBError::Internal("RDAR envelope length overflowed u64".to_string()))?;
    let target_path = ctx
        .canonical_backup_dir
        .join(CLUSTER_BACKUP_RANGES_DIR)
        .join(&file_name);
    let written = write_file_atomic(&target_path, &envelope).map_err(RedDBError::Internal)?;
    assert_eq!(
        written, size_bytes,
        "invariant: atomic range backup write must persist exact byte count"
    );
    let range_safe_hlc = coord
        .hlc_safe_time()
        .range_safe_hlc(collection, range_id)
        .map(WireHlcTimestamp::from);
    Ok(ClusterBackupRangeFile {
        collection: collection.to_string(),
        range_id,
        relative_path,
        size_bytes,
        blake3_hex,
        records_count: filtered.records_count,
        filtered_post_hlc_records: filtered.filtered_post_hlc_records,
        raw_bytes_len: filtered.raw_bytes_len,
        raw_crc32: filtered.raw_crc32,
        compressed_bytes_len: filtered.compressed_bytes_len,
        compressed_crc32: filtered.compressed_crc32,
        watermark_term: exported.watermark_term,
        watermark_lsn: exported.watermark_lsn,
        ownership_epoch: exported.ownership_epoch,
        range_safe_hlc,
    })
}

pub fn inspect_cluster_backup_dir(backup_dir: &Path) -> RedDBResult<ClusterBackupInspectOutcome> {
    let validated_dir = validate_backup_dir_path(backup_dir)?;
    let canonical_dir = canonicalize_existing_backup_dir(&validated_dir)?;
    let (envelope, _policies) = load_and_verify_manifest(&canonical_dir)?;
    let manifest = envelope.manifest;
    let mut total_records = 0u64;
    let mut filtered_post_hlc_records = 0u64;
    let mut total_bytes = 0u64;
    for entry in &manifest.range_files {
        let (_header, _compressed_payload) = read_and_verify_range_file(&canonical_dir, entry)?;
        total_records = total_records.saturating_add(entry.records_count);
        filtered_post_hlc_records =
            filtered_post_hlc_records.saturating_add(entry.filtered_post_hlc_records);
        total_bytes = total_bytes.saturating_add(entry.size_bytes);
    }
    Ok(ClusterBackupInspectOutcome {
        valid: true,
        backup_dir: canonical_dir.to_string_lossy().into_owned(),
        format_version: manifest.format_version,
        backup_id: manifest.backup_id,
        cluster_id: manifest.cluster_id,
        created_at_ms: manifest.created_at_ms,
        catalog_version: manifest.catalog_version,
        entity_format_version: manifest.entity_format_version,
        backup_hlc: manifest.backup_hlc,
        cluster_safe_hlc: manifest.cluster_safe_hlc,
        manifest_blake3_hex: envelope.manifest_blake3_hex,
        ranges_count: manifest.range_files.len(),
        total_records,
        filtered_post_hlc_records,
        total_bytes,
        ddls_count: manifest.ddls.len(),
        partition_specs_count: manifest.partition_specs.len(),
        range_files: manifest.range_files,
    })
}

pub async fn restore_cluster_from_dir(
    coord: &Arc<LiveClusterCoordinator>,
    backup_dir: &Path,
    options: ClusterRestoreOptions,
) -> RedDBResult<ClusterRestoreOutcome> {
    coord.sync_from_supervisor_log();
    // Phase 1: zero-mutation fail-closed pre-flight across manifest, policies, specs, and every range shard.
    let preflight = preflight_cluster_restore(coord, backup_dir, &options)?;
    let backup_hlc = preflight.manifest.backup_hlc;
    let effective_hlc = preflight.effective_hlc;
    let is_pitr = options.target_hlc.is_some();
    // Phase 2: restore metadata, placement policies, partition specs, DDLs, and any missing catalog ranges.
    let (collections_reestablished, ddls_restored, partition_specs_restored) =
        restore_cluster_metadata_and_catalog(coord, &preflight.manifest, preflight.policies)
            .await?;
    // Phase 3: apply each pre-validated range archive seed, advance HLC safe-time, and publish topology.
    let mut range_outcomes = Vec::with_capacity(preflight.ranges.len());
    let mut total_records_restored = 0u64;
    for verified in preflight.ranges {
        let ddl_opt = resolve_restore_ddl_opt(&preflight.manifest, &verified);
        let outcome = coord
            .apply_restored_archive_seed(
                &verified.collection,
                verified.range_id,
                verified.restored,
                ddl_opt,
                None,
                options.repair_all_replicas,
                false,
                options.force_with_rpo_evidence,
                options.operator_reason.as_deref(),
            )
            .await?;
        total_records_restored = total_records_restored.saturating_add(outcome.records_restored);
        coord.hlc_safe_time().advance_range_hlc(
            &verified.collection,
            verified.range_id,
            effective_hlc,
        );
        range_outcomes.push(outcome);
    }
    coord.publish_topology_snapshot();
    coord.record_cluster_restore_completed();
    Ok(ClusterRestoreOutcome {
        backup_id: preflight.manifest.backup_id,
        cluster_id: preflight.manifest.cluster_id,
        backup_dir: preflight.canonical_dir.to_string_lossy().into_owned(),
        backup_hlc,
        effective_hlc: WireHlcTimestamp::from(effective_hlc),
        is_pitr,
        ranges_restored: range_outcomes.len(),
        collections_reestablished,
        ddls_restored,
        partition_specs_restored,
        total_records_restored,
        pitr_filtered_records: preflight.pitr_filtered_records,
        range_outcomes,
    })
}

fn preflight_cluster_restore(
    coord: &LiveClusterCoordinator,
    backup_dir: &Path,
    options: &ClusterRestoreOptions,
) -> RedDBResult<VerifiedBackupPreflight> {
    let validated_dir = validate_backup_dir_path(backup_dir)?;
    let canonical_dir = canonicalize_existing_backup_dir(&validated_dir)?;
    let (envelope, policies) = load_and_verify_manifest(&canonical_dir)?;
    let manifest = envelope.manifest;
    let backup_hlc: HlcTimestamp = manifest.backup_hlc.into();
    let effective_hlc = match options.target_hlc {
        Some(target_wire) => {
            let target: HlcTimestamp = target_wire.into();
            if target > backup_hlc {
                return Err(RedDBError::InvalidOperation(format!(
                    "PITR target_hlc ({target}) exceeds backup_hlc ({backup_hlc})"
                )));
            }
            target
        }
        None => backup_hlc,
    };
    let live_catalog = coord.catalog_snapshot();
    let mut verified_ranges = Vec::with_capacity(manifest.range_files.len());
    let mut pitr_filtered_records = 0u64;
    for entry in &manifest.range_files {
        let verified = verify_and_prepare_range_restore(
            coord,
            &live_catalog,
            &canonical_dir,
            entry,
            manifest.entity_format_version,
            options.target_hlc.map(HlcTimestamp::from),
            options.force_with_rpo_evidence,
        )?;
        pitr_filtered_records =
            pitr_filtered_records.saturating_add(verified.pitr_filtered_records);
        verified_ranges.push(verified);
    }
    Ok(VerifiedBackupPreflight {
        canonical_dir,
        manifest,
        policies,
        effective_hlc,
        ranges: verified_ranges,
        pitr_filtered_records,
    })
}

fn verify_and_prepare_range_restore(
    coord: &LiveClusterCoordinator,
    live_catalog: &crate::cluster::ownership::ShardOwnershipCatalog,
    canonical_dir: &Path,
    entry: &ClusterBackupRangeFile,
    entity_format_version: u32,
    pitr_target_hlc: Option<HlcTimestamp>,
    force_with_rpo_evidence: bool,
) -> RedDBResult<VerifiedRangeRestore> {
    let (header, compressed_payload) = read_and_verify_range_file(canonical_dir, entry)?;
    let coll_id = CollectionId::new(&entry.collection)
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    let watermark = CommitWatermark::new(header.watermark_term, header.watermark_lsn);
    if !force_with_rpo_evidence
        && live_catalog
            .range(&coll_id, RangeId::new(entry.range_id))
            .is_some()
    {
        let latest_wm = coord.latest_range_watermark(&entry.collection, entry.range_id);
        let covers = watermark.term > latest_wm.term
            || (watermark.term == latest_wm.term && watermark.lsn >= latest_wm.lsn);
        if !covers {
            let gap = if watermark.term == latest_wm.term {
                latest_wm.lsn.saturating_sub(watermark.lsn)
            } else {
                latest_wm.lsn
            };
            return Err(RedDBError::InvalidOperation(format!(
                "archive `{}` for {}/{} watermark (term={}, lsn={}) is behind latest committed watermark (term={}, lsn={}); pass force_with_rpo_evidence=true to restore with RPO gap of {gap} LSNs",
                header.archive_id,
                entry.collection,
                entry.range_id,
                watermark.term,
                watermark.lsn,
                latest_wm.term,
                latest_wm.lsn
            )));
        }
    }
    let archived = ArchivedRangeReplica::new(
        coll_id.clone(),
        RangeId::new(entry.range_id),
        header.archive_id.clone(),
        compressed_payload.clone(),
        header.raw_crc32,
        watermark,
    );
    let restored = archived.restore().map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "verify range archive {}/{}: {err}",
            entry.collection, entry.range_id
        ))
    })?;
    decode_change_batch_binary(restored.seed_bytes()).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "invalid RDCB payload in range archive {}/{}: {err}",
            entry.collection, entry.range_id
        ))
    })?;
    let (final_restored, pitr_filtered_records) = match pitr_target_hlc {
        Some(cutoff) => {
            let filtered = filter_rdcb_payload_at_hlc(
                restored.seed_bytes(),
                &compressed_payload,
                header.raw_crc32,
                cutoff,
                entity_format_version,
            )?;
            if filtered.filtered_post_hlc_records > 0 {
                let rebuilt = ArchivedRangeReplica::new(
                    coll_id,
                    RangeId::new(entry.range_id),
                    header.archive_id.clone(),
                    filtered.compressed_payload,
                    filtered.raw_crc32,
                    watermark,
                )
                .restore()
                .map_err(|err| {
                    RedDBError::Internal(format!(
                        "rebuild PITR-filtered archive for {}/{}: {err}",
                        entry.collection, entry.range_id
                    ))
                })?;
                (rebuilt, filtered.filtered_post_hlc_records)
            } else {
                (restored, 0)
            }
        }
        None => (restored, 0),
    };
    Ok(VerifiedRangeRestore {
        collection: entry.collection.clone(),
        range_id: entry.range_id,
        header,
        restored: final_restored,
        pitr_filtered_records,
    })
}

async fn restore_cluster_metadata_and_catalog(
    coord: &Arc<LiveClusterCoordinator>,
    manifest: &ClusterBackupManifest,
    policies: PlacementPolicyStore,
) -> RedDBResult<(usize, usize, usize)> {
    *coord.placement_policies().write() = policies;
    let live_nodes = coord.live_data_node_ids();
    let mut shard_columns = BTreeMap::new();
    let mut time_buckets = BTreeMap::new();
    let mut ddls_map = BTreeMap::new();
    for (collection, ddl) in &manifest.ddls {
        if !ddl.shard_column.is_empty() {
            shard_columns.insert(collection.clone(), ddl.shard_column.clone());
        }
        time_buckets.insert(collection.clone(), ddl.time_bucket_ns);
        if !ddl.sql.trim().is_empty() {
            ddls_map.insert(
                collection.clone(),
                (ddl.sql.clone(), ddl.shard_column.clone()),
            );
        }
    }
    let mut composite_schemes = BTreeMap::new();
    let mut partition_specs_restored = 0usize;
    {
        let mut part_cat = coord.partition_catalog().write();
        for (collection, entry) in &manifest.partition_specs {
            if let Some(ref scheme) = entry.composite_scheme {
                composite_schemes.insert(collection.clone(), scheme.clone());
            }
            if !entry.mappings.is_empty() {
                let remapped_mappings =
                    remap_partition_mappings_to_live_nodes(&entry.mappings, &live_nodes);
                part_cat
                    .register_collection(collection, entry.spec.clone(), remapped_mappings)
                    .map_err(|err| {
                        RedDBError::Internal(format!(
                            "restore partition catalog for `{collection}`: {err}"
                        ))
                    })?;
            }
            partition_specs_restored += 1;
        }
    }
    coord.restore_local_collection_metadata(
        &shard_columns,
        &time_buckets,
        &ddls_map,
        &composite_schemes,
    );
    let collections_reestablished =
        reestablish_missing_catalog_ranges(coord, manifest, &live_nodes).await?;
    let mut ddls_restored = 0usize;
    for (collection, ddl) in &manifest.ddls {
        if ddl.sql.trim().is_empty() {
            continue;
        }
        coord
            .commit_catalog_event_for_restore(ClusterCatalogEvent::RecordDdl {
                collection: collection.clone(),
                sql: ddl.sql.clone(),
                shard_column: ddl.shard_column.clone(),
            })
            .await?;
        coord
            .broadcast_restored_ddl(collection, &ddl.sql, &ddl.shard_column)
            .await;
        ddls_restored += 1;
    }
    Ok((
        collections_reestablished,
        ddls_restored,
        partition_specs_restored,
    ))
}

async fn reestablish_missing_catalog_ranges(
    coord: &Arc<LiveClusterCoordinator>,
    manifest: &ClusterBackupManifest,
    live_nodes: &[String],
) -> RedDBResult<usize> {
    let mut grouped: BTreeMap<String, Vec<&ClusterBackupCatalogRange>> = BTreeMap::new();
    for entry in &manifest.catalog_ranges {
        grouped
            .entry(entry.ownership.collection.clone())
            .or_default()
            .push(entry);
    }
    let live_catalog = coord.catalog_snapshot();
    let mut collections_reestablished = 0usize;
    for (collection, saved_ranges) in grouped {
        let coll_id = CollectionId::new(&collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let existing_count = live_catalog.ranges_for(&coll_id).count();
        if existing_count == 0 {
            let ddl = manifest.ddls.get(&collection);
            let shard_column = ddl
                .map(|d| d.shard_column.clone())
                .filter(|col| !col.is_empty())
                .unwrap_or_else(|| "id".to_string());
            let time_bucket_ns = ddl.and_then(|d| d.time_bucket_ns);
            let shard_key_mode = saved_ranges
                .first()
                .map(|entry| entry.ownership.shard_key_mode.clone())
                .unwrap_or_else(|| "hash".to_string());
            let remapped_ranges: Vec<WireRangeOwnership> = saved_ranges
                .iter()
                .enumerate()
                .map(|(idx, entry)| {
                    remap_range_ownership_to_live_nodes(&entry.ownership, live_nodes, idx)
                })
                .collect();
            let range_metadata: Vec<WireRangePartitionMeta> = saved_ranges
                .iter()
                .map(|entry| entry.partition_meta.clone())
                .collect();
            let part_entry = manifest.partition_specs.get(&collection);
            let has_partition_meta = part_entry.is_some()
                || range_metadata
                    .iter()
                    .any(|meta| meta.range_bounds.is_some() || meta.logical_partition_id.is_some());
            let event = if has_partition_meta {
                ClusterCatalogEvent::EstablishPartitionedCollection {
                    collection: collection.clone(),
                    shard_column,
                    shard_key_mode,
                    ranges: remapped_ranges,
                    time_bucket_ns,
                    range_metadata,
                    colocated_with: None,
                    effective_policy: None,
                    partition_policies: BTreeMap::new(),
                    partition_spec: part_entry.map(|entry| entry.spec.clone()),
                    partition_mappings: part_entry
                        .map(|entry| {
                            remap_partition_mappings_to_live_nodes(&entry.mappings, live_nodes)
                        })
                        .unwrap_or_default(),
                }
            } else {
                ClusterCatalogEvent::EstablishCollection {
                    collection: collection.clone(),
                    shard_column,
                    shard_key_mode,
                    ranges: remapped_ranges,
                    time_bucket_ns,
                }
            };
            coord.commit_catalog_event_for_restore(event).await?;
            collections_reestablished += 1;
        } else {
            for (idx, saved) in saved_ranges.iter().enumerate() {
                if live_catalog
                    .range(&coll_id, RangeId::new(saved.ownership.range_id))
                    .is_some()
                {
                    continue;
                }
                let remapped =
                    remap_range_ownership_to_live_nodes(&saved.ownership, live_nodes, idx);
                coord
                    .commit_catalog_event_for_restore(ClusterCatalogEvent::UpdateRange {
                        range: remapped,
                    })
                    .await?;
            }
        }
    }
    Ok(collections_reestablished)
}

fn remap_range_ownership_to_live_nodes(
    saved: &WireRangeOwnership,
    live_nodes: &[String],
    index: usize,
) -> WireRangeOwnership {
    let mut remapped = saved.clone();
    remapped.ownership_epoch = remapped.ownership_epoch.max(1);
    remapped.catalog_version = remapped.catalog_version.max(1);
    if live_nodes.is_empty() {
        return remapped;
    }
    if live_nodes.iter().any(|id| id == &saved.owner_id) {
        remapped.hot_mirror_replicas = saved
            .hot_mirror_replicas
            .iter()
            .filter(|id| *id != &saved.owner_id && live_nodes.iter().any(|live| live == *id))
            .cloned()
            .collect();
        return remapped;
    }
    let owner_idx = index % live_nodes.len();
    let owner_id = live_nodes[owner_idx].clone();
    let desired_replicas = usize::from(saved.replication_factor.max(1))
        .saturating_sub(1)
        .min(live_nodes.len().saturating_sub(1));
    let mut replicas = Vec::with_capacity(desired_replicas);
    for offset in 1..=desired_replicas {
        let candidate = &live_nodes[(owner_idx + offset) % live_nodes.len()];
        if candidate != &owner_id {
            replicas.push(candidate.clone());
        }
    }
    remapped.owner_id = owner_id;
    remapped.hot_mirror_replicas = replicas;
    remapped
}

fn remap_partition_mappings_to_live_nodes(
    mappings: &[PartitionRangeMapping],
    live_nodes: &[String],
) -> Vec<PartitionRangeMapping> {
    if live_nodes.is_empty() {
        return mappings.to_vec();
    }
    mappings
        .iter()
        .enumerate()
        .map(|(idx, mapping)| {
            let mut copy = mapping.clone();
            if !live_nodes.iter().any(|id| id == &copy.owner_id) {
                copy.owner_id = live_nodes[idx % live_nodes.len()].clone();
            }
            copy
        })
        .collect()
}

fn load_and_verify_manifest(
    canonical_backup_dir: &Path,
) -> RedDBResult<(ClusterBackupManifestEnvelope, PlacementPolicyStore)> {
    let manifest_path = canonical_backup_dir.join(CLUSTER_BACKUP_MANIFEST_FILENAME);
    let meta = std::fs::symlink_metadata(&manifest_path).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "cluster backup manifest `{}` unavailable: {err}",
            manifest_path.display()
        ))
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(RedDBError::InvalidOperation(format!(
            "cluster backup manifest `{}` must be a regular file",
            manifest_path.display()
        )));
    }
    let canonical_manifest = std::fs::canonicalize(&manifest_path).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "canonicalize cluster backup manifest `{}`: {err}",
            manifest_path.display()
        ))
    })?;
    if !canonical_manifest.starts_with(canonical_backup_dir) {
        return Err(RedDBError::InvalidOperation(
            "cluster backup manifest escapes backup_dir".to_string(),
        ));
    }
    let raw = std::fs::read(&canonical_manifest).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "read cluster backup manifest `{}`: {err}",
            canonical_manifest.display()
        ))
    })?;
    let envelope: ClusterBackupManifestEnvelope = serde_json::from_slice(&raw).map_err(|err| {
        RedDBError::InvalidOperation(format!("invalid cluster backup manifest JSON: {err}"))
    })?;
    if envelope.manifest.format_version != CLUSTER_BACKUP_FORMAT_VERSION {
        return Err(RedDBError::InvalidOperation(format!(
            "unsupported cluster backup format_version {} (expected {CLUSTER_BACKUP_FORMAT_VERSION})",
            envelope.manifest.format_version
        )));
    }
    if envelope.manifest.backup_id.trim().is_empty() {
        return Err(RedDBError::InvalidOperation(
            "cluster backup manifest has an empty backup_id".to_string(),
        ));
    }
    let computed_blake3 = compute_manifest_blake3_hex(&envelope.manifest)?;
    if computed_blake3 != envelope.manifest_blake3_hex {
        return Err(RedDBError::InvalidOperation(format!(
            "cluster backup manifest BLAKE3 mismatch: expected {}, computed {computed_blake3}",
            envelope.manifest_blake3_hex
        )));
    }
    let policies = PlacementPolicyStore::decode_json_bytes(
        envelope.manifest.placement_policies_json.as_bytes(),
    )
    .map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "invalid placement policies in cluster backup manifest: {err}"
        ))
    })?;
    validate_manifest_partitions_and_ranges(&envelope.manifest)?;
    Ok((envelope, policies))
}

fn validate_manifest_partitions_and_ranges(manifest: &ClusterBackupManifest) -> RedDBResult<()> {
    let mut scratch_partition_catalog = PartitionCatalog::multi_collection();
    for (collection, entry) in &manifest.partition_specs {
        entry.spec.validate().map_err(|err| {
            RedDBError::InvalidOperation(format!(
                "invalid partition spec for `{collection}` in backup manifest: {err}"
            ))
        })?;
        if let Some(ref scheme) = entry.composite_scheme {
            CompositePartitionScheme::new(scheme.levels().to_vec()).map_err(|err| {
                RedDBError::InvalidOperation(format!(
                    "invalid composite partition scheme for `{collection}` in backup manifest: {err}"
                ))
            })?;
        }
        if !entry.mappings.is_empty() {
            scratch_partition_catalog
                .register_collection(collection, entry.spec.clone(), entry.mappings.clone())
                .map_err(|err| {
                    RedDBError::InvalidOperation(format!(
                        "invalid partition mappings for `{collection}` in backup manifest: {err}"
                    ))
                })?;
        }
    }
    let mut catalog_keys = BTreeSet::new();
    for range in &manifest.catalog_ranges {
        CollectionId::new(&range.ownership.collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let key = (range.ownership.collection.clone(), range.ownership.range_id);
        if !catalog_keys.insert(key.clone()) {
            return Err(RedDBError::InvalidOperation(format!(
                "duplicate catalog range {}/{} in backup manifest",
                key.0, key.1
            )));
        }
    }
    let mut file_keys = BTreeSet::new();
    for file in &manifest.range_files {
        CollectionId::new(&file.collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let key = (file.collection.clone(), file.range_id);
        if !file_keys.insert(key.clone()) {
            return Err(RedDBError::InvalidOperation(format!(
                "duplicate range file entry {}/{} in backup manifest",
                key.0, key.1
            )));
        }
    }
    if catalog_keys != file_keys {
        return Err(RedDBError::InvalidOperation(
            "backup manifest catalog_ranges and range_files sets do not match".to_string(),
        ));
    }
    Ok(())
}

fn read_and_verify_range_file(
    canonical_backup_dir: &Path,
    entry: &ClusterBackupRangeFile,
) -> RedDBResult<(PhysicalRangeBackupHeader, Vec<u8>)> {
    let file_path = validate_range_relative_path(canonical_backup_dir, &entry.relative_path)?;
    let raw_file = std::fs::read(&file_path).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "read range backup file `{}`: {err}",
            entry.relative_path
        ))
    })?;
    let actual_size = u64::try_from(raw_file.len())
        .map_err(|_| RedDBError::Internal("range backup file length overflowed u64".to_string()))?;
    if actual_size != entry.size_bytes {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup file `{}` size mismatch: expected {} bytes, found {actual_size} bytes",
            entry.relative_path, entry.size_bytes
        )));
    }
    let actual_blake3 = blake3::hash(&raw_file).to_hex().to_string();
    if actual_blake3 != entry.blake3_hex {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup file `{}` BLAKE3 mismatch: expected {}, computed {actual_blake3}",
            entry.relative_path, entry.blake3_hex
        )));
    }
    let (header, compressed_payload) = decode_and_verify_rdar_v1(&raw_file)?;
    verify_rdar_header_matches_entry(&header, &compressed_payload, entry)?;
    Ok((header, compressed_payload))
}

fn encode_rdar_v1(
    header: &PhysicalRangeBackupHeader,
    compressed_payload: &[u8],
) -> RedDBResult<Vec<u8>> {
    let header_json = serde_json::to_vec(header)
        .map_err(|err| RedDBError::Internal(format!("serialize RDAR header: {err}")))?;
    let header_len_u32 = u32::try_from(header_json.len())
        .map_err(|_| RedDBError::Internal("RDAR header exceeds u32::MAX bytes".to_string()))?;
    let payload_len_u64 = u64::try_from(compressed_payload.len())
        .map_err(|_| RedDBError::Internal("RDAR payload exceeds u64::MAX bytes".to_string()))?;
    let total_capacity = RDAR_MIN_FILE_BYTES
        .saturating_add(header_json.len())
        .saturating_add(compressed_payload.len());
    let mut envelope = Vec::with_capacity(total_capacity);
    envelope.extend_from_slice(&RANGE_BACKUP_MAGIC);
    envelope.push(RANGE_BACKUP_VERSION);
    envelope.extend_from_slice(&header_len_u32.to_le_bytes());
    envelope.extend_from_slice(&header_json);
    envelope.extend_from_slice(&payload_len_u64.to_le_bytes());
    envelope.extend_from_slice(compressed_payload);
    Ok(envelope)
}

fn decode_and_verify_rdar_v1(raw_file: &[u8]) -> RedDBResult<(PhysicalRangeBackupHeader, Vec<u8>)> {
    if raw_file.len() < RDAR_MIN_FILE_BYTES || raw_file[0..4] != RANGE_BACKUP_MAGIC {
        return Err(RedDBError::InvalidOperation(
            "invalid range backup file magic (expected RDAR)".to_string(),
        ));
    }
    if raw_file[4] != RANGE_BACKUP_VERSION {
        return Err(RedDBError::InvalidOperation(format!(
            "unsupported range backup version {}",
            raw_file[4]
        )));
    }
    let header_len_bytes: [u8; 4] = raw_file[5..9]
        .try_into()
        .map_err(|_| RedDBError::InvalidOperation("truncated RDAR header length".to_string()))?;
    let header_len = usize::try_from(u32::from_le_bytes(header_len_bytes)).map_err(|_| {
        RedDBError::InvalidOperation("RDAR header length exceeds usize".to_string())
    })?;
    let header_end = RDAR_HEADER_PREFIX_LEN
        .checked_add(header_len)
        .ok_or_else(|| RedDBError::InvalidOperation("RDAR header length overflow".to_string()))?;
    let payload_start = header_end
        .checked_add(RDAR_PAYLOAD_LEN_BYTES)
        .ok_or_else(|| RedDBError::InvalidOperation("RDAR payload offset overflow".to_string()))?;
    if raw_file.len() < payload_start {
        return Err(RedDBError::InvalidOperation(
            "range backup file truncated before payload".to_string(),
        ));
    }
    let header: PhysicalRangeBackupHeader =
        serde_json::from_slice(&raw_file[RDAR_HEADER_PREFIX_LEN..header_end]).map_err(|err| {
            RedDBError::InvalidOperation(format!("invalid RDAR backup header: {err}"))
        })?;
    let payload_len_bytes: [u8; 8] = raw_file[header_end..payload_start]
        .try_into()
        .map_err(|_| RedDBError::InvalidOperation("truncated RDAR payload length".to_string()))?;
    let payload_len = usize::try_from(u64::from_le_bytes(payload_len_bytes)).map_err(|_| {
        RedDBError::InvalidOperation("RDAR payload length exceeds usize".to_string())
    })?;
    let expected_total = payload_start
        .checked_add(payload_len)
        .ok_or_else(|| RedDBError::InvalidOperation("RDAR total length overflow".to_string()))?;
    if raw_file.len() != expected_total {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup payload length mismatch: expected {expected_total} bytes, got {}",
            raw_file.len()
        )));
    }
    let compressed_payload = raw_file[payload_start..].to_vec();
    let computed_compressed_crc = crc32fast::hash(&compressed_payload);
    if computed_compressed_crc != header.compressed_crc32 {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup compressed CRC32 mismatch: expected {:#010x}, computed {:#010x}",
            header.compressed_crc32, computed_compressed_crc
        )));
    }
    Ok((header, compressed_payload))
}

fn verify_rdar_header_matches_entry(
    header: &PhysicalRangeBackupHeader,
    compressed_payload: &[u8],
    entry: &ClusterBackupRangeFile,
) -> RedDBResult<()> {
    let payload_len = u64::try_from(compressed_payload.len())
        .map_err(|_| RedDBError::Internal("compressed payload len overflowed u64".to_string()))?;
    if header.collection != entry.collection
        || header.range_id != entry.range_id
        || header.records_count != entry.records_count
        || header.raw_bytes_len != entry.raw_bytes_len
        || header.raw_crc32 != entry.raw_crc32
        || payload_len != entry.compressed_bytes_len
        || header.compressed_crc32 != entry.compressed_crc32
        || header.watermark_term != entry.watermark_term
        || header.watermark_lsn != entry.watermark_lsn
        || header.ownership_epoch != entry.ownership_epoch
    {
        return Err(RedDBError::InvalidOperation(format!(
            "range backup file `{}` RDAR header does not match manifest metadata for {}/{}",
            entry.relative_path, entry.collection, entry.range_id
        )));
    }
    Ok(())
}

fn canonicalize_existing_backup_dir(validated_dir: &Path) -> RedDBResult<PathBuf> {
    let meta = std::fs::metadata(validated_dir).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "cluster backup_dir `{}` unavailable: {err}",
            validated_dir.display()
        ))
    })?;
    if !meta.is_dir() {
        return Err(RedDBError::InvalidOperation(format!(
            "cluster backup_dir `{}` is not a directory",
            validated_dir.display()
        )));
    }
    std::fs::canonicalize(validated_dir).map_err(|err| {
        RedDBError::InvalidOperation(format!(
            "canonicalize cluster backup_dir `{}`: {err}",
            validated_dir.display()
        ))
    })
}

fn encode_placement_policies_json(coord: &LiveClusterCoordinator) -> RedDBResult<String> {
    let bytes = coord
        .placement_policies()
        .read()
        .encode_json_bytes()
        .map_err(|err| RedDBError::Internal(format!("encode placement policies: {err}")))?;
    String::from_utf8(bytes)
        .map_err(|err| RedDBError::Internal(format!("placement policies UTF-8 error: {err}")))
}

fn snapshot_ddls_and_partitions(
    coord: &LiveClusterCoordinator,
) -> (
    BTreeMap<String, ClusterBackupDdl>,
    BTreeMap<String, PartitionBackupEntry>,
) {
    let (known_ddls, shard_columns, time_buckets, schemes) = coord.backup_metadata_snapshot();
    let mut ddls = BTreeMap::new();
    for (collection, (sql, ddl_shard_col)) in known_ddls {
        let shard_column = if !ddl_shard_col.is_empty() {
            ddl_shard_col
        } else {
            shard_columns
                .get(&collection)
                .cloned()
                .unwrap_or_else(|| "id".to_string())
        };
        let time_bucket_ns = time_buckets.get(&collection).copied();
        ddls.insert(
            collection,
            ClusterBackupDdl {
                sql,
                shard_column,
                time_bucket_ns,
            },
        );
    }
    for (collection, shard_column) in shard_columns {
        ddls.entry(collection.clone())
            .or_insert_with(|| ClusterBackupDdl {
                sql: String::new(),
                shard_column,
                time_bucket_ns: time_buckets.get(&collection).copied(),
            });
    }
    for (collection, bucket_ns) in time_buckets {
        ddls.entry(collection)
            .and_modify(|entry| {
                if entry.time_bucket_ns.is_none() {
                    entry.time_bucket_ns = Some(bucket_ns);
                }
            })
            .or_insert_with(|| ClusterBackupDdl {
                sql: String::new(),
                shard_column: "id".to_string(),
                time_bucket_ns: Some(bucket_ns),
            });
    }
    let mut partition_specs = BTreeMap::new();
    {
        let part_cat = coord.partition_catalog().read();
        for (collection, spec) in part_cat.collection_specs() {
            let mappings = part_cat
                .collection_ranges(collection)
                .map(<[PartitionRangeMapping]>::to_vec)
                .unwrap_or_default();
            let composite_scheme = schemes.get(collection).cloned();
            partition_specs.insert(
                collection.to_string(),
                PartitionBackupEntry {
                    spec: spec.clone(),
                    mappings,
                    composite_scheme,
                },
            );
        }
    }
    for (collection, scheme) in schemes {
        partition_specs
            .entry(collection)
            .or_insert_with(|| PartitionBackupEntry {
                spec: PartitionSpec::from_composite(scheme.clone()),
                mappings: Vec::new(),
                composite_scheme: Some(scheme),
            });
    }
    (ddls, partition_specs)
}

fn snapshot_sorted_catalog_ranges(
    catalog: &crate::cluster::ownership::ShardOwnershipCatalog,
) -> Vec<ClusterBackupCatalogRange> {
    let mut ranges: Vec<&RangeOwnership> = catalog.entries().collect();
    ranges.sort_by(|left, right| {
        left.collection()
            .as_str()
            .cmp(right.collection().as_str())
            .then_with(|| left.range_id().value().cmp(&right.range_id().value()))
    });
    ranges
        .into_iter()
        .map(|range| {
            let ownership = WireRangeOwnership::from_range(range);
            let partition_meta = WireRangePartitionMeta {
                range_id: ownership.range_id,
                range_bounds: range.range_bounds().cloned(),
                logical_partition_id: range.logical_partition_id().map(str::to_string),
            };
            ClusterBackupCatalogRange {
                ownership,
                partition_meta,
            }
        })
        .collect()
}

fn resolve_restore_ddl_opt(
    manifest: &ClusterBackupManifest,
    verified: &VerifiedRangeRestore,
) -> Option<(String, String)> {
    if let Some(ddl) = manifest.ddls.get(&verified.collection) {
        if !ddl.sql.trim().is_empty() {
            return Some((ddl.sql.clone(), ddl.shard_column.clone()));
        }
    }
    if !verified.header.ddl_sql.trim().is_empty() {
        return Some((
            verified.header.ddl_sql.clone(),
            verified.header.shard_column.clone(),
        ));
    }
    None
}

fn resolve_backup_id(
    requested: Option<String>,
    created_at_ms: u64,
    backup_hlc: HlcTimestamp,
) -> RedDBResult<String> {
    match requested {
        Some(raw) if !raw.trim().is_empty() => {
            sanitize_archive_segment(raw.trim(), "backup_id").map_err(RedDBError::InvalidOperation)
        }
        _ => Ok(format!(
            "cluster-backup-{created_at_ms}-{}-{}",
            backup_hlc.physical_ms, backup_hlc.logical
        )),
    }
}

fn safe_collection_filename_segment(collection: &str) -> String {
    let trimmed = collection.trim();
    let is_clean = !trimmed.is_empty()
        && trimmed != "."
        && trimmed != ".."
        && !trimmed.starts_with('.')
        && trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
    if is_clean {
        return trimmed.to_string();
    }
    let sanitized: String = trimmed
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-') {
                char::from(byte)
            } else {
                '_'
            }
        })
        .collect();
    let prefix = sanitized.trim_matches('_');
    let digest = blake3::hash(collection.as_bytes()).to_hex();
    let suffix = &digest.as_str()[..8];
    if prefix.is_empty() {
        format!("coll_{suffix}")
    } else {
        format!("{prefix}_{suffix}")
    }
}

fn current_unix_ms() -> u64 {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    u64::try_from(millis).unwrap_or(u64::MAX)
}

#[cfg(test)]
pub(crate) fn cluster_backup_root_env_lock() -> &'static tokio::sync::RwLock<()> {
    static LOCK: std::sync::OnceLock<tokio::sync::RwLock<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::RwLock::new(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_types::Value;
    use reddb_wire::replication::ChangeOperation;

    use crate::cluster::live_coordinator::{node_identity_for_id, ClusterConfig, ClusterPeerInfo};
    use crate::cluster::ownership::{PlacementMetadata, RangeBound, RangeBounds, ShardKeyMode};
    use crate::cluster::placement_policy::PlacementPolicyLayer;
    use crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT;
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
    use crate::runtime::RedDBRuntime;
    use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};

    struct BackupRootEnvGuard {
        previous: Option<String>,
    }

    impl BackupRootEnvGuard {
        fn set(value: &Path) -> Self {
            let previous = std::env::var(ENV_CLUSTER_BACKUP_ROOT).ok();
            std::env::set_var(ENV_CLUSTER_BACKUP_ROOT, value);
            Self { previous }
        }
    }

    impl Drop for BackupRootEnvGuard {
        fn drop(&mut self) {
            match self.previous.take() {
                Some(prev) => std::env::set_var(ENV_CLUSTER_BACKUP_ROOT, prev),
                None => std::env::remove_var(ENV_CLUSTER_BACKUP_ROOT),
            }
        }
    }

    fn make_table_row(id: i64, balance: i64, commit_hlc: Option<HlcTimestamp>) -> UnifiedEntity {
        let mut entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: "accounts".into(),
                row_id: 0,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::Integer(id), Value::Integer(balance)],
                vec!["id".to_string(), "balance".to_string()],
            )),
        );
        if let Some(ts) = commit_hlc {
            entity.set_commit_hlc(ts);
        }
        entity
    }

    fn extract_account_ids(runtime: &RedDBRuntime) -> BTreeMap<i64, i64> {
        let page = runtime
            .scan_collection("accounts", None, 1_000)
            .expect("scan accounts");
        let mut out = BTreeMap::new();
        for entity in page.items {
            if let EntityData::Row(row) = entity.data {
                let id = match row.get_field("id").or_else(|| row.columns.first()) {
                    Some(Value::Integer(v)) => *v,
                    other => panic!("expected integer id column, got {other:?}"),
                };
                let balance = match row.get_field("balance").or_else(|| row.columns.get(1)) {
                    Some(Value::Integer(v)) => *v,
                    other => panic!("expected integer balance column, got {other:?}"),
                };
                out.insert(id, balance);
            }
        }
        out
    }

    async fn build_single_node_cluster(
        cluster_name: &str,
        node_id: &str,
        with_accounts_table: bool,
    ) -> (
        RedDBRuntime,
        Arc<LiveClusterCoordinator>,
        Arc<SupervisorNode>,
    ) {
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        if with_accounts_table {
            runtime
                .execute_query("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER)")
                .expect("create accounts table");
        }
        let local = ClusterPeerInfo::data(node_id, "127.0.0.1:5001", "", "");
        let sup_cfg = SupervisorConfig::from_failover_profile(
            node_id,
            "127.0.0.1:5001",
            vec![local.to_supervisor_peer()],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(runtime.clone(), sup_cfg);
        let cfg = ClusterConfig::new(cluster_name, node_id, "127.0.0.1:5001", "", "", vec![local]);
        let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
        coord
            .attach_runtime(runtime.clone(), tokio::runtime::Handle::current())
            .expect("attach runtime");
        runtime.attach_cluster_coordinator(Arc::clone(&coord));
        let _ = sup.run_election_round().await;
        assert!(
            sup.is_control_leader(),
            "single-node test cluster must elect itself control leader"
        );
        if with_accounts_table {
            let mid = PRODUCTION_HASH_SLOT_COUNT / 2;
            let coll_id = CollectionId::new("accounts").expect("valid collection id");
            let owner = node_identity_for_id(node_id);
            let r1 = RangeOwnership::establish(
                coll_id.clone(),
                RangeId::new(1),
                ShardKeyMode::Hash,
                RangeBounds::new(RangeBound::Min, RangeBound::Key(mid.to_be_bytes().to_vec()))
                    .expect("r1 bounds"),
                owner.clone(),
                [],
                PlacementMetadata::with_replication_factor(1),
            );
            let r2 = RangeOwnership::establish(
                coll_id,
                RangeId::new(2),
                ShardKeyMode::Hash,
                RangeBounds::new(RangeBound::Key(mid.to_be_bytes().to_vec()), RangeBound::Max)
                    .expect("r2 bounds"),
                owner,
                [],
                PlacementMetadata::with_replication_factor(1),
            );
            coord
                .commit_catalog_event_for_restore(ClusterCatalogEvent::EstablishCollection {
                    collection: "accounts".to_string(),
                    shard_column: "id".to_string(),
                    shard_key_mode: "hash".to_string(),
                    ranges: vec![
                        WireRangeOwnership::from_range(&r1),
                        WireRangeOwnership::from_range(&r2),
                    ],
                    time_bucket_ns: None,
                })
                .await
                .expect("establish 2-range accounts collection");
            coord
                .commit_catalog_event_for_restore(ClusterCatalogEvent::RecordDdl {
                    collection: "accounts".to_string(),
                    sql: "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER)"
                        .to_string(),
                    shard_column: "id".to_string(),
                })
                .await
                .expect("record accounts DDL");
        }
        (runtime, coord, sup)
    }

    #[test]
    fn path_validation_rejects_traversal_nul_and_root_escapes() {
        for bad in [
            "",
            "   ",
            "../escape",
            "/tmp/../escape",
            "foo/bar/../baz",
            "..\\escape",
            "foo\\..\\bar",
            "bad\0path",
        ] {
            let err = validate_backup_dir_path_with_root(Path::new(bad), None)
                .expect_err("traversal or invalid path must be rejected");
            assert!(
                matches!(err, RedDBError::InvalidOperation(_)),
                "expected InvalidOperation for `{bad}`, got {err:?}"
            );
        }

        let allowed_root = tempfile::tempdir().expect("allowed root tempdir");
        let outside_dir = tempfile::tempdir().expect("outside tempdir");
        assert!(
            validate_backup_dir_path_with_root(
                &outside_dir.path().join("snap"),
                Some(allowed_root.path())
            )
            .is_err(),
            "path outside configured backup root must fail closed"
        );
        let inside = allowed_root.path().join("snap-ok");
        let validated = validate_backup_dir_path_with_root(&inside, Some(allowed_root.path()))
            .expect("path inside allowed root must succeed");
        assert!(validated.starts_with(
            std::fs::canonicalize(allowed_root.path()).expect("canonical allowed root")
        ));

        let relative_ok =
            validate_backup_dir_path_with_root(Path::new("rel-snap"), Some(allowed_root.path()))
                .expect("relative path inside allowed root must succeed");
        assert!(relative_ok.starts_with(
            std::fs::canonicalize(allowed_root.path()).expect("canonical allowed root")
        ));

        {
            let _lock = cluster_backup_root_env_lock().blocking_write();
            let _env = BackupRootEnvGuard::set(allowed_root.path());
            assert!(
                validate_backup_dir_path(&outside_dir.path().join("env-escape")).is_err(),
                "REDDB_CLUSTER_BACKUP_ROOT env var must reject paths outside root"
            );
            assert!(
                validate_backup_dir_path(&allowed_root.path().join("env-ok")).is_ok(),
                "REDDB_CLUSTER_BACKUP_ROOT env var must allow paths inside root"
            );
        }

        #[cfg(unix)]
        {
            let link_path = allowed_root.path().join("symlink-escape");
            std::os::unix::fs::symlink(outside_dir.path(), &link_path).expect("create symlink");
            assert!(
                validate_backup_dir_path_with_root(&link_path, Some(allowed_root.path())).is_err(),
                "direct symlink escaping backup root must fail closed"
            );
            assert!(
                validate_backup_dir_path_with_root(
                    &link_path.join("nested"),
                    Some(allowed_root.path())
                )
                .is_err(),
                "nested path under escaping symlink must fail closed"
            );
        }

        let backup_root = tempfile::tempdir().expect("backup dir tempdir");
        let ranges_dir = backup_root.path().join(CLUSTER_BACKUP_RANGES_DIR);
        std::fs::create_dir_all(&ranges_dir).expect("create ranges dir");
        let canonical_backup = std::fs::canonicalize(backup_root.path()).expect("canonical dir");
        for bad_rel in [
            "",
            "../outside.rdar",
            "ranges/../manifest.json",
            "ranges/sub/a.rdar",
            "ranges\\a.rdar",
            "other/a.rdar",
            "ranges/bad$name.rdar",
            "ranges/a\0b.rdar",
            "ranges/not_rdar.bin",
        ] {
            assert!(
                validate_range_relative_path(&canonical_backup, bad_rel).is_err(),
                "bad relative_path `{bad_rel}` must fail closed"
            );
        }
        #[cfg(unix)]
        {
            let outside_file = outside_dir.path().join("secret.rdar");
            std::fs::write(&outside_file, b"secret").expect("write outside file");
            let symlink_rdar = ranges_dir.join("evil__r1.rdar");
            std::os::unix::fs::symlink(&outside_file, &symlink_rdar).expect("symlink rdar");
            assert!(
                validate_range_relative_path(&canonical_backup, "ranges/evil__r1.rdar").is_err(),
                "symlink range file must fail closed"
            );
        }
    }

    #[test]
    fn filter_rdcb_payload_at_hlc_cuts_future_entities_and_preserves_bytes_when_unfiltered() {
        let format_version = reddb_file::STORE_VERSION_V14;
        let hlc_t1 = HlcTimestamp::new(1_700_000_001_000, 2);
        let hlc_t2 = HlcTimestamp::new(1_700_000_002_000, 0);

        let mut e_legacy = make_table_row(1, 10, None);
        e_legacy.id = EntityId::new(101);
        let mut e_t1 = make_table_row(2, 20, Some(hlc_t1));
        e_t1.id = EntityId::new(102);
        let mut e_t2 = make_table_row(3, 30, Some(hlc_t2));
        e_t2.id = EntityId::new(103);

        let records: Vec<ChangeRecord> = [e_legacy, e_t1, e_t2]
            .into_iter()
            .enumerate()
            .map(|(idx, entity)| ChangeRecord {
                term: 1,
                lsn: u64::try_from(idx + 1).expect("small test index"),
                timestamp: 1_700_000_002_000,
                operation: ChangeOperation::Insert,
                collection: "accounts".to_string(),
                entity_id: entity.id.raw(),
                entity_kind: "row".to_string(),
                entity_bytes: Some(UnifiedStore::serialize_entity(&entity, format_version)),
                range_id: Some(1),
                ownership_epoch: Some(1),
                ..Default::default()
            })
            .collect();
        let fragments = encode_change_record_fragments(&records);
        let raw_bytes = frame_change_record_fragments(3, &[fragments.as_slice()], usize::MAX);
        let raw_crc32 = crc32fast::hash(&raw_bytes);
        let compressed =
            zstd::bulk::compress(&raw_bytes, ZSTD_BACKUP_COMPRESSION_LEVEL).expect("compress RDCB");

        let unfiltered =
            filter_rdcb_payload_at_hlc(&raw_bytes, &compressed, raw_crc32, hlc_t2, format_version)
                .expect("unfiltered HLC cut");
        assert_eq!(unfiltered.records_count, 3);
        assert_eq!(unfiltered.filtered_post_hlc_records, 0);
        assert_eq!(unfiltered.compressed_payload, compressed);
        assert_eq!(unfiltered.raw_crc32, raw_crc32);

        let cut =
            filter_rdcb_payload_at_hlc(&raw_bytes, &compressed, raw_crc32, hlc_t1, format_version)
                .expect("filtered HLC cut");
        assert_eq!(cut.records_count, 2);
        assert_eq!(cut.filtered_post_hlc_records, 1);
        assert_eq!(
            crc32fast::hash(&cut.compressed_payload),
            cut.compressed_crc32
        );
        let decompressed =
            zstd::stream::decode_all(cut.compressed_payload.as_slice()).expect("decompress cut");
        assert_eq!(crc32fast::hash(&decompressed), cut.raw_crc32);
        let decoded = decode_change_batch_binary(&decompressed).expect("decode cut RDCB");
        let ids: Vec<u64> = decoded.iter().map(|rec| rec.entity_id).collect();
        assert_eq!(ids, vec![101, 102]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn torn_manifest_or_corrupt_shard_restore_fails_closed_without_mutating_cluster() {
        let _env_read_guard = cluster_backup_root_env_lock().read().await;
        let (runtime, coord, sup) = build_single_node_cluster("c4-tamper", "node-1", true).await;
        coord
            .configure_collection_placement_policy(
                "default",
                "accounts",
                PlacementPolicyLayer {
                    preferred_home: Some("us-east".to_string()),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("set initial placement policy");
        let hlc_t1 = HlcTimestamp::new(1_700_000_010_000, 1);
        for id in 1..=12i64 {
            runtime
                .db()
                .store()
                .insert("accounts", make_table_row(id, id * 10, Some(hlc_t1)))
                .expect("seed row");
        }
        let backup_root = tempfile::tempdir().expect("backup dir");
        let backup_dir = backup_root.path().join("snap-tamper");
        let backup = coord
            .backup_cluster_to_dir(&backup_dir, Some("snap-tamper".to_string()))
            .await
            .expect("cluster backup");
        assert_eq!(backup.ranges_backed_up, 2);
        assert_eq!(backup.total_records, 12);
        assert!(coord.inspect_cluster_backup_dir(&backup_dir).is_ok());

        // Mutate live cluster after backup so we can prove zero mutations occur on failed restore.
        runtime
            .db()
            .store()
            .insert("accounts", make_table_row(777, 9999, None))
            .expect("insert sentinel row");
        coord
            .configure_collection_placement_policy(
                "default",
                "accounts",
                PlacementPolicyLayer {
                    preferred_home: Some("eu-central".to_string()),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("update live placement policy");

        let manifest_path = backup_dir.join(CLUSTER_BACKUP_MANIFEST_FILENAME);
        let original_manifest_bytes = std::fs::read(&manifest_path).expect("read manifest");

        // Subcase A: tamper manifest JSON without updating manifest_blake3_hex.
        let mut tampered_env: ClusterBackupManifestEnvelope =
            serde_json::from_slice(&original_manifest_bytes).expect("parse manifest");
        tampered_env.manifest.cluster_id = "evil-cluster".to_string();
        std::fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&tampered_env).expect("serialize tampered"),
        )
        .expect("write tampered manifest");
        assert!(coord.inspect_cluster_backup_dir(&backup_dir).is_err());
        assert!(coord
            .restore_cluster_from_dir(
                &backup_dir,
                ClusterRestoreOptions::default().with_force_with_rpo_evidence(true)
            )
            .await
            .is_err());
        assert!(extract_account_ids(&runtime).contains_key(&777));
        assert_eq!(
            coord
                .placement_policies()
                .read()
                .collection_policy("default", "accounts")
                .and_then(|p| p.preferred_home.as_deref()),
            Some("eu-central")
        );

        // Subcase B: torn / truncated manifest.json.
        std::fs::write(
            &manifest_path,
            &original_manifest_bytes[..original_manifest_bytes.len() / 2],
        )
        .expect("write truncated manifest");
        assert!(coord.inspect_cluster_backup_dir(&backup_dir).is_err());
        assert!(coord
            .restore_cluster_from_dir(
                &backup_dir,
                ClusterRestoreOptions::default().with_force_with_rpo_evidence(true)
            )
            .await
            .is_err());
        assert!(extract_account_ids(&runtime).contains_key(&777));

        // Subcase C: clean manifest, but 1 of 2 .rdar shards is corrupted on disk.
        std::fs::write(&manifest_path, &original_manifest_bytes).expect("restore clean manifest");
        let shard2_path = backup_dir.join("ranges").join("accounts__r2.rdar");
        let mut shard2_bytes = std::fs::read(&shard2_path).expect("read shard 2");
        let last = shard2_bytes.len().saturating_sub(1);
        shard2_bytes[last] ^= 0xFF;
        std::fs::write(&shard2_path, &shard2_bytes).expect("write corrupt shard 2");
        assert!(coord.inspect_cluster_backup_dir(&backup_dir).is_err());
        assert!(coord
            .restore_cluster_from_dir(
                &backup_dir,
                ClusterRestoreOptions::default().with_force_with_rpo_evidence(true)
            )
            .await
            .is_err());
        // Zero mutations occurred to range 1, range 2, or placement policy!
        let live_rows = extract_account_ids(&runtime);
        assert_eq!(live_rows.len(), 13);
        assert_eq!(live_rows.get(&777), Some(&9999));
        assert_eq!(
            coord
                .placement_policies()
                .read()
                .collection_policy("default", "accounts")
                .and_then(|p| p.preferred_home.as_deref()),
            Some("eu-central")
        );
        assert_eq!(coord.cluster_restores_total(), 0);

        sup.stop();
        runtime.detach_cluster_coordinator();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_multi_range_cluster_backup_inspect_restore_pitr_and_dr() {
        let _env_read_guard = cluster_backup_root_env_lock().read().await;
        let (runtime, coord, sup) = build_single_node_cluster("c4-live", "node-1", true).await;
        coord
            .configure_collection_placement_policy(
                "default",
                "accounts",
                PlacementPolicyLayer {
                    preferred_home: Some("us-east".to_string()),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("set placement policy");

        let hlc_t1 = HlcTimestamp::new(1_700_000_001_000, 1);
        let hlc_t2 = HlcTimestamp::new(1_700_000_002_000, 1);
        let hlc_post_cut = HlcTimestamp::new(u64::MAX / 2, 0);

        for id in 1..=10i64 {
            runtime
                .db()
                .store()
                .insert("accounts", make_table_row(id, 100, Some(hlc_t1)))
                .expect("insert wave 1");
        }
        for id in 11..=20i64 {
            runtime
                .db()
                .store()
                .insert("accounts", make_table_row(id, 200, Some(hlc_t2)))
                .expect("insert wave 2");
        }
        runtime
            .db()
            .store()
            .insert("accounts", make_table_row(999, 999, Some(hlc_post_cut)))
            .expect("insert post-cut future HLC row");

        coord
            .hlc_safe_time()
            .advance_range_hlc("accounts", 1, hlc_t2);
        coord
            .hlc_safe_time()
            .advance_range_hlc("accounts", 2, hlc_t2);

        let backup_root = tempfile::tempdir().expect("backup tempdir");
        let backup_dir = backup_root.path().join("cluster-snap-01");
        let backup = coord
            .backup_cluster_to_dir(&backup_dir, Some("cluster-snap-01".to_string()))
            .await
            .expect("backup cluster");
        assert_eq!(backup.ranges_backed_up, 2);
        assert_eq!(backup.total_records, 20);
        assert_eq!(backup.filtered_post_hlc_records, 1);
        assert_eq!(
            backup.cluster_safe_hlc,
            Some(WireHlcTimestamp::from(hlc_t2))
        );
        assert_eq!(coord.cluster_backups_total(), 1);

        let inspect = coord
            .inspect_cluster_backup_dir(&backup_dir)
            .expect("inspect cluster backup");
        assert!(inspect.valid);
        assert_eq!(inspect.ranges_count, 2);
        assert_eq!(inspect.total_records, 20);
        assert_eq!(inspect.filtered_post_hlc_records, 1);
        assert!(inspect.range_files.iter().all(|rf| rf.records_count > 0));

        // Corrupt live data and placement policy after backup.
        let existing_ids: Vec<EntityId> = runtime
            .scan_collection("accounts", None, 1_000)
            .expect("scan accounts")
            .items
            .into_iter()
            .map(|e| e.id)
            .collect();
        for eid in existing_ids.into_iter().take(5) {
            runtime
                .db()
                .store()
                .delete("accounts", eid)
                .expect("delete row");
        }
        runtime
            .db()
            .store()
            .insert("accounts", make_table_row(500, 5000, None))
            .expect("insert post-backup row");
        coord
            .configure_collection_placement_policy(
                "default",
                "accounts",
                PlacementPolicyLayer {
                    preferred_home: Some("ap-south".to_string()),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("overwrite placement policy");

        // Reject target_hlc > backup_hlc fail-closed.
        let too_late = HlcTimestamp::new(backup.backup_hlc.physical_ms.saturating_add(1_000), 0);
        let too_late_err = coord
            .restore_cluster_from_dir(
                &backup_dir,
                ClusterRestoreOptions::default()
                    .with_target_hlc(too_late)
                    .with_force_with_rpo_evidence(true),
            )
            .await
            .expect_err("target_hlc > backup_hlc must fail closed");
        assert!(too_late_err.to_string().contains("exceeds backup_hlc"));

        // Full restore at backup_hlc.
        let restored = coord
            .restore_cluster_from_dir(
                &backup_dir,
                ClusterRestoreOptions::default().with_force_with_rpo_evidence(true),
            )
            .await
            .expect("full cluster restore");
        assert!(!restored.is_pitr);
        assert_eq!(restored.ranges_restored, 2);
        assert_eq!(restored.total_records_restored, 20);
        assert_eq!(restored.pitr_filtered_records, 0);
        assert_eq!(coord.cluster_restores_total(), 1);
        let full_rows = extract_account_ids(&runtime);
        assert_eq!(full_rows.len(), 20);
        assert!(!full_rows.contains_key(&500));
        assert!(!full_rows.contains_key(&999));
        for id in 1..=10i64 {
            assert_eq!(full_rows.get(&id), Some(&100));
        }
        for id in 11..=20i64 {
            assert_eq!(full_rows.get(&id), Some(&200));
        }
        assert_eq!(
            coord
                .placement_policies()
                .read()
                .collection_policy("default", "accounts")
                .and_then(|p| p.preferred_home.as_deref()),
            Some("us-east")
        );

        // PITR restore at hlc_t1: retains wave 1 (ids 1..=10), filters out wave 2 (ids 11..=20).
        let pitr = coord
            .restore_cluster_from_dir(
                &backup_dir,
                ClusterRestoreOptions::default()
                    .with_target_hlc(hlc_t1)
                    .with_force_with_rpo_evidence(true),
            )
            .await
            .expect("PITR restore at hlc_t1");
        assert!(pitr.is_pitr);
        assert_eq!(pitr.effective_hlc, WireHlcTimestamp::from(hlc_t1));
        assert_eq!(pitr.total_records_restored, 10);
        assert_eq!(pitr.pitr_filtered_records, 10);
        assert_eq!(coord.cluster_restores_total(), 2);
        let pitr_rows = extract_account_ids(&runtime);
        assert_eq!(pitr_rows.len(), 10);
        for id in 1..=10i64 {
            assert_eq!(pitr_rows.get(&id), Some(&100));
        }

        sup.stop();
        runtime.detach_cluster_coordinator();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fresh_cluster_dr_restore_remaps_nodes_and_reestablishes_collection() {
        let _env_read_guard = cluster_backup_root_env_lock().read().await;
        let (src_runtime, src_coord, src_sup) =
            build_single_node_cluster("c4-dr-src", "node-1", true).await;
        src_coord
            .configure_collection_placement_policy(
                "default",
                "accounts",
                PlacementPolicyLayer {
                    preferred_home: Some("us-east".to_string()),
                    ..PlacementPolicyLayer::default()
                },
            )
            .expect("set source placement policy");
        let hlc_t1 = HlcTimestamp::new(1_700_000_005_000, 1);
        for id in 1..=14i64 {
            src_runtime
                .db()
                .store()
                .insert("accounts", make_table_row(id, id * 5, Some(hlc_t1)))
                .expect("seed source row");
        }
        let backup_root = tempfile::tempdir().expect("backup tempdir");
        let backup_dir = backup_root.path().join("dr-snap");
        src_coord
            .backup_cluster_to_dir(&backup_dir, Some("dr-snap".to_string()))
            .await
            .expect("source cluster backup");

        let (dr_runtime, dr_coord, dr_sup) =
            build_single_node_cluster("c4-dr-dst", "dr-node-1", false).await;
        let dr_outcome = dr_coord
            .restore_cluster_from_dir(&backup_dir, ClusterRestoreOptions::default())
            .await
            .expect("fresh-cluster DR restore");
        assert_eq!(dr_outcome.collections_reestablished, 1);
        assert_eq!(dr_outcome.ranges_restored, 2);
        assert_eq!(dr_outcome.total_records_restored, 14);
        assert_eq!(dr_outcome.ddls_restored, 1);
        assert_eq!(extract_account_ids(&dr_runtime).len(), 14);
        assert_eq!(
            dr_coord
                .placement_policies()
                .read()
                .collection_policy("default", "accounts")
                .and_then(|p| p.preferred_home.as_deref()),
            Some("us-east")
        );

        dr_sup.stop();
        dr_runtime.detach_cluster_coordinator();
        src_sup.stop();
        src_runtime.detach_cluster_coordinator();
    }
}
