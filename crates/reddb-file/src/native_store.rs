//! Native unified-store file contracts.
//!
//! The server owns the storage-engine semantics, but these magic bytes, format
//! versions, and persisted summary shapes are file contracts. They live here so
//! `.rdb` compatibility is governed by `reddb-file`.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;

mod reference_frame;
pub use reference_frame::encode_native_record_with_names;
mod snapshot_names;
pub use snapshot_names::{SnapshotNamesReader, SnapshotNamesWriter};

use crate::embedded::{RdbFileError, RdbFileResult};
use crate::physical_metadata::{ManifestEvent, ManifestEventKind};

pub const STORE_MAGIC: &[u8; 4] = b"RDST";
pub const STORE_VERSION_V1: u32 = 1;
pub const STORE_VERSION_V2: u32 = 2;
pub const STORE_VERSION_V3: u32 = 3;
pub const STORE_VERSION_V4: u32 = 4;
pub const STORE_VERSION_V5: u32 = 5;
pub const STORE_VERSION_V6: u32 = 6;
/// Entity records include metadata (`serialize_entity_record` format).
pub const STORE_VERSION_V7: u32 = 7;
/// Table rows may carry explicit logical identity.
pub const STORE_VERSION_V8: u32 = 8;
/// Entity records persist MVCC xmin/xmax.
pub const STORE_VERSION_V9: u32 = 9;
/// A trailing opaque auxiliary-metadata blob follows the cross-references
/// (before the CRC footer). It carries store-level metadata that must
/// survive a restart inside the single-file artifact — most importantly the
/// collection contracts (their `declared_model`), which otherwise live only
/// in RedDB's in-memory cache and are lost on reopen.
pub const STORE_VERSION_V10: u32 = 10;
/// Native time-series points persist an interned series id instead of inline
/// metric tag maps.
pub const STORE_VERSION_V11: u32 = 11;
pub const STORE_VERSION_V12: u32 = 12;
/// Persisted SQL results require an epoch recorded with the data WAL.
pub const STORE_VERSION_V13: u32 = 13;
/// Optional entity branch provenance and independent branch deletion stamps.
pub const STORE_VERSION_V14: u32 = 14;
pub const STORE_VERSION_CURRENT: u32 = STORE_VERSION_V14;
/// A resident checkpoint with compact values. Its logical entity schema is V14.
pub const COMPACT_SNAPSHOT_VERSION: u32 = 15;
/// Same record framing as the compact snapshot, with mandatory referential integrity.
pub const FOREIGN_KEY_SNAPSHOT_VERSION: u32 = 16;

pub const METADATA_MAGIC: &[u8; 4] = b"RDM2";
pub const METADATA_HEADER_BYTES: usize = 12;
pub const NATIVE_COLLECTION_ROOTS_MAGIC: &[u8; 4] = b"RDRT";
pub const NATIVE_MANIFEST_MAGIC: &[u8; 4] = b"RDMF";
pub const NATIVE_REGISTRY_MAGIC: &[u8; 4] = b"RDRG";
pub const NATIVE_RECOVERY_MAGIC: &[u8; 4] = b"RDRV";
pub const NATIVE_CATALOG_MAGIC: &[u8; 4] = b"RDCL";
pub const NATIVE_METADATA_STATE_MAGIC: &[u8; 4] = b"RDMS";
pub const NATIVE_VECTOR_ARTIFACT_MAGIC: &[u8; 4] = b"RDVA";
pub const NATIVE_BLOB_MAGIC: &[u8; 4] = b"RDBL";
pub const NATIVE_MANIFEST_SAMPLE_LIMIT: usize = 16;
pub const ENTITY_RECORD_MAGIC: &[u8; 4] = b"RER1";
pub const METADATA_OVERFLOW_MAGIC: &[u8; 4] = b"RDM3";
pub const METADATA_OVERFLOW_HEADER_BYTES: usize = 16;
pub const METADATA_OVERFLOW_CONTINUATION_HEADER_BYTES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeEntityRecordFrame<'a> {
    pub reference_names: &'a [u8],
    pub entity: &'a [u8],
    pub metadata: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeMetadataOverflowHeader {
    pub format_version: u32,
    pub total_payload_bytes: u32,
    pub next_overflow_page_id: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeMetadataOverflowContinuationHeader {
    pub next_overflow_page_id: u32,
    pub chunk_bytes: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativePagedMetadataHeader {
    pub format_version: u32,
    pub collection_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePagedCollectionRoot {
    pub collection: String,
    pub root_page: u32,
}

/// Optional, checksummed-with-the-manifest retirement ledger. Older readers
/// stop after cross references and can still read all live collection roots.
const PAGED_RETIRED_TREES_MAGIC: &[u8; 4] = b"RDR1";

const PAGED_DEFERRED_PAGES_MAGIC: &[u8; 4] = b"RDF1";

const PAGED_OWNERSHIP_EPOCH_MAGIC: &[u8; 4] = b"RDOE";

/// Append the ownership epoch committed by this catalog image.
/// Callers must fence the mandatory file version in both superblocks before
/// publishing a catalog that relies on this extension.
pub fn encode_native_paged_ownership_epoch(out: &mut Vec<u8>, epoch: u64) -> RdbFileResult<()> {
    if epoch == 0 {
        return Err(invalid("invalid ownership epoch"));
    }
    out.extend_from_slice(PAGED_OWNERSHIP_EPOCH_MAGIC);
    out.extend_from_slice(&epoch.to_le_bytes());
    Ok(())
}

/// Decode the committed epoch. Legacy catalogs may omit the extension;
/// callers using the new mandatory format must reject a missing value.
pub fn decode_native_paged_ownership_epoch(
    data: &[u8],
    pos: &mut usize,
) -> RdbFileResult<Option<u64>> {
    if data.get(*pos..pos.saturating_add(4)) != Some(PAGED_OWNERSHIP_EPOCH_MAGIC.as_slice()) {
        return Ok(None);
    }
    *pos += 4;
    let epoch = read_native_u64(data, pos, "truncated ownership epoch")?;
    if epoch == 0 {
        return Err(invalid("invalid ownership epoch"));
    }
    Ok(Some(epoch))
}

/// Optional trailing ledger of detached pages awaiting durable reclamation.
/// Older readers stop after retired tree roots and ignore this extension.
pub fn encode_native_paged_deferred_pages(out: &mut Vec<u8>, pages: &[u32]) -> RdbFileResult<()> {
    if pages.contains(&0) || pages.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(invalid("invalid deferred page list"));
    }
    let count = u32::try_from(pages.len()).map_err(|_| invalid("too many deferred pages"))?;
    out.extend_from_slice(PAGED_DEFERRED_PAGES_MAGIC);
    out.extend_from_slice(&count.to_le_bytes());
    for page in pages {
        out.extend_from_slice(&page.to_le_bytes());
    }
    Ok(())
}

pub fn decode_native_paged_deferred_pages(data: &[u8], pos: &mut usize) -> RdbFileResult<Vec<u32>> {
    if data.get(*pos..pos.saturating_add(4)) != Some(PAGED_DEFERRED_PAGES_MAGIC.as_slice()) {
        return Ok(Vec::new());
    }
    *pos += 4;
    let count = read_native_u32(data, pos, "truncated deferred page count")? as usize;
    if count > data.len().saturating_sub(*pos) / 4 {
        return Err(invalid("truncated deferred pages"));
    }
    let mut pages = Vec::with_capacity(count);
    for _ in 0..count {
        let page = read_native_u32(data, pos, "truncated deferred page")?;
        if page == 0 || pages.last().is_some_and(|previous| *previous >= page) {
            return Err(invalid("invalid deferred page order"));
        }
        pages.push(page);
    }
    Ok(pages)
}

pub fn encode_native_paged_retired_trees(out: &mut Vec<u8>, roots: &[u32]) -> RdbFileResult<()> {
    let count = u32::try_from(roots.len()).map_err(|_| invalid("too many retired trees"))?;
    out.extend_from_slice(PAGED_RETIRED_TREES_MAGIC);
    out.extend_from_slice(&count.to_le_bytes());
    for root in roots {
        if *root == 0 {
            return Err(invalid("zero retired tree root"));
        }
        out.extend_from_slice(&root.to_le_bytes());
    }
    Ok(())
}

pub fn decode_native_paged_retired_trees(data: &[u8], pos: &mut usize) -> RdbFileResult<Vec<u32>> {
    if data.get(*pos..pos.saturating_add(4)) != Some(PAGED_RETIRED_TREES_MAGIC.as_slice()) {
        return Ok(Vec::new());
    }
    *pos += 4;
    let count = read_native_u32(data, pos, "truncated retired tree count")? as usize;
    if count > data.len().saturating_sub(*pos) / 4 {
        return Err(invalid("truncated retired tree roots"));
    }
    let mut roots = Vec::with_capacity(count);
    let mut seen = std::collections::HashSet::with_capacity(count);
    for _ in 0..count {
        let root = read_native_u32(data, pos, "truncated retired tree root")?;
        if root == 0 || !seen.insert(root) {
            return Err(invalid("invalid retired tree root"));
        }
        roots.push(root);
    }
    Ok(roots)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePagedCrossRef {
    pub source_id: u64,
    pub target_id: u64,
    pub ref_type: u8,
    pub target_collection: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeDumpCollectionHeader {
    pub name: String,
    pub entity_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeDumpCrossRef {
    pub source_id: u64,
    pub target_id: u64,
    pub ref_type: u8,
    pub target_collection: String,
}

pub fn native_store_magic_matches(bytes: &[u8]) -> bool {
    bytes.len() >= STORE_MAGIC.len() && &bytes[..STORE_MAGIC.len()] == STORE_MAGIC
}

pub fn write_native_store_bytes_atomically(path: &Path, bytes: &[u8]) -> RdbFileResult<()> {
    let tmp_path = crate::layout::temp_path(path);
    {
        let file = File::create(&tmp_path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(bytes)?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
    }

    fs::rename(&tmp_path, path)?;
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

pub fn encode_native_entity_record_frame(entity: &[u8], metadata: Option<&[u8]>) -> Vec<u8> {
    encode_native_record_with_names(entity, metadata, &[])
}

pub fn decode_native_entity_record_frame(
    data: &[u8],
) -> RdbFileResult<Option<NativeEntityRecordFrame<'_>>> {
    let mut pos = 4usize;
    let reference_names = match data.get(..4) {
        Some(b"RER2") => {
            let len =
                read_native_varu32(data, &mut pos, "truncated reference vocabulary")? as usize;
            if len == 0 || len > u16::MAX as usize {
                return Err(RdbFileError::InvalidOperation(
                    "invalid reference vocabulary size".into(),
                ));
            }
            read_native_bytes(data, &mut pos, len, "truncated reference vocabulary")?
        }
        Some(b"RER1") if data.len() >= 8 => &[][..],
        _ => return Ok(None),
    };
    decode_record_body(data, pos, reference_names).map(Some)
}

fn decode_record_body<'a>(
    data: &'a [u8],
    mut pos: usize,
    reference_names: &'a [u8],
) -> RdbFileResult<NativeEntityRecordFrame<'a>> {
    let entity_len =
        read_native_u32(data, &mut pos, "truncated entity record entity length")? as usize;
    let entity = read_native_bytes(
        data,
        &mut pos,
        entity_len,
        "truncated entity record payload",
    )?;
    let metadata_len =
        read_native_u32(data, &mut pos, "truncated entity record metadata length")? as usize;
    let metadata = read_native_bytes(
        data,
        &mut pos,
        metadata_len,
        "truncated entity record metadata",
    )?;

    Ok(NativeEntityRecordFrame {
        reference_names,
        entity,
        metadata,
    })
}

pub fn encode_native_metadata_overflow_header(
    out: &mut [u8],
    header: NativeMetadataOverflowHeader,
) -> RdbFileResult<()> {
    if out.len() < METADATA_OVERFLOW_HEADER_BYTES {
        return Err(invalid("metadata overflow header buffer too small"));
    }
    out[0..4].copy_from_slice(METADATA_OVERFLOW_MAGIC);
    out[4..8].copy_from_slice(&header.format_version.to_le_bytes());
    out[8..12].copy_from_slice(&header.total_payload_bytes.to_le_bytes());
    out[12..16].copy_from_slice(&header.next_overflow_page_id.to_le_bytes());
    Ok(())
}

pub fn decode_native_metadata_overflow_header(
    data: &[u8],
) -> RdbFileResult<Option<NativeMetadataOverflowHeader>> {
    if data.get(..4) != Some(METADATA_OVERFLOW_MAGIC.as_slice()) {
        return Ok(None);
    }
    if data.len() < METADATA_OVERFLOW_HEADER_BYTES {
        return Err(invalid("truncated metadata overflow header"));
    }
    let mut pos = 4;
    Ok(Some(NativeMetadataOverflowHeader {
        format_version: read_u32(data, &mut pos),
        total_payload_bytes: read_u32(data, &mut pos),
        next_overflow_page_id: read_u32(data, &mut pos),
    }))
}

pub fn encode_native_metadata_overflow_continuation_header(
    out: &mut [u8],
    header: NativeMetadataOverflowContinuationHeader,
) -> RdbFileResult<()> {
    if out.len() < METADATA_OVERFLOW_CONTINUATION_HEADER_BYTES {
        return Err(invalid(
            "metadata overflow continuation header buffer too small",
        ));
    }
    out[0..4].copy_from_slice(&header.next_overflow_page_id.to_le_bytes());
    out[4..8].copy_from_slice(&header.chunk_bytes.to_le_bytes());
    Ok(())
}

pub fn decode_native_metadata_overflow_continuation_header(
    data: &[u8],
) -> RdbFileResult<NativeMetadataOverflowContinuationHeader> {
    if data.len() < METADATA_OVERFLOW_CONTINUATION_HEADER_BYTES {
        return Err(invalid("truncated metadata overflow continuation header"));
    }
    let mut pos = 0;
    Ok(NativeMetadataOverflowContinuationHeader {
        next_overflow_page_id: read_u32(data, &mut pos),
        chunk_bytes: read_u32(data, &mut pos),
    })
}

pub fn encode_native_paged_metadata_header(out: &mut Vec<u8>, header: NativePagedMetadataHeader) {
    out.extend_from_slice(METADATA_MAGIC);
    out.extend_from_slice(&header.format_version.to_le_bytes());
    out.extend_from_slice(&header.collection_count.to_le_bytes());
}

pub fn decode_native_paged_metadata_header(
    data: &[u8],
) -> RdbFileResult<Option<NativePagedMetadataHeader>> {
    if data.get(..4) != Some(METADATA_MAGIC.as_slice()) {
        return Ok(None);
    }
    if data.len() < METADATA_HEADER_BYTES {
        return Err(invalid("truncated native paged metadata header"));
    }
    let mut pos = 4;
    Ok(Some(NativePagedMetadataHeader {
        format_version: read_u32(data, &mut pos),
        collection_count: read_u32(data, &mut pos),
    }))
}

/// Read the publication epoch without following any collection's tree. Undo
/// recovery must determine this boundary before loading possibly changed pages.
pub fn decode_native_paged_catalog_ownership_epoch(data: &[u8]) -> RdbFileResult<Option<u64>> {
    decode_catalog_ownership_at(data, &mut 0)
}

pub fn decode_native_paged_catalog_tree_proofs(
    data: &[u8],
) -> RdbFileResult<Option<crate::page_proof::CatalogProofs>> {
    let mut position = 0;
    decode_catalog_ownership_at(data, &mut position)?;
    crate::page_proof::decode_catalog(data, &mut position)
}

fn decode_catalog_ownership_at(data: &[u8], position: &mut usize) -> RdbFileResult<Option<u64>> {
    let collections = match decode_native_paged_metadata_header(data)? {
        Some(header) => {
            *position = METADATA_HEADER_BYTES;
            header.collection_count
        }
        None => read_native_u32(data, position, "truncated collection count")?,
    };
    for _ in 0..collections {
        decode_native_paged_collection_root(data, position)?;
    }
    if *position == data.len() {
        return Ok(None);
    }
    let cross_refs = read_native_u32(data, position, "truncated cross reference count")?;
    for _ in 0..cross_refs {
        decode_native_paged_cross_ref(data, position)?;
    }
    decode_native_paged_retired_trees(data, position)?;
    decode_native_paged_deferred_pages(data, position)?;
    decode_native_paged_ownership_epoch(data, position)
}

pub fn encode_native_len_prefixed_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

pub fn encode_native_len_prefixed_str(out: &mut Vec<u8>, value: &str) {
    encode_native_len_prefixed_bytes(out, value.as_bytes());
}

pub fn decode_native_len_prefixed_bytes<'a>(
    data: &'a [u8],
    pos: &mut usize,
) -> RdbFileResult<&'a [u8]> {
    let len = read_native_u32(data, pos, "truncated native length-prefixed length")? as usize;
    read_native_bytes(data, pos, len, "truncated native length-prefixed payload")
}

pub fn decode_native_len_prefixed_string(data: &[u8], pos: &mut usize) -> RdbFileResult<String> {
    let bytes = decode_native_len_prefixed_bytes(data, pos)?;
    String::from_utf8(bytes.to_vec()).map_err(|err| RdbFileError::InvalidOperation(err.to_string()))
}

pub fn encode_native_paged_collection_root(out: &mut Vec<u8>, collection: &str, root_page: u32) {
    encode_native_len_prefixed_str(out, collection);
    out.extend_from_slice(&root_page.to_le_bytes());
}

pub fn decode_native_paged_collection_root(
    data: &[u8],
    pos: &mut usize,
) -> RdbFileResult<NativePagedCollectionRoot> {
    let collection = decode_native_len_prefixed_string(data, pos)?;
    let root_page = read_native_u32(data, pos, "truncated native paged collection root")?;
    Ok(NativePagedCollectionRoot {
        collection,
        root_page,
    })
}

pub fn encode_native_paged_cross_ref(
    out: &mut Vec<u8>,
    source_id: u64,
    target_id: u64,
    ref_type: u8,
    target_collection: &str,
) {
    out.extend_from_slice(&source_id.to_le_bytes());
    out.extend_from_slice(&target_id.to_le_bytes());
    out.push(ref_type);
    encode_native_len_prefixed_str(out, target_collection);
}

pub fn decode_native_paged_cross_ref(
    data: &[u8],
    pos: &mut usize,
) -> RdbFileResult<NativePagedCrossRef> {
    let source_id = read_native_u64(data, pos, "truncated native paged cross-ref source")?;
    let target_id = read_native_u64(data, pos, "truncated native paged cross-ref target")?;
    let ref_type = read_native_u8(data, pos, "truncated native paged cross-ref type")?;
    let target_collection = decode_native_len_prefixed_string(data, pos)?;
    Ok(NativePagedCrossRef {
        source_id,
        target_id,
        ref_type,
        target_collection,
    })
}

pub fn encode_native_dump_count(out: &mut Vec<u8>, count: u32) {
    write_native_varu32(out, count);
}

pub fn decode_native_dump_count(data: &[u8], pos: &mut usize) -> RdbFileResult<u32> {
    read_native_varu32(data, pos, "truncated native dump count")
}

pub fn encode_native_dump_collection_header(out: &mut Vec<u8>, name: &str, entity_count: u32) {
    write_native_varu32(out, name.len() as u32);
    out.extend_from_slice(name.as_bytes());
    write_native_varu32(out, entity_count);
}

pub fn decode_native_dump_collection_header(
    data: &[u8],
    pos: &mut usize,
) -> RdbFileResult<NativeDumpCollectionHeader> {
    let name_len =
        read_native_varu32(data, pos, "truncated native dump collection name length")? as usize;
    let name_bytes =
        read_native_bytes(data, pos, name_len, "truncated native dump collection name")?;
    let name = String::from_utf8(name_bytes.to_vec()).map_err(|err| {
        RdbFileError::InvalidOperation(format!("invalid native dump collection name utf8: {err}"))
    })?;
    let entity_count =
        read_native_varu32(data, pos, "truncated native dump collection entity count")?;
    Ok(NativeDumpCollectionHeader { name, entity_count })
}

pub fn encode_native_dump_entity_record(out: &mut Vec<u8>, record: &[u8]) {
    out.extend_from_slice(&(record.len() as u32).to_le_bytes());
    out.extend_from_slice(record);
}

pub fn decode_native_dump_entity_record<'a>(
    data: &'a [u8],
    pos: &mut usize,
) -> RdbFileResult<&'a [u8]> {
    let record_len =
        read_native_u32(data, pos, "truncated native dump entity record length")? as usize;
    read_native_bytes(
        data,
        pos,
        record_len,
        "truncated native dump entity record payload",
    )
}

pub fn encode_native_dump_cross_ref(
    out: &mut Vec<u8>,
    source_id: u64,
    target_id: u64,
    ref_type: u8,
    target_collection: &str,
) {
    write_native_varu64(out, source_id);
    write_native_varu64(out, target_id);
    out.push(ref_type);
    write_native_varu32(out, target_collection.len() as u32);
    out.extend_from_slice(target_collection.as_bytes());
}

pub fn decode_native_dump_cross_ref(
    data: &[u8],
    pos: &mut usize,
) -> RdbFileResult<NativeDumpCrossRef> {
    let source_id = read_native_varu64(data, pos, "truncated native dump cross-ref source")?;
    let target_id = read_native_varu64(data, pos, "truncated native dump cross-ref target")?;
    let ref_type = read_native_u8(data, pos, "truncated native dump cross-ref type")?;
    let collection_len = read_native_varu32(
        data,
        pos,
        "truncated native dump cross-ref collection length",
    )? as usize;
    let collection_bytes = read_native_bytes(
        data,
        pos,
        collection_len,
        "truncated native dump cross-ref collection",
    )?;
    let target_collection = String::from_utf8(collection_bytes.to_vec()).map_err(|err| {
        RdbFileError::InvalidOperation(format!(
            "invalid native dump cross-ref collection utf8: {err}"
        ))
    })?;
    Ok(NativeDumpCrossRef {
        source_id,
        target_id,
        ref_type,
        target_collection,
    })
}

pub fn is_supported_store_version(version: u32) -> bool {
    (STORE_VERSION_V1..=STORE_VERSION_V14).contains(&version)
}

pub fn encode_native_store_header(version: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(8);
    out.extend_from_slice(STORE_MAGIC);
    out.extend_from_slice(&version.to_le_bytes());
    out
}

pub fn decode_native_store_header(bytes: &[u8]) -> RdbFileResult<u32> {
    if bytes.len() < 8 {
        return Err(invalid("File too small"));
    }
    if &bytes[0..4] != STORE_MAGIC {
        return Err(invalid("Invalid magic bytes - expected RDST"));
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if !is_supported_store_version(version)
        && !matches!(
            version,
            COMPACT_SNAPSHOT_VERSION | FOREIGN_KEY_SNAPSHOT_VERSION
        )
    {
        return Err(invalid(format!("Unsupported version: {version}")));
    }
    Ok(version)
}

pub fn append_native_store_crc32_footer(bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&native_store_dump_crc32(bytes).to_le_bytes());
}

pub fn verify_native_store_crc32_footer(bytes: &mut Vec<u8>, version: u32) -> RdbFileResult<()> {
    let payload_len = native_store_payload(bytes, version)?.len();
    bytes.truncate(payload_len);
    Ok(())
}

/// Verify the native dump checksum and borrow its payload without copying it.
pub fn native_store_payload(bytes: &[u8], version: u32) -> RdbFileResult<&[u8]> {
    if version < STORE_VERSION_V3 {
        return Ok(bytes);
    }
    if bytes.len() < 12 {
        return Err(invalid("File too small for CRC32 verification"));
    }
    let footer_at = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[footer_at..].try_into().unwrap());
    if stored_crc != native_store_dump_crc32(&bytes[..footer_at]) {
        return Err(invalid("Binary store CRC32 mismatch — file corrupted"));
    }
    Ok(&bytes[..footer_at])
}

/// Sentinel marking a ZSTD-compressed body inside a `COMPACT_SNAPSHOT_VERSION`
/// (15) or `FOREIGN_KEY_SNAPSHOT_VERSION` (16) snapshot. Its leading `u32::MAX`
/// cannot collide with a valid uncompressed `collection_count` (which would
/// require >8 GiB of collection headers), preserving exact header versions and
/// CRC32 footer framing for `EmbeddedRdbArtifact`, `salvage`, and legacy tests.
const SNAPSHOT_ZSTD_SENTINEL: [u8; 8] = [0xFF, 0xFF, 0xFF, 0xFF, b'R', b'D', b'Z', b'1'];
const SNAPSHOT_ZSTD_MIN_BODY_BYTES: usize = 64 * 1024;
const SNAPSHOT_ZSTD_MAX_DECOMPRESS_BYTES: usize = 512 * 1024 * 1024;

/// Compress a compact snapshot's body (bytes after the 8-byte `RDST` + version
/// header, before the CRC32 footer) with ZSTD level 3 when the snapshot is
/// >= 64 KiB and compression meaningfully reduces size.
pub fn compress_native_store_snapshot_if_smaller(raw: Vec<u8>, version: u32) -> Vec<u8> {
    if version < COMPACT_SNAPSHOT_VERSION || raw.len() < 8 + SNAPSHOT_ZSTD_MIN_BODY_BYTES {
        return raw;
    }
    let body = &raw[8..];
    let (Ok(orig_len), Ok(compressed)) = (u32::try_from(body.len()), zstd::bulk::compress(body, 3))
    else {
        return raw;
    };
    let framed_len = 8 + SNAPSHOT_ZSTD_SENTINEL.len() + 4 + compressed.len();
    if framed_len >= raw.len() {
        return raw;
    }
    let mut out = Vec::with_capacity(framed_len + 4);
    out.extend_from_slice(&raw[..8]);
    out.extend_from_slice(&SNAPSHOT_ZSTD_SENTINEL);
    out.extend_from_slice(&orig_len.to_le_bytes());
    out.extend_from_slice(&compressed);
    out
}

/// Verify the snapshot CRC32 footer and transparently decompress a ZSTD-framed
/// compact snapshot body if present; borrows uncompressed snapshots zero-copy.
pub fn native_store_payload_decoded(
    bytes: &[u8],
    version: u32,
) -> RdbFileResult<std::borrow::Cow<'_, [u8]>> {
    let payload = native_store_payload(bytes, version)?;
    if version >= COMPACT_SNAPSHOT_VERSION
        && payload.get(8..16) == Some(SNAPSHOT_ZSTD_SENTINEL.as_slice())
    {
        let len_bytes: [u8; 4] = payload
            .get(16..20)
            .and_then(|slice| slice.try_into().ok())
            .ok_or_else(|| invalid("truncated compressed snapshot length"))?;
        let orig_len = u32::from_le_bytes(len_bytes) as usize;
        if orig_len > SNAPSHOT_ZSTD_MAX_DECOMPRESS_BYTES {
            return Err(invalid(format!(
                "compressed snapshot claims {orig_len} bytes above safety cap"
            )));
        }
        let zstd_body = &payload[20..];
        let frame_size = zstd::zstd_safe::get_frame_content_size(zstd_body)
            .map_err(|_| invalid("invalid zstd snapshot frame header"))?;
        if frame_size != Some(orig_len as u64) {
            return Err(invalid(
                "compressed snapshot frame size does not match declared length",
            ));
        }
        let decompressed = zstd::bulk::decompress(zstd_body, orig_len)
            .map_err(|err| invalid(format!("failed to decompress snapshot: {err}")))?;
        if decompressed.len() != orig_len {
            return Err(invalid("decompressed snapshot length mismatch"));
        }
        let mut out = Vec::with_capacity(8 + orig_len);
        out.extend_from_slice(&payload[..8]);
        out.extend_from_slice(&decompressed);
        return Ok(std::borrow::Cow::Owned(out));
    }
    Ok(std::borrow::Cow::Borrowed(payload))
}

fn native_store_dump_crc32(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

fn read_native_bytes<'a>(
    data: &'a [u8],
    pos: &mut usize,
    len: usize,
    err: &'static str,
) -> RdbFileResult<&'a [u8]> {
    let end = pos.checked_add(len).ok_or_else(|| invalid(err))?;
    let bytes = data.get(*pos..end).ok_or_else(|| invalid(err))?;
    *pos = end;
    Ok(bytes)
}

fn read_native_u32(data: &[u8], pos: &mut usize, err: &'static str) -> RdbFileResult<u32> {
    Ok(u32::from_le_bytes(
        read_native_bytes(data, pos, 4, err)?.try_into().unwrap(),
    ))
}

fn read_native_u64(data: &[u8], pos: &mut usize, err: &'static str) -> RdbFileResult<u64> {
    Ok(u64::from_le_bytes(
        read_native_bytes(data, pos, 8, err)?.try_into().unwrap(),
    ))
}

fn read_native_u8(data: &[u8], pos: &mut usize, err: &'static str) -> RdbFileResult<u8> {
    Ok(read_native_bytes(data, pos, 1, err)?[0])
}

pub fn write_native_varu32(out: &mut Vec<u8>, value: u32) {
    write_native_varu64(out, u64::from(value));
}

pub fn write_native_varu64(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(crate) fn read_native_varu32(
    data: &[u8],
    pos: &mut usize,
    err: &'static str,
) -> RdbFileResult<u32> {
    let mut result = 0u32;
    for shift in (0..35).step_by(7) {
        let byte = read_native_u8(data, pos, err)?;
        if shift == 28 && byte > 15 {
            return Err(invalid("native varu32 overflow"));
        }
        result |= ((byte & 0x7f) as u32) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
    }
    Err(invalid("invalid native dump varu32"))
}

pub(crate) fn read_native_varu64(
    data: &[u8],
    pos: &mut usize,
    err: &'static str,
) -> RdbFileResult<u64> {
    let mut result = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = read_native_u8(data, pos, err)?;
        if shift == 63 && byte > 1 {
            return Err(invalid("native varu64 overflow"));
        }
        result |= ((byte & 0x7f) as u64) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
    }
    Err(invalid("invalid native dump varu64"))
}

#[derive(Debug, Clone)]
pub struct NativeManifestEntrySummary {
    pub collection: String,
    pub object_key: String,
    pub kind: String,
    pub block_index: u64,
    pub block_checksum: u128,
    pub snapshot_min: u64,
    pub snapshot_max: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct NativeManifestSummary {
    pub sequence: u64,
    pub event_count: u32,
    pub events_complete: bool,
    pub omitted_event_count: u32,
    pub recent_events: Vec<NativeManifestEntrySummary>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRegistryIndexSummary {
    pub name: String,
    pub kind: String,
    pub collection: Option<String>,
    pub enabled: bool,
    pub entries: u64,
    pub estimated_memory_bytes: u64,
    pub last_refresh_ms: Option<u128>,
    pub backend: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRegistryProjectionSummary {
    pub name: String,
    pub source: String,
    pub created_at_unix_ms: u128,
    pub updated_at_unix_ms: u128,
    pub node_labels: Vec<String>,
    pub node_types: Vec<String>,
    pub edge_labels: Vec<String>,
    pub last_materialized_sequence: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRegistryJobSummary {
    pub id: String,
    pub kind: String,
    pub projection: Option<String>,
    pub state: String,
    pub created_at_unix_ms: u128,
    pub updated_at_unix_ms: u128,
    pub last_run_sequence: Option<u64>,
    pub metadata: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeVectorArtifactSummary {
    pub collection: String,
    pub artifact_kind: String,
    pub vector_count: u64,
    pub dimension: u32,
    pub max_layer: u32,
    pub serialized_bytes: u64,
    pub checksum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeVectorArtifactPageSummary {
    pub collection: String,
    pub artifact_kind: String,
    pub root_page: u32,
    pub page_count: u32,
    pub byte_len: u64,
    pub checksum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRegistrySummary {
    pub collection_count: u32,
    pub index_count: u32,
    pub graph_projection_count: u32,
    pub analytics_job_count: u32,
    pub vector_artifact_count: u32,
    pub collections_complete: bool,
    pub indexes_complete: bool,
    pub graph_projections_complete: bool,
    pub analytics_jobs_complete: bool,
    pub vector_artifacts_complete: bool,
    pub omitted_collection_count: u32,
    pub omitted_index_count: u32,
    pub omitted_graph_projection_count: u32,
    pub omitted_analytics_job_count: u32,
    pub omitted_vector_artifact_count: u32,
    pub collection_names: Vec<String>,
    pub indexes: Vec<NativeRegistryIndexSummary>,
    pub graph_projections: Vec<NativeRegistryProjectionSummary>,
    pub analytics_jobs: Vec<NativeRegistryJobSummary>,
    pub vector_artifacts: Vec<NativeVectorArtifactSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeSnapshotSummary {
    pub snapshot_id: u64,
    pub created_at_unix_ms: u128,
    pub superblock_sequence: u64,
    pub collection_count: u32,
    pub total_entities: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeExportSummary {
    pub name: String,
    pub created_at_unix_ms: u128,
    pub snapshot_id: Option<u64>,
    pub superblock_sequence: u64,
    pub collection_count: u32,
    pub total_entities: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRecoverySummary {
    pub snapshot_count: u32,
    pub export_count: u32,
    pub snapshots_complete: bool,
    pub exports_complete: bool,
    pub omitted_snapshot_count: u32,
    pub omitted_export_count: u32,
    pub snapshots: Vec<NativeSnapshotSummary>,
    pub exports: Vec<NativeExportSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeCatalogCollectionSummary {
    pub name: String,
    pub entities: u64,
    pub cross_refs: u64,
    pub segments: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeCatalogSummary {
    pub collection_count: u32,
    pub total_entities: u64,
    pub collections_complete: bool,
    pub omitted_collection_count: u32,
    pub collections: Vec<NativeCatalogCollectionSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeMetadataStateSummary {
    pub protocol_version: String,
    pub generated_at_unix_ms: u128,
    pub last_loaded_from: Option<String>,
    pub last_healed_at_unix_ms: Option<u128>,
}

pub fn native_store_page_checksum(data: &[u8]) -> u64 {
    u64::from(crc32fast::hash(data))
}

pub fn encode_native_collection_roots_page(roots: &BTreeMap<String, u64>) -> Vec<u8> {
    let mut data = Vec::with_capacity(1024);
    data.extend_from_slice(NATIVE_COLLECTION_ROOTS_MAGIC);
    push_u32(&mut data, roots.len() as u32);
    for (collection, root) in roots {
        encode_native_len_prefixed_str(&mut data, collection);
        push_u64(&mut data, *root);
    }
    data
}

pub fn decode_native_collection_roots_page(content: &[u8]) -> RdbFileResult<BTreeMap<String, u64>> {
    check_page_magic(
        content,
        8,
        NATIVE_COLLECTION_ROOTS_MAGIC,
        "invalid native collection roots page",
    )?;
    let mut pos = 4;
    let count = read_u32(content, &mut pos) as usize;
    let mut roots = BTreeMap::new();
    for _ in 0..count {
        if pos + 4 > content.len() {
            break;
        }
        let name_len = read_u32(content, &mut pos) as usize;
        if pos + name_len + 8 > content.len() {
            break;
        }
        let name = utf8_string(&content[pos..pos + name_len])?;
        pos += name_len;
        roots.insert(name, read_u64(content, &mut pos));
    }
    Ok(roots)
}

pub fn encode_native_manifest_summary_page(sequence: u64, events: &[ManifestEvent]) -> Vec<u8> {
    let sample = &events[events.len().saturating_sub(NATIVE_MANIFEST_SAMPLE_LIMIT)..];
    let mut data = Vec::with_capacity(1024);
    data.extend_from_slice(NATIVE_MANIFEST_MAGIC);
    push_u64(&mut data, sequence);
    push_u32(&mut data, events.len() as u32);
    data.push(u8::from(events.len() <= NATIVE_MANIFEST_SAMPLE_LIMIT));
    push_u32(&mut data, events.len().saturating_sub(sample.len()) as u32);
    push_u32(&mut data, sample.len() as u32);
    for event in sample {
        data.push(native_manifest_kind_to_byte(event.kind));
        push_u16_str(&mut data, &event.collection);
        push_u16_str(&mut data, &event.object_key);
        push_u64(&mut data, event.block.index);
        push_u128(&mut data, event.block.checksum);
        push_u64(&mut data, event.snapshot_min);
        push_flagged_u64(&mut data, event.snapshot_max);
    }
    data
}

pub fn decode_native_manifest_summary_page(content: &[u8]) -> RdbFileResult<NativeManifestSummary> {
    check_page_magic(
        content,
        25,
        NATIVE_MANIFEST_MAGIC,
        "invalid native manifest summary page",
    )?;
    let mut pos = 4;
    let sequence = read_u64(content, &mut pos);
    let event_count = read_u32(content, &mut pos);
    let events_complete = read_bool(content, &mut pos);
    let omitted_event_count = read_u32(content, &mut pos);
    let sample_count = read_u32(content, &mut pos) as usize;
    let mut recent_events = Vec::with_capacity(sample_count);
    for _ in 0..sample_count {
        if pos + 3 > content.len() {
            break;
        }
        let kind = native_manifest_kind_from_byte(content[pos]).to_string();
        pos += 1;
        let collection_len = read_u16(content, &mut pos) as usize;
        if pos + collection_len + 2 > content.len() {
            break;
        }
        let collection = utf8_string(&content[pos..pos + collection_len])?;
        pos += collection_len;
        let object_key_len = read_u16(content, &mut pos) as usize;
        if pos + object_key_len + 33 > content.len() {
            break;
        }
        let object_key = utf8_string(&content[pos..pos + object_key_len])?;
        pos += object_key_len;
        let block_index = read_u64(content, &mut pos);
        let block_checksum = read_u128(content, &mut pos);
        let snapshot_min = read_u64(content, &mut pos);
        let snapshot_max = read_flagged_u64(content, &mut pos, "native manifest snapshot_max")?;
        recent_events.push(NativeManifestEntrySummary {
            collection,
            object_key,
            kind,
            block_index,
            block_checksum,
            snapshot_min,
            snapshot_max,
        });
    }
    Ok(NativeManifestSummary {
        sequence,
        event_count,
        events_complete,
        omitted_event_count,
        recent_events,
    })
}

pub fn encode_native_registry_summary_page(summary: &NativeRegistrySummary) -> Vec<u8> {
    let mut data = Vec::with_capacity(2048);
    data.extend_from_slice(NATIVE_REGISTRY_MAGIC);
    for count in [
        summary.collection_count,
        summary.index_count,
        summary.graph_projection_count,
        summary.analytics_job_count,
        summary.vector_artifact_count,
    ] {
        push_u32(&mut data, count);
    }
    for flag in [
        summary.collections_complete,
        summary.indexes_complete,
        summary.graph_projections_complete,
        summary.analytics_jobs_complete,
        summary.vector_artifacts_complete,
    ] {
        data.push(u8::from(flag));
    }
    for count in [
        summary.omitted_collection_count,
        summary.omitted_index_count,
        summary.omitted_graph_projection_count,
        summary.omitted_analytics_job_count,
        summary.omitted_vector_artifact_count,
        summary.collection_names.len() as u32,
        summary.indexes.len() as u32,
        summary.graph_projections.len() as u32,
        summary.analytics_jobs.len() as u32,
        summary.vector_artifacts.len() as u32,
    ] {
        push_u32(&mut data, count);
    }
    for name in &summary.collection_names {
        push_native_string(&mut data, name);
    }
    for index in &summary.indexes {
        push_native_string(&mut data, &index.name);
        push_native_string(&mut data, &index.kind);
        push_flagged_string(&mut data, index.collection.as_deref());
        data.push(u8::from(index.enabled));
        push_u64(&mut data, index.entries);
        push_u64(&mut data, index.estimated_memory_bytes);
        push_flagged_u128(&mut data, index.last_refresh_ms);
        push_native_string(&mut data, &index.backend);
    }
    for projection in &summary.graph_projections {
        push_native_string(&mut data, &projection.name);
        push_native_string(&mut data, &projection.source);
        push_u128(&mut data, projection.created_at_unix_ms);
        push_u128(&mut data, projection.updated_at_unix_ms);
        push_native_string_list(&mut data, &projection.node_labels);
        push_native_string_list(&mut data, &projection.node_types);
        push_native_string_list(&mut data, &projection.edge_labels);
        push_flagged_u64(&mut data, projection.last_materialized_sequence);
    }
    for job in &summary.analytics_jobs {
        push_native_string(&mut data, &job.id);
        push_native_string(&mut data, &job.kind);
        push_flagged_string(&mut data, job.projection.as_deref());
        push_native_string(&mut data, &job.state);
        push_u128(&mut data, job.created_at_unix_ms);
        push_u128(&mut data, job.updated_at_unix_ms);
        push_flagged_u64(&mut data, job.last_run_sequence);
        let metadata_count = job.metadata.len().min(u16::MAX as usize) as u16;
        data.extend_from_slice(&metadata_count.to_le_bytes());
        for (key, value) in job.metadata.iter().take(metadata_count as usize) {
            push_native_string(&mut data, key);
            push_native_string(&mut data, value);
        }
    }
    for artifact in &summary.vector_artifacts {
        push_native_string(&mut data, &artifact.collection);
        push_native_string(&mut data, &artifact.artifact_kind);
        push_u64(&mut data, artifact.vector_count);
        push_u32(&mut data, artifact.dimension);
        push_u32(&mut data, artifact.max_layer);
        push_u64(&mut data, artifact.serialized_bytes);
        push_u64(&mut data, artifact.checksum);
    }
    data
}

pub fn decode_native_registry_summary_page(content: &[u8]) -> RdbFileResult<NativeRegistrySummary> {
    check_page_magic(
        content,
        77,
        NATIVE_REGISTRY_MAGIC,
        "invalid native registry summary page",
    )?;
    let mut pos = 4;
    let collection_count = read_u32(content, &mut pos);
    let index_count = read_u32(content, &mut pos);
    let graph_projection_count = read_u32(content, &mut pos);
    let analytics_job_count = read_u32(content, &mut pos);
    let vector_artifact_count = read_u32(content, &mut pos);
    let collections_complete = read_bool(content, &mut pos);
    let indexes_complete = read_bool(content, &mut pos);
    let graph_projections_complete = read_bool(content, &mut pos);
    let analytics_jobs_complete = read_bool(content, &mut pos);
    let vector_artifacts_complete = read_bool(content, &mut pos);
    let omitted_collection_count = read_u32(content, &mut pos);
    let omitted_index_count = read_u32(content, &mut pos);
    let omitted_graph_projection_count = read_u32(content, &mut pos);
    let omitted_analytics_job_count = read_u32(content, &mut pos);
    let omitted_vector_artifact_count = read_u32(content, &mut pos);
    let collection_sample_count = read_u32(content, &mut pos) as usize;
    let index_sample_count = read_u32(content, &mut pos) as usize;
    let projection_sample_count = read_u32(content, &mut pos) as usize;
    let job_sample_count = read_u32(content, &mut pos) as usize;
    let vector_artifact_sample_count = read_u32(content, &mut pos) as usize;

    let mut collection_names = Vec::with_capacity(collection_sample_count);
    for _ in 0..collection_sample_count {
        collection_names.push(read_native_string(content, &mut pos)?);
    }

    let mut indexes = Vec::with_capacity(index_sample_count);
    for _ in 0..index_sample_count {
        let name = read_native_string(content, &mut pos)?;
        let kind = read_native_string(content, &mut pos)?;
        let collection = read_flagged_string(content, &mut pos)?;
        let enabled = content.get(pos).copied().unwrap_or(0) == 1;
        pos = pos.saturating_add(1);
        if pos + 16 > content.len() {
            break;
        }
        let entries = read_u64(content, &mut pos);
        let estimated_memory_bytes = read_u64(content, &mut pos);
        let last_refresh_ms =
            read_flagged_u128(content, &mut pos, "native registry refresh timestamp")?;
        let backend = read_native_string(content, &mut pos)?;
        indexes.push(NativeRegistryIndexSummary {
            name,
            kind,
            collection,
            enabled,
            entries,
            estimated_memory_bytes,
            last_refresh_ms,
            backend,
        });
    }

    let mut graph_projections = Vec::with_capacity(projection_sample_count);
    for _ in 0..projection_sample_count {
        let name = read_native_string(content, &mut pos)?;
        let source = read_native_string(content, &mut pos)?;
        if pos + 32 > content.len() {
            break;
        }
        let created_at_unix_ms = read_u128(content, &mut pos);
        let updated_at_unix_ms = read_u128(content, &mut pos);
        let node_labels = read_native_string_list(content, &mut pos)?;
        let node_types = read_native_string_list(content, &mut pos)?;
        let edge_labels = read_native_string_list(content, &mut pos)?;
        let last_materialized_sequence = read_flagged_u64(
            content,
            &mut pos,
            "native projection materialization sequence",
        )?;
        graph_projections.push(NativeRegistryProjectionSummary {
            name,
            source,
            created_at_unix_ms,
            updated_at_unix_ms,
            node_labels,
            node_types,
            edge_labels,
            last_materialized_sequence,
        });
    }

    let mut analytics_jobs = Vec::with_capacity(job_sample_count);
    for _ in 0..job_sample_count {
        let id = read_native_string(content, &mut pos)?;
        let kind = read_native_string(content, &mut pos)?;
        let projection = read_flagged_string(content, &mut pos)?;
        let state = read_native_string(content, &mut pos)?;
        if pos + 32 > content.len() {
            break;
        }
        let created_at_unix_ms = read_u128(content, &mut pos);
        let updated_at_unix_ms = read_u128(content, &mut pos);
        let last_run_sequence =
            read_flagged_u64(content, &mut pos, "native analytics job run sequence")?;
        if pos + 2 > content.len() {
            return Err(invalid("truncated native analytics job metadata count"));
        }
        let metadata_count = read_u16(content, &mut pos) as usize;
        let mut metadata = BTreeMap::new();
        for _ in 0..metadata_count {
            let key = read_native_string(content, &mut pos)?;
            let value = read_native_string(content, &mut pos)?;
            metadata.insert(key, value);
        }
        analytics_jobs.push(NativeRegistryJobSummary {
            id,
            kind,
            projection,
            state,
            created_at_unix_ms,
            updated_at_unix_ms,
            last_run_sequence,
            metadata,
        });
    }

    let mut vector_artifacts = Vec::with_capacity(vector_artifact_sample_count);
    for _ in 0..vector_artifact_sample_count {
        let collection = read_native_string(content, &mut pos)?;
        let artifact_kind = read_native_string(content, &mut pos)?;
        if pos + 32 > content.len() {
            break;
        }
        vector_artifacts.push(NativeVectorArtifactSummary {
            collection,
            artifact_kind,
            vector_count: read_u64(content, &mut pos),
            dimension: read_u32(content, &mut pos),
            max_layer: read_u32(content, &mut pos),
            serialized_bytes: read_u64(content, &mut pos),
            checksum: read_u64(content, &mut pos),
        });
    }

    Ok(NativeRegistrySummary {
        collection_count,
        index_count,
        graph_projection_count,
        analytics_job_count,
        vector_artifact_count,
        collections_complete,
        indexes_complete,
        graph_projections_complete,
        analytics_jobs_complete,
        vector_artifacts_complete,
        omitted_collection_count,
        omitted_index_count,
        omitted_graph_projection_count,
        omitted_analytics_job_count,
        omitted_vector_artifact_count,
        collection_names,
        indexes,
        graph_projections,
        analytics_jobs,
        vector_artifacts,
    })
}

pub fn encode_native_recovery_summary_page(summary: &NativeRecoverySummary) -> Vec<u8> {
    let mut data = Vec::with_capacity(2048);
    data.extend_from_slice(NATIVE_RECOVERY_MAGIC);
    push_u32(&mut data, summary.snapshot_count);
    push_u32(&mut data, summary.export_count);
    data.push(u8::from(summary.snapshots_complete));
    data.push(u8::from(summary.exports_complete));
    push_u32(&mut data, summary.omitted_snapshot_count);
    push_u32(&mut data, summary.omitted_export_count);
    push_u32(&mut data, summary.snapshots.len() as u32);
    push_u32(&mut data, summary.exports.len() as u32);
    for snapshot in &summary.snapshots {
        push_u64(&mut data, snapshot.snapshot_id);
        push_u128(&mut data, snapshot.created_at_unix_ms);
        push_u64(&mut data, snapshot.superblock_sequence);
        push_u32(&mut data, snapshot.collection_count);
        push_u64(&mut data, snapshot.total_entities);
    }
    for export in &summary.exports {
        push_native_string(&mut data, &export.name);
        push_u128(&mut data, export.created_at_unix_ms);
        push_flagged_u64(&mut data, export.snapshot_id);
        push_u64(&mut data, export.superblock_sequence);
        push_u32(&mut data, export.collection_count);
        push_u64(&mut data, export.total_entities);
    }
    data
}

pub fn decode_native_recovery_summary_page(content: &[u8]) -> RdbFileResult<NativeRecoverySummary> {
    check_page_magic(
        content,
        30,
        NATIVE_RECOVERY_MAGIC,
        "invalid native recovery summary page",
    )?;
    let mut pos = 4;
    let snapshot_count = read_u32(content, &mut pos);
    let export_count = read_u32(content, &mut pos);
    let snapshots_complete = read_bool(content, &mut pos);
    let exports_complete = read_bool(content, &mut pos);
    let omitted_snapshot_count = read_u32(content, &mut pos);
    let omitted_export_count = read_u32(content, &mut pos);
    let snapshot_sample_count = read_u32(content, &mut pos) as usize;
    let export_sample_count = read_u32(content, &mut pos) as usize;

    let mut snapshots = Vec::with_capacity(snapshot_sample_count);
    for _ in 0..snapshot_sample_count {
        if pos + 44 > content.len() {
            break;
        }
        snapshots.push(NativeSnapshotSummary {
            snapshot_id: read_u64(content, &mut pos),
            created_at_unix_ms: read_u128(content, &mut pos),
            superblock_sequence: read_u64(content, &mut pos),
            collection_count: read_u32(content, &mut pos),
            total_entities: read_u64(content, &mut pos),
        });
    }

    let mut exports = Vec::with_capacity(export_sample_count);
    for _ in 0..export_sample_count {
        let name = read_native_string(content, &mut pos)?;
        if pos + 16 > content.len() {
            break;
        }
        let created_at_unix_ms = read_u128(content, &mut pos);
        let snapshot_id = read_flagged_u64(content, &mut pos, "native export snapshot id")?;
        if pos + 20 > content.len() {
            break;
        }
        exports.push(NativeExportSummary {
            name,
            created_at_unix_ms,
            snapshot_id,
            superblock_sequence: read_u64(content, &mut pos),
            collection_count: read_u32(content, &mut pos),
            total_entities: read_u64(content, &mut pos),
        });
    }

    Ok(NativeRecoverySummary {
        snapshot_count,
        export_count,
        snapshots_complete,
        exports_complete,
        omitted_snapshot_count,
        omitted_export_count,
        snapshots,
        exports,
    })
}

pub fn encode_native_catalog_summary_page(summary: &NativeCatalogSummary) -> Vec<u8> {
    let mut data = Vec::with_capacity(2048);
    data.extend_from_slice(NATIVE_CATALOG_MAGIC);
    push_u32(&mut data, summary.collection_count);
    push_u64(&mut data, summary.total_entities);
    data.push(u8::from(summary.collections_complete));
    push_u32(&mut data, summary.omitted_collection_count);
    push_u32(&mut data, summary.collections.len() as u32);
    for collection in &summary.collections {
        push_native_string(&mut data, &collection.name);
        push_u64(&mut data, collection.entities);
        push_u64(&mut data, collection.cross_refs);
        push_u32(&mut data, collection.segments);
    }
    data
}

pub fn decode_native_catalog_summary_page(content: &[u8]) -> RdbFileResult<NativeCatalogSummary> {
    check_page_magic(
        content,
        25,
        NATIVE_CATALOG_MAGIC,
        "invalid native catalog summary page",
    )?;
    let mut pos = 4;
    let collection_count = read_u32(content, &mut pos);
    let total_entities = read_u64(content, &mut pos);
    let collections_complete = read_bool(content, &mut pos);
    let omitted_collection_count = read_u32(content, &mut pos);
    let sample_count = read_u32(content, &mut pos) as usize;
    let mut collections = Vec::with_capacity(sample_count);
    for _ in 0..sample_count {
        let name = read_native_string(content, &mut pos)?;
        if pos + 20 > content.len() {
            break;
        }
        collections.push(NativeCatalogCollectionSummary {
            name,
            entities: read_u64(content, &mut pos),
            cross_refs: read_u64(content, &mut pos),
            segments: read_u32(content, &mut pos),
        });
    }
    Ok(NativeCatalogSummary {
        collection_count,
        total_entities,
        collections_complete,
        omitted_collection_count,
        collections,
    })
}

pub fn encode_native_metadata_state_summary_page(summary: &NativeMetadataStateSummary) -> Vec<u8> {
    let mut data = Vec::with_capacity(512);
    data.extend_from_slice(NATIVE_METADATA_STATE_MAGIC);
    push_native_string(&mut data, &summary.protocol_version);
    push_u128(&mut data, summary.generated_at_unix_ms);
    push_flagged_string(&mut data, summary.last_loaded_from.as_deref());
    push_flagged_u128(&mut data, summary.last_healed_at_unix_ms);
    data
}

pub fn decode_native_metadata_state_summary_page(
    content: &[u8],
) -> RdbFileResult<NativeMetadataStateSummary> {
    check_page_magic(
        content,
        22,
        NATIVE_METADATA_STATE_MAGIC,
        "invalid native metadata state page",
    )?;
    let mut pos = 4;
    let protocol_version = read_native_string(content, &mut pos)?;
    if pos + 16 > content.len() {
        return Err(invalid("truncated native metadata state timestamp"));
    }
    Ok(NativeMetadataStateSummary {
        protocol_version,
        generated_at_unix_ms: read_u128(content, &mut pos),
        last_loaded_from: read_flagged_string(content, &mut pos)?,
        last_healed_at_unix_ms: read_flagged_u128(
            content,
            &mut pos,
            "native metadata heal timestamp",
        )?,
    })
}

pub const NATIVE_BLOB_PAGE_HEADER_BYTES: usize = 12;

pub fn native_blob_chunk_capacity(page_size: usize, page_header_size: usize) -> usize {
    page_size - page_header_size - NATIVE_BLOB_PAGE_HEADER_BYTES
}

pub fn encode_native_blob_page(next_page: u32, chunk: &[u8]) -> Vec<u8> {
    let mut data = Vec::with_capacity(chunk.len() + NATIVE_BLOB_PAGE_HEADER_BYTES);
    data.extend_from_slice(NATIVE_BLOB_MAGIC);
    push_u32(&mut data, next_page);
    push_u32(&mut data, chunk.len() as u32);
    data.extend_from_slice(chunk);
    data
}

pub fn decode_native_blob_page(content: &[u8]) -> RdbFileResult<(u32, Vec<u8>)> {
    check_page_magic(
        content,
        NATIVE_BLOB_PAGE_HEADER_BYTES,
        NATIVE_BLOB_MAGIC,
        "invalid native blob page",
    )?;
    let mut pos = 4;
    let next_page = read_u32(content, &mut pos);
    let chunk_len = read_u32(content, &mut pos) as usize;
    let chunk = NATIVE_BLOB_PAGE_HEADER_BYTES
        .checked_add(chunk_len)
        .and_then(|end| content.get(NATIVE_BLOB_PAGE_HEADER_BYTES..end))
        .ok_or_else(|| invalid("truncated native blob page"))?;
    Ok((next_page, chunk.to_vec()))
}

pub fn encode_native_vector_artifact_store_page(
    summaries: &[NativeVectorArtifactPageSummary],
) -> Vec<u8> {
    let mut data = Vec::with_capacity(1024 + summaries.len() * 64);
    data.extend_from_slice(NATIVE_VECTOR_ARTIFACT_MAGIC);
    push_u32(&mut data, summaries.len() as u32);
    for summary in summaries {
        push_native_string(&mut data, &summary.collection);
        push_native_string(&mut data, &summary.artifact_kind);
        push_u32(&mut data, summary.root_page);
        push_u32(&mut data, summary.page_count);
        push_u64(&mut data, summary.byte_len);
        push_u64(&mut data, summary.checksum);
    }
    data
}

pub fn decode_native_vector_artifact_store_page(
    content: &[u8],
) -> RdbFileResult<Vec<NativeVectorArtifactPageSummary>> {
    check_page_magic(
        content,
        8,
        NATIVE_VECTOR_ARTIFACT_MAGIC,
        "invalid native vector artifact store page",
    )?;
    let mut pos = 4;
    let count = read_u32(content, &mut pos) as usize;
    let mut summaries = Vec::with_capacity(count);
    for _ in 0..count {
        let collection = read_native_string(content, &mut pos)?;
        let artifact_kind = read_native_string(content, &mut pos)?;
        if pos + 24 > content.len() {
            break;
        }
        summaries.push(NativeVectorArtifactPageSummary {
            collection,
            artifact_kind,
            root_page: read_u32(content, &mut pos),
            page_count: read_u32(content, &mut pos),
            byte_len: read_u64(content, &mut pos),
            checksum: read_u64(content, &mut pos),
        });
    }
    Ok(summaries)
}

fn invalid(msg: impl Into<String>) -> RdbFileError {
    RdbFileError::InvalidOperation(msg.into())
}

fn check_page_magic(
    content: &[u8],
    min_len: usize,
    magic: &[u8; 4],
    err: &'static str,
) -> RdbFileResult<()> {
    if content.len() < min_len || &content[..4] != magic {
        return Err(invalid(err));
    }
    Ok(())
}

fn utf8_string(bytes: &[u8]) -> RdbFileResult<String> {
    String::from_utf8(bytes.to_vec()).map_err(|err| invalid(err.to_string()))
}

fn push_u32(data: &mut Vec<u8>, value: u32) {
    data.extend_from_slice(&value.to_le_bytes());
}

fn push_u64(data: &mut Vec<u8>, value: u64) {
    data.extend_from_slice(&value.to_le_bytes());
}

fn push_u128(data: &mut Vec<u8>, value: u128) {
    data.extend_from_slice(&value.to_le_bytes());
}

fn push_u16_str(data: &mut Vec<u8>, value: &str) {
    data.extend_from_slice(&(value.len() as u16).to_le_bytes());
    data.extend_from_slice(value.as_bytes());
}

fn push_flagged_string(data: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(value) => {
            data.push(1);
            push_native_string(data, value);
        }
        None => data.push(0),
    }
}

fn push_flagged_u64(data: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            data.push(1);
            push_u64(data, value);
        }
        None => data.push(0),
    }
}

fn push_flagged_u128(data: &mut Vec<u8>, value: Option<u128>) {
    match value {
        Some(value) => {
            data.push(1);
            push_u128(data, value);
        }
        None => data.push(0),
    }
}

fn native_manifest_kind_to_byte(kind: ManifestEventKind) -> u8 {
    match kind {
        ManifestEventKind::Insert => 1,
        ManifestEventKind::Update => 2,
        ManifestEventKind::Remove => 3,
        ManifestEventKind::Checkpoint => 4,
    }
}

fn push_native_string(data: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    let len = bytes.len().min(u16::MAX as usize) as u16;
    data.extend_from_slice(&len.to_le_bytes());
    data.extend_from_slice(&bytes[..len as usize]);
}

fn read_native_string(content: &[u8], pos: &mut usize) -> RdbFileResult<String> {
    if *pos + 2 > content.len() {
        return Err(invalid("truncated native string length"));
    }
    let len = read_u16(content, pos) as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| invalid("truncated native string payload"))?;
    let bytes = content
        .get(*pos..end)
        .ok_or_else(|| invalid("truncated native string payload"))?;
    *pos = end;
    utf8_string(bytes)
}

fn push_native_string_list(data: &mut Vec<u8>, values: &[String]) {
    let count = values.len().min(u16::MAX as usize) as u16;
    data.extend_from_slice(&count.to_le_bytes());
    for value in values.iter().take(count as usize) {
        push_native_string(data, value);
    }
}

fn read_native_string_list(content: &[u8], pos: &mut usize) -> RdbFileResult<Vec<String>> {
    if *pos + 2 > content.len() {
        return Err(invalid("truncated native string list count"));
    }
    let count = read_u16(content, pos) as usize;
    (0..count)
        .map(|_| read_native_string(content, pos))
        .collect()
}

fn read_flagged<T>(
    content: &[u8],
    pos: &mut usize,
    read_some: impl FnOnce(&[u8], &mut usize) -> RdbFileResult<T>,
) -> RdbFileResult<Option<T>> {
    match content.get(*pos).copied() {
        Some(1) => {
            *pos += 1;
            read_some(content, pos).map(Some)
        }
        Some(_) => {
            *pos += 1;
            Ok(None)
        }
        None => Ok(None),
    }
}

fn read_flagged_string(content: &[u8], pos: &mut usize) -> RdbFileResult<Option<String>> {
    read_flagged(content, pos, read_native_string)
}

fn read_flagged_u64(content: &[u8], pos: &mut usize, label: &str) -> RdbFileResult<Option<u64>> {
    read_flagged(content, pos, |c, p| {
        if *p + 8 > c.len() {
            return Err(invalid(format!("truncated {label}")));
        }
        Ok(read_u64(c, p))
    })
}

fn read_flagged_u128(content: &[u8], pos: &mut usize, label: &str) -> RdbFileResult<Option<u128>> {
    read_flagged(content, pos, |c, p| {
        if *p + 16 > c.len() {
            return Err(invalid(format!("truncated {label}")));
        }
        Ok(read_u128(c, p))
    })
}

fn read_bool(content: &[u8], pos: &mut usize) -> bool {
    let v = content[*pos] == 1;
    *pos += 1;
    v
}

fn read_u16(content: &[u8], pos: &mut usize) -> u16 {
    let v = u16::from_le_bytes(content[*pos..*pos + 2].try_into().unwrap());
    *pos += 2;
    v
}

fn read_u32(content: &[u8], pos: &mut usize) -> u32 {
    let v = u32::from_le_bytes(content[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    v
}

fn read_u64(content: &[u8], pos: &mut usize) -> u64 {
    let v = u64::from_le_bytes(content[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    v
}

fn read_u128(content: &[u8], pos: &mut usize) -> u128 {
    let v = u128::from_le_bytes(content[*pos..*pos + 16].try_into().unwrap());
    *pos += 16;
    v
}

fn native_manifest_kind_from_byte(byte: u8) -> &'static str {
    match byte {
        1 => "insert",
        2 => "update",
        3 => "remove",
        4 => "checkpoint",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests;
