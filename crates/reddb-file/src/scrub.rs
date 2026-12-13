use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::time::Instant;

use crate::{
    RdbFileError, RdbFileResult, EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
    EMBEDDED_RDB_SUPERBLOCK_1_OFFSET, EMBEDDED_RDB_SUPERBLOCK_SIZE,
};

const CHECKSUM_LEN: usize = 4;
const SUPERBLOCK_MAGIC: &[u8; 8] = b"RDBSBLK1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageScrubFinding {
    pub zone_kind: String,
    pub physical_identity: String,
    pub collection: Option<String>,
    pub expected_checksum: Option<String>,
    pub actual_checksum: Option<String>,
    pub fault_class: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageScrubVerifiedCounters {
    pub superblock: u64,
    pub manifest: u64,
    pub wal: u64,
    pub page: u64,
    pub segment_chunk: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageScrubReport {
    pub findings: Vec<StorageScrubFinding>,
    pub verified: StorageScrubVerifiedCounters,
    pub objects_verified: u64,
    pub total_objects: u64,
    pub bytes_read: u64,
    pub duration_ms: u64,
    pub next_cursor: usize,
    pub complete: bool,
}

#[derive(Debug, Clone, Copy)]
struct ParsedSuperblock {
    generation: u64,
    manifest_offset: u64,
    manifest_len: u64,
    manifest_checksum: u32,
    wal_recovery_boundary: u64,
    snapshot_offset: u64,
    snapshot_bytes: u64,
    snapshot_checksum: u32,
}

pub fn scrub_embedded_store(
    path: &Path,
    start_cursor: usize,
    max_objects: usize,
) -> RdbFileResult<StorageScrubReport> {
    let started = Instant::now();
    let mut file = File::open(path)?;
    reject_paged_store(&mut file, "embedded SCRUB")?;
    let file_len = file.metadata()?.len();
    let mut report = StorageScrubReport {
        total_objects: 5,
        next_cursor: start_cursor,
        ..StorageScrubReport::default()
    };

    let mut superblocks = Vec::new();
    // A resumed pass (cursor past a superblock) still needs the superblock
    // authority that an earlier tick verified: reload it silently — no
    // findings, no verified counters — since the tick that verified it
    // already reported any corruption. Without this, every zone after the
    // split would report a false missing-authority finding.
    for copy_index in 0..start_cursor.min(2) {
        if let Some(parsed) = load_superblock(&mut file, copy_index as u8)? {
            superblocks.push(parsed);
        }
    }
    let end_cursor = start_cursor.saturating_add(max_objects.max(1)).min(5);
    for object_index in start_cursor..end_cursor {
        match object_index {
            0 => verify_superblock(&mut file, 0, &mut report, &mut superblocks)?,
            1 => verify_superblock(&mut file, 1, &mut report, &mut superblocks)?,
            2 => verify_manifest(&mut file, &mut report, &superblocks, file_len)?,
            3 => verify_snapshot(&mut file, &mut report, &superblocks, file_len)?,
            4 => verify_wal_boundary(&mut file, &mut report, &superblocks, file_len)?,
            _ => {}
        }
        report.next_cursor = object_index + 1;
    }

    report.complete = report.next_cursor >= 5;
    report.duration_ms = started.elapsed().as_millis().try_into().unwrap_or(u64::MAX);
    Ok(report)
}

fn paged_unsupported(operation: &str) -> RdbFileError {
    RdbFileError::InvalidOperation(format!(
        "{operation} does not support the paged RDDB format; \
         preserve the source and use a paged-format verifier or recovery tool"
    ))
}

/// Embedded and paged stores have different authorities and payload layouts.
/// Check both slots before scanning or carving: a damaged primary must not
/// turn a surviving paged authority into an embedded recovery candidate.
pub(crate) fn reject_paged_store(file: &mut File, operation: &str) -> RdbFileResult<()> {
    let mut prefix = [0; crate::PAGED_SUPERBLOCK_ZONE_SIZE];
    let mut read = 0;
    while read < prefix.len() {
        let count = file.read(&mut prefix[read..])?;
        if count == 0 {
            break;
        }
        read += count;
    }
    for (copy, slot) in prefix[..read]
        .chunks(crate::PAGED_SUPERBLOCK_SLOT_SIZE)
        .enumerate()
    {
        if crate::database_header_magic_matches(slot)
            || crate::paged_superblock_slot_generation(slot, copy).is_some()
        {
            return Err(paged_unsupported(operation));
        }
    }
    // If both superblocks lose their magic, an intact or partly damaged
    // native catalog is still evidence of a paged store.
    let catalog_offset = crate::PAGED_PAGE_SIZE as u64;
    let mut catalog = [0u8; crate::PAGED_PAGE_HEADER_SIZE + 4];
    if file.metadata()?.len() >= catalog_offset + catalog.len() as u64 {
        file.seek(SeekFrom::Start(catalog_offset))?;
        file.read_exact(&mut catalog)?;
        let header = crate::decode_paged_page_header(
            catalog[..crate::PAGED_PAGE_HEADER_SIZE]
                .try_into()
                .expect("fixed page header"),
        );
        let magic = &catalog[crate::PAGED_PAGE_HEADER_SIZE..];
        if header.page_type == 6
            && header.page_id == 1
            && (magic == crate::METADATA_MAGIC || magic == crate::METADATA_OVERFLOW_MAGIC)
        {
            return Err(paged_unsupported(operation));
        }
    }
    Ok(())
}

fn read_superblock_slot(file: &mut File, copy_index: u8) -> RdbFileResult<Vec<u8>> {
    let offset = match copy_index {
        0 => EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
        1 => EMBEDDED_RDB_SUPERBLOCK_1_OFFSET,
        _ => unreachable!(),
    };
    let mut bytes = vec![0u8; EMBEDDED_RDB_SUPERBLOCK_SIZE as usize];
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn load_superblock(file: &mut File, copy_index: u8) -> RdbFileResult<Option<ParsedSuperblock>> {
    let bytes = read_superblock_slot(file, copy_index)?;
    let stored = checksum_trailer(&bytes)?;
    if stored != crc32fast::hash(&bytes[..bytes.len() - CHECKSUM_LEN]) {
        return Ok(None);
    }
    Ok(parse_superblock(copy_index, &bytes))
}

fn verify_superblock(
    file: &mut File,
    copy_index: u8,
    report: &mut StorageScrubReport,
    superblocks: &mut Vec<ParsedSuperblock>,
) -> RdbFileResult<()> {
    let bytes = read_superblock_slot(file, copy_index)?;
    report.bytes_read += bytes.len() as u64;
    report.objects_verified += 1;
    let stored = checksum_trailer(&bytes)?;
    let actual = crc32fast::hash(&bytes[..bytes.len() - CHECKSUM_LEN]);
    if stored != actual {
        report.findings.push(finding(
            "superblock",
            format!("superblock:{copy_index}"),
            Some(hex32(stored)),
            Some(hex32(actual)),
            "bit-rot-evidence",
        ));
        return Ok(());
    }
    if let Some(parsed) = parse_superblock(copy_index, &bytes) {
        superblocks.push(parsed);
    }
    report.verified.superblock += 1;
    Ok(())
}

fn verify_manifest(
    file: &mut File,
    report: &mut StorageScrubReport,
    superblocks: &[ParsedSuperblock],
    file_len: u64,
) -> RdbFileResult<()> {
    report.objects_verified += 1;
    let Some(sb) = newest_superblock(superblocks) else {
        report.findings.push(finding(
            "manifest",
            "manifest",
            None,
            None,
            "missing-checksum-authority",
        ));
        return Ok(());
    };
    if sb.manifest_len < CHECKSUM_LEN as u64
        || sb.manifest_offset.saturating_add(sb.manifest_len) > file_len
    {
        report.findings.push(finding(
            "manifest",
            "manifest",
            Some(hex32(sb.manifest_checksum)),
            None,
            "torn-write-evidence",
        ));
        return Ok(());
    }
    let mut bytes = vec![0u8; sb.manifest_len as usize];
    file.seek(SeekFrom::Start(sb.manifest_offset))?;
    file.read_exact(&mut bytes)?;
    report.bytes_read += bytes.len() as u64;
    let actual = crc32fast::hash(&bytes[..bytes.len() - CHECKSUM_LEN]);
    if actual != sb.manifest_checksum {
        report.findings.push(finding(
            "manifest",
            "manifest",
            Some(hex32(sb.manifest_checksum)),
            Some(hex32(actual)),
            "bit-rot-evidence",
        ));
        return Ok(());
    }
    report.verified.manifest += 1;
    Ok(())
}

fn verify_snapshot(
    file: &mut File,
    report: &mut StorageScrubReport,
    superblocks: &[ParsedSuperblock],
    file_len: u64,
) -> RdbFileResult<()> {
    report.objects_verified += 1;
    let Some(sb) = newest_superblock(superblocks) else {
        report.findings.push(finding(
            "page",
            "snapshot",
            None,
            None,
            "missing-checksum-authority",
        ));
        return Ok(());
    };
    if sb.snapshot_bytes == 0 {
        report.verified.page += 1;
        return Ok(());
    }
    if sb.snapshot_offset.saturating_add(sb.snapshot_bytes) > file_len {
        report.findings.push(finding(
            "page",
            "snapshot",
            Some(hex32(sb.snapshot_checksum)),
            None,
            "torn-write-evidence",
        ));
        return Ok(());
    }
    let mut bytes = vec![0u8; sb.snapshot_bytes as usize];
    file.seek(SeekFrom::Start(sb.snapshot_offset))?;
    file.read_exact(&mut bytes)?;
    report.bytes_read += bytes.len() as u64;
    let actual = crc32fast::hash(&bytes);
    if actual != sb.snapshot_checksum {
        report.findings.push(finding(
            "page",
            "snapshot",
            Some(hex32(sb.snapshot_checksum)),
            Some(hex32(actual)),
            "bit-rot-evidence",
        ));
        return Ok(());
    }
    report.verified.page += 1;
    Ok(())
}

fn verify_wal_boundary(
    _file: &mut File,
    report: &mut StorageScrubReport,
    superblocks: &[ParsedSuperblock],
    file_len: u64,
) -> RdbFileResult<()> {
    report.objects_verified += 1;
    let Some(sb) = newest_superblock(superblocks) else {
        report.findings.push(finding(
            "wal",
            "embedded-wal",
            None,
            None,
            "missing-checksum-authority",
        ));
        return Ok(());
    };
    if sb.wal_recovery_boundary > file_len {
        report.findings.push(finding(
            "wal",
            "embedded-wal",
            None,
            None,
            "torn-write-evidence",
        ));
        return Ok(());
    }
    report.verified.wal += 1;
    Ok(())
}

fn parse_superblock(copy_index: u8, bytes: &[u8]) -> Option<ParsedSuperblock> {
    if bytes.len() != EMBEDDED_RDB_SUPERBLOCK_SIZE as usize
        || &bytes[..8] != SUPERBLOCK_MAGIC
        || bytes[12] != copy_index
    {
        return None;
    }
    Some(ParsedSuperblock {
        generation: read_u64(bytes, 13)?,
        manifest_offset: read_u64(bytes, 25)?,
        manifest_len: read_u64(bytes, 33)?,
        manifest_checksum: read_u32(bytes, 41)?,
        wal_recovery_boundary: read_u64(bytes, 61)?,
        // offset 69..77 is wal_live_bytes (superblock v2).
        snapshot_offset: read_u64(bytes, 77)?,
        snapshot_bytes: read_u64(bytes, 85)?,
        snapshot_checksum: read_u32(bytes, 93)?,
    })
}

fn newest_superblock(superblocks: &[ParsedSuperblock]) -> Option<ParsedSuperblock> {
    superblocks.iter().max_by_key(|sb| sb.generation).copied()
}

fn finding(
    zone_kind: &str,
    physical_identity: impl Into<String>,
    expected_checksum: Option<String>,
    actual_checksum: Option<String>,
    fault_class: &str,
) -> StorageScrubFinding {
    StorageScrubFinding {
        zone_kind: zone_kind.to_string(),
        physical_identity: physical_identity.into(),
        collection: None,
        expected_checksum,
        actual_checksum,
        fault_class: Some(fault_class.to_string()),
    }
}

fn checksum_trailer(bytes: &[u8]) -> RdbFileResult<u32> {
    if bytes.len() < CHECKSUM_LEN {
        return Err(RdbFileError::InvalidOperation(
            "checksum trailer requires at least four bytes".into(),
        ));
    }
    Ok(u32::from_le_bytes(
        bytes[bytes.len() - CHECKSUM_LEN..].try_into().unwrap(),
    ))
}

fn read_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        bytes.get(offset..offset + 4)?.try_into().ok()?,
    ))
}

fn read_u64(bytes: &[u8], offset: usize) -> Option<u64> {
    Some(u64::from_le_bytes(
        bytes.get(offset..offset + 8)?.try_into().ok()?,
    ))
}

fn hex32(value: u32) -> String {
    format!("crc32:{value:08x}")
}
