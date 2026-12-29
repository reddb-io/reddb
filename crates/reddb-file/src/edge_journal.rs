//! ADR 0046 / ADR 0089 bounded segmented device journal over [`VfsFile`].
//!
//! This module implements a fixed-capacity, preallocated, crash-safe offline
//! ring journal designed for constrained edge devices (including
//! `default-features = false` MCU builds) and gateways:
//! - **Zero dynamic file growth**: full `total_capacity_bytes` is reserved at
//!   creation; writes never extend past `total_capacity_bytes`.
//! - **Explicit physical headroom split**: at least `reserved_percent`% (default
//!   20%, min 10%, max 50%) and at least 8 KiB for the dual A/B control
//!   superblocks are permanently reserved and never allocated to sample
//!   segments, ensuring receipt persistence and loss-counter updates succeed
//!   even when the sample ring is 100% full.
//! - **Zero silent overwrite of unacknowledged data**: when all segments hold
//!   samples with `sequence > durable_receipt_seq`, `append` increments
//!   `dropped_samples_total`, persists it into the reserved superblock region,
//!   and returns [`EdgeJournalError::BufferFull`].
//! - **Two-phase receipt reclamation**: `apply_custody_receipt` persists the
//!   monotonic `durable_receipt_seq` floor to the alternating superblock slot +
//!   `sync_all()` FIRST, and ONLY AFTER that barrier succeeds reclaims segments
//!   whose `last_seq <= durable_receipt_seq`.
//!
//! # Back-of-the-envelope performance sketch (`STYLE.md` Â§6)
//! - Steady-state `append`: 1 sequential record write + 1 alternating 64 B
//!   segment header write (no superblock rewrite per sample).
//! - `flush` / `append_durable`: 1 data `sync_all` + 1 alternating 4 KiB
//!   superblock write + 1 control `sync_all` (2 barriers per batch).
//! - `apply_custody_receipt`: 1 superblock write + `sync_all` for durable
//!   receipt floor, then 1 superblock write + `sync_all` + header invalidation
//!   for reclaimed segments.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, SeekFrom};
use std::sync::Mutex;

use crate::vfs::VfsFile;

/// Size of each control superblock slot in bytes (4 KiB flash erase block).
pub const EDGE_JOURNAL_SUPERBLOCK_BYTES: u64 = 4096;
const EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE: usize = 4096;

/// Combined size of dual A/B control superblocks (Slot A at 0, Slot B at 4096).
pub const EDGE_JOURNAL_CONTROL_REGION_BYTES: u64 = EDGE_JOURNAL_SUPERBLOCK_BYTES * 2;

/// Flash erase-block alignment for the start of the segment data region.
pub const EDGE_JOURNAL_ALIGNMENT_BYTES: u64 = 4096;

/// Default reserved storage headroom percentage (ADR 0089).
pub const EDGE_JOURNAL_RESERVED_PERCENT_DEFAULT: u8 = 20;

/// Minimum permitted reserved storage headroom percentage.
pub const EDGE_JOURNAL_RESERVED_PERCENT_MIN: u8 = 10;

/// Maximum permitted reserved storage headroom percentage.
pub const EDGE_JOURNAL_RESERVED_PERCENT_MAX: u8 = 50;

/// Default segment size in bytes (64 KiB).
pub const EDGE_JOURNAL_SEGMENT_SIZE_BYTES_DEFAULT: u32 = 64 * 1024;

/// Minimum permitted segment size in bytes (4 KiB).
pub const EDGE_JOURNAL_SEGMENT_SIZE_BYTES_MIN: u32 = 4096;

/// Minimum number of ring segments required for bounded reclamation.
pub const EDGE_JOURNAL_SEGMENTS_MIN: u32 = 2;

/// Size of one segment header copy (dual A/B header slots per segment).
pub const EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES: usize = 64;

/// Total bytes at the start of each segment occupied by dual A/B segment headers.
pub const EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES: usize =
    EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES * 2;

/// Fixed per-record header size in bytes.
pub const EDGE_JOURNAL_RECORD_HEADER_BYTES: usize = 40;

/// Fixed per-record CRC32 trailer size in bytes.
pub const EDGE_JOURNAL_RECORD_TRAILER_BYTES: usize = 4;

/// Total framing overhead added to each sample payload inside a segment.
pub const EDGE_JOURNAL_RECORD_OVERHEAD_BYTES: usize =
    EDGE_JOURNAL_RECORD_HEADER_BYTES + EDGE_JOURNAL_RECORD_TRAILER_BYTES;

const SUPERBLOCK_MAGIC: [u8; 8] = *b"RDEJRNL1";
const SUPERBLOCK_VERSION: u32 = 1;
const SUPERBLOCK_CRC_OFFSET: usize = EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE - 4;
const SUPERBLOCK_FIELDS_END: usize = 136;

const SEGMENT_HEADER_MAGIC: [u8; 8] = *b"RDEJSEG1";
const SEGMENT_HEADER_VERSION: u32 = 1;
const SEGMENT_HEADER_CRC_OFFSET: usize = EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES - 4;

const RECORD_MAGIC: [u8; 4] = *b"RREC";
const ZERO_SENTINEL: [u8; 4] = [0u8; 4];

const _: () = {
    assert!(EDGE_JOURNAL_SUPERBLOCK_BYTES == 4096);
    assert!(EDGE_JOURNAL_CONTROL_REGION_BYTES == 8192);
    assert!(SUPERBLOCK_FIELDS_END <= SUPERBLOCK_CRC_OFFSET);
    assert!(EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES == 64);
    assert!(EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES == 128);
    assert!(EDGE_JOURNAL_RECORD_OVERHEAD_BYTES == 44);
    assert!(
        4096usize > EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES + EDGE_JOURNAL_RECORD_OVERHEAD_BYTES
    );
};

/// Configuration for a fixed-capacity [`EdgeJournal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeJournalConfig {
    pub total_capacity_bytes: u64,
    pub reserved_percent: u8,
    pub segment_size_bytes: u32,
}

impl EdgeJournalConfig {
    /// Construct a configuration with ADR 0089 defaults (20% reserved headroom,
    /// 64 KiB segments).
    pub const fn new(total_capacity_bytes: u64) -> Self {
        Self {
            total_capacity_bytes,
            reserved_percent: EDGE_JOURNAL_RESERVED_PERCENT_DEFAULT,
            segment_size_bytes: EDGE_JOURNAL_SEGMENT_SIZE_BYTES_DEFAULT,
        }
    }

    /// Compute and validate the deterministic physical layout for this config.
    pub fn layout(&self) -> Result<EdgeJournalLayout, EdgeJournalError> {
        if !(EDGE_JOURNAL_RESERVED_PERCENT_MIN..=EDGE_JOURNAL_RESERVED_PERCENT_MAX)
            .contains(&self.reserved_percent)
        {
            return Err(EdgeJournalError::InvalidConfig {
                reason: "reserved_percent must be within 10..=50",
            });
        }
        if self.segment_size_bytes < EDGE_JOURNAL_SEGMENT_SIZE_BYTES_MIN {
            return Err(EdgeJournalError::InvalidConfig {
                reason: "segment_size_bytes must be at least 4096",
            });
        }
        if !self.segment_size_bytes.is_multiple_of(4096) {
            return Err(EdgeJournalError::InvalidConfig {
                reason: "segment_size_bytes must be a multiple of 4096",
            });
        }
        let min_reserved_u128 = (u128::from(self.total_capacity_bytes)
            * u128::from(self.reserved_percent))
        .div_ceil(100);
        let min_reserved_bytes =
            u64::try_from(min_reserved_u128).map_err(|_| EdgeJournalError::InvalidConfig {
                reason: "reserved budget calculation overflowed u64",
            })?;
        let aligned_reserved = min_reserved_bytes
            .max(EDGE_JOURNAL_CONTROL_REGION_BYTES)
            .div_ceil(EDGE_JOURNAL_ALIGNMENT_BYTES)
            .checked_mul(EDGE_JOURNAL_ALIGNMENT_BYTES)
            .ok_or(EdgeJournalError::InvalidConfig {
                reason: "data_start_offset overflowed u64",
            })?;
        if aligned_reserved >= self.total_capacity_bytes {
            return Err(EdgeJournalError::InvalidConfig {
                reason: "total_capacity_bytes too small after reserved headroom",
            });
        }
        let available_data_bytes = self.total_capacity_bytes - aligned_reserved;
        let segment_size_u64 = u64::from(self.segment_size_bytes);
        let segment_count_u64 = available_data_bytes / segment_size_u64;
        if segment_count_u64 < u64::from(EDGE_JOURNAL_SEGMENTS_MIN) {
            return Err(EdgeJournalError::InvalidConfig {
                reason: "usable budget must fit at least 2 ring segments",
            });
        }
        let segment_count =
            u32::try_from(segment_count_u64).map_err(|_| EdgeJournalError::InvalidConfig {
                reason: "segment_count exceeds u32::MAX",
            })?;
        let usable_budget_bytes = u64::from(segment_count)
            .checked_mul(segment_size_u64)
            .ok_or(EdgeJournalError::InvalidConfig {
                reason: "usable_budget_bytes overflowed u64",
            })?;
        let reserved_budget_bytes = self.total_capacity_bytes - usable_budget_bytes;

        assert!(aligned_reserved >= EDGE_JOURNAL_CONTROL_REGION_BYTES);
        assert!(aligned_reserved.is_multiple_of(EDGE_JOURNAL_ALIGNMENT_BYTES));
        assert_eq!(
            usable_budget_bytes + reserved_budget_bytes,
            self.total_capacity_bytes
        );
        assert!(
            u128::from(reserved_budget_bytes) * 100
                >= u128::from(self.total_capacity_bytes) * u128::from(self.reserved_percent)
        );
        assert!(aligned_reserved + usable_budget_bytes <= self.total_capacity_bytes);

        Ok(EdgeJournalLayout {
            total_capacity_bytes: self.total_capacity_bytes,
            reserved_percent: self.reserved_percent,
            data_start_offset: aligned_reserved,
            segment_size_bytes: self.segment_size_bytes,
            segment_count,
            usable_budget_bytes,
            reserved_budget_bytes,
        })
    }

    /// Maximum single sample payload byte length that fits inside one segment.
    pub fn max_record_payload_bytes(&self) -> Result<usize, EdgeJournalError> {
        let segment_size_usize = usize::try_from(self.segment_size_bytes).map_err(|_| {
            EdgeJournalError::InvalidConfig {
                reason: "segment_size_bytes exceeds platform usize",
            }
        })?;
        let overhead =
            EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES + EDGE_JOURNAL_RECORD_OVERHEAD_BYTES;
        segment_size_usize
            .checked_sub(overhead)
            .ok_or(EdgeJournalError::InvalidConfig {
                reason: "segment_size_bytes smaller than segment and record overhead",
            })
    }
}

/// Verified physical budget and segment geometry of an [`EdgeJournal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeJournalLayout {
    pub total_capacity_bytes: u64,
    pub reserved_percent: u8,
    pub data_start_offset: u64,
    pub segment_size_bytes: u32,
    pub segment_count: u32,
    pub usable_budget_bytes: u64,
    pub reserved_budget_bytes: u64,
}

impl EdgeJournalLayout {
    fn segment_offset(&self, segment_index: u32) -> u64 {
        assert!(segment_index < self.segment_count);
        let offset =
            self.data_start_offset + u64::from(segment_index) * u64::from(self.segment_size_bytes);
        assert!(offset + u64::from(self.segment_size_bytes) <= self.total_capacity_bytes);
        offset
    }

    fn segment_size_usize(&self) -> usize {
        usize::try_from(self.segment_size_bytes)
            .expect("invariant: validated segment_size_bytes fits in usize")
    }
}

/// One sample read from an [`EdgeJournal`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalSample {
    pub generation: u64,
    pub sequence: u64,
    pub event_time_ns: i64,
    pub payload: Vec<u8>,
}

/// Result of applying a custody receipt to an [`EdgeJournal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimOutcome {
    pub durable_receipt_seq: u64,
    pub receipt_advanced: bool,
    pub reclaimed_segments: u32,
    pub reclaimed_bytes: u64,
}

/// Point-in-time health, capacity, and progress statistics for an [`EdgeJournal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeJournalStats {
    pub generation: u64,
    pub next_seq: u64,
    pub oldest_unacked_seq: u64,
    pub durable_receipt_seq: u64,
    pub receipt_generation: u64,
    pub receipt_custody_is_gateway: bool,
    pub usable_budget_bytes: u64,
    pub reserved_budget_bytes: u64,
    pub used_segment_bytes: u64,
    pub active_segments: u32,
    pub total_segments: u32,
    pub dropped_samples_total: u64,
    pub unacked_sample_count: u64,
}

/// Errors returned by [`EdgeJournal`] operations.
#[derive(Debug)]
pub enum EdgeJournalError {
    InvalidConfig {
        reason: &'static str,
    },
    InvalidGeneration {
        generation: u64,
    },
    ConfigMismatch {
        reason: &'static str,
    },
    TruncatedFile {
        expected_bytes: u64,
        actual_bytes: u64,
    },
    CorruptSuperblocks,
    CorruptSegmentHeader {
        segment_index: u32,
    },
    CorruptRecord {
        segment_index: u32,
        offset_bytes: usize,
        expected_seq: u64,
    },
    RecordTooLarge {
        payload_bytes: usize,
        max_payload_bytes: usize,
    },
    BatchByteLimitTooSmall {
        required_bytes: usize,
        max_bytes: usize,
    },
    BufferFull {
        usable_bytes: u64,
        used_bytes: u64,
        dropped_samples_total: u64,
    },
    ReceiptNotEvictionAuthorized,
    StaleGeneration {
        expected: u64,
        received: u64,
    },
    ReceiptExceedsWrittenSequence {
        contiguous_seq: u64,
        max_written_seq: u64,
    },
    SequenceOverflow,
    LockPoisoned,
    Io(io::Error),
}

impl fmt::Display for EdgeJournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig { reason } => write!(f, "invalid edge journal config: {reason}"),
            Self::InvalidGeneration { generation } => {
                write!(
                    f,
                    "invalid edge journal generation {generation} (must be >= 1)"
                )
            }
            Self::ConfigMismatch { reason } => {
                write!(f, "existing edge journal does not match config: {reason}")
            }
            Self::TruncatedFile {
                expected_bytes,
                actual_bytes,
            } => write!(
                f,
                "edge journal file truncated: expected at least {expected_bytes} bytes, \
                 got {actual_bytes}"
            ),
            Self::CorruptSuperblocks => {
                write!(f, "both edge journal A/B superblocks failed validation")
            }
            Self::CorruptSegmentHeader { segment_index } => {
                write!(
                    f,
                    "edge journal segment {segment_index} headers failed validation"
                )
            }
            Self::CorruptRecord {
                segment_index,
                offset_bytes,
                expected_seq,
            } => write!(
                f,
                "corrupt committed record in segment {segment_index} at byte offset \
                 {offset_bytes} (expected sequence {expected_seq})"
            ),
            Self::RecordTooLarge {
                payload_bytes,
                max_payload_bytes,
            } => write!(
                f,
                "sample payload {payload_bytes} bytes exceeds single-segment limit \
                 {max_payload_bytes} bytes"
            ),
            Self::BatchByteLimitTooSmall {
                required_bytes,
                max_bytes,
            } => write!(
                f,
                "read_batch max_bytes {max_bytes} cannot fit next sample payload of \
                 {required_bytes} bytes"
            ),
            Self::BufferFull {
                usable_bytes,
                used_bytes,
                dropped_samples_total,
            } => write!(
                f,
                "edge journal buffer full ({used_bytes}/{usable_bytes} bytes used, \
                 dropped_samples_total={dropped_samples_total}); awaiting custody receipt"
            ),
            Self::ReceiptNotEvictionAuthorized => write!(
                f,
                "custody receipt does not authorize local eviction \
                 (forwarding peer or disallowed gateway)"
            ),
            Self::StaleGeneration { expected, received } => write!(
                f,
                "custody receipt generation {received} does not match active generation {expected}"
            ),
            Self::ReceiptExceedsWrittenSequence {
                contiguous_seq,
                max_written_seq,
            } => write!(
                f,
                "custody receipt contiguous_seq {contiguous_seq} exceeds highest written \
                 sequence {max_written_seq}"
            ),
            Self::SequenceOverflow => write!(f, "edge journal sequence or epoch overflowed u64"),
            Self::LockPoisoned => write!(f, "edge journal internal file mutex poisoned"),
            Self::Io(err) => write!(f, "edge journal I/O error: {err}"),
        }
    }
}

impl std::error::Error for EdgeJournalError {}

impl From<io::Error> for EdgeJournalError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Superblock {
    control_epoch: u64,
    generation: u64,
    next_seq: u64,
    oldest_unacked_seq: u64,
    durable_receipt_seq: u64,
    receipt_generation: u64,
    receipt_custody_is_gateway: bool,
    reserved_percent: u8,
    dropped_samples_total: u64,
    segment_count: u32,
    segment_size_bytes: u32,
    head_segment_index: u32,
    tail_segment_index: u32,
    active_segment_count: u32,
    data_start_offset: u64,
    usable_budget_bytes: u64,
    reserved_budget_bytes: u64,
    total_capacity_bytes: u64,
    next_segment_epoch: u64,
}

impl Superblock {
    fn validate(&self) -> Result<(), EdgeJournalError> {
        if self.control_epoch == 0
            || self.generation == 0
            || self.next_seq == 0
            || self.next_segment_epoch == 0
        {
            return Err(EdgeJournalError::CorruptSuperblocks);
        }
        if self.durable_receipt_seq >= self.next_seq {
            return Err(EdgeJournalError::CorruptSuperblocks);
        }
        if self.segment_count < EDGE_JOURNAL_SEGMENTS_MIN
            || self.segment_size_bytes < EDGE_JOURNAL_SEGMENT_SIZE_BYTES_MIN
            || !self.segment_size_bytes.is_multiple_of(4096)
        {
            return Err(EdgeJournalError::CorruptSuperblocks);
        }
        if self.head_segment_index >= self.segment_count
            || self.tail_segment_index >= self.segment_count
            || self.active_segment_count > self.segment_count
        {
            return Err(EdgeJournalError::CorruptSuperblocks);
        }
        if self.data_start_offset < EDGE_JOURNAL_CONTROL_REGION_BYTES
            || !self
                .data_start_offset
                .is_multiple_of(EDGE_JOURNAL_ALIGNMENT_BYTES)
        {
            return Err(EdgeJournalError::CorruptSuperblocks);
        }
        let expected_usable = u64::from(self.segment_count)
            .checked_mul(u64::from(self.segment_size_bytes))
            .ok_or(EdgeJournalError::CorruptSuperblocks)?;
        if self.usable_budget_bytes != expected_usable
            || self
                .usable_budget_bytes
                .checked_add(self.reserved_budget_bytes)
                != Some(self.total_capacity_bytes)
            || self
                .data_start_offset
                .checked_add(self.usable_budget_bytes)
                .is_none_or(|end| end > self.total_capacity_bytes)
        {
            return Err(EdgeJournalError::CorruptSuperblocks);
        }
        Ok(())
    }

    fn encode(&self) -> [u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE] {
        self.validate()
            .expect("invariant: superblock validated before encoding to disk");
        let mut buf = [0u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE];
        buf[0..8].copy_from_slice(&SUPERBLOCK_MAGIC);
        buf[8..12].copy_from_slice(&SUPERBLOCK_VERSION.to_le_bytes());
        buf[12..20].copy_from_slice(&self.control_epoch.to_le_bytes());
        buf[20..28].copy_from_slice(&self.generation.to_le_bytes());
        buf[28..36].copy_from_slice(&self.next_seq.to_le_bytes());
        buf[36..44].copy_from_slice(&self.oldest_unacked_seq.to_le_bytes());
        buf[44..52].copy_from_slice(&self.durable_receipt_seq.to_le_bytes());
        buf[52..60].copy_from_slice(&self.receipt_generation.to_le_bytes());
        buf[60] = u8::from(self.receipt_custody_is_gateway);
        buf[61] = self.reserved_percent;
        buf[64..72].copy_from_slice(&self.dropped_samples_total.to_le_bytes());
        buf[72..76].copy_from_slice(&self.segment_count.to_le_bytes());
        buf[76..80].copy_from_slice(&self.segment_size_bytes.to_le_bytes());
        buf[80..84].copy_from_slice(&self.head_segment_index.to_le_bytes());
        buf[84..88].copy_from_slice(&self.tail_segment_index.to_le_bytes());
        buf[88..92].copy_from_slice(&self.active_segment_count.to_le_bytes());
        buf[96..104].copy_from_slice(&self.data_start_offset.to_le_bytes());
        buf[104..112].copy_from_slice(&self.usable_budget_bytes.to_le_bytes());
        buf[112..120].copy_from_slice(&self.reserved_budget_bytes.to_le_bytes());
        buf[120..128].copy_from_slice(&self.total_capacity_bytes.to_le_bytes());
        buf[128..136].copy_from_slice(&self.next_segment_epoch.to_le_bytes());
        let checksum = crc32fast::hash(&buf[..SUPERBLOCK_CRC_OFFSET]);
        buf[SUPERBLOCK_CRC_OFFSET..EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE]
            .copy_from_slice(&checksum.to_le_bytes());
        buf
    }

    fn decode(buf: &[u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE]) -> Option<Self> {
        if buf[0..8] != SUPERBLOCK_MAGIC {
            return None;
        }
        let version = read_u32_le(buf, 8);
        if version != SUPERBLOCK_VERSION {
            return None;
        }
        let stored_crc = read_u32_le(buf, SUPERBLOCK_CRC_OFFSET);
        let computed_crc = crc32fast::hash(&buf[..SUPERBLOCK_CRC_OFFSET]);
        if stored_crc != computed_crc {
            return None;
        }
        let receipt_custody_is_gateway = match buf[60] {
            0 => false,
            1 => true,
            _ => return None,
        };
        let sb = Self {
            control_epoch: read_u64_le(buf, 12),
            generation: read_u64_le(buf, 20),
            next_seq: read_u64_le(buf, 28),
            oldest_unacked_seq: read_u64_le(buf, 36),
            durable_receipt_seq: read_u64_le(buf, 44),
            receipt_generation: read_u64_le(buf, 52),
            receipt_custody_is_gateway,
            reserved_percent: buf[61],
            dropped_samples_total: read_u64_le(buf, 64),
            segment_count: read_u32_le(buf, 72),
            segment_size_bytes: read_u32_le(buf, 76),
            head_segment_index: read_u32_le(buf, 80),
            tail_segment_index: read_u32_le(buf, 84),
            active_segment_count: read_u32_le(buf, 88),
            data_start_offset: read_u64_le(buf, 96),
            usable_budget_bytes: read_u64_le(buf, 104),
            reserved_budget_bytes: read_u64_le(buf, 112),
            total_capacity_bytes: read_u64_le(buf, 120),
            next_segment_epoch: read_u64_le(buf, 128),
        };
        sb.validate().ok()?;
        Some(sb)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SegmentHeader {
    header_epoch: u64,
    segment_epoch: u64,
    generation: u64,
    first_seq: u64,
    record_count: u32,
    valid_bytes: u32,
}

impl SegmentHeader {
    fn encode(&self, segment_size_bytes: u32) -> [u8; EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES] {
        let min_valid = u32::try_from(EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES)
            .expect("invariant: 128 fits in u32");
        assert!(self.header_epoch >= 1);
        assert!(self.segment_epoch >= 1);
        assert!(self.generation >= 1);
        assert!(self.first_seq >= 1);
        assert!(self.valid_bytes >= min_valid && self.valid_bytes <= segment_size_bytes);

        let mut buf = [0u8; EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES];
        buf[0..8].copy_from_slice(&SEGMENT_HEADER_MAGIC);
        buf[8..12].copy_from_slice(&SEGMENT_HEADER_VERSION.to_le_bytes());
        buf[12..20].copy_from_slice(&self.header_epoch.to_le_bytes());
        buf[20..28].copy_from_slice(&self.segment_epoch.to_le_bytes());
        buf[28..36].copy_from_slice(&self.generation.to_le_bytes());
        buf[36..44].copy_from_slice(&self.first_seq.to_le_bytes());
        buf[44..48].copy_from_slice(&self.record_count.to_le_bytes());
        buf[48..52].copy_from_slice(&self.valid_bytes.to_le_bytes());
        let checksum = crc32fast::hash(&buf[..SEGMENT_HEADER_CRC_OFFSET]);
        buf[SEGMENT_HEADER_CRC_OFFSET..EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES]
            .copy_from_slice(&checksum.to_le_bytes());
        buf
    }

    fn decode(
        buf: &[u8; EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES],
        segment_size_bytes: u32,
    ) -> Option<Self> {
        if buf[0..8] != SEGMENT_HEADER_MAGIC {
            return None;
        }
        if read_u32_le(buf, 8) != SEGMENT_HEADER_VERSION {
            return None;
        }
        let stored_crc = read_u32_le(buf, SEGMENT_HEADER_CRC_OFFSET);
        let computed_crc = crc32fast::hash(&buf[..SEGMENT_HEADER_CRC_OFFSET]);
        if stored_crc != computed_crc {
            return None;
        }
        let header = Self {
            header_epoch: read_u64_le(buf, 12),
            segment_epoch: read_u64_le(buf, 20),
            generation: read_u64_le(buf, 28),
            first_seq: read_u64_le(buf, 36),
            record_count: read_u32_le(buf, 44),
            valid_bytes: read_u32_le(buf, 48),
        };
        let min_valid = u32::try_from(EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES)
            .expect("invariant: 128 fits in u32");
        if header.header_epoch == 0
            || header.segment_epoch == 0
            || header.generation == 0
            || header.first_seq == 0
            || header.valid_bytes < min_valid
            || header.valid_bytes > segment_size_bytes
        {
            return None;
        }
        Some(header)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SegmentMeta {
    segment_index: u32,
    segment_epoch: u64,
    header_epoch: u64,
    active_header_slot: u8,
    first_seq: u64,
    last_seq: u64,
    record_count: u32,
    valid_bytes: u32,
}

/// Fixed-capacity bounded segmented device journal over [`VfsFile`].
pub struct EdgeJournal<F: VfsFile> {
    file: Mutex<F>,
    layout: EdgeJournalLayout,
    max_payload_bytes: usize,
    active_superblock_slot: u8,
    control_epoch: u64,
    generation: u64,
    next_seq: u64,
    durable_receipt_seq: u64,
    receipt_generation: u64,
    receipt_custody_is_gateway: bool,
    dropped_samples_total: u64,
    head_segment_index: u32,
    tail_segment_index: u32,
    next_segment_epoch: u64,
    has_unsynced_segment_writes: bool,
    segments: VecDeque<SegmentMeta>,
}

impl<F: VfsFile> EdgeJournal<F> {
    /// Create a new preallocated bounded journal on a blank file or recover an
    /// existing journal from its dual A/B superblocks and active segments.
    pub fn create_or_open(
        mut file: F,
        config: EdgeJournalConfig,
        initial_generation: u64,
    ) -> Result<Self, EdgeJournalError> {
        if initial_generation == 0 {
            return Err(EdgeJournalError::InvalidGeneration {
                generation: initial_generation,
            });
        }
        let layout = config.layout()?;
        let max_payload_bytes = config.max_record_payload_bytes()?;
        let file_len = file.file_len()?;

        if file_len == 0 {
            return Self::initialize_fresh(file, layout, max_payload_bytes, initial_generation);
        }

        let (slot_a, slot_b) = read_superblock_pair(&mut file, file_len)?;
        if is_all_zero(&slot_a) && is_all_zero(&slot_b) {
            return Self::initialize_fresh(file, layout, max_payload_bytes, initial_generation);
        }

        let (active_superblock_slot, sb) = select_valid_superblock(&slot_a, &slot_b)?;
        verify_superblock_matches_layout(&sb, &layout)?;
        if file_len < sb.total_capacity_bytes {
            return Err(EdgeJournalError::TruncatedFile {
                expected_bytes: sb.total_capacity_bytes,
                actual_bytes: file_len,
            });
        }

        let recovered = recover_active_segments(&mut file, &layout, &sb)?;
        let mut next_seq = sb.next_seq;
        if let Some(last) = recovered.segments.back() {
            let recovered_next = last
                .last_seq
                .checked_add(1)
                .ok_or(EdgeJournalError::SequenceOverflow)?;
            if recovered_next > next_seq {
                next_seq = recovered_next;
            }
        }
        let next_segment_epoch = sb
            .next_segment_epoch
            .max(recovered.max_segment_epoch.saturating_add(1));

        let journal = Self {
            file: Mutex::new(file),
            layout,
            max_payload_bytes,
            active_superblock_slot,
            control_epoch: sb.control_epoch,
            generation: sb.generation,
            next_seq,
            durable_receipt_seq: sb.durable_receipt_seq,
            receipt_generation: sb.receipt_generation,
            receipt_custody_is_gateway: sb.receipt_custody_is_gateway,
            dropped_samples_total: sb.dropped_samples_total,
            head_segment_index: sb.head_segment_index,
            tail_segment_index: sb.tail_segment_index,
            next_segment_epoch,
            has_unsynced_segment_writes: false,
            segments: recovered.segments,
        };
        journal.assert_invariants();
        Ok(journal)
    }

    fn initialize_fresh(
        mut file: F,
        layout: EdgeJournalLayout,
        max_payload_bytes: usize,
        initial_generation: u64,
    ) -> Result<Self, EdgeJournalError> {
        match file.reserve(0, layout.total_capacity_bytes) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::Unsupported => {}
            Err(err) => return Err(EdgeJournalError::Io(err)),
        }
        file.set_len(layout.total_capacity_bytes)?;

        let sb = Superblock {
            control_epoch: 1,
            generation: initial_generation,
            next_seq: 1,
            oldest_unacked_seq: 0,
            durable_receipt_seq: 0,
            receipt_generation: 0,
            receipt_custody_is_gateway: false,
            reserved_percent: layout.reserved_percent,
            dropped_samples_total: 0,
            segment_count: layout.segment_count,
            segment_size_bytes: layout.segment_size_bytes,
            head_segment_index: 0,
            tail_segment_index: 0,
            active_segment_count: 0,
            data_start_offset: layout.data_start_offset,
            usable_budget_bytes: layout.usable_budget_bytes,
            reserved_budget_bytes: layout.reserved_budget_bytes,
            total_capacity_bytes: layout.total_capacity_bytes,
            next_segment_epoch: 1,
        };

        let encoded = sb.encode();
        write_at_bounded(&mut file, 0, &encoded, layout.total_capacity_bytes)?;
        let zero_slot = [0u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE];
        write_at_bounded(
            &mut file,
            EDGE_JOURNAL_SUPERBLOCK_BYTES,
            &zero_slot,
            layout.total_capacity_bytes,
        )?;
        file.sync_all()?;

        let journal = Self {
            file: Mutex::new(file),
            layout,
            max_payload_bytes,
            active_superblock_slot: 0,
            control_epoch: 1,
            generation: initial_generation,
            next_seq: 1,
            durable_receipt_seq: 0,
            receipt_generation: 0,
            receipt_custody_is_gateway: false,
            dropped_samples_total: 0,
            head_segment_index: 0,
            tail_segment_index: 0,
            next_segment_epoch: 1,
            has_unsynced_segment_writes: false,
            segments: VecDeque::new(),
        };
        journal.assert_invariants();
        Ok(journal)
    }

    /// Append one sample record to the bounded journal and return its strictly
    /// monotonic sequence number.
    ///
    /// Never overwrites unacknowledged data: if all ring segments are occupied,
    /// increments and persists `dropped_samples_total` and returns
    /// [`EdgeJournalError::BufferFull`].
    pub fn append(&mut self, event_time_ns: i64, payload: &[u8]) -> Result<u64, EdgeJournalError> {
        if payload.len() > self.max_payload_bytes {
            return Err(EdgeJournalError::RecordTooLarge {
                payload_bytes: payload.len(),
                max_payload_bytes: self.max_payload_bytes,
            });
        }
        let seq = self.next_seq;
        let next_seq_after = seq
            .checked_add(1)
            .ok_or(EdgeJournalError::SequenceOverflow)?;
        let record_bytes = EDGE_JOURNAL_RECORD_OVERHEAD_BYTES + payload.len();
        let record_bytes_u32 =
            u32::try_from(record_bytes).map_err(|_| EdgeJournalError::RecordTooLarge {
                payload_bytes: payload.len(),
                max_payload_bytes: self.max_payload_bytes,
            })?;
        let segment_size_usize = self.layout.segment_size_usize();

        let fits_tail = self.segments.back().is_some_and(|tail| {
            let used =
                usize::try_from(tail.valid_bytes).expect("invariant: valid_bytes fits in usize");
            used + record_bytes <= segment_size_usize
        });

        if fits_tail {
            self.append_into_tail_segment(seq, event_time_ns, payload, record_bytes_u32)?;
            self.next_seq = next_seq_after;
            self.assert_invariants();
            return Ok(seq);
        }

        let max_segments_usize = usize::try_from(self.layout.segment_count)
            .expect("invariant: segment_count fits in usize");
        if self.segments.len() >= max_segments_usize {
            self.dropped_samples_total = self.dropped_samples_total.saturating_add(1);
            self.persist_superblock()?;
            return Err(EdgeJournalError::BufferFull {
                usable_bytes: self.layout.usable_budget_bytes,
                used_bytes: self.used_segment_bytes(),
                dropped_samples_total: self.dropped_samples_total,
            });
        }

        self.append_into_new_segment(seq, event_time_ns, payload, record_bytes_u32)?;
        self.next_seq = next_seq_after;
        self.assert_invariants();
        Ok(seq)
    }

    /// Sync all pending segment writes and persist the updated control
    /// superblock to the alternating A/B slot.
    pub fn flush(&mut self) -> Result<(), EdgeJournalError> {
        self.persist_superblock()
    }

    /// Append one sample record, sync segment data, and persist the updated
    /// control superblock durably.
    pub fn append_durable(
        &mut self,
        event_time_ns: i64,
        payload: &[u8],
    ) -> Result<u64, EdgeJournalError> {
        let seq = self.append(event_time_ns, payload)?;
        self.flush()?;
        Ok(seq)
    }

    /// Read a bounded resumable batch of samples with `sequence > after_seq`
    /// in strictly increasing sequence order while appends continue.
    pub fn read_batch(
        &self,
        after_seq: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<Vec<JournalSample>, EdgeJournalError> {
        if max_records == 0 || max_bytes == 0 {
            return Ok(Vec::new());
        }
        let Some(min_seq) = after_seq.checked_add(1) else {
            return Ok(Vec::new());
        };

        let mut samples = Vec::new();
        let mut total_payload_bytes = 0usize;
        let mut file = self.lock_file()?;

        for seg in &self.segments {
            if seg.last_seq < min_seq {
                continue;
            }
            let valid_len =
                usize::try_from(seg.valid_bytes).expect("invariant: valid_bytes fits in usize");
            let data_len = valid_len - EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES;
            let data_offset = self.layout.segment_offset(seg.segment_index)
                + u64::try_from(EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES)
                    .expect("invariant: 128 fits in u64");
            let mut raw = vec![0u8; data_len];
            read_exact_at_file(&mut *file, data_offset, &mut raw)?;

            let mut pos = 0usize;
            let mut expected_seq = seg.first_seq;
            while pos < raw.len() {
                let (sample, consumed) = decode_record_frame(
                    &raw[pos..],
                    self.generation,
                    seg.segment_epoch,
                    expected_seq,
                )
                .ok_or(EdgeJournalError::CorruptRecord {
                    segment_index: seg.segment_index,
                    offset_bytes: EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES + pos,
                    expected_seq,
                })?;
                pos += consumed;
                expected_seq = expected_seq
                    .checked_add(1)
                    .ok_or(EdgeJournalError::SequenceOverflow)?;

                if sample.sequence < min_seq {
                    continue;
                }
                if samples.is_empty() && sample.payload.len() > max_bytes {
                    return Err(EdgeJournalError::BatchByteLimitTooSmall {
                        required_bytes: sample.payload.len(),
                        max_bytes,
                    });
                }
                if total_payload_bytes.saturating_add(sample.payload.len()) > max_bytes {
                    return Ok(samples);
                }
                total_payload_bytes += sample.payload.len();
                samples.push(sample);
                if samples.len() >= max_records {
                    return Ok(samples);
                }
            }
        }

        Ok(samples)
    }

    /// Apply a custody receipt for `receipt_generation` through `contiguous_seq`.
    ///
    /// Persists the updated `durable_receipt_seq` floor to the alternating
    /// superblock slot + `sync_all()` FIRST, and ONLY AFTER that barrier
    /// succeeds reclaims segments whose `last_seq <= durable_receipt_seq`.
    pub fn apply_custody_receipt(
        &mut self,
        receipt_generation: u64,
        contiguous_seq: u64,
        authorizes_eviction: bool,
    ) -> Result<ReclaimOutcome, EdgeJournalError> {
        self.apply_custody_receipt_with_tier(
            receipt_generation,
            contiguous_seq,
            false,
            authorizes_eviction,
        )
    }

    /// Apply a custody receipt with explicit gateway custody metadata.
    pub fn apply_custody_receipt_with_tier(
        &mut self,
        receipt_generation: u64,
        contiguous_seq: u64,
        custody_is_gateway: bool,
        authorizes_eviction: bool,
    ) -> Result<ReclaimOutcome, EdgeJournalError> {
        if !authorizes_eviction {
            return Err(EdgeJournalError::ReceiptNotEvictionAuthorized);
        }
        if receipt_generation != self.generation {
            return Err(EdgeJournalError::StaleGeneration {
                expected: self.generation,
                received: receipt_generation,
            });
        }
        let max_written_seq = self.next_seq - 1;
        if contiguous_seq > max_written_seq {
            return Err(EdgeJournalError::ReceiptExceedsWrittenSequence {
                contiguous_seq,
                max_written_seq,
            });
        }

        // Phase 1: durably persist the monotonic receipt floor BEFORE any reclamation.
        let receipt_advanced = contiguous_seq > self.durable_receipt_seq;
        if receipt_advanced {
            let mut candidate = self.build_superblock(
                self.control_epoch
                    .checked_add(1)
                    .ok_or(EdgeJournalError::SequenceOverflow)?,
            );
            candidate.durable_receipt_seq = contiguous_seq;
            candidate.receipt_generation = receipt_generation;
            candidate.receipt_custody_is_gateway = custody_is_gateway;
            candidate.oldest_unacked_seq =
                compute_oldest_unacked_seq(self.next_seq, contiguous_seq);
            self.write_superblock_durable(&candidate)?;
            self.durable_receipt_seq = contiguous_seq;
            self.receipt_generation = receipt_generation;
            self.receipt_custody_is_gateway = custody_is_gateway;
        }

        // Phase 2: reclaim only segments completely covered by `durable_receipt_seq`.
        let (reclaimed_segments, reclaimed_bytes) = self.reclaim_covered_segments()?;
        self.assert_invariants();
        Ok(ReclaimOutcome {
            durable_receipt_seq: self.durable_receipt_seq,
            receipt_advanced,
            reclaimed_segments,
            reclaimed_bytes,
        })
    }

    fn reclaim_covered_segments(&mut self) -> Result<(u32, u64), EdgeJournalError> {
        let reclaim_count = self
            .segments
            .iter()
            .take_while(|seg| seg.last_seq <= self.durable_receipt_seq)
            .count();
        if reclaim_count == 0 {
            return Ok((0, 0));
        }

        let reclaim_count_u32 = u32::try_from(reclaim_count)
            .expect("invariant: reclaim_count <= segment_count fits in u32");
        let new_head = (self.head_segment_index + reclaim_count_u32) % self.layout.segment_count;
        let active_after = u32::try_from(self.segments.len() - reclaim_count)
            .expect("invariant: remaining segment count fits in u32");
        let new_tail = if active_after == 0 {
            new_head
        } else {
            self.tail_segment_index
        };

        // Persist updated ring pointers BEFORE zeroing reclaimed headers so a crash
        // before this barrier leaves every active segment header intact for replay.
        let mut reclaim_sb = self.build_superblock(
            self.control_epoch
                .checked_add(1)
                .ok_or(EdgeJournalError::SequenceOverflow)?,
        );
        reclaim_sb.head_segment_index = new_head;
        reclaim_sb.tail_segment_index = new_tail;
        reclaim_sb.active_segment_count = active_after;
        self.write_superblock_durable(&reclaim_sb)?;

        let mut reclaimed_indices = Vec::with_capacity(reclaim_count);
        for _ in 0..reclaim_count {
            let seg = self
                .segments
                .pop_front()
                .expect("invariant: reclaim_count bounded by segments.len()");
            reclaimed_indices.push(seg.segment_index);
        }
        self.head_segment_index = new_head;
        self.tail_segment_index = new_tail;

        // Zero reclaimed segment header regions + first record magic sentinel.
        let zero_head = [0u8; EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES + 4];
        {
            let mut file = self.lock_file()?;
            for seg_idx in reclaimed_indices {
                let offset = self.layout.segment_offset(seg_idx);
                write_at_bounded(
                    &mut *file,
                    offset,
                    &zero_head,
                    self.layout.total_capacity_bytes,
                )?;
            }
            file.sync_all()?;
        }

        let reclaimed_bytes =
            u64::from(reclaim_count_u32) * u64::from(self.layout.segment_size_bytes);
        Ok((reclaim_count_u32, reclaimed_bytes))
    }

    /// Start a fresh stream generation (`generation += 1`, `next_seq = 1`,
    /// `durable_receipt_seq = 0`), clearing active segments so receipts from
    /// any previous generation can never authorize eviction of new samples.
    pub fn reset_new_generation(&mut self) -> Result<u64, EdgeJournalError> {
        let new_generation = self
            .generation
            .checked_add(1)
            .ok_or(EdgeJournalError::SequenceOverflow)?;
        let old_indices: Vec<u32> = self.segments.iter().map(|s| s.segment_index).collect();

        // Persist the new generation superblock FIRST so a crash cannot expose
        // zeroed headers under the previous generation.
        let mut reset_sb = self.build_superblock(
            self.control_epoch
                .checked_add(1)
                .ok_or(EdgeJournalError::SequenceOverflow)?,
        );
        reset_sb.generation = new_generation;
        reset_sb.next_seq = 1;
        reset_sb.oldest_unacked_seq = 0;
        reset_sb.durable_receipt_seq = 0;
        reset_sb.receipt_generation = 0;
        reset_sb.receipt_custody_is_gateway = false;
        reset_sb.head_segment_index = 0;
        reset_sb.tail_segment_index = 0;
        reset_sb.active_segment_count = 0;
        self.write_superblock_durable(&reset_sb)?;

        self.generation = new_generation;
        self.next_seq = 1;
        self.durable_receipt_seq = 0;
        self.receipt_generation = 0;
        self.receipt_custody_is_gateway = false;
        self.head_segment_index = 0;
        self.tail_segment_index = 0;
        self.segments.clear();

        if !old_indices.is_empty() {
            let zero_head = [0u8; EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES + 4];
            let mut file = self.lock_file()?;
            for seg_idx in old_indices {
                let offset = self.layout.segment_offset(seg_idx);
                write_at_bounded(
                    &mut *file,
                    offset,
                    &zero_head,
                    self.layout.total_capacity_bytes,
                )?;
            }
            file.sync_all()?;
        }

        self.assert_invariants();
        Ok(new_generation)
    }

    /// Snapshot current journal capacity, sequence, receipt, and loss counters.
    pub fn stats(&self) -> EdgeJournalStats {
        let active_segments = u32::try_from(self.segments.len())
            .expect("invariant: active segments bounded by segment_count");
        let unacked_sample_count = (self.next_seq - 1).saturating_sub(self.durable_receipt_seq);
        let oldest_unacked_seq =
            compute_oldest_unacked_seq(self.next_seq, self.durable_receipt_seq);
        EdgeJournalStats {
            generation: self.generation,
            next_seq: self.next_seq,
            oldest_unacked_seq,
            durable_receipt_seq: self.durable_receipt_seq,
            receipt_generation: self.receipt_generation,
            receipt_custody_is_gateway: self.receipt_custody_is_gateway,
            usable_budget_bytes: self.layout.usable_budget_bytes,
            reserved_budget_bytes: self.layout.reserved_budget_bytes,
            used_segment_bytes: self.used_segment_bytes(),
            active_segments,
            total_segments: self.layout.segment_count,
            dropped_samples_total: self.dropped_samples_total,
            unacked_sample_count,
        }
    }

    /// Return the verified physical layout of this journal.
    pub const fn layout(&self) -> EdgeJournalLayout {
        self.layout
    }

    /// Unwrap the underlying [`VfsFile`] handle.
    pub fn into_inner(self) -> Result<F, EdgeJournalError> {
        self.file
            .into_inner()
            .map_err(|_| EdgeJournalError::LockPoisoned)
    }

    fn append_into_tail_segment(
        &mut self,
        seq: u64,
        event_time_ns: i64,
        payload: &[u8],
        record_bytes_u32: u32,
    ) -> Result<(), EdgeJournalError> {
        let tail = *self
            .segments
            .back()
            .expect("invariant: fits_tail implies non-empty segments");
        let seg_offset = self.layout.segment_offset(tail.segment_index);
        let record_write_offset = seg_offset + u64::from(tail.valid_bytes);
        let new_valid_bytes = tail
            .valid_bytes
            .checked_add(record_bytes_u32)
            .ok_or(EdgeJournalError::SequenceOverflow)?;
        let trailing_sentinel = new_valid_bytes.saturating_add(4) <= self.layout.segment_size_bytes;

        let frame = encode_record_frame(
            tail.segment_epoch,
            self.generation,
            seq,
            event_time_ns,
            payload,
            trailing_sentinel,
        );

        let next_header_slot = tail.active_header_slot ^ 1;
        let next_header_epoch = tail
            .header_epoch
            .checked_add(1)
            .ok_or(EdgeJournalError::SequenceOverflow)?;
        let next_record_count = tail
            .record_count
            .checked_add(1)
            .ok_or(EdgeJournalError::SequenceOverflow)?;
        let header = SegmentHeader {
            header_epoch: next_header_epoch,
            segment_epoch: tail.segment_epoch,
            generation: self.generation,
            first_seq: tail.first_seq,
            record_count: next_record_count,
            valid_bytes: new_valid_bytes,
        };
        let encoded_header = header.encode(self.layout.segment_size_bytes);
        let header_offset = seg_offset
            + u64::from(next_header_slot)
                * u64::try_from(EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES)
                    .expect("invariant: 64 fits in u64");

        {
            let mut file = self.lock_file()?;
            write_at_bounded(
                &mut *file,
                record_write_offset,
                &frame,
                self.layout.total_capacity_bytes,
            )?;
            write_at_bounded(
                &mut *file,
                header_offset,
                &encoded_header,
                self.layout.total_capacity_bytes,
            )?;
        }

        let tail_mut = self
            .segments
            .back_mut()
            .expect("invariant: non-empty segments");
        tail_mut.header_epoch = next_header_epoch;
        tail_mut.active_header_slot = next_header_slot;
        tail_mut.last_seq = seq;
        tail_mut.record_count = next_record_count;
        tail_mut.valid_bytes = new_valid_bytes;
        self.has_unsynced_segment_writes = true;
        Ok(())
    }

    fn append_into_new_segment(
        &mut self,
        seq: u64,
        event_time_ns: i64,
        payload: &[u8],
        record_bytes_u32: u32,
    ) -> Result<(), EdgeJournalError> {
        let new_segment_index = if self.segments.is_empty() {
            self.head_segment_index
        } else {
            (self.tail_segment_index + 1) % self.layout.segment_count
        };
        let segment_epoch = self.next_segment_epoch;
        let next_segment_epoch = segment_epoch
            .checked_add(1)
            .ok_or(EdgeJournalError::SequenceOverflow)?;
        let header_region_u32 = u32::try_from(EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES)
            .expect("invariant: 128 fits in u32");
        let valid_bytes = header_region_u32
            .checked_add(record_bytes_u32)
            .ok_or(EdgeJournalError::SequenceOverflow)?;
        let trailing_sentinel = valid_bytes.saturating_add(4) <= self.layout.segment_size_bytes;

        let header = SegmentHeader {
            header_epoch: 1,
            segment_epoch,
            generation: self.generation,
            first_seq: seq,
            record_count: 1,
            valid_bytes,
        };
        let encoded_header = header.encode(self.layout.segment_size_bytes);
        let frame = encode_record_frame(
            segment_epoch,
            self.generation,
            seq,
            event_time_ns,
            payload,
            trailing_sentinel,
        );

        let mut combined =
            Vec::with_capacity(EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES + frame.len());
        combined.extend_from_slice(&encoded_header);
        combined.extend_from_slice(&[0u8; EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES]);
        combined.extend_from_slice(&frame);

        let seg_offset = self.layout.segment_offset(new_segment_index);
        {
            let mut file = self.lock_file()?;
            write_at_bounded(
                &mut *file,
                seg_offset,
                &combined,
                self.layout.total_capacity_bytes,
            )?;
        }

        self.segments.push_back(SegmentMeta {
            segment_index: new_segment_index,
            segment_epoch,
            header_epoch: 1,
            active_header_slot: 0,
            first_seq: seq,
            last_seq: seq,
            record_count: 1,
            valid_bytes,
        });
        self.tail_segment_index = new_segment_index;
        self.next_segment_epoch = next_segment_epoch;
        self.has_unsynced_segment_writes = true;
        Ok(())
    }

    fn build_superblock(&self, control_epoch: u64) -> Superblock {
        let active_segment_count =
            u32::try_from(self.segments.len()).expect("invariant: segments.len() <= segment_count");
        Superblock {
            control_epoch,
            generation: self.generation,
            next_seq: self.next_seq,
            oldest_unacked_seq: compute_oldest_unacked_seq(self.next_seq, self.durable_receipt_seq),
            durable_receipt_seq: self.durable_receipt_seq,
            receipt_generation: self.receipt_generation,
            receipt_custody_is_gateway: self.receipt_custody_is_gateway,
            reserved_percent: self.layout.reserved_percent,
            dropped_samples_total: self.dropped_samples_total,
            segment_count: self.layout.segment_count,
            segment_size_bytes: self.layout.segment_size_bytes,
            head_segment_index: self.head_segment_index,
            tail_segment_index: self.tail_segment_index,
            active_segment_count,
            data_start_offset: self.layout.data_start_offset,
            usable_budget_bytes: self.layout.usable_budget_bytes,
            reserved_budget_bytes: self.layout.reserved_budget_bytes,
            total_capacity_bytes: self.layout.total_capacity_bytes,
            next_segment_epoch: self.next_segment_epoch,
        }
    }

    fn persist_superblock(&mut self) -> Result<(), EdgeJournalError> {
        let next_epoch = self
            .control_epoch
            .checked_add(1)
            .ok_or(EdgeJournalError::SequenceOverflow)?;
        let sb = self.build_superblock(next_epoch);
        self.write_superblock_durable(&sb)
    }

    fn write_superblock_durable(&mut self, sb: &Superblock) -> Result<(), EdgeJournalError> {
        let next_slot = self.active_superblock_slot ^ 1;
        let offset = u64::from(next_slot) * EDGE_JOURNAL_SUPERBLOCK_BYTES;
        let encoded = sb.encode();
        {
            let mut file = self.lock_file()?;
            if self.has_unsynced_segment_writes {
                file.sync_all()?;
            }
            write_at_bounded(
                &mut *file,
                offset,
                &encoded,
                self.layout.total_capacity_bytes,
            )?;
            file.sync_all()?;
        }
        self.has_unsynced_segment_writes = false;
        self.active_superblock_slot = next_slot;
        self.control_epoch = sb.control_epoch;
        Ok(())
    }

    fn used_segment_bytes(&self) -> u64 {
        let count =
            u64::try_from(self.segments.len()).expect("invariant: segments.len() fits in u64");
        count * u64::from(self.layout.segment_size_bytes)
    }

    fn lock_file(&self) -> Result<std::sync::MutexGuard<'_, F>, EdgeJournalError> {
        self.file.lock().map_err(|_| EdgeJournalError::LockPoisoned)
    }

    fn assert_invariants(&self) {
        assert!(self.generation >= 1);
        assert!(self.next_seq >= 1);
        assert!(self.durable_receipt_seq < self.next_seq);
        assert!(self.head_segment_index < self.layout.segment_count);
        assert!(self.tail_segment_index < self.layout.segment_count);
        let max_segments = usize::try_from(self.layout.segment_count).unwrap_or(usize::MAX);
        assert!(self.segments.len() <= max_segments);
        assert!(self.used_segment_bytes() <= self.layout.usable_budget_bytes);
        if let Some(first) = self.segments.front() {
            assert_eq!(first.segment_index, self.head_segment_index);
        }
        if let Some(last) = self.segments.back() {
            assert_eq!(last.segment_index, self.tail_segment_index);
            assert!(last.last_seq < self.next_seq);
        }
    }
}

struct RecoveredSegments {
    segments: VecDeque<SegmentMeta>,
    max_segment_epoch: u64,
}

fn recover_active_segments<F: VfsFile>(
    file: &mut F,
    layout: &EdgeJournalLayout,
    sb: &Superblock,
) -> Result<RecoveredSegments, EdgeJournalError> {
    let active_count = usize::try_from(sb.active_segment_count)
        .expect("invariant: active_segment_count fits in usize");
    let mut segments = VecDeque::with_capacity(active_count);
    let mut max_segment_epoch = 0u64;
    let mut expected_first_seq: Option<u64> = None;

    for offset_idx in 0..sb.active_segment_count {
        let seg_idx = (sb.head_segment_index + offset_idx) % layout.segment_count;
        let is_tail = offset_idx + 1 == sb.active_segment_count;
        let meta = recover_one_segment(file, layout, sb, seg_idx, expected_first_seq, is_tail)?;
        max_segment_epoch = max_segment_epoch.max(meta.segment_epoch);
        expected_first_seq = Some(
            meta.last_seq
                .checked_add(1)
                .ok_or(EdgeJournalError::SequenceOverflow)?,
        );
        segments.push_back(meta);
    }

    let unacked_count = (sb.next_seq - 1).saturating_sub(sb.durable_receipt_seq);
    if unacked_count > 0 {
        let oldest_required = sb.durable_receipt_seq + 1;
        let newest_required = sb.next_seq - 1;
        let first = segments
            .front()
            .ok_or(EdgeJournalError::CorruptSuperblocks)?;
        let last = segments
            .back()
            .ok_or(EdgeJournalError::CorruptSuperblocks)?;
        if first.first_seq > oldest_required || last.last_seq < newest_required {
            return Err(EdgeJournalError::CorruptRecord {
                segment_index: last.segment_index,
                offset_bytes: usize::try_from(last.valid_bytes).unwrap_or(0),
                expected_seq: newest_required,
            });
        }
    }

    Ok(RecoveredSegments {
        segments,
        max_segment_epoch,
    })
}

fn recover_one_segment<F: VfsFile>(
    file: &mut F,
    layout: &EdgeJournalLayout,
    sb: &Superblock,
    seg_idx: u32,
    expected_first_seq: Option<u64>,
    is_tail: bool,
) -> Result<SegmentMeta, EdgeJournalError> {
    let seg_offset = layout.segment_offset(seg_idx);
    let mut seg_bytes = vec![0u8; layout.segment_size_usize()];
    read_exact_at_file(file, seg_offset, &mut seg_bytes)?;

    let slot_0: &[u8; EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES] = seg_bytes
        [0..EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES]
        .try_into()
        .expect("invariant: slice length equals 64");
    let slot_1: &[u8; EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES] = seg_bytes
        [EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES..EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES]
        .try_into()
        .expect("invariant: slice length equals 64");

    let (active_header_slot, header) =
        select_valid_segment_header(slot_0, slot_1, layout.segment_size_bytes).ok_or(
            EdgeJournalError::CorruptSegmentHeader {
                segment_index: seg_idx,
            },
        )?;
    if header.generation != sb.generation {
        return Err(EdgeJournalError::CorruptSegmentHeader {
            segment_index: seg_idx,
        });
    }
    if expected_first_seq.is_some_and(|expected| header.first_seq != expected) {
        return Err(EdgeJournalError::CorruptSegmentHeader {
            segment_index: seg_idx,
        });
    }

    let mut pos = EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES;
    let mut expected_seq = header.first_seq;
    let mut record_count = 0u32;
    let mut last_seq = 0u64;

    while pos + 4 <= seg_bytes.len() {
        if seg_bytes[pos..pos + 4] == ZERO_SENTINEL {
            break;
        }
        match decode_record_frame(
            &seg_bytes[pos..],
            sb.generation,
            header.segment_epoch,
            expected_seq,
        ) {
            Some((sample, consumed)) => {
                last_seq = sample.sequence;
                pos += consumed;
                expected_seq = expected_seq
                    .checked_add(1)
                    .ok_or(EdgeJournalError::SequenceOverflow)?;
                record_count = record_count
                    .checked_add(1)
                    .ok_or(EdgeJournalError::SequenceOverflow)?;
            }
            None => {
                // Only an un-synced tail record (`expected_seq >= sb.next_seq`) in the
                // active tail segment may be torn by a power cut; damage to any committed
                // record (`expected_seq < sb.next_seq`) fails closed.
                if is_tail && expected_seq >= sb.next_seq {
                    break;
                }
                return Err(EdgeJournalError::CorruptRecord {
                    segment_index: seg_idx,
                    offset_bytes: pos,
                    expected_seq,
                });
            }
        }
    }

    if record_count == 0 {
        return Err(EdgeJournalError::CorruptSegmentHeader {
            segment_index: seg_idx,
        });
    }

    let valid_bytes =
        u32::try_from(pos).expect("invariant: pos bounded by segment_size_bytes fits in u32");
    Ok(SegmentMeta {
        segment_index: seg_idx,
        segment_epoch: header.segment_epoch,
        header_epoch: header.header_epoch,
        active_header_slot,
        first_seq: header.first_seq,
        last_seq,
        record_count,
        valid_bytes,
    })
}

fn read_superblock_pair<F: VfsFile>(
    file: &mut F,
    file_len: u64,
) -> Result<
    (
        [u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE],
        [u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE],
    ),
    EdgeJournalError,
> {
    if file_len < EDGE_JOURNAL_CONTROL_REGION_BYTES {
        return Err(EdgeJournalError::TruncatedFile {
            expected_bytes: EDGE_JOURNAL_CONTROL_REGION_BYTES,
            actual_bytes: file_len,
        });
    }
    let mut slot_a = [0u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE];
    let mut slot_b = [0u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE];
    read_exact_at_file(file, 0, &mut slot_a)?;
    read_exact_at_file(file, EDGE_JOURNAL_SUPERBLOCK_BYTES, &mut slot_b)?;
    Ok((slot_a, slot_b))
}

fn select_valid_superblock(
    slot_a: &[u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE],
    slot_b: &[u8; EDGE_JOURNAL_SUPERBLOCK_BYTES_USIZE],
) -> Result<(u8, Superblock), EdgeJournalError> {
    match (Superblock::decode(slot_a), Superblock::decode(slot_b)) {
        (Some(a), Some(b)) => {
            if a.control_epoch > b.control_epoch {
                Ok((0, a))
            } else if b.control_epoch > a.control_epoch {
                Ok((1, b))
            } else if a == b {
                Ok((0, a))
            } else {
                Err(EdgeJournalError::CorruptSuperblocks)
            }
        }
        (Some(a), None) => Ok((0, a)),
        (None, Some(b)) => Ok((1, b)),
        (None, None) => Err(EdgeJournalError::CorruptSuperblocks),
    }
}

fn select_valid_segment_header(
    slot_0: &[u8; EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES],
    slot_1: &[u8; EDGE_JOURNAL_SEGMENT_HEADER_SLOT_BYTES],
    segment_size_bytes: u32,
) -> Option<(u8, SegmentHeader)> {
    match (
        SegmentHeader::decode(slot_0, segment_size_bytes),
        SegmentHeader::decode(slot_1, segment_size_bytes),
    ) {
        (Some(h0), Some(h1)) => {
            if h0.header_epoch >= h1.header_epoch {
                Some((0, h0))
            } else {
                Some((1, h1))
            }
        }
        (Some(h0), None) => Some((0, h0)),
        (None, Some(h1)) => Some((1, h1)),
        (None, None) => None,
    }
}

fn verify_superblock_matches_layout(
    sb: &Superblock,
    layout: &EdgeJournalLayout,
) -> Result<(), EdgeJournalError> {
    if sb.total_capacity_bytes != layout.total_capacity_bytes {
        return Err(EdgeJournalError::ConfigMismatch {
            reason: "total_capacity_bytes mismatch",
        });
    }
    if sb.reserved_percent != layout.reserved_percent {
        return Err(EdgeJournalError::ConfigMismatch {
            reason: "reserved_percent mismatch",
        });
    }
    if sb.segment_size_bytes != layout.segment_size_bytes {
        return Err(EdgeJournalError::ConfigMismatch {
            reason: "segment_size_bytes mismatch",
        });
    }
    if sb.segment_count != layout.segment_count
        || sb.data_start_offset != layout.data_start_offset
        || sb.usable_budget_bytes != layout.usable_budget_bytes
        || sb.reserved_budget_bytes != layout.reserved_budget_bytes
    {
        return Err(EdgeJournalError::ConfigMismatch {
            reason: "derived segment layout mismatch",
        });
    }
    Ok(())
}

fn encode_record_frame(
    segment_epoch: u64,
    generation: u64,
    sequence: u64,
    event_time_ns: i64,
    payload: &[u8],
    include_trailing_sentinel: bool,
) -> Vec<u8> {
    assert!(segment_epoch >= 1);
    assert!(generation >= 1);
    assert!(sequence >= 1);
    let payload_len_u32 =
        u32::try_from(payload.len()).expect("invariant: validated payload fits in u32");
    let frame_len = EDGE_JOURNAL_RECORD_OVERHEAD_BYTES + payload.len();
    let mut buf = Vec::with_capacity(frame_len + if include_trailing_sentinel { 4 } else { 0 });
    buf.extend_from_slice(&RECORD_MAGIC);
    buf.extend_from_slice(&payload_len_u32.to_le_bytes());
    buf.extend_from_slice(&segment_epoch.to_le_bytes());
    buf.extend_from_slice(&generation.to_le_bytes());
    buf.extend_from_slice(&sequence.to_le_bytes());
    buf.extend_from_slice(&event_time_ns.to_le_bytes());
    buf.extend_from_slice(payload);
    let crc = crc32fast::hash(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    assert_eq!(buf.len(), frame_len);
    if include_trailing_sentinel {
        buf.extend_from_slice(&ZERO_SENTINEL);
    }
    buf
}

fn decode_record_frame(
    bytes: &[u8],
    expected_generation: u64,
    expected_segment_epoch: u64,
    expected_seq: u64,
) -> Option<(JournalSample, usize)> {
    if bytes.len() < EDGE_JOURNAL_RECORD_OVERHEAD_BYTES {
        return None;
    }
    if bytes[0..4] != RECORD_MAGIC {
        return None;
    }
    let payload_len = usize::try_from(read_u32_le(bytes, 4)).ok()?;
    let total_len = EDGE_JOURNAL_RECORD_OVERHEAD_BYTES.checked_add(payload_len)?;
    if total_len > bytes.len() {
        return None;
    }
    let crc_offset = EDGE_JOURNAL_RECORD_HEADER_BYTES + payload_len;
    let stored_crc = read_u32_le(bytes, crc_offset);
    let computed_crc = crc32fast::hash(&bytes[..crc_offset]);
    if stored_crc != computed_crc {
        return None;
    }
    let segment_epoch = read_u64_le(bytes, 8);
    let generation = read_u64_le(bytes, 16);
    let sequence = read_u64_le(bytes, 24);
    let event_time_ns = read_i64_le(bytes, 32);
    if segment_epoch != expected_segment_epoch
        || generation != expected_generation
        || sequence != expected_seq
    {
        return None;
    }
    let payload = bytes[EDGE_JOURNAL_RECORD_HEADER_BYTES..crc_offset].to_vec();
    Some((
        JournalSample {
            generation,
            sequence,
            event_time_ns,
            payload,
        },
        total_len,
    ))
}

fn write_at_bounded<F: VfsFile>(
    file: &mut F,
    offset: u64,
    bytes: &[u8],
    total_capacity_bytes: u64,
) -> Result<(), EdgeJournalError> {
    let write_len = u64::try_from(bytes.len()).map_err(|_| EdgeJournalError::SequenceOverflow)?;
    let write_end = offset
        .checked_add(write_len)
        .ok_or(EdgeJournalError::SequenceOverflow)?;
    assert!(
        write_end <= total_capacity_bytes,
        "invariant: bounded journal never writes beyond preallocated capacity"
    );
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(bytes)?;
    Ok(())
}

fn read_exact_at_file<F: VfsFile>(
    file: &mut F,
    offset: u64,
    buf: &mut [u8],
) -> Result<(), EdgeJournalError> {
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)?;
    Ok(())
}

fn compute_oldest_unacked_seq(next_seq: u64, durable_receipt_seq: u64) -> u64 {
    if (next_seq - 1) <= durable_receipt_seq {
        0
    } else {
        durable_receipt_seq + 1
    }
}

fn is_all_zero(bytes: &[u8]) -> bool {
    bytes.iter().all(|&byte| byte == 0)
}

fn read_u32_le(buf: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        buf[offset..offset + 4]
            .try_into()
            .expect("invariant: 4-byte u32 slice"),
    )
}

fn read_u64_le(buf: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        buf[offset..offset + 8]
            .try_into()
            .expect("invariant: 8-byte u64 slice"),
    )
}

fn read_i64_le(buf: &[u8], offset: usize) -> i64 {
    i64::from_le_bytes(
        buf[offset..offset + 8]
            .try_into()
            .expect("invariant: 8-byte i64 slice"),
    )
}

#[cfg(test)]
mod tests;
