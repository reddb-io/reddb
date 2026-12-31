use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

pub const RANGE_BOOKMARK_PREFIX: &str = "rbm2.";

pub const RANGE_BOOKMARK_ENTRIES_MAX: usize = 64;

pub const RANGE_BOOKMARK_BINARY_MAGIC: [u8; 4] = *b"RBM2";

pub const RANGE_BOOKMARK_BINARY_VERSION: u8 = 1;

pub const RANGE_BOOKMARK_BINARY_VERSION_HLC: u8 = 2;

pub const RANGE_BOOKMARK_TOKEN_MAX_BYTES: usize = 4096;

const LEGACY_BOOKMARK_PREFIX: &str = "rbm1.";
const LEGACY_BOOKMARK_PAYLOAD_HEX_LEN: usize = 32;

const CATALOG_VERSION_HEX_LEN: usize = 16;
const RANGE_BOOKMARK_ENTRY_HEX_LEN: usize = 64;
const RANGE_BOOKMARK_HLC_EXT_PREFIX: &str = "h";
const RANGE_BOOKMARK_HLC_HEX_LEN: usize = 24;
const RANGE_BOOKMARK_BINARY_HEADER_LEN: usize = 4 + 1 + 8 + 2;
const RANGE_BOOKMARK_ENTRY_BINARY_LEN: usize = 8 + 8 + 8 + 8;

const _: () = assert!(RANGE_BOOKMARK_ENTRIES_MAX == 64);
const _: () = assert!(RANGE_BOOKMARK_ENTRIES_MAX <= 255);
const _: () = assert!(RANGE_BOOKMARK_TOKEN_MAX_BYTES == 4096);
const _: () = assert!(RANGE_BOOKMARK_BINARY_HEADER_LEN == 15);
const _: () = assert!(RANGE_BOOKMARK_ENTRY_BINARY_LEN == 32);
const _: () = assert!(RANGE_BOOKMARK_ENTRY_HEX_LEN == RANGE_BOOKMARK_ENTRY_BINARY_LEN * 2);
const _: () = assert!(BookmarkHlc::BYTE_LEN == 12);
const _: () = assert!(RANGE_BOOKMARK_HLC_HEX_LEN == BookmarkHlc::BYTE_LEN * 2);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BookmarkHlc {
    pub physical_ms: u64,
    pub logical: u32,
}

impl BookmarkHlc {
    pub const BYTE_LEN: usize = 12;

    pub const fn new(physical_ms: u64, logical: u32) -> Self {
        Self {
            physical_ms,
            logical,
        }
    }

    pub const fn to_be_bytes(self) -> [u8; Self::BYTE_LEN] {
        let phys = self.physical_ms.to_be_bytes();
        let log = self.logical.to_be_bytes();
        [
            phys[0], phys[1], phys[2], phys[3], phys[4], phys[5], phys[6], phys[7], log[0], log[1],
            log[2], log[3],
        ]
    }

    pub const fn from_be_bytes(bytes: [u8; Self::BYTE_LEN]) -> Self {
        let physical_ms = u64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let logical = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
        Self {
            physical_ms,
            logical,
        }
    }
}

#[inline]
fn max_optional_hlc(a: Option<BookmarkHlc>, b: Option<BookmarkHlc>) -> Option<BookmarkHlc> {
    match (a, b) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(ts), None) | (None, Some(ts)) => Some(ts),
        (None, None) => None,
    }
}

#[inline]
pub fn collection_bookmark_hash(collection: &str) -> [u8; 8] {
    let digest = blake3::hash(collection.as_bytes());
    digest.as_bytes()[..8]
        .try_into()
        .expect("invariant: blake3 digest is 32 bytes")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RangeBookmarkEntry {
    pub collection_hash: [u8; 8],
    pub range_id: u64,
    pub ownership_epoch: u64,
    pub range_lsn: u64,
}

impl RangeBookmarkEntry {
    pub fn for_collection(
        collection: &str,
        range_id: u64,
        ownership_epoch: u64,
        range_lsn: u64,
    ) -> Self {
        Self {
            collection_hash: collection_bookmark_hash(collection),
            range_id,
            ownership_epoch,
            range_lsn,
        }
    }
    #[inline]
    pub fn key(&self) -> ([u8; 8], u64) {
        (self.collection_hash, self.range_id)
    }
    #[inline]
    pub fn position(&self) -> (u64, u64) {
        (self.ownership_epoch, self.range_lsn)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeBookmarkError {
    EmptyEntries,
    TooManyEntries {
        count: usize,
        max: usize,
    },
    ZeroOwnershipEpoch {
        range_id: u64,
    },
    ZeroRangeLsn {
        range_id: u64,
    },
    DuplicateRange {
        collection_hash: [u8; 8],
        range_id: u64,
    },
    UnsortedEntries,
    InvalidPrefix,
    InvalidFormat,
    InvalidHex,
    InvalidEntryLength {
        actual: usize,
        expected: usize,
    },
    InvalidBinaryMagic,
    UnsupportedBinaryVersion(u8),
    TruncatedBinary,
    TrailingBinaryBytes(usize),
    TokenTooLarge {
        actual: usize,
        max: usize,
    },
    ConflictingOwnershipEpoch {
        collection_hash: [u8; 8],
        range_id: u64,
        left_epoch: u64,
        right_epoch: u64,
    },
}

impl fmt::Display for RangeBookmarkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyEntries => write!(f, "range causal bookmark must contain at least 1 entry"),
            Self::TooManyEntries { count, max } => {
                write!(f, "range causal bookmark has {count} entries (max {max})")
            }
            Self::ZeroOwnershipEpoch { range_id } => {
                write!(f, "range {range_id} bookmark ownership_epoch must be >= 1")
            }
            Self::ZeroRangeLsn { range_id } => {
                write!(f, "range {range_id} bookmark range_lsn must be >= 1")
            }
            Self::DuplicateRange {
                collection_hash,
                range_id,
            } => write!(
                f,
                "duplicate bookmark entry for collection {:02x?} range {range_id}",
                collection_hash
            ),
            Self::UnsortedEntries => {
                write!(
                    f,
                    "range causal bookmark entries must be strictly sorted by \
                     (collection_hash, range_id)"
                )
            }
            Self::InvalidPrefix => {
                write!(
                    f,
                    "invalid range causal bookmark prefix (expected {RANGE_BOOKMARK_PREFIX:?})"
                )
            }
            Self::InvalidFormat => write!(f, "malformed range causal bookmark token format"),
            Self::InvalidHex => write!(f, "invalid hex payload in range causal bookmark"),
            Self::InvalidEntryLength { actual, expected } => write!(
                f,
                "invalid range causal bookmark entry length: got {actual}, expected {expected}"
            ),
            Self::InvalidBinaryMagic => write!(f, "invalid binary range causal bookmark magic"),
            Self::UnsupportedBinaryVersion(version) => {
                write!(
                    f,
                    "unsupported binary range causal bookmark version {version}"
                )
            }
            Self::TruncatedBinary => write!(f, "binary range causal bookmark payload is truncated"),
            Self::TrailingBinaryBytes(count) => {
                write!(
                    f,
                    "binary range causal bookmark has {count} unexpected trailing bytes"
                )
            }
            Self::TokenTooLarge { actual, max } => {
                write!(
                    f,
                    "causal bookmark token is {actual} bytes (max {max} bytes)"
                )
            }
            Self::ConflictingOwnershipEpoch {
                collection_hash,
                range_id,
                left_epoch,
                right_epoch,
            } => write!(
                f,
                "conflicting ownership epoch for collection {:02x?} range {range_id}: \
                 {left_epoch} vs {right_epoch}",
                collection_hash
            ),
        }
    }
}

impl std::error::Error for RangeBookmarkError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeCausalBookmark {
    pub catalog_version: u64,
    pub entries: Vec<RangeBookmarkEntry>,
    pub min_hlc_ts: Option<BookmarkHlc>,
}

impl RangeCausalBookmark {
    pub fn new(
        catalog_version: u64,
        entries: Vec<RangeBookmarkEntry>,
    ) -> Result<Self, RangeBookmarkError> {
        validate_entries(&entries)?;
        Ok(Self {
            catalog_version,
            entries,
            min_hlc_ts: None,
        })
    }
    pub fn single(
        catalog_version: u64,
        entry: RangeBookmarkEntry,
    ) -> Result<Self, RangeBookmarkError> {
        Self::new(catalog_version, vec![entry])
    }
    pub fn with_min_hlc_ts(mut self, min_hlc_ts: BookmarkHlc) -> Self {
        self.min_hlc_ts = Some(min_hlc_ts);
        self
    }
    #[inline]
    pub fn min_hlc_ts(&self) -> Option<BookmarkHlc> {
        self.min_hlc_ts
    }
    pub fn validate(&self) -> Result<(), RangeBookmarkError> {
        validate_entries(&self.entries)
    }
    pub fn entry_for(&self, collection: &str, range_id: u64) -> Option<&RangeBookmarkEntry> {
        self.entry_for_hash(collection_bookmark_hash(collection), range_id)
    }
    pub fn entry_for_hash(
        &self,
        collection_hash: [u8; 8],
        range_id: u64,
    ) -> Option<&RangeBookmarkEntry> {
        self.entries
            .iter()
            .find(|entry| entry.collection_hash == collection_hash && entry.range_id == range_id)
    }
    pub fn merge(&mut self, other: &Self) -> Result<(), RangeBookmarkError> {
        self.merge_frontier(other)
    }
    pub fn merge_frontier(&mut self, other: &Self) -> Result<(), RangeBookmarkError> {
        self.validate()?;
        other.validate()?;
        let mut merged: BTreeMap<([u8; 8], u64), (u64, u64)> = BTreeMap::new();
        for entry in &self.entries {
            merged.insert(entry.key(), entry.position());
        }
        for entry in &other.entries {
            let incoming = entry.position();
            merged
                .entry(entry.key())
                .and_modify(|existing| {
                    if incoming > *existing {
                        *existing = incoming;
                    }
                })
                .or_insert(incoming);
        }
        let entries: Vec<RangeBookmarkEntry> = merged
            .into_iter()
            .map(
                |((collection_hash, range_id), (ownership_epoch, range_lsn))| RangeBookmarkEntry {
                    collection_hash,
                    range_id,
                    ownership_epoch,
                    range_lsn,
                },
            )
            .collect();
        let catalog_version = self.catalog_version.max(other.catalog_version);
        let min_hlc_ts = max_optional_hlc(self.min_hlc_ts, other.min_hlc_ts);
        let mut validated = Self::new(catalog_version, entries)?;
        validated.min_hlc_ts = min_hlc_ts;
        *self = validated;
        Ok(())
    }
    pub fn encode_token(&self) -> String {
        assert!(
            self.validate().is_ok(),
            "invariant: cannot encode invalid RangeCausalBookmark token"
        );
        let hlc_extra = if self.min_hlc_ts.is_some() {
            1 + RANGE_BOOKMARK_HLC_EXT_PREFIX.len() + RANGE_BOOKMARK_HLC_HEX_LEN
        } else {
            0
        };
        let capacity = RANGE_BOOKMARK_PREFIX.len()
            + CATALOG_VERSION_HEX_LEN
            + 1
            + self.entries.len() * (RANGE_BOOKMARK_ENTRY_HEX_LEN + 1)
            + hlc_extra;
        let mut out = String::with_capacity(capacity);
        out.push_str(RANGE_BOOKMARK_PREFIX);
        write!(out, "{:016x}.", self.catalog_version)
            .expect("invariant: writing to String is infallible");
        for (index, entry) in self.entries.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            for byte in entry.collection_hash {
                write!(out, "{byte:02x}").expect("invariant: writing to String is infallible");
            }
            write!(
                out,
                "{:016x}{:016x}{:016x}",
                entry.range_id, entry.ownership_epoch, entry.range_lsn
            )
            .expect("invariant: writing to String is infallible");
        }
        if let Some(hlc) = self.min_hlc_ts {
            write!(
                out,
                ".{RANGE_BOOKMARK_HLC_EXT_PREFIX}{:016x}{:08x}",
                hlc.physical_ms, hlc.logical
            )
            .expect("invariant: writing to String is infallible");
        }
        out
    }
    pub fn decode_token(raw: &str) -> Result<Self, RangeBookmarkError> {
        let Some(rest) = raw.strip_prefix(RANGE_BOOKMARK_PREFIX) else {
            return Err(RangeBookmarkError::InvalidPrefix);
        };
        let Some((catalog_hex, rest_after_catalog)) = rest.split_once('.') else {
            return Err(RangeBookmarkError::InvalidFormat);
        };
        let catalog_raw = catalog_hex.as_bytes();
        if catalog_raw.len() != CATALOG_VERSION_HEX_LEN {
            return Err(RangeBookmarkError::InvalidFormat);
        }
        let catalog_version = decode_hex_u64(catalog_raw)?;
        let (entries_csv, min_hlc_ts) = match rest_after_catalog.split_once('.') {
            None => (rest_after_catalog, None),
            Some((entries_part, ext_part)) => (entries_part, Some(decode_hlc_extension(ext_part)?)),
        };
        if entries_csv.is_empty() {
            return Err(RangeBookmarkError::EmptyEntries);
        }
        let mut entries = Vec::new();
        for entry_hex in entries_csv.split(',') {
            if entries.len() >= RANGE_BOOKMARK_ENTRIES_MAX {
                return Err(RangeBookmarkError::TooManyEntries {
                    count: entries.len() + 1,
                    max: RANGE_BOOKMARK_ENTRIES_MAX,
                });
            }
            entries.push(decode_entry_hex(entry_hex)?);
        }
        let mut bookmark = Self::new(catalog_version, entries)?;
        bookmark.min_hlc_ts = min_hlc_ts;
        Ok(bookmark)
    }
    pub fn encode_binary(&self) -> Vec<u8> {
        assert!(
            self.validate().is_ok(),
            "invariant: cannot binary-encode invalid RangeCausalBookmark"
        );
        let entry_count = u16::try_from(self.entries.len())
            .expect("invariant: validated entry count <= RANGE_BOOKMARK_ENTRIES_MAX fits in u16");
        let (version, hlc_len) = match self.min_hlc_ts {
            Some(_) => (RANGE_BOOKMARK_BINARY_VERSION_HLC, BookmarkHlc::BYTE_LEN),
            None => (RANGE_BOOKMARK_BINARY_VERSION, 0),
        };
        let total_len = RANGE_BOOKMARK_BINARY_HEADER_LEN
            + self.entries.len() * RANGE_BOOKMARK_ENTRY_BINARY_LEN
            + hlc_len;
        let mut out = Vec::with_capacity(total_len);
        out.extend_from_slice(&RANGE_BOOKMARK_BINARY_MAGIC);
        out.push(version);
        out.extend_from_slice(&self.catalog_version.to_le_bytes());
        out.extend_from_slice(&entry_count.to_le_bytes());
        for entry in &self.entries {
            out.extend_from_slice(&entry.collection_hash);
            out.extend_from_slice(&entry.range_id.to_le_bytes());
            out.extend_from_slice(&entry.ownership_epoch.to_le_bytes());
            out.extend_from_slice(&entry.range_lsn.to_le_bytes());
        }
        if let Some(hlc) = self.min_hlc_ts {
            out.extend_from_slice(&hlc.to_be_bytes());
        }
        assert_eq!(out.len(), total_len);
        out
    }
    pub fn decode_binary(bytes: &[u8]) -> Result<Self, RangeBookmarkError> {
        if bytes.len() < RANGE_BOOKMARK_BINARY_HEADER_LEN {
            return Err(RangeBookmarkError::TruncatedBinary);
        }
        if bytes[0..4] != RANGE_BOOKMARK_BINARY_MAGIC {
            return Err(RangeBookmarkError::InvalidBinaryMagic);
        }
        let version = bytes[4];
        let has_hlc = match version {
            RANGE_BOOKMARK_BINARY_VERSION => false,
            RANGE_BOOKMARK_BINARY_VERSION_HLC => true,
            _ => return Err(RangeBookmarkError::UnsupportedBinaryVersion(version)),
        };
        let catalog_version = u64::from_le_bytes(
            bytes[5..13]
                .try_into()
                .expect("invariant: 8-byte catalog_version slice"),
        );
        let entry_count = usize::from(u16::from_le_bytes(
            bytes[13..15]
                .try_into()
                .expect("invariant: 2-byte entry_count slice"),
        ));
        if entry_count == 0 {
            return Err(RangeBookmarkError::EmptyEntries);
        }
        if entry_count > RANGE_BOOKMARK_ENTRIES_MAX {
            return Err(RangeBookmarkError::TooManyEntries {
                count: entry_count,
                max: RANGE_BOOKMARK_ENTRIES_MAX,
            });
        }
        let hlc_len = if has_hlc { BookmarkHlc::BYTE_LEN } else { 0 };
        let expected_len = RANGE_BOOKMARK_BINARY_HEADER_LEN
            + entry_count * RANGE_BOOKMARK_ENTRY_BINARY_LEN
            + hlc_len;
        if bytes.len() < expected_len {
            return Err(RangeBookmarkError::TruncatedBinary);
        }
        if bytes.len() > expected_len {
            return Err(RangeBookmarkError::TrailingBinaryBytes(
                bytes.len() - expected_len,
            ));
        }
        let mut entries = Vec::with_capacity(entry_count);
        let mut cursor = RANGE_BOOKMARK_BINARY_HEADER_LEN;
        for _ in 0..entry_count {
            let slice = &bytes[cursor..cursor + RANGE_BOOKMARK_ENTRY_BINARY_LEN];
            entries.push(decode_entry_binary(slice));
            cursor += RANGE_BOOKMARK_ENTRY_BINARY_LEN;
        }
        let min_hlc_ts = if has_hlc {
            let hlc_bytes: [u8; BookmarkHlc::BYTE_LEN] = bytes
                [cursor..cursor + BookmarkHlc::BYTE_LEN]
                .try_into()
                .expect("invariant: 12-byte min_hlc_ts slice");
            Some(BookmarkHlc::from_be_bytes(hlc_bytes))
        } else {
            None
        };
        let mut bookmark = Self::new(catalog_version, entries)?;
        bookmark.min_hlc_ts = min_hlc_ts;
        Ok(bookmark)
    }
}

pub type RangeBookmark = RangeCausalBookmark;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedBookmark {
    Sharded(RangeBookmark),
    LegacyLsn(u64),
}

pub fn encode_single_range_bookmark(
    catalog_version: u64,
    collection: &str,
    range_id: u64,
    ownership_epoch: u64,
    range_lsn: u64,
) -> Result<String, RangeBookmarkError> {
    let entry =
        RangeBookmarkEntry::for_collection(collection, range_id, ownership_epoch, range_lsn);
    let bookmark = RangeCausalBookmark::single(catalog_version, entry)?;
    Ok(bookmark.encode_token())
}

pub fn merge_bookmarks(
    a: &RangeCausalBookmark,
    b: &RangeCausalBookmark,
) -> Result<RangeCausalBookmark, RangeBookmarkError> {
    a.validate()?;
    b.validate()?;
    let mut merged: BTreeMap<([u8; 8], u64), (u64, u64)> = BTreeMap::new();
    for entry in &a.entries {
        merged.insert(entry.key(), entry.position());
    }
    for entry in &b.entries {
        let key = entry.key();
        if let Some((existing_epoch, existing_lsn)) = merged.get_mut(&key) {
            if *existing_epoch != entry.ownership_epoch {
                return Err(RangeBookmarkError::ConflictingOwnershipEpoch {
                    collection_hash: entry.collection_hash,
                    range_id: entry.range_id,
                    left_epoch: *existing_epoch,
                    right_epoch: entry.ownership_epoch,
                });
            }
            if entry.range_lsn > *existing_lsn {
                *existing_lsn = entry.range_lsn;
            }
        } else {
            merged.insert(key, entry.position());
        }
    }
    let entries: Vec<RangeBookmarkEntry> = merged
        .into_iter()
        .map(
            |((collection_hash, range_id), (ownership_epoch, range_lsn))| RangeBookmarkEntry {
                collection_hash,
                range_id,
                ownership_epoch,
                range_lsn,
            },
        )
        .collect();
    let catalog_version = a.catalog_version.max(b.catalog_version);
    let mut merged_bookmark = RangeCausalBookmark::new(catalog_version, entries)?;
    merged_bookmark.min_hlc_ts = max_optional_hlc(a.min_hlc_ts, b.min_hlc_ts);
    Ok(merged_bookmark)
}

pub fn decode_bookmark_compat(raw: &str) -> Result<DecodedBookmark, RangeBookmarkError> {
    if raw.len() > RANGE_BOOKMARK_TOKEN_MAX_BYTES {
        return Err(RangeBookmarkError::TokenTooLarge {
            actual: raw.len(),
            max: RANGE_BOOKMARK_TOKEN_MAX_BYTES,
        });
    }
    if raw.is_empty() {
        return Err(RangeBookmarkError::InvalidFormat);
    }
    if raw.starts_with(RANGE_BOOKMARK_PREFIX) {
        return RangeCausalBookmark::decode_token(raw).map(DecodedBookmark::Sharded);
    }
    if let Some(payload) = raw.strip_prefix(LEGACY_BOOKMARK_PREFIX) {
        if payload.len() != LEGACY_BOOKMARK_PAYLOAD_HEX_LEN {
            return Err(RangeBookmarkError::InvalidFormat);
        }
        if !payload.as_bytes().iter().all(u8::is_ascii_hexdigit) {
            return Err(RangeBookmarkError::InvalidHex);
        }
        let legacy = super::bookmark::CausalBookmark::decode(raw).map_err(|err| match err {
            super::bookmark::BookmarkDecodeError::InvalidPrefix => {
                RangeBookmarkError::InvalidPrefix
            }
            super::bookmark::BookmarkDecodeError::InvalidLength => {
                RangeBookmarkError::InvalidFormat
            }
            super::bookmark::BookmarkDecodeError::InvalidHex => RangeBookmarkError::InvalidHex,
        })?;
        return Ok(DecodedBookmark::LegacyLsn(legacy.commit_lsn()));
    }
    if raw.as_bytes().iter().all(u8::is_ascii_digit) {
        let lsn = raw
            .parse::<u64>()
            .map_err(|_| RangeBookmarkError::InvalidFormat)?;
        return Ok(DecodedBookmark::LegacyLsn(lsn));
    }
    Err(RangeBookmarkError::InvalidPrefix)
}

fn validate_entries(entries: &[RangeBookmarkEntry]) -> Result<(), RangeBookmarkError> {
    if entries.is_empty() {
        return Err(RangeBookmarkError::EmptyEntries);
    }
    if entries.len() > RANGE_BOOKMARK_ENTRIES_MAX {
        return Err(RangeBookmarkError::TooManyEntries {
            count: entries.len(),
            max: RANGE_BOOKMARK_ENTRIES_MAX,
        });
    }
    for entry in entries {
        if entry.ownership_epoch == 0 {
            return Err(RangeBookmarkError::ZeroOwnershipEpoch {
                range_id: entry.range_id,
            });
        }
        if entry.range_lsn == 0 {
            return Err(RangeBookmarkError::ZeroRangeLsn {
                range_id: entry.range_id,
            });
        }
    }
    for pair in entries.windows(2) {
        let (prev, curr) = (pair[0], pair[1]);
        match prev.key().cmp(&curr.key()) {
            Ordering::Less => {}
            Ordering::Equal => {
                return Err(RangeBookmarkError::DuplicateRange {
                    collection_hash: curr.collection_hash,
                    range_id: curr.range_id,
                });
            }
            Ordering::Greater => return Err(RangeBookmarkError::UnsortedEntries),
        }
    }
    Ok(())
}

fn decode_entry_hex(entry_hex: &str) -> Result<RangeBookmarkEntry, RangeBookmarkError> {
    let raw = entry_hex.as_bytes();
    if raw.len() != RANGE_BOOKMARK_ENTRY_HEX_LEN {
        return Err(RangeBookmarkError::InvalidEntryLength {
            actual: raw.len(),
            expected: RANGE_BOOKMARK_ENTRY_HEX_LEN,
        });
    }
    Ok(RangeBookmarkEntry {
        collection_hash: decode_hex_bytes_8(&raw[0..16])?,
        range_id: decode_hex_u64(&raw[16..32])?,
        ownership_epoch: decode_hex_u64(&raw[32..48])?,
        range_lsn: decode_hex_u64(&raw[48..64])?,
    })
}

fn decode_entry_binary(slice: &[u8]) -> RangeBookmarkEntry {
    assert_eq!(slice.len(), RANGE_BOOKMARK_ENTRY_BINARY_LEN);
    RangeBookmarkEntry {
        collection_hash: slice[0..8]
            .try_into()
            .expect("invariant: 8-byte collection_hash slice"),
        range_id: u64::from_le_bytes(
            slice[8..16]
                .try_into()
                .expect("invariant: 8-byte range_id slice"),
        ),
        ownership_epoch: u64::from_le_bytes(
            slice[16..24]
                .try_into()
                .expect("invariant: 8-byte ownership_epoch slice"),
        ),
        range_lsn: u64::from_le_bytes(
            slice[24..32]
                .try_into()
                .expect("invariant: 8-byte range_lsn slice"),
        ),
    }
}

fn decode_hex_nibble(byte: u8) -> Result<u8, RangeBookmarkError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(RangeBookmarkError::InvalidHex),
    }
}

fn decode_hex_bytes_8(raw: &[u8]) -> Result<[u8; 8], RangeBookmarkError> {
    if raw.len() != 16 {
        return Err(RangeBookmarkError::InvalidHex);
    }
    let mut out = [0u8; 8];
    for (index, slot) in out.iter_mut().enumerate() {
        let hi = decode_hex_nibble(raw[index * 2])?;
        let lo = decode_hex_nibble(raw[index * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn decode_hex_u64(raw: &[u8]) -> Result<u64, RangeBookmarkError> {
    Ok(u64::from_be_bytes(decode_hex_bytes_8(raw)?))
}

fn decode_hex_bytes_4(raw: &[u8]) -> Result<[u8; 4], RangeBookmarkError> {
    if raw.len() != 8 {
        return Err(RangeBookmarkError::InvalidHex);
    }
    let mut out = [0u8; 4];
    for (index, slot) in out.iter_mut().enumerate() {
        let hi = decode_hex_nibble(raw[index * 2])?;
        let lo = decode_hex_nibble(raw[index * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn decode_hex_u32(raw: &[u8]) -> Result<u32, RangeBookmarkError> {
    Ok(u32::from_be_bytes(decode_hex_bytes_4(raw)?))
}

fn decode_hlc_extension(ext: &str) -> Result<BookmarkHlc, RangeBookmarkError> {
    let Some(hex) = ext.strip_prefix(RANGE_BOOKMARK_HLC_EXT_PREFIX) else {
        return Err(RangeBookmarkError::InvalidFormat);
    };
    let raw = hex.as_bytes();
    if raw.len() != RANGE_BOOKMARK_HLC_HEX_LEN {
        return Err(RangeBookmarkError::InvalidFormat);
    }
    let physical_ms = decode_hex_u64(&raw[0..16])?;
    let logical = decode_hex_u32(&raw[16..24])?;
    Ok(BookmarkHlc::new(physical_ms, logical))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixed_entry(tag: u8, range_id: u64, epoch: u64, lsn: u64) -> RangeBookmarkEntry {
        RangeBookmarkEntry {
            collection_hash: [tag, 0, 0, 0, 0, 0, 0, tag],
            range_id,
            ownership_epoch: epoch,
            range_lsn: lsn,
        }
    }
    #[test]
    fn golden_string_and_binary_round_trip() {
        let first = RangeBookmarkEntry {
            collection_hash: [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef],
            range_id: 7,
            ownership_epoch: 3,
            range_lsn: 0x1234,
        };
        let second = RangeBookmarkEntry {
            collection_hash: [0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10],
            range_id: 9,
            ownership_epoch: 5,
            range_lsn: 0x5678,
        };
        let bookmark = RangeCausalBookmark::new(0x2a, vec![first, second]).expect("");
        let token = bookmark.encode_token();
        let expected_token = concat!(
            "rbm2.000000000000002a.",
            "0123456789abcdef000000000000000700000000000000030000000000001234,",
            "fedcba9876543210000000000000000900000000000000050000000000005678"
        );
        assert_eq!(token, expected_token);
        assert_eq!(
            RangeCausalBookmark::decode_token(&token).expect(""),
            bookmark
        );
        let binary = bookmark.encode_binary();
        assert_eq!(binary.len(), 15 + 2 * 32);
        assert_eq!(&binary[0..4], b"RBM2");
        assert_eq!(binary[4], 1);
        assert_eq!(
            RangeCausalBookmark::decode_binary(&binary).expect(""),
            bookmark
        );
    }
    #[test]
    fn collection_hash_matches_blake3_prefix_and_lookup_finds_entry() {
        let digest = blake3::hash(b"agent_memories");
        let expected: [u8; 8] = digest.as_bytes()[..8].try_into().expect("");
        assert_eq!(collection_bookmark_hash("agent_memories"), expected);
        let entry = RangeBookmarkEntry::for_collection("agent_memories", 42, 2, 900);
        let bookmark = RangeCausalBookmark::single(11, entry).expect("");
        assert_eq!(bookmark.entry_for("agent_memories", 42), Some(&entry));
        assert_eq!(bookmark.entry_for("agent_memories", 43), None);
        assert_eq!(bookmark.entry_for("other_collection", 42), None);
    }
    #[test]
    fn merge_frontier_is_monotonic_and_respects_entry_cap() {
        let mut session = RangeCausalBookmark::new(
            10,
            vec![fixed_entry(1, 1, 2, 100), fixed_entry(2, 5, 3, 50)],
        )
        .expect("");
        let incoming = RangeCausalBookmark::new(
            14,
            vec![
                fixed_entry(1, 1, 3, 12),
                fixed_entry(2, 5, 3, 40),
                fixed_entry(3, 9, 1, 77),
            ],
        )
        .expect("");
        session.merge_frontier(&incoming).expect("");
        assert_eq!(session.catalog_version, 14);
        assert_eq!(
            session.entries,
            vec![
                fixed_entry(1, 1, 3, 12),
                fixed_entry(2, 5, 3, 50),
                fixed_entry(3, 9, 1, 77),
            ]
        );
        let before_overflow = session.clone();
        let cap_u64 = u64::try_from(RANGE_BOOKMARK_ENTRIES_MAX).expect("");
        let mut big_entries = Vec::with_capacity(RANGE_BOOKMARK_ENTRIES_MAX);
        for range_id in 100..(100 + cap_u64) {
            big_entries.push(fixed_entry(9, range_id, 1, 1));
        }
        let big = RangeCausalBookmark::new(20, big_entries).expect("");
        let err = session
            .merge_frontier(&big)
            .expect_err("merged frontier > 64 must fail closed");
        assert_eq!(
            err,
            RangeBookmarkError::TooManyEntries {
                count: RANGE_BOOKMARK_ENTRIES_MAX + 3,
                max: RANGE_BOOKMARK_ENTRIES_MAX,
            }
        );
        assert_eq!(session, before_overflow);
    }
    #[test]
    fn rejects_rbm1_malformed_unsorted_duplicate_zero_and_oversized_inputs() {
        assert_eq!(
            RangeCausalBookmark::decode_token("rbm1.00000000000000010000000000000002")
                .expect_err("rbm1 must be rejected"),
            RangeBookmarkError::InvalidPrefix
        );
        assert_eq!(
            RangeCausalBookmark::decode_token("rbm2.0000000000000001")
                .expect_err("missing separator"),
            RangeBookmarkError::InvalidFormat
        );
        assert_eq!(
            RangeCausalBookmark::decode_token("rbm2.0000000000000001.").expect_err("empty entries"),
            RangeBookmarkError::EmptyEntries
        );
        let sign_prefixed = concat!(
            "rbm2.+000000000000001.",
            "0123456789abcdef000000000000000100000000000000010000000000000001"
        );
        assert_eq!(
            RangeCausalBookmark::decode_token(sign_prefixed)
                .expect_err("sign prefix in hex must be rejected"),
            RangeBookmarkError::InvalidHex
        );
        assert_eq!(
            RangeCausalBookmark::decode_token("rbm2.0000000000000001.deadbeef")
                .expect_err("short entry"),
            RangeBookmarkError::InvalidEntryLength {
                actual: 8,
                expected: 64,
            }
        );
        assert_eq!(
            RangeCausalBookmark::new(1, vec![fixed_entry(1, 7, 0, 10)]).expect_err("zero epoch"),
            RangeBookmarkError::ZeroOwnershipEpoch { range_id: 7 }
        );
        assert_eq!(
            RangeCausalBookmark::new(1, vec![fixed_entry(1, 7, 2, 0)]).expect_err("zero lsn"),
            RangeBookmarkError::ZeroRangeLsn { range_id: 7 }
        );
        let dup_a = fixed_entry(1, 7, 1, 10);
        let dup_b = fixed_entry(1, 7, 2, 20);
        assert_eq!(
            RangeCausalBookmark::new(1, vec![dup_a, dup_b]).expect_err("duplicate range"),
            RangeBookmarkError::DuplicateRange {
                collection_hash: dup_a.collection_hash,
                range_id: 7,
            }
        );
        assert_eq!(
            RangeCausalBookmark::new(1, vec![fixed_entry(2, 1, 1, 1), fixed_entry(1, 1, 1, 1)])
                .expect_err("unsorted entries"),
            RangeBookmarkError::UnsortedEntries
        );
        let entry_hex = "0100000000000001000000000000000100000000000000010000000000000001";
        let mut oversized = String::from("rbm2.0000000000000001.");
        for i in 0..=RANGE_BOOKMARK_ENTRIES_MAX {
            if i > 0 {
                oversized.push(',');
            }
            oversized.push_str(entry_hex);
        }
        assert_eq!(
            RangeCausalBookmark::decode_token(&oversized).expect_err("oversized token"),
            RangeBookmarkError::TooManyEntries {
                count: RANGE_BOOKMARK_ENTRIES_MAX + 1,
                max: RANGE_BOOKMARK_ENTRIES_MAX,
            }
        );
    }
    #[test]
    fn binary_codec_rejects_truncation_trailing_bytes_and_bad_headers() {
        let bookmark = RangeCausalBookmark::single(5, fixed_entry(4, 11, 2, 99)).expect("");
        let encoded = bookmark.encode_binary();
        assert_eq!(
            RangeCausalBookmark::decode_binary(&encoded[..10]).expect_err("truncated header"),
            RangeBookmarkError::TruncatedBinary
        );
        assert_eq!(
            RangeCausalBookmark::decode_binary(&encoded[..encoded.len() - 1])
                .expect_err("truncated entry"),
            RangeBookmarkError::TruncatedBinary
        );
        let mut with_trailing = encoded.clone();
        with_trailing.extend_from_slice(&[0xaa, 0xbb]);
        assert_eq!(
            RangeCausalBookmark::decode_binary(&with_trailing).expect_err("trailing bytes"),
            RangeBookmarkError::TrailingBinaryBytes(2)
        );
        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert_eq!(
            RangeCausalBookmark::decode_binary(&bad_magic).expect_err("bad magic"),
            RangeBookmarkError::InvalidBinaryMagic
        );
        let mut bad_version = encoded;
        bad_version[4] = 99;
        assert_eq!(
            RangeCausalBookmark::decode_binary(&bad_version).expect_err("bad version"),
            RangeBookmarkError::UnsupportedBinaryVersion(99)
        );
    }
    #[test]
    fn encode_single_range_bookmark_roundtrips_and_rejects_zero_bounds() {
        let token = encode_single_range_bookmark(9, "orders", 42, 3, 120).expect("");
        let expected = RangeCausalBookmark::single(
            9,
            RangeBookmarkEntry::for_collection("orders", 42, 3, 120),
        )
        .expect("");
        assert_eq!(token, expected.encode_token());
        assert_eq!(
            decode_bookmark_compat(&token).expect(""),
            DecodedBookmark::Sharded(expected)
        );
        assert_eq!(
            encode_single_range_bookmark(9, "orders", 42, 0, 120)
                .expect_err("zero epoch must fail closed"),
            RangeBookmarkError::ZeroOwnershipEpoch { range_id: 42 }
        );
        assert_eq!(
            encode_single_range_bookmark(9, "orders", 42, 3, 0)
                .expect_err("zero lsn must fail closed"),
            RangeBookmarkError::ZeroRangeLsn { range_id: 42 }
        );
    }
    #[test]
    fn merge_bookmarks_takes_max_lsn_and_fails_closed_on_conflicting_epoch() {
        let left = RangeCausalBookmark::new(
            10,
            vec![fixed_entry(1, 5, 2, 100), fixed_entry(2, 7, 4, 80)],
        )
        .expect("");
        let right = RangeCausalBookmark::new(
            15,
            vec![fixed_entry(1, 5, 2, 140), fixed_entry(3, 9, 1, 33)],
        )
        .expect("");
        let merged = merge_bookmarks(&left, &right).expect("");
        assert_eq!(merged.catalog_version, 15);
        assert_eq!(
            merged.entries,
            vec![
                fixed_entry(1, 5, 2, 140),
                fixed_entry(2, 7, 4, 80),
                fixed_entry(3, 9, 1, 33),
            ]
        );
        let conflicting = RangeCausalBookmark::single(16, fixed_entry(1, 5, 3, 200)).expect("");
        let err = merge_bookmarks(&left, &conflicting)
            .expect_err("conflicting epoch on same range must fail closed");
        assert_eq!(
            err,
            RangeBookmarkError::ConflictingOwnershipEpoch {
                collection_hash: fixed_entry(1, 5, 2, 100).collection_hash,
                range_id: 5,
                left_epoch: 2,
                right_epoch: 3,
            }
        );
        let cap_u64 = u64::try_from(RANGE_BOOKMARK_ENTRIES_MAX).expect("");
        let mut full_entries = Vec::with_capacity(RANGE_BOOKMARK_ENTRIES_MAX);
        for range_id in 1..=cap_u64 {
            full_entries.push(fixed_entry(8, range_id, 1, 1));
        }
        let full = RangeCausalBookmark::new(1, full_entries).expect("");
        let extra = RangeCausalBookmark::single(2, fixed_entry(9, 1, 1, 1)).expect("");
        assert_eq!(
            merge_bookmarks(&full, &extra).expect_err("overflow past 64 entries must fail closed"),
            RangeBookmarkError::TooManyEntries {
                count: RANGE_BOOKMARK_ENTRIES_MAX + 1,
                max: RANGE_BOOKMARK_ENTRIES_MAX,
            }
        );
    }
    #[test]
    fn decode_bookmark_compat_handles_sharded_rbm1_numeric_and_rejects_corrupt_or_oversized() {
        let sharded_token = encode_single_range_bookmark(7, "agent_memories", 3, 2, 55).expect("");
        let expected_sharded = RangeCausalBookmark::single(
            7,
            RangeBookmarkEntry::for_collection("agent_memories", 3, 2, 55),
        )
        .expect("");
        assert_eq!(
            decode_bookmark_compat(&sharded_token).expect(""),
            DecodedBookmark::Sharded(expected_sharded)
        );
        let legacy_token = super::super::bookmark::CausalBookmark::new(4, 0x2a).encode();
        assert_eq!(
            decode_bookmark_compat(&legacy_token).expect(""),
            DecodedBookmark::LegacyLsn(0x2a)
        );
        assert_eq!(
            decode_bookmark_compat("0").expect(""),
            DecodedBookmark::LegacyLsn(0)
        );
        assert_eq!(
            decode_bookmark_compat("9876543210").expect(""),
            DecodedBookmark::LegacyLsn(9_876_543_210)
        );
        assert_eq!(
            decode_bookmark_compat(&u64::MAX.to_string()).expect(""),
            DecodedBookmark::LegacyLsn(u64::MAX)
        );
        assert_eq!(
            decode_bookmark_compat("").expect_err("empty token rejected"),
            RangeBookmarkError::InvalidFormat
        );
        assert_eq!(
            decode_bookmark_compat("18446744073709551616").expect_err("u64 overflow rejected"),
            RangeBookmarkError::InvalidFormat
        );
        assert_eq!(
            decode_bookmark_compat("+42").expect_err("plus-signed numeric rejected"),
            RangeBookmarkError::InvalidPrefix
        );
        assert_eq!(
            decode_bookmark_compat("-1").expect_err("negative numeric rejected"),
            RangeBookmarkError::InvalidPrefix
        );
        assert_eq!(
            decode_bookmark_compat(" 42 ").expect_err("whitespace-padded token rejected"),
            RangeBookmarkError::InvalidPrefix
        );
        assert_eq!(
            decode_bookmark_compat("rbm1.short").expect_err("short rbm1 rejected"),
            RangeBookmarkError::InvalidFormat
        );
        assert_eq!(
            decode_bookmark_compat("rbm1.+0000000000000010000000000000002")
                .expect_err("signed rbm1 hex rejected"),
            RangeBookmarkError::InvalidHex
        );
        assert_eq!(
            decode_bookmark_compat("rbm1.zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz")
                .expect_err("non-hex rbm1 rejected"),
            RangeBookmarkError::InvalidHex
        );
        assert_eq!(
            decode_bookmark_compat("rbm2.0000000000000001.badentry")
                .expect_err("corrupt rbm2 rejected"),
            RangeBookmarkError::InvalidEntryLength {
                actual: 8,
                expected: 64,
            }
        );
        assert_eq!(
            decode_bookmark_compat("rbm3.0000000000000001").expect_err("unknown prefix rejected"),
            RangeBookmarkError::InvalidPrefix
        );
        let oversized = "9".repeat(RANGE_BOOKMARK_TOKEN_MAX_BYTES + 1);
        assert_eq!(
            decode_bookmark_compat(&oversized).expect_err("oversized token rejected"),
            RangeBookmarkError::TokenTooLarge {
                actual: RANGE_BOOKMARK_TOKEN_MAX_BYTES + 1,
                max: RANGE_BOOKMARK_TOKEN_MAX_BYTES,
            }
        );
    }
    #[test]
    fn min_hlc_ts_preserves_legacy_rbm2_decode_round_trips_and_merges_monotonically() {
        // Legacy rbm2 token without HLC suffix decodes cleanly with min_hlc_ts == None.
        let legacy_token = concat!(
            "rbm2.000000000000002a.",
            "0123456789abcdef000000000000000700000000000000030000000000001234"
        );
        let decoded_legacy =
            RangeCausalBookmark::decode_token(legacy_token).expect("legacy rbm2 decodes");
        assert_eq!(decoded_legacy.min_hlc_ts, None);
        assert_eq!(decoded_legacy.encode_token(), legacy_token);

        // Encoding with min_hlc_ts round-trips through both token and binary formats.
        let hlc_a = BookmarkHlc::new(1_700_000_000_000, 7);
        let hlc_b = BookmarkHlc::new(1_700_000_000_000, 19);
        let hlc_c = BookmarkHlc::new(1_700_000_000_500, 0);
        let with_hlc = RangeCausalBookmark::single(10, fixed_entry(1, 5, 2, 100))
            .expect("valid bookmark")
            .with_min_hlc_ts(hlc_a);
        let token = with_hlc.encode_token();
        assert!(token.ends_with(".h0000018bcfe5680000000007"));
        assert_eq!(
            RangeCausalBookmark::decode_token(&token).expect("hlc token decodes"),
            with_hlc
        );
        assert_eq!(
            decode_bookmark_compat(&token).expect("compat decode handles hlc token"),
            DecodedBookmark::Sharded(with_hlc.clone())
        );

        let bin = with_hlc.encode_binary();
        assert_eq!(bin[4], RANGE_BOOKMARK_BINARY_VERSION_HLC);
        assert_eq!(bin.len(), 15 + 32 + BookmarkHlc::BYTE_LEN);
        assert_eq!(
            RangeCausalBookmark::decode_binary(&bin).expect("v2 binary decodes"),
            with_hlc
        );
        assert_eq!(
            RangeCausalBookmark::decode_binary(&bin[..bin.len() - 1])
                .expect_err("truncated v2 hlc fails closed"),
            RangeBookmarkError::TruncatedBinary
        );

        // Malformed HLC suffix fails closed.
        let bad_prefix = format!("{legacy_token}.x0000018bcfe5680000000007");
        assert_eq!(
            RangeCausalBookmark::decode_token(&bad_prefix).expect_err("unknown ext prefix"),
            RangeBookmarkError::InvalidFormat
        );
        let bad_len = format!("{legacy_token}.h1234");
        assert_eq!(
            RangeCausalBookmark::decode_token(&bad_len).expect_err("short hlc suffix"),
            RangeBookmarkError::InvalidFormat
        );
        let bad_hex = format!("{legacy_token}.hzzzzzzzzzzzzzzzzzzzzzzzz");
        assert_eq!(
            RangeCausalBookmark::decode_token(&bad_hex).expect_err("invalid hlc hex"),
            RangeBookmarkError::InvalidHex
        );

        // merge() / merge_frontier() / merge_bookmarks() all take monotonic max(min_hlc_ts).
        let mut session = with_hlc;
        let no_hlc = RangeCausalBookmark::single(11, fixed_entry(2, 6, 1, 50)).expect("valid");
        session.merge(&no_hlc).expect("merge with None keeps Some");
        assert_eq!(session.min_hlc_ts(), Some(hlc_a));

        let higher_logical = RangeCausalBookmark::single(12, fixed_entry(1, 5, 2, 120))
            .expect("valid")
            .with_min_hlc_ts(hlc_b);
        session
            .merge(&higher_logical)
            .expect("merge advances logical");
        assert_eq!(session.min_hlc_ts(), Some(hlc_b));

        let older = RangeCausalBookmark::single(9, fixed_entry(1, 5, 2, 80))
            .expect("valid")
            .with_min_hlc_ts(hlc_a);
        session.merge(&older).expect("older hlc does not regress");
        assert_eq!(session.min_hlc_ts(), Some(hlc_b));

        let higher_phys = RangeCausalBookmark::single(15, fixed_entry(3, 9, 1, 10))
            .expect("valid")
            .with_min_hlc_ts(hlc_c);
        let combined = merge_bookmarks(&session, &higher_phys).expect("merge_bookmarks succeeds");
        assert_eq!(combined.min_hlc_ts(), Some(hlc_c));
    }
}
