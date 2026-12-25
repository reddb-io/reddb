//! Main WAL record byte contract.
//!
//! Runtime code owns the semantic meaning of each record. This module owns the
//! persisted record tags, body framing, compression tag, term envelope, and
//! record checksum.
//!
//! Main WAL files are a sequence of frames after the file header. Every frame
//! starts with a stable record type tag, carries a versioned body, and ends with
//! a CRC32 checksum over the persisted bytes that precede the checksum.

use crate::{WAL_FILE_VERSION, WAL_FILE_VERSION_V2};
use std::io::{self, Read};

pub const MAIN_WAL_DEFAULT_COMPRESS_THRESHOLD: usize = 256;
/// What a length or a count read from the log may reserve before the bytes
/// themselves have been read. These are no limits for the log: the writer has
/// none, so whatever it wrote has to be readable (B-904).
const RESERVED_PAYLOAD_BYTES: usize = if cfg!(test) {
    1024 * 1024
} else {
    256 * 1024 * 1024
};
const RESERVED_ITEMS: usize = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MainWalRecordType {
    Begin = 1,
    Commit = 2,
    Rollback = 3,
    PageWrite = 4,
    Checkpoint = 5,
    PageWriteCompressed = 6,
    TxCommitBatch = 7,
    FullPageImage = 8,
    VectorInsert = 9,
    ProbabilisticDelta = 10,
    PageOwnership = 11,
}

impl MainWalRecordType {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Begin),
            2 => Some(Self::Commit),
            3 => Some(Self::Rollback),
            4 => Some(Self::PageWrite),
            5 => Some(Self::Checkpoint),
            6 => Some(Self::PageWriteCompressed),
            7 => Some(Self::TxCommitBatch),
            8 => Some(Self::FullPageImage),
            9 => Some(Self::VectorInsert),
            10 => Some(Self::ProbabilisticDelta),
            11 => Some(Self::PageOwnership),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MainWalCompression {
    None = 0,
    Zstd = 1,
}

impl MainWalCompression {
    fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::None),
            1 => Some(Self::Zstd),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MainWalRecordFrame {
    PageOwnership {
        record: crate::page_ownership_journal::PageOwnershipRecord,
    },
    Begin {
        tx_id: u64,
    },
    Commit {
        tx_id: u64,
    },
    Rollback {
        tx_id: u64,
    },
    PageWrite {
        tx_id: u64,
        page_id: u32,
        data: Vec<u8>,
    },
    TxCommitBatch {
        tx_id: u64,
        actions: Vec<Vec<u8>>,
    },
    FullPageImage {
        tx_id: u64,
        page_id: u32,
        ckpt_epoch: u64,
        data: Vec<u8>,
    },
    VectorInsert {
        collection: String,
        entity_id: u64,
        vector: Vec<f32>,
    },
    ProbabilisticDelta {
        kind: u8,
        operation: u8,
        name: String,
        operands: Vec<Vec<u8>>,
    },
    Checkpoint {
        lsn: u64,
    },
}

/// Borrowed view of a [`MainWalRecordFrame`].
///
/// The append path encodes straight out of the runtime record, so the payload
/// of a `PageWrite`, `FullPageImage` or `TxCommitBatch` never has to be cloned
/// into an owned frame first. The encoder works exclusively on this view — the
/// owned frame encodes by borrowing itself — so both paths emit the same bytes
/// by construction, not by convention.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MainWalRecordFrameRef<'a> {
    PageOwnership {
        record: crate::page_ownership_journal::PageOwnershipRecord,
    },
    Begin {
        tx_id: u64,
    },
    Commit {
        tx_id: u64,
    },
    Rollback {
        tx_id: u64,
    },
    PageWrite {
        tx_id: u64,
        page_id: u32,
        data: &'a [u8],
    },
    TxCommitBatch {
        tx_id: u64,
        actions: &'a [Vec<u8>],
    },
    FullPageImage {
        tx_id: u64,
        page_id: u32,
        ckpt_epoch: u64,
        data: &'a [u8],
    },
    VectorInsert {
        collection: &'a str,
        entity_id: u64,
        vector: &'a [f32],
    },
    ProbabilisticDelta {
        kind: u8,
        operation: u8,
        name: &'a str,
        operands: &'a [Vec<u8>],
    },
    Checkpoint {
        lsn: u64,
    },
}

impl<'a> From<&'a MainWalRecordFrame> for MainWalRecordFrameRef<'a> {
    fn from(frame: &'a MainWalRecordFrame) -> Self {
        match frame {
            MainWalRecordFrame::PageOwnership { record } => {
                MainWalRecordFrameRef::PageOwnership { record: *record }
            }
            MainWalRecordFrame::Begin { tx_id } => MainWalRecordFrameRef::Begin { tx_id: *tx_id },
            MainWalRecordFrame::Commit { tx_id } => MainWalRecordFrameRef::Commit { tx_id: *tx_id },
            MainWalRecordFrame::Rollback { tx_id } => {
                MainWalRecordFrameRef::Rollback { tx_id: *tx_id }
            }
            MainWalRecordFrame::PageWrite {
                tx_id,
                page_id,
                data,
            } => MainWalRecordFrameRef::PageWrite {
                tx_id: *tx_id,
                page_id: *page_id,
                data,
            },
            MainWalRecordFrame::TxCommitBatch { tx_id, actions } => {
                MainWalRecordFrameRef::TxCommitBatch {
                    tx_id: *tx_id,
                    actions,
                }
            }
            MainWalRecordFrame::FullPageImage {
                tx_id,
                page_id,
                ckpt_epoch,
                data,
            } => MainWalRecordFrameRef::FullPageImage {
                tx_id: *tx_id,
                page_id: *page_id,
                ckpt_epoch: *ckpt_epoch,
                data,
            },
            MainWalRecordFrame::VectorInsert {
                collection,
                entity_id,
                vector,
            } => MainWalRecordFrameRef::VectorInsert {
                collection,
                entity_id: *entity_id,
                vector,
            },
            MainWalRecordFrame::ProbabilisticDelta {
                kind,
                operation,
                name,
                operands,
            } => MainWalRecordFrameRef::ProbabilisticDelta {
                kind: *kind,
                operation: *operation,
                name,
                operands,
            },
            MainWalRecordFrame::Checkpoint { lsn } => {
                MainWalRecordFrameRef::Checkpoint { lsn: *lsn }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MainWalRecordAuthority {
    pub term: u64,
    pub ownership_epoch: Option<u64>,
}

pub fn encode_main_wal_record_frame(frame: &MainWalRecordFrame, term: u64) -> io::Result<Vec<u8>> {
    encode_main_wal_record_frame_with_authority(
        frame,
        MainWalRecordAuthority {
            term,
            ownership_epoch: None,
        },
    )
}

/// Immutable encoded WAL action payload paired with its precomputed
/// `crc32fast::Hasher` state over `[action_len: u32 || action_bytes]`, ready
/// for O(1) `Hasher::combine` framing into a WAL staging buffer under lock
/// (`M-15` Slice 2).
#[derive(Clone)]
pub struct PreframedCommitAction {
    bytes: Vec<u8>,
    crc_with_len: crc32fast::Hasher,
}

impl PreframedCommitAction {
    /// Validate length and compute the immutable `[len: u32 || bytes]` CRC32
    /// state off-lock so the staging mutex never hashes bulk payload bytes.
    pub fn new(bytes: Vec<u8>) -> io::Result<Self> {
        let len = u32::try_from(bytes.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "main wal action length"))?;
        let mut crc_with_len = crc32fast::Hasher::new();
        crc_with_len.update(&len.to_le_bytes());
        crc_with_len.update(&bytes);
        Ok(Self {
            bytes,
            crc_with_len,
        })
    }

    #[inline]
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[inline]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

/// Encode a `TxCommitBatch` WAL frame directly into `out` from a pre-hashed
/// primary action and optional tiny trailing actions (`M-15` Slice 2).
///
/// Produces byte-for-byte identical output to
/// [`encode_main_wal_record_frame_into`] while avoiding both an intermediate
/// frame allocation and hashing `primary.bytes()` under the staging mutex via
/// O(1) [`crc32fast::Hasher::combine`]. Returns the byte offset of
/// `primary.bytes()[0]` relative to the start of the appended frame.
pub fn encode_preframed_tx_commit_batch_into(
    tx_id: u64,
    primary: &PreframedCommitAction,
    extra_actions: &[Vec<u8>],
    term: u64,
    out: &mut Vec<u8>,
) -> io::Result<usize> {
    let action_count = 1usize
        .checked_add(extra_actions.len())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "main wal action count"))?;
    let extra_bytes: usize = extra_actions
        .iter()
        .try_fold(0usize, |acc, a| acc.checked_add(4)?.checked_add(a.len()))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "main wal action length"))?;
    // 17 (type+term+ownership_epoch) + 8 (tx_id) + 4 (count) + 4 (primary len) + primary + extra + 4 (crc)
    let total_len = 37usize
        .checked_add(primary.bytes.len())
        .and_then(|n| n.checked_add(extra_bytes))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "main wal frame overflow"))?;
    out.reserve(total_len);
    let start = out.len();
    let authority = MainWalRecordAuthority {
        term,
        ownership_epoch: None,
    };
    write_type_and_authority(out, MainWalRecordType::TxCommitBatch, authority);
    out.extend_from_slice(&tx_id.to_le_bytes());
    write_u32_len(out, action_count, "main wal action count")?;
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&out[start..]);
    write_u32_len(out, primary.bytes.len(), "main wal action length")?;
    let primary_offset = out.len() - start;
    out.extend_from_slice(&primary.bytes);
    hasher.combine(&primary.crc_with_len);
    for action in extra_actions {
        let len_u32 = u32::try_from(action.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "main wal action length"))?;
        let len_le = len_u32.to_le_bytes();
        out.extend_from_slice(&len_le);
        out.extend_from_slice(action);
        hasher.update(&len_le);
        hasher.update(action);
    }
    out.extend_from_slice(&hasher.finalize().to_le_bytes());
    Ok(primary_offset)
}

/// Encode the ordinary commit frame and visit each action's offset in it.
/// Framing widths and the trailing checksum stay owned by this module.
pub fn encode_main_wal_commit_batch_with_visitor(
    tx_id: u64,
    actions: &[Vec<u8>],
    term: u64,
    visit: impl FnMut(u64, &[u8]) -> io::Result<()>,
) -> io::Result<Vec<u8>> {
    let payload_est: usize = actions.iter().map(|a| a.len() + 4).sum();
    let mut bytes = Vec::with_capacity(payload_est + 64);
    encode_main_wal_record_frame_into(
        MainWalRecordFrameRef::TxCommitBatch { tx_id, actions },
        term,
        &mut bytes,
    )?;
    visit_main_wal_commit_batch_actions(bytes.len(), actions, visit)?;
    Ok(bytes)
}

/// Visit each action's offset in an ordinary commit frame of `frame_len`
/// bytes that carries `actions`: the frame ends with one length-prefixed
/// entry per action and its checksum. A reader that decoded the frame gets
/// the offsets the encoder reported when it wrote it.
pub fn visit_main_wal_commit_batch_actions(
    frame_len: usize,
    actions: &[Vec<u8>],
    mut visit: impl FnMut(u64, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let width = std::mem::size_of::<u32>();
    let suffix = actions.iter().try_fold(width, |size, action| {
        size.checked_add(width)
            .and_then(|size| size.checked_add(action.len()))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "WAL action offsets overflow")
            })
    })?;
    let mut offset = frame_len.checked_sub(suffix).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "WAL action offsets exceed frame",
        )
    })?;
    for action in actions {
        offset += width;
        visit(offset as u64, action)?;
        offset += action.len();
    }
    Ok(())
}

pub fn encode_main_wal_record_frame_with_authority(
    frame: &MainWalRecordFrame,
    authority: MainWalRecordAuthority,
) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    encode_main_wal_record_frame_with_authority_into(frame, authority, &mut out)?;
    Ok(out)
}

/// Encode a frame into `out`. Accepts an owned `&MainWalRecordFrame` or a
/// borrowed [`MainWalRecordFrameRef`] — the append path passes the latter, so
/// the payload is written straight from the caller's buffers with no copy.
pub fn encode_main_wal_record_frame_into<'a>(
    frame: impl Into<MainWalRecordFrameRef<'a>>,
    term: u64,
    out: &mut Vec<u8>,
) -> io::Result<()> {
    encode_main_wal_record_frame_with_authority_into(
        frame,
        MainWalRecordAuthority {
            term,
            ownership_epoch: None,
        },
        out,
    )
}

/// The single encoder. Every other encode entry point funnels here, so the
/// owned and borrowed paths cannot drift in the bytes they persist.
pub fn encode_main_wal_record_frame_with_authority_into<'a>(
    frame: impl Into<MainWalRecordFrameRef<'a>>,
    authority: MainWalRecordAuthority,
    out: &mut Vec<u8>,
) -> io::Result<()> {
    let start = out.len();
    match frame.into() {
        MainWalRecordFrameRef::PageOwnership { record } => {
            let payload = crate::page_ownership_journal::encode(record)?;
            write_type_and_authority(out, MainWalRecordType::PageOwnership, authority);
            out.extend_from_slice(&payload);
        }
        MainWalRecordFrameRef::Begin { tx_id } => {
            write_type_and_authority(out, MainWalRecordType::Begin, authority);
            out.extend_from_slice(&tx_id.to_le_bytes());
        }
        MainWalRecordFrameRef::Commit { tx_id } => {
            write_type_and_authority(out, MainWalRecordType::Commit, authority);
            out.extend_from_slice(&tx_id.to_le_bytes());
        }
        MainWalRecordFrameRef::Rollback { tx_id } => {
            write_type_and_authority(out, MainWalRecordType::Rollback, authority);
            out.extend_from_slice(&tx_id.to_le_bytes());
        }
        MainWalRecordFrameRef::PageWrite {
            tx_id,
            page_id,
            data,
        } => {
            if data.len() >= MAIN_WAL_DEFAULT_COMPRESS_THRESHOLD {
                if let Ok(compressed) = zstd::bulk::compress(data, 3) {
                    if compressed.len() < data.len() {
                        write_type_and_authority(
                            out,
                            MainWalRecordType::PageWriteCompressed,
                            authority,
                        );
                        out.extend_from_slice(&tx_id.to_le_bytes());
                        out.extend_from_slice(&page_id.to_le_bytes());
                        out.push(MainWalCompression::Zstd as u8);
                        write_u32_len(out, data.len(), "main wal original page length")?;
                        write_u32_len(out, compressed.len(), "main wal compressed page length")?;
                        out.extend_from_slice(&compressed);
                        append_crc(out, start);
                        return Ok(());
                    }
                }
            }

            write_type_and_authority(out, MainWalRecordType::PageWrite, authority);
            out.extend_from_slice(&tx_id.to_le_bytes());
            out.extend_from_slice(&page_id.to_le_bytes());
            write_u32_len(out, data.len(), "main wal page length")?;
            out.extend_from_slice(data);
        }
        MainWalRecordFrameRef::TxCommitBatch { tx_id, actions } => {
            write_type_and_authority(out, MainWalRecordType::TxCommitBatch, authority);
            out.extend_from_slice(&tx_id.to_le_bytes());
            write_u32_len(out, actions.len(), "main wal action count")?;
            for action in actions {
                write_u32_len(out, action.len(), "main wal action length")?;
                out.extend_from_slice(action);
            }
        }
        MainWalRecordFrameRef::FullPageImage {
            tx_id,
            page_id,
            ckpt_epoch,
            data,
        } => {
            write_type_and_authority(out, MainWalRecordType::FullPageImage, authority);
            out.extend_from_slice(&tx_id.to_le_bytes());
            out.extend_from_slice(&page_id.to_le_bytes());
            out.extend_from_slice(&ckpt_epoch.to_le_bytes());
            write_u32_len(out, data.len(), "main wal full-page image length")?;
            out.extend_from_slice(data);
        }
        MainWalRecordFrameRef::VectorInsert {
            collection,
            entity_id,
            vector,
        } => {
            write_type_and_authority(out, MainWalRecordType::VectorInsert, authority);
            write_u32_len(out, collection.len(), "main wal collection name length")?;
            out.extend_from_slice(collection.as_bytes());
            out.extend_from_slice(&entity_id.to_le_bytes());
            write_u32_len(out, vector.len(), "main wal vector length")?;
            for value in vector {
                out.extend_from_slice(&value.to_le_bytes());
            }
        }
        MainWalRecordFrameRef::ProbabilisticDelta {
            kind,
            operation,
            name,
            operands,
        } => {
            write_type_and_authority(out, MainWalRecordType::ProbabilisticDelta, authority);
            out.push(kind);
            out.push(operation);
            write_u32_len(out, name.len(), "main wal probabilistic name length")?;
            out.extend_from_slice(name.as_bytes());
            write_u32_len(out, operands.len(), "main wal probabilistic operand count")?;
            for operand in operands {
                write_u32_len(out, operand.len(), "main wal probabilistic operand length")?;
                out.extend_from_slice(operand);
            }
        }
        MainWalRecordFrameRef::Checkpoint { lsn } => {
            write_type_and_authority(out, MainWalRecordType::Checkpoint, authority);
            out.extend_from_slice(&lsn.to_le_bytes());
        }
    }

    append_crc(out, start);
    Ok(())
}

pub fn decode_main_wal_record_frame<R: Read>(
    reader: &mut R,
    format_version: u8,
    default_term: u64,
) -> io::Result<Option<(u64, MainWalRecordFrame)>> {
    Ok(decode_main_wal_record_frame_with_authority(
        reader,
        format_version,
        MainWalRecordAuthority {
            term: default_term,
            ownership_epoch: None,
        },
    )?
    .map(|(authority, frame)| (authority.term, frame)))
}

pub fn decode_main_wal_record_frame_with_authority<R: Read>(
    reader: &mut R,
    format_version: u8,
    default_authority: MainWalRecordAuthority,
) -> io::Result<Option<(MainWalRecordAuthority, MainWalRecordFrame)>> {
    // Hash the encoded bytes as the parser consumes them. Large records
    // already own their decoded payloads and do not need a second copy.
    let mut checksum = crc32fast::Hasher::new();
    let mut type_buf = [0u8; 1];
    match reader.read_exact(&mut type_buf) {
        Ok(()) => checksum.update(&type_buf),
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }

    // In V4 preallocated WAL files, unused pre-zeroed tail space starts with
    // `0x00` (which is never a valid MainWalRecordType discriminant).
    if format_version == crate::wal_header::WAL_FILE_VERSION_V4 && type_buf[0] == 0 {
        return Ok(None);
    }

    let record_type = MainWalRecordType::from_u8(type_buf[0])
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Invalid record type"))?;

    let authority = match format_version {
        WAL_FILE_VERSION | crate::wal_header::WAL_FILE_VERSION_V4 => {
            let term = read_u64_tracked(reader, &mut checksum)?;
            let ownership_epoch = read_u64_tracked(reader, &mut checksum)?;
            MainWalRecordAuthority {
                term,
                ownership_epoch: if ownership_epoch == 0 {
                    None
                } else {
                    Some(ownership_epoch)
                },
            }
        }
        WAL_FILE_VERSION_V2 => default_authority,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unsupported WAL version: {format_version}"),
            ));
        }
    };

    let frame = match record_type {
        MainWalRecordType::PageOwnership => {
            if format_version != WAL_FILE_VERSION
                && format_version != crate::wal_header::WAL_FILE_VERSION_V4
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "page ownership record in old WAL",
                ));
            }
            let payload = read_array_tracked::<_, { crate::page_ownership_journal::RECORD_SIZE }>(
                reader,
                &mut checksum,
            )?;
            MainWalRecordFrame::PageOwnership {
                record: crate::page_ownership_journal::decode(&payload)?,
            }
        }
        MainWalRecordType::Begin => MainWalRecordFrame::Begin {
            tx_id: read_u64_tracked(reader, &mut checksum)?,
        },
        MainWalRecordType::Commit => MainWalRecordFrame::Commit {
            tx_id: read_u64_tracked(reader, &mut checksum)?,
        },
        MainWalRecordType::Rollback => MainWalRecordFrame::Rollback {
            tx_id: read_u64_tracked(reader, &mut checksum)?,
        },
        MainWalRecordType::PageWrite => {
            let tx_id = read_u64_tracked(reader, &mut checksum)?;
            let page_id = read_u32_tracked(reader, &mut checksum)?;
            let data = read_bytes_tracked(reader, &mut checksum)?;
            MainWalRecordFrame::PageWrite {
                tx_id,
                page_id,
                data,
            }
        }
        MainWalRecordType::PageWriteCompressed => {
            let tx_id = read_u64_tracked(reader, &mut checksum)?;
            let page_id = read_u32_tracked(reader, &mut checksum)?;
            let compression = read_compression_tracked(reader, &mut checksum)?;
            let original_len = read_u32_tracked(reader, &mut checksum)? as usize;
            if original_len > RESERVED_PAYLOAD_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("implausible main WAL original page length: {original_len}"),
                ));
            }
            let compressed = read_bytes_tracked(reader, &mut checksum)?;
            let data = match compression {
                MainWalCompression::Zstd => {
                    let mut out = vec![0u8; original_len];
                    zstd::bulk::decompress_to_buffer(&compressed, &mut out).map_err(|err| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("WAL zstd decompress failed: {err}"),
                        )
                    })?;
                    out
                }
                MainWalCompression::None => compressed,
            };
            MainWalRecordFrame::PageWrite {
                tx_id,
                page_id,
                data,
            }
        }
        MainWalRecordType::TxCommitBatch => {
            let tx_id = read_u64_tracked(reader, &mut checksum)?;
            let count = read_u32_tracked(reader, &mut checksum)? as usize;
            let mut actions = Vec::with_capacity(count.min(RESERVED_ITEMS));
            for _ in 0..count {
                actions.push(read_bytes_tracked(reader, &mut checksum)?);
            }
            MainWalRecordFrame::TxCommitBatch { tx_id, actions }
        }
        MainWalRecordType::FullPageImage => {
            let tx_id = read_u64_tracked(reader, &mut checksum)?;
            let page_id = read_u32_tracked(reader, &mut checksum)?;
            let ckpt_epoch = read_u64_tracked(reader, &mut checksum)?;
            let data = read_bytes_tracked(reader, &mut checksum)?;
            MainWalRecordFrame::FullPageImage {
                tx_id,
                page_id,
                ckpt_epoch,
                data,
            }
        }
        MainWalRecordType::VectorInsert => {
            let collection = String::from_utf8(read_bytes_tracked(reader, &mut checksum)?)
                .map_err(|err| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid collection utf8: {err}"),
                    )
                })?;
            let entity_id = read_u64_tracked(reader, &mut checksum)?;
            let count = read_u32_tracked(reader, &mut checksum)? as usize;
            let mut vector = Vec::with_capacity(count.min(RESERVED_ITEMS));
            let mut buffer = [0u8; 1024];
            while vector.len() < count {
                let values = (count - vector.len()).min(buffer.len() / size_of::<f32>());
                let chunk = &mut buffer[..values * size_of::<f32>()];
                reader.read_exact(chunk)?;
                checksum.update(chunk);
                vector.extend(chunk.chunks_exact(size_of::<f32>()).map(|bytes| {
                    f32::from_le_bytes(bytes.try_into().expect("chunks match the WAL float width"))
                }));
            }
            MainWalRecordFrame::VectorInsert {
                collection,
                entity_id,
                vector,
            }
        }
        MainWalRecordType::ProbabilisticDelta => {
            let kind = read_u8_tracked(reader, &mut checksum)?;
            let operation = read_u8_tracked(reader, &mut checksum)?;
            let name =
                String::from_utf8(read_bytes_tracked(reader, &mut checksum)?).map_err(|err| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid probabilistic name utf8: {err}"),
                    )
                })?;
            let count = read_u32_tracked(reader, &mut checksum)? as usize;
            let mut operands = Vec::with_capacity(count.min(RESERVED_ITEMS));
            for _ in 0..count {
                operands.push(read_bytes_tracked(reader, &mut checksum)?);
            }
            MainWalRecordFrame::ProbabilisticDelta {
                kind,
                operation,
                name,
                operands,
            }
        }
        MainWalRecordType::Checkpoint => MainWalRecordFrame::Checkpoint {
            lsn: read_u64_tracked(reader, &mut checksum)?,
        },
    };

    let stored_crc = read_u32_untracked(reader)?;
    if checksum.finalize() != stored_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "WAL record checksum mismatch",
        ));
    }

    Ok(Some((authority, frame)))
}

fn write_type_and_authority(
    out: &mut Vec<u8>,
    record_type: MainWalRecordType,
    authority: MainWalRecordAuthority,
) {
    out.push(record_type as u8);
    out.extend_from_slice(&authority.term.to_le_bytes());
    out.extend_from_slice(&authority.ownership_epoch.unwrap_or(0).to_le_bytes());
}

fn write_u32_len(out: &mut Vec<u8>, len: usize, label: &'static str) -> io::Result<()> {
    let len = u32::try_from(len).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, label))?;
    out.extend_from_slice(&len.to_le_bytes());
    Ok(())
}

fn append_crc(out: &mut Vec<u8>, start: usize) {
    let checksum = crc32(&out[start..]);
    out.extend_from_slice(&checksum.to_le_bytes());
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

fn read_compression_tracked<R: Read>(
    reader: &mut R,
    checksum: &mut crc32fast::Hasher,
) -> io::Result<MainWalCompression> {
    let value = read_array_tracked::<_, 1>(reader, checksum)?[0];
    MainWalCompression::from_u8(value).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unknown WAL compression algorithm: {value}"),
        )
    })
}

fn read_bytes_tracked<R: Read>(
    reader: &mut R,
    checksum: &mut crc32fast::Hasher,
) -> io::Result<Vec<u8>> {
    let len = read_u32_tracked(reader, checksum)? as usize;
    let bytes = if len > RESERVED_PAYLOAD_BYTES {
        read_large_payload(reader, len)?
    } else {
        let mut bytes = vec![0u8; len];
        reader.read_exact(&mut bytes)?;
        bytes
    };
    checksum.update(&bytes);
    Ok(bytes)
}

/// `len` can be right, or the bytes of a damaged log read as a length. So the
/// memory grows with the bytes that are really there. If the log ends before
/// `len`, this is a write that a crash cut off only if it begins as an entry
/// does. Otherwise the log is damaged, and nothing behind it may be dropped.
fn read_large_payload<R: Read>(reader: &mut R, len: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.by_ref().take(len as u64).read_to_end(&mut bytes)?;
    if bytes.len() == len {
        return Ok(bytes);
    }
    if crate::store_wal::begins_as_store_wal_action(&bytes) {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "the log ends in an entry of {len} bytes after {} bytes",
                bytes.len()
            ),
        ));
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "the log is damaged: it gives an entry of {len} bytes, but only {} bytes follow and \
             they are no entry",
            bytes.len()
        ),
    ))
}

fn read_u64_tracked<R: Read>(reader: &mut R, checksum: &mut crc32fast::Hasher) -> io::Result<u64> {
    Ok(u64::from_le_bytes(read_array_tracked(reader, checksum)?))
}

fn read_u32_tracked<R: Read>(reader: &mut R, checksum: &mut crc32fast::Hasher) -> io::Result<u32> {
    Ok(u32::from_le_bytes(read_array_tracked(reader, checksum)?))
}

fn read_u8_tracked<R: Read>(reader: &mut R, checksum: &mut crc32fast::Hasher) -> io::Result<u8> {
    Ok(read_array_tracked::<_, 1>(reader, checksum)?[0])
}

fn read_array_tracked<R: Read, const N: usize>(
    reader: &mut R,
    checksum: &mut crc32fast::Hasher,
) -> io::Result<[u8; N]> {
    let mut bytes = [0u8; N];
    reader.read_exact(&mut bytes)?;
    checksum.update(&bytes);
    Ok(bytes)
}

fn read_u32_untracked<R: Read>(reader: &mut R) -> io::Result<u32> {
    let mut bytes = [0u8; 4];
    reader.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn main_wal_record_types_are_stable() {
        assert_eq!(
            MainWalRecordType::from_u8(1),
            Some(MainWalRecordType::Begin)
        );
        assert_eq!(
            MainWalRecordType::from_u8(9),
            Some(MainWalRecordType::VectorInsert)
        );
        assert_eq!(
            MainWalRecordType::from_u8(10),
            Some(MainWalRecordType::ProbabilisticDelta)
        );
        assert_eq!(
            MainWalRecordType::from_u8(11),
            Some(MainWalRecordType::PageOwnership)
        );
        assert_eq!(MainWalRecordType::from_u8(12), None);
    }

    #[test]
    fn main_wal_records_round_trip_current_format() {
        let frames = vec![
            MainWalRecordFrame::PageOwnership {
                record: crate::page_ownership_journal::PageOwnershipRecord::Reserve {
                    epoch: 9,
                    page_id: 67,
                },
            },
            MainWalRecordFrame::Begin { tx_id: 1 },
            MainWalRecordFrame::Commit { tx_id: 2 },
            MainWalRecordFrame::Rollback { tx_id: 3 },
            MainWalRecordFrame::Checkpoint { lsn: 4 },
            MainWalRecordFrame::PageWrite {
                tx_id: 5,
                page_id: 6,
                data: vec![1, 2, 3],
            },
            MainWalRecordFrame::TxCommitBatch {
                tx_id: 7,
                actions: vec![b"insert".to_vec(), b"update".to_vec()],
            },
            MainWalRecordFrame::FullPageImage {
                tx_id: 8,
                page_id: 9,
                ckpt_epoch: 10,
                data: vec![0xAA; 128],
            },
            MainWalRecordFrame::VectorInsert {
                collection: "vectors".into(),
                entity_id: 11,
                vector: vec![1.0, -0.5, 0.25],
            },
            MainWalRecordFrame::ProbabilisticDelta {
                kind: 1,
                operation: 1,
                name: "visitors".into(),
                operands: vec![b"alice".to_vec()],
            },
        ];

        for frame in frames {
            let encoded = encode_main_wal_record_frame(&frame, 42).unwrap();
            let mut cursor = Cursor::new(encoded);
            let (term, decoded) = decode_main_wal_record_frame(&mut cursor, WAL_FILE_VERSION, 0)
                .unwrap()
                .unwrap();
            assert_eq!(term, 42);
            assert_eq!(decoded, frame);
        }
    }

    /// A file that ends inside an ownership record reads as a WAL tail, like
    /// any other frame: whether recovery may continue from it is decided by
    /// the store, which knows that no page is written before its ownership
    /// record is durable.
    #[test]
    fn incomplete_page_ownership_wal_record_reads_as_a_wal_tail() {
        let frame = MainWalRecordFrame::PageOwnership {
            record: crate::page_ownership_journal::PageOwnershipRecord::Reserve {
                epoch: 9,
                page_id: 67,
            },
        };
        let mut bytes = Vec::new();
        encode_main_wal_record_frame_into(&frame, 1, &mut bytes).expect("encode");
        for end in 1..bytes.len() {
            let error =
                decode_main_wal_record_frame(&mut Cursor::new(&bytes[..end]), WAL_FILE_VERSION, 0)
                    .expect_err("a partial ownership record is not a record");
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof, "prefix {end}");
        }
    }

    #[test]
    fn main_wal_record_round_trip_current_format_authority_epoch() {
        let frame = MainWalRecordFrame::Begin { tx_id: 42 };
        let authority = MainWalRecordAuthority {
            term: 7,
            ownership_epoch: Some(11),
        };
        let encoded = encode_main_wal_record_frame_with_authority(&frame, authority).unwrap();

        let mut cursor = Cursor::new(encoded);
        let (decoded_authority, decoded) = decode_main_wal_record_frame_with_authority(
            &mut cursor,
            WAL_FILE_VERSION,
            MainWalRecordAuthority {
                term: 1,
                ownership_epoch: None,
            },
        )
        .unwrap()
        .unwrap();

        assert_eq!(decoded_authority, authority);
        assert_eq!(decoded, frame);
    }

    #[test]
    fn main_wal_record_accepts_legacy_v2_without_term() {
        let mut encoded = Vec::new();
        encoded.push(MainWalRecordType::Begin as u8);
        encoded.extend_from_slice(&42u64.to_le_bytes());
        let checksum = crc32(&encoded);
        encoded.extend_from_slice(&checksum.to_le_bytes());

        let mut cursor = Cursor::new(encoded);
        let (term, frame) = decode_main_wal_record_frame(&mut cursor, WAL_FILE_VERSION_V2, 99)
            .unwrap()
            .unwrap();
        assert_eq!(term, 99);
        assert_eq!(frame, MainWalRecordFrame::Begin { tx_id: 42 });
    }

    #[test]
    fn main_wal_record_detects_checksum_mismatch() {
        let frame = MainWalRecordFrame::Begin { tx_id: 42 };
        let mut encoded = encode_main_wal_record_frame(&frame, 1).unwrap();
        let last = encoded.len() - 1;
        encoded[last] ^= 0xFF;

        let mut cursor = Cursor::new(encoded);
        assert_eq!(
            decode_main_wal_record_frame(&mut cursor, WAL_FILE_VERSION, 0)
                .unwrap_err()
                .to_string(),
            "WAL record checksum mismatch"
        );
    }

    #[test]
    fn main_wal_vector_checksums_the_final_partial_chunk() {
        let frame = MainWalRecordFrame::VectorInsert {
            collection: String::from("embeddings"),
            entity_id: 42,
            vector: (0..1025).map(|index| index as f32).collect(),
        };
        let mut encoded = encode_main_wal_record_frame(&frame, 1).expect("encode vector");
        let decoded = decode_main_wal_record_frame(&mut Cursor::new(&encoded), WAL_FILE_VERSION, 0)
            .expect("decode vector");
        assert_eq!(decoded, Some((1, frame)));

        let last_value = encoded.len() - size_of::<u32>() - size_of::<f32>();
        let error = decode_main_wal_record_frame(
            &mut Cursor::new(&encoded[..last_value + 1]),
            WAL_FILE_VERSION,
            0,
        )
        .expect_err("reject partial vector value");
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);

        encoded[last_value] ^= 1;
        let error = decode_main_wal_record_frame(&mut Cursor::new(encoded), WAL_FILE_VERSION, 0)
            .expect_err("reject a modified last value");
        assert_eq!(error.to_string(), "WAL record checksum mismatch");
    }

    #[test]
    fn main_wal_record_rejects_implausible_payload_before_allocating() {
        let mut encoded = Vec::new();
        write_type_and_authority(
            &mut encoded,
            MainWalRecordType::PageWrite,
            MainWalRecordAuthority {
                term: 1,
                ownership_epoch: None,
            },
        );
        encoded.extend_from_slice(&7u64.to_le_bytes());
        encoded.extend_from_slice(&3u32.to_le_bytes());
        encoded.extend_from_slice(&u32::MAX.to_le_bytes());

        let mut cursor = Cursor::new(encoded);
        assert_eq!(
            decode_main_wal_record_frame(&mut cursor, WAL_FILE_VERSION, 1)
                .unwrap_err()
                .to_string(),
            "the log is damaged: it gives an entry of 4294967295 bytes, but only 0 bytes follow and \
             they are no entry"
        );
    }

    #[test]
    fn main_wal_record_reads_a_commit_of_any_size() {
        let round_trip = |actions: Vec<Vec<u8>>| {
            let mut encoded = Vec::new();
            encode_main_wal_record_frame_into(
                MainWalRecordFrameRef::TxCommitBatch {
                    tx_id: 7,
                    actions: &actions,
                },
                1,
                &mut encoded,
            )
            .unwrap();
            let read =
                decode_main_wal_record_frame(&mut Cursor::new(&encoded), WAL_FILE_VERSION, 1)
                    .unwrap()
                    .unwrap()
                    .1;
            let MainWalRecordFrame::TxCommitBatch { actions: read, .. } = read else {
                panic!("not a commit");
            };
            assert!(read == actions, "the actions differ");
            encoded
        };
        round_trip(vec![vec![1, 1]; RESERVED_ITEMS + 1]);

        // Version, kind and the name of the collection, as in the store's log.
        let mut large = vec![1, 5, 1, 0, 0, 0, b't'];
        large.resize(RESERVED_PAYLOAD_BYTES + 1, 7);
        let mut encoded = round_trip(vec![large]);

        // A crash while it was written.
        let error = |encoded: &[u8]| {
            decode_main_wal_record_frame(&mut Cursor::new(encoded), WAL_FILE_VERSION, 1)
                .unwrap_err()
                .kind()
        };
        encoded.truncate(1024);
        assert_eq!(error(&encoded), io::ErrorKind::UnexpectedEof);
        // Not a write that was cut off: these bytes begin no entry.
        let first = 1 + 8 + 8 + 8 + 4 + 4;
        encoded[first] = 0xEE;
        assert_eq!(error(&encoded), io::ErrorKind::InvalidData);
    }

    #[test]
    fn main_wal_record_reserves_no_memory_for_a_count_without_actions() {
        let mut encoded = Vec::new();
        write_type_and_authority(
            &mut encoded,
            MainWalRecordType::TxCommitBatch,
            MainWalRecordAuthority {
                term: 1,
                ownership_epoch: None,
            },
        );
        encoded.extend_from_slice(&7u64.to_le_bytes());
        encoded.extend_from_slice(&u32::MAX.to_le_bytes());

        let mut cursor = Cursor::new(encoded);
        assert_eq!(
            decode_main_wal_record_frame(&mut cursor, WAL_FILE_VERSION, 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn main_wal_record_compresses_and_decompresses_page_writes() {
        let frame = MainWalRecordFrame::PageWrite {
            tx_id: 7,
            page_id: 3,
            data: vec![0xAB; 1024],
        };
        let encoded = encode_main_wal_record_frame(&frame, 1).unwrap();
        assert_eq!(encoded[0], MainWalRecordType::PageWriteCompressed as u8);

        let mut cursor = Cursor::new(encoded);
        let (_, decoded) = decode_main_wal_record_frame(&mut cursor, WAL_FILE_VERSION, 0)
            .unwrap()
            .unwrap();
        assert_eq!(decoded, frame);
    }

    #[test]
    fn m15_preframed_tx_commit_batch_is_byte_for_byte_identical() {
        let primary_payloads: Vec<Vec<u8>> = vec![
            Vec::new(),
            vec![0x5Au8],
            (0..37u8).collect(),
            (0..32_768usize).map(|i| (i * 31 + 7) as u8).collect(),
        ];
        let extra_sets: Vec<Vec<Vec<u8>>> = vec![
            Vec::new(),
            vec![b"epoch-update".to_vec()],
            vec![b"extra-1".to_vec(), vec![0xCC; 129], b"extra-3".to_vec()],
        ];
        for (case_idx, primary_bytes) in primary_payloads.iter().enumerate() {
            let preframed = PreframedCommitAction::new(primary_bytes.clone()).unwrap();
            for (extra_idx, extras) in extra_sets.iter().enumerate() {
                let tx_id = 1000 + (case_idx as u64) * 10 + extra_idx as u64;
                let term = 7 + extra_idx as u64;
                let mut all_actions = Vec::with_capacity(1 + extras.len());
                all_actions.push(primary_bytes.clone());
                all_actions.extend(extras.iter().cloned());

                // Pre-populate both buffers with an existing prefix to verify staging reuse.
                let prefix = b"prior-wal-wave-bytes";
                let mut standard = prefix.to_vec();
                encode_main_wal_record_frame_into(
                    MainWalRecordFrameRef::TxCommitBatch {
                        tx_id,
                        actions: &all_actions,
                    },
                    term,
                    &mut standard,
                )
                .unwrap();

                let mut fast = prefix.to_vec();
                let primary_offset = encode_preframed_tx_commit_batch_into(
                    tx_id, &preframed, extras, term, &mut fast,
                )
                .unwrap();

                assert_eq!(
                    fast, standard,
                    "byte mismatch for case={case_idx} extras={extra_idx}"
                );
                let frame_slice = &fast[prefix.len()..];
                assert_eq!(
                    &frame_slice[primary_offset..primary_offset + primary_bytes.len()],
                    primary_bytes.as_slice(),
                    "primary_offset does not locate primary action bytes"
                );

                // Round-trip through the real WAL frame decoder.
                let mut cursor = Cursor::new(frame_slice);
                let (decoded_term, decoded) =
                    decode_main_wal_record_frame(&mut cursor, WAL_FILE_VERSION, 0)
                        .unwrap()
                        .unwrap();
                assert_eq!(decoded_term, term);
                assert_eq!(
                    decoded,
                    MainWalRecordFrame::TxCommitBatch {
                        tx_id,
                        actions: all_actions,
                    }
                );
            }
        }
    }
}
