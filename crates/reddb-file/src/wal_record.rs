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
const MAX_MAIN_WAL_PAYLOAD: usize = 256 * 1024 * 1024;
const MAX_MAIN_WAL_ITEMS: usize = 1_000_000;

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
/// into an owned frame first.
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
        use MainWalRecordFrame as F;
        use MainWalRecordFrameRef as R;
        match frame {
            F::PageOwnership { record } => R::PageOwnership { record: *record },
            F::Begin { tx_id } => R::Begin { tx_id: *tx_id },
            F::Commit { tx_id } => R::Commit { tx_id: *tx_id },
            F::Rollback { tx_id } => R::Rollback { tx_id: *tx_id },
            F::PageWrite {
                tx_id,
                page_id,
                data,
            } => R::PageWrite {
                tx_id: *tx_id,
                page_id: *page_id,
                data,
            },
            F::TxCommitBatch { tx_id, actions } => R::TxCommitBatch {
                tx_id: *tx_id,
                actions,
            },
            F::FullPageImage {
                tx_id,
                page_id,
                ckpt_epoch,
                data,
            } => R::FullPageImage {
                tx_id: *tx_id,
                page_id: *page_id,
                ckpt_epoch: *ckpt_epoch,
                data,
            },
            F::VectorInsert {
                collection,
                entity_id,
                vector,
            } => R::VectorInsert {
                collection,
                entity_id: *entity_id,
                vector,
            },
            F::ProbabilisticDelta {
                kind,
                operation,
                name,
                operands,
            } => R::ProbabilisticDelta {
                kind: *kind,
                operation: *operation,
                name,
                operands,
            },
            F::Checkpoint { lsn } => R::Checkpoint { lsn: *lsn },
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
/// entry per action and its checksum.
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
    let mut offset = frame_len
        .checked_sub(suffix)
        .ok_or_else(|| invalid_data("WAL action offsets exceed frame"))?;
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
/// borrowed [`MainWalRecordFrameRef`].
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
            write_blob_vec(
                out,
                actions,
                "main wal action count",
                "main wal action length",
            )?;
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
            write_blob_vec(
                out,
                operands,
                "main wal probabilistic operand count",
                "main wal probabilistic operand length",
            )?;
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
    let mut checksum = crc32fast::Hasher::new();
    let mut type_buf = [0u8; 1];
    match reader.read_exact(&mut type_buf) {
        Ok(()) => checksum.update(&type_buf),
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }

    // In V4 preallocated WAL files, unused pre-zeroed tail space starts with `0x00`.
    if format_version == crate::wal_header::WAL_FILE_VERSION_V4 && type_buf[0] == 0 {
        return Ok(None);
    }

    let record_type = MainWalRecordType::from_u8(type_buf[0])
        .ok_or_else(|| invalid_data("Invalid record type"))?;

    let authority = match format_version {
        WAL_FILE_VERSION | crate::wal_header::WAL_FILE_VERSION_V4 => {
            let term = read_u64_tracked(reader, &mut checksum)?;
            let ownership_epoch = read_u64_tracked(reader, &mut checksum)?;
            MainWalRecordAuthority {
                term,
                ownership_epoch: (ownership_epoch != 0).then_some(ownership_epoch),
            }
        }
        WAL_FILE_VERSION_V2 => default_authority,
        _ => {
            return Err(invalid_data(format!(
                "Unsupported WAL version: {format_version}"
            )))
        }
    };

    let frame = match record_type {
        MainWalRecordType::PageOwnership => {
            if !matches!(
                format_version,
                WAL_FILE_VERSION | crate::wal_header::WAL_FILE_VERSION_V4
            ) {
                return Err(invalid_data("page ownership record in old WAL"));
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
        MainWalRecordType::PageWrite => MainWalRecordFrame::PageWrite {
            tx_id: read_u64_tracked(reader, &mut checksum)?,
            page_id: read_u32_tracked(reader, &mut checksum)?,
            data: read_bytes_tracked(reader, &mut checksum)?,
        },
        MainWalRecordType::PageWriteCompressed => {
            let tx_id = read_u64_tracked(reader, &mut checksum)?;
            let page_id = read_u32_tracked(reader, &mut checksum)?;
            let compression = read_compression_tracked(reader, &mut checksum)?;
            let original_len = read_u32_tracked(reader, &mut checksum)? as usize;
            validate_len(original_len, "main WAL original page length")?;
            let compressed = read_bytes_tracked(reader, &mut checksum)?;
            let data = match compression {
                MainWalCompression::Zstd => {
                    let mut out = vec![0u8; original_len];
                    zstd::bulk::decompress_to_buffer(&compressed, &mut out).map_err(|err| {
                        invalid_data(format!("WAL zstd decompress failed: {err}"))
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
        MainWalRecordType::TxCommitBatch => MainWalRecordFrame::TxCommitBatch {
            tx_id: read_u64_tracked(reader, &mut checksum)?,
            actions: read_blob_vec_tracked(reader, &mut checksum, "main WAL action count")?,
        },
        MainWalRecordType::FullPageImage => MainWalRecordFrame::FullPageImage {
            tx_id: read_u64_tracked(reader, &mut checksum)?,
            page_id: read_u32_tracked(reader, &mut checksum)?,
            ckpt_epoch: read_u64_tracked(reader, &mut checksum)?,
            data: read_bytes_tracked(reader, &mut checksum)?,
        },
        MainWalRecordType::VectorInsert => {
            let collection = read_utf8_tracked(reader, &mut checksum, "invalid collection utf8")?;
            let entity_id = read_u64_tracked(reader, &mut checksum)?;
            let count = read_u32_tracked(reader, &mut checksum)? as usize;
            validate_count(count, "main WAL vector length")?;
            let mut vector = Vec::with_capacity(count);
            let mut buffer = [0u8; 1024];
            while vector.len() < count {
                let values = (count - vector.len()).min(buffer.len() / size_of::<f32>());
                let chunk = &mut buffer[..values * size_of::<f32>()];
                reader.read_exact(chunk)?;
                checksum.update(chunk);
                vector.extend(chunk.chunks_exact(size_of::<f32>()).map(|b| {
                    f32::from_le_bytes(b.try_into().expect("chunks match the WAL float width"))
                }));
            }
            MainWalRecordFrame::VectorInsert {
                collection,
                entity_id,
                vector,
            }
        }
        MainWalRecordType::ProbabilisticDelta => MainWalRecordFrame::ProbabilisticDelta {
            kind: read_u8_tracked(reader, &mut checksum)?,
            operation: read_u8_tracked(reader, &mut checksum)?,
            name: read_utf8_tracked(reader, &mut checksum, "invalid probabilistic name utf8")?,
            operands: read_blob_vec_tracked(
                reader,
                &mut checksum,
                "main WAL probabilistic operand count",
            )?,
        },
        MainWalRecordType::Checkpoint => MainWalRecordFrame::Checkpoint {
            lsn: read_u64_tracked(reader, &mut checksum)?,
        },
    };

    if checksum.finalize() != read_u32_untracked(reader)? {
        return Err(invalid_data("WAL record checksum mismatch"));
    }
    Ok(Some((authority, frame)))
}

fn invalid_data(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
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

fn write_blob_vec(
    out: &mut Vec<u8>,
    items: &[Vec<u8>],
    count_label: &'static str,
    item_label: &'static str,
) -> io::Result<()> {
    write_u32_len(out, items.len(), count_label)?;
    for item in items {
        write_u32_len(out, item.len(), item_label)?;
        out.extend_from_slice(item);
    }
    Ok(())
}

fn append_crc(out: &mut Vec<u8>, start: usize) {
    out.extend_from_slice(&crc32fast::hash(&out[start..]).to_le_bytes());
}

fn read_compression_tracked<R: Read>(
    reader: &mut R,
    checksum: &mut crc32fast::Hasher,
) -> io::Result<MainWalCompression> {
    let value = read_u8_tracked(reader, checksum)?;
    MainWalCompression::from_u8(value)
        .ok_or_else(|| invalid_data(format!("Unknown WAL compression algorithm: {value}")))
}

fn read_bytes_tracked<R: Read>(
    reader: &mut R,
    checksum: &mut crc32fast::Hasher,
) -> io::Result<Vec<u8>> {
    let len = read_u32_tracked(reader, checksum)? as usize;
    validate_len(len, "main WAL payload length")?;
    let mut bytes = vec![0u8; len];
    reader.read_exact(&mut bytes)?;
    checksum.update(&bytes);
    Ok(bytes)
}

fn read_utf8_tracked<R: Read>(
    reader: &mut R,
    checksum: &mut crc32fast::Hasher,
    label: &'static str,
) -> io::Result<String> {
    String::from_utf8(read_bytes_tracked(reader, checksum)?)
        .map_err(|err| invalid_data(format!("{label}: {err}")))
}

fn read_blob_vec_tracked<R: Read>(
    reader: &mut R,
    checksum: &mut crc32fast::Hasher,
    label: &'static str,
) -> io::Result<Vec<Vec<u8>>> {
    let count = read_u32_tracked(reader, checksum)? as usize;
    validate_count(count, label)?;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(read_bytes_tracked(reader, checksum)?);
    }
    Ok(out)
}

fn validate_len(len: usize, label: &'static str) -> io::Result<()> {
    if len > MAX_MAIN_WAL_PAYLOAD {
        return Err(invalid_data(format!("implausible {label}: {len}")));
    }
    Ok(())
}

fn validate_count(count: usize, label: &'static str) -> io::Result<()> {
    if count > MAX_MAIN_WAL_ITEMS {
        return Err(invalid_data(format!("implausible {label}: {count}")));
    }
    Ok(())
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

    fn decode_v3(bytes: &[u8]) -> io::Result<Option<(u64, MainWalRecordFrame)>> {
        decode_main_wal_record_frame(&mut Cursor::new(bytes), WAL_FILE_VERSION, 0)
    }

    #[test]
    fn main_wal_record_types_are_stable() {
        for (raw, expected) in [
            (1, Some(MainWalRecordType::Begin)),
            (9, Some(MainWalRecordType::VectorInsert)),
            (10, Some(MainWalRecordType::ProbabilisticDelta)),
            (11, Some(MainWalRecordType::PageOwnership)),
            (12, None),
        ] {
            assert_eq!(MainWalRecordType::from_u8(raw), expected);
        }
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
            assert_eq!(decode_v3(&encoded).unwrap().unwrap(), (42, frame));
        }
    }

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
            let err =
                decode_v3(&bytes[..end]).expect_err("a partial ownership record is not a record");
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "prefix {end}");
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
        let decoded = decode_main_wal_record_frame_with_authority(
            &mut Cursor::new(encoded),
            WAL_FILE_VERSION,
            MainWalRecordAuthority {
                term: 1,
                ownership_epoch: None,
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(decoded, (authority, frame));
    }

    #[test]
    fn main_wal_record_accepts_legacy_v2_without_term() {
        let mut encoded = vec![MainWalRecordType::Begin as u8];
        encoded.extend_from_slice(&42u64.to_le_bytes());
        append_crc(&mut encoded, 0);
        let decoded =
            decode_main_wal_record_frame(&mut Cursor::new(encoded), WAL_FILE_VERSION_V2, 99)
                .unwrap()
                .unwrap();
        assert_eq!(decoded, (99, MainWalRecordFrame::Begin { tx_id: 42 }));
    }

    #[test]
    fn main_wal_record_detects_checksum_mismatch() {
        let mut encoded =
            encode_main_wal_record_frame(&MainWalRecordFrame::Begin { tx_id: 42 }, 1).unwrap();
        *encoded.last_mut().unwrap() ^= 0xFF;
        assert_eq!(
            decode_v3(&encoded).unwrap_err().to_string(),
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
        assert_eq!(
            decode_v3(&encoded).expect("decode vector"),
            Some((1, frame))
        );

        let last_value = encoded.len() - size_of::<u32>() - size_of::<f32>();
        assert_eq!(
            decode_v3(&encoded[..last_value + 1])
                .expect_err("reject partial vector value")
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        encoded[last_value] ^= 1;
        assert_eq!(
            decode_v3(&encoded)
                .expect_err("reject a modified last value")
                .to_string(),
            "WAL record checksum mismatch"
        );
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
        assert_eq!(
            decode_main_wal_record_frame(&mut Cursor::new(encoded), WAL_FILE_VERSION, 1)
                .unwrap_err()
                .to_string(),
            "implausible main WAL payload length: 4294967295"
        );
    }

    #[test]
    fn main_wal_record_rejects_implausible_count_before_allocating() {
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
        assert_eq!(
            decode_main_wal_record_frame(&mut Cursor::new(encoded), WAL_FILE_VERSION, 1)
                .unwrap_err()
                .to_string(),
            "implausible main WAL action count: 4294967295"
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
        assert_eq!(decode_v3(&encoded).unwrap().unwrap().1, frame);
    }
}
