//! UnifiedStore WAL action frame contract.
//!
//! `reddb-server` owns the semantic meaning of each action. This module owns
//! the persisted byte envelope: version byte, action tag, string framing,
//! record framing, and scalar byte order.

use std::io;

pub const STORE_WAL_ACTION_VERSION: u8 = 1;

/// Magic prefix for an atomic multi-action embedded transaction WAL envelope.
///
/// The leading byte (`b'R' = 0x52`) is disjoint from [`STORE_WAL_ACTION_VERSION`]
/// (`0x01`), preserving full backward compatibility with legacy single-action
/// embedded WAL payloads while allowing a multi-statement transaction to occupy
/// a single CRC-chained V3 embedded WAL frame.
pub const STORE_WAL_TX_BATCH_MAGIC: [u8; 8] = *b"RDBETXB1";
pub const STORE_WAL_TX_BATCH_VERSION: u16 = 1;
const STORE_WAL_TX_BATCH_HEADER_BYTES: usize = 8 + 2 + 4;
const STORE_WAL_TX_BATCH_CHECKSUM_BYTES: usize = 4;
const STORE_WAL_TX_BATCH_MIN_BYTES: usize =
    STORE_WAL_TX_BATCH_HEADER_BYTES + STORE_WAL_TX_BATCH_CHECKSUM_BYTES;

/// Returns `true` if `bytes` begins with the atomic multi-action transaction
/// envelope magic (`RDBETXB1`).
#[inline]
pub fn is_store_wal_tx_batch_envelope(bytes: &[u8]) -> bool {
    bytes.len() >= STORE_WAL_TX_BATCH_MAGIC.len()
        && bytes[..STORE_WAL_TX_BATCH_MAGIC.len()] == STORE_WAL_TX_BATCH_MAGIC
}

/// Encode one or more pre-encoded `StoreWalActionFrame` slices into a single
/// checksummed atomic transaction batch envelope (`RDBETXB1`).
///
/// Layout:
/// `[magic: 8][version: u16 LE][action_count: u32 LE]([len: u32 LE][bytes])*[crc32: u32 LE]`
pub fn encode_store_wal_tx_batch_slices(actions: &[&[u8]]) -> io::Result<Vec<u8>> {
    if actions.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "store wal tx batch cannot be empty",
        ));
    }
    let count = u32::try_from(actions.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "store wal tx batch action count exceeds u32",
        )
    })?;
    let mut total_len = STORE_WAL_TX_BATCH_MIN_BYTES;
    for action in actions {
        if action.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "store wal tx batch action cannot be empty",
            ));
        }
        if is_store_wal_tx_batch_envelope(action) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "nested store wal tx batch envelope is forbidden",
            ));
        }
        let _ = u32::try_from(action.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "store wal tx batch action length exceeds u32",
            )
        })?;
        total_len = total_len
            .checked_add(4)
            .and_then(|n| n.checked_add(action.len()))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "store wal tx batch size overflow",
                )
            })?;
    }
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(&STORE_WAL_TX_BATCH_MAGIC);
    out.extend_from_slice(&STORE_WAL_TX_BATCH_VERSION.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    for action in actions {
        out.extend_from_slice(&(action.len() as u32).to_le_bytes());
        out.extend_from_slice(action);
    }
    let checksum = crc32fast::hash(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    debug_assert_eq!(out.len(), total_len);
    Ok(out)
}

/// Length of the one envelope that holds every action of `payloads`.
///
/// `None` when they must stay separate: there is only one, one of them is not a
/// store action, or the envelope would exceed the length field of a WAL frame.
pub(crate) fn merged_store_wal_payloads_len(payloads: &[Vec<u8>]) -> Option<u32> {
    if payloads.len() < 2 {
        return None;
    }
    let mut len = STORE_WAL_TX_BATCH_MIN_BYTES as u64;
    for payload in payloads {
        len += if is_store_wal_tx_batch_envelope(payload) {
            payload.len().checked_sub(STORE_WAL_TX_BATCH_MIN_BYTES)? as u64
        } else if payload.len() >= 2 && payload[0] == STORE_WAL_ACTION_VERSION {
            4 + payload.len() as u64
        } else {
            return None;
        };
    }
    u32::try_from(len).ok()
}

/// Append to `out` one envelope that holds every action of `payloads` in order,
/// and return the hash of what it appended.
///
/// Each envelope is checked and merged in one pass, so sharing a frame hashes
/// the payloads as often as writing them separately.
pub(crate) fn append_merged_store_wal_payloads(
    out: &mut Vec<u8>,
    payloads: &[Vec<u8>],
) -> io::Result<crc32fast::Hasher> {
    let start = out.len();
    out.extend_from_slice(&STORE_WAL_TX_BATCH_MAGIC);
    out.extend_from_slice(&STORE_WAL_TX_BATCH_VERSION.to_le_bytes());
    out.extend_from_slice(&[0; 4]);
    let mut count = 0u32;
    let mut merged = crc32fast::Hasher::new();
    for payload in payloads {
        let actions_start = out.len();
        if !is_store_wal_tx_batch_envelope(payload) {
            out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            out.extend_from_slice(payload);
            merged.update(&out[actions_start..]);
            count += 1;
            continue;
        }
        let envelope = split_store_wal_tx_batch(payload)?;
        out.extend_from_slice(envelope.actions);
        let mut actions = crc32fast::Hasher::new();
        actions.update(&out[actions_start..]);
        let mut whole = crc32fast::Hasher::new();
        whole.update(envelope.header);
        whole.combine(&actions);
        check_store_wal_tx_batch_crc(envelope.stored_crc, whole.finalize())?;
        merged.combine(&actions);
        count += envelope.count;
    }
    let actions_start = start + STORE_WAL_TX_BATCH_HEADER_BYTES;
    out[actions_start - 4..actions_start].copy_from_slice(&count.to_le_bytes());
    let mut hash = crc32fast::Hasher::new();
    hash.update(&out[start..actions_start]);
    hash.combine(&merged);
    let checksum = hash.clone().finalize().to_le_bytes();
    out.extend_from_slice(&checksum);
    hash.update(&checksum);
    Ok(hash)
}

struct StoreWalTxBatchParts<'a> {
    header: &'a [u8],
    count: u32,
    /// `([len: u32 LE][bytes])*`
    actions: &'a [u8],
    stored_crc: u32,
}

/// Split an envelope without checking its checksum.
fn split_store_wal_tx_batch(bytes: &[u8]) -> io::Result<StoreWalTxBatchParts<'_>> {
    if bytes.len() < STORE_WAL_TX_BATCH_MIN_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "store wal tx batch envelope too short",
        ));
    }
    if bytes[..STORE_WAL_TX_BATCH_MAGIC.len()] != STORE_WAL_TX_BATCH_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid store wal tx batch magic",
        ));
    }
    let version = u16::from_le_bytes([bytes[8], bytes[9]]);
    if version != STORE_WAL_TX_BATCH_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported store wal tx batch version: {version}"),
        ));
    }
    let (header, rest) = bytes.split_at(STORE_WAL_TX_BATCH_HEADER_BYTES);
    let (actions, crc) = rest.split_at(rest.len() - STORE_WAL_TX_BATCH_CHECKSUM_BYTES);
    Ok(StoreWalTxBatchParts {
        header,
        count: u32::from_le_bytes([header[10], header[11], header[12], header[13]]),
        actions,
        stored_crc: u32::from_le_bytes([crc[0], crc[1], crc[2], crc[3]]),
    })
}

fn check_store_wal_tx_batch_crc(stored_crc: u32, computed_crc: u32) -> io::Result<()> {
    if stored_crc != computed_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "store wal tx batch checksum mismatch: stored {stored_crc:#010x}, computed {computed_crc:#010x}"
            ),
        ));
    }
    Ok(())
}

/// Encode owned pre-encoded `StoreWalActionFrame` buffers into a single
/// checksummed atomic transaction batch envelope (`RDBETXB1`).
pub fn encode_store_wal_tx_batch(actions: &[Vec<u8>]) -> io::Result<Vec<u8>> {
    let slices: Vec<&[u8]> = actions.iter().map(Vec::as_slice).collect();
    encode_store_wal_tx_batch_slices(&slices)
}

/// Verify magic, version, trailing CRC32, action count, exact framing, and
/// return all contained raw `StoreWalActionFrame` byte slices without copying.
///
/// Rejects any truncated, bit-flipped, nested, empty, or trailing-garbage
/// payload before the caller applies any sub-action.
pub fn decode_store_wal_tx_batch_slices(bytes: &[u8]) -> io::Result<Vec<&[u8]>> {
    let envelope = split_store_wal_tx_batch(bytes)?;
    let body_end = bytes.len() - STORE_WAL_TX_BATCH_CHECKSUM_BYTES;
    check_store_wal_tx_batch_crc(envelope.stored_crc, crc32fast::hash(&bytes[..body_end]))?;
    let count = envelope.count as usize;
    if count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "store wal tx batch action count cannot be zero",
        ));
    }
    let body = &bytes[..body_end];
    let payload_bytes = body_end - STORE_WAL_TX_BATCH_HEADER_BYTES;
    // Each sub-action needs at least a 4-byte length prefix plus 1 byte of data.
    if count > payload_bytes / 5 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "store wal tx batch implausible action count",
        ));
    }
    let mut pos = STORE_WAL_TX_BATCH_HEADER_BYTES;
    let mut slices = Vec::with_capacity(count);
    for _ in 0..count {
        let len = read_u32(body, &mut pos)? as usize;
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "store wal tx batch contains empty action",
            ));
        }
        if body.len().saturating_sub(pos) < len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated store wal tx batch action",
            ));
        }
        let slice = &body[pos..pos + len];
        if is_store_wal_tx_batch_envelope(slice) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "nested store wal tx batch envelope is forbidden",
            ));
        }
        slices.push(slice);
        pos += len;
    }
    if pos != body_end {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes in store wal tx batch envelope",
        ));
    }
    Ok(slices)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreWalActionFrame {
    CreateCollection {
        name: String,
    },
    DropCollection {
        name: String,
    },
    UpsertEntityRecord {
        collection: String,
        record: Vec<u8>,
    },
    DeleteEntityRecord {
        collection: String,
        entity_id: u64,
    },
    BulkUpsertEntityRecords {
        collection: String,
        records: Vec<Vec<u8>>,
    },
    RefreshCollection {
        collection: String,
        records: Vec<Vec<u8>>,
    },
    SetAuxMetadata {
        bytes: Vec<u8>,
    },
    BulkStampXmax {
        collection: String,
        stamp: u64,
        branch_epoch: Option<u64>,
        entity_ids: Vec<u64>,
    },
    BulkDeleteEntityRecords {
        collection: String,
        entity_ids: Vec<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreWalActionFrameRef<'a> {
    CreateCollection {
        name: &'a str,
    },
    DropCollection {
        name: &'a str,
    },
    UpsertEntityRecord {
        collection: &'a str,
        record: &'a [u8],
    },
    DeleteEntityRecord {
        collection: &'a str,
        entity_id: u64,
    },
    BulkUpsertEntityRecords {
        collection: &'a str,
        records: &'a [Vec<u8>],
    },
    RefreshCollection {
        collection: &'a str,
        records: &'a [Vec<u8>],
    },
    SetAuxMetadata {
        bytes: &'a [u8],
    },
    BulkStampXmax {
        collection: &'a str,
        stamp: u64,
        branch_epoch: Option<u64>,
        entity_ids: &'a [u64],
    },
    BulkDeleteEntityRecords {
        collection: &'a str,
        entity_ids: &'a [u64],
    },
}

pub fn encode_store_wal_action_frame(frame: &StoreWalActionFrame) -> io::Result<Vec<u8>> {
    let borrowed = match frame {
        StoreWalActionFrame::CreateCollection { name } => {
            StoreWalActionFrameRef::CreateCollection { name }
        }
        StoreWalActionFrame::DropCollection { name } => {
            StoreWalActionFrameRef::DropCollection { name }
        }
        StoreWalActionFrame::UpsertEntityRecord { collection, record } => {
            StoreWalActionFrameRef::UpsertEntityRecord { collection, record }
        }
        StoreWalActionFrame::DeleteEntityRecord {
            collection,
            entity_id,
        } => StoreWalActionFrameRef::DeleteEntityRecord {
            collection,
            entity_id: *entity_id,
        },
        StoreWalActionFrame::BulkUpsertEntityRecords {
            collection,
            records,
        } => StoreWalActionFrameRef::BulkUpsertEntityRecords {
            collection,
            records,
        },
        StoreWalActionFrame::RefreshCollection {
            collection,
            records,
        } => StoreWalActionFrameRef::RefreshCollection {
            collection,
            records,
        },
        StoreWalActionFrame::SetAuxMetadata { bytes } => {
            StoreWalActionFrameRef::SetAuxMetadata { bytes }
        }
        StoreWalActionFrame::BulkStampXmax {
            collection,
            stamp,
            branch_epoch,
            entity_ids,
        } => StoreWalActionFrameRef::BulkStampXmax {
            collection,
            stamp: *stamp,
            branch_epoch: *branch_epoch,
            entity_ids,
        },
        StoreWalActionFrame::BulkDeleteEntityRecords {
            collection,
            entity_ids,
        } => StoreWalActionFrameRef::BulkDeleteEntityRecords {
            collection,
            entity_ids,
        },
    };
    encode_store_wal_action_frame_ref(&borrowed)
}

/// Write the header of a `BulkUpsertEntityRecords` store WAL action
/// (`[version, tag=5, col_len, col_bytes, record_count]`) directly into `out`,
/// allowing callers to append length-prefixed native records inline without
/// allocating an intermediate `Vec<Vec<u8>>` (`M-15` Slice 2).
pub fn write_bulk_upsert_action_header(
    out: &mut Vec<u8>,
    collection: &str,
    record_count: usize,
) -> io::Result<()> {
    out.push(STORE_WAL_ACTION_VERSION);
    out.push(5);
    write_string(out, collection)?;
    let count = u32::try_from(record_count).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "store WAL bulk record count exceeds u32",
        )
    })?;
    out.extend_from_slice(&count.to_le_bytes());
    Ok(())
}

pub fn encode_store_wal_action_frame_ref(
    frame: &StoreWalActionFrameRef<'_>,
) -> io::Result<Vec<u8>> {
    let exact_len = match frame {
        StoreWalActionFrameRef::CreateCollection { name }
        | StoreWalActionFrameRef::DropCollection { name } => 2 + 4 + name.len(),
        StoreWalActionFrameRef::UpsertEntityRecord { collection, record } => {
            2 + 4 + collection.len() + 4 + record.len()
        }
        StoreWalActionFrameRef::DeleteEntityRecord { collection, .. } => {
            2 + 4 + collection.len() + 8
        }
        StoreWalActionFrameRef::BulkUpsertEntityRecords {
            collection,
            records,
        }
        | StoreWalActionFrameRef::RefreshCollection {
            collection,
            records,
        } => {
            let payload_sum: usize = records.iter().map(|r| 4 + r.len()).sum();
            2 + 4 + collection.len() + 4 + payload_sum
        }
        StoreWalActionFrameRef::SetAuxMetadata { bytes } => 2 + 4 + bytes.len(),
        StoreWalActionFrameRef::BulkStampXmax {
            collection,
            branch_epoch,
            entity_ids,
            ..
        } => {
            2 + 4
                + collection.len()
                + 8
                + 1
                + if branch_epoch.is_some() { 8 } else { 0 }
                + 4
                + entity_ids.len() * 8
        }
        StoreWalActionFrameRef::BulkDeleteEntityRecords {
            collection,
            entity_ids,
        } => 2 + 4 + collection.len() + 4 + entity_ids.len() * 8,
    };
    let mut out = Vec::with_capacity(exact_len);
    out.push(STORE_WAL_ACTION_VERSION);
    match frame {
        StoreWalActionFrameRef::CreateCollection { name } => {
            out.push(1);
            write_string(&mut out, name)?;
        }
        StoreWalActionFrameRef::DropCollection { name } => {
            out.push(2);
            write_string(&mut out, name)?;
        }
        StoreWalActionFrameRef::UpsertEntityRecord { collection, record } => {
            out.push(3);
            write_string(&mut out, collection)?;
            write_bytes(&mut out, record)?;
        }
        StoreWalActionFrameRef::DeleteEntityRecord {
            collection,
            entity_id,
        } => {
            out.push(4);
            write_string(&mut out, collection)?;
            out.extend_from_slice(&entity_id.to_le_bytes());
        }
        StoreWalActionFrameRef::BulkUpsertEntityRecords {
            collection,
            records,
        } => {
            out.push(5);
            write_string(&mut out, collection)?;
            write_record_list(&mut out, records)?;
        }
        StoreWalActionFrameRef::RefreshCollection {
            collection,
            records,
        } => {
            out.push(6);
            write_string(&mut out, collection)?;
            write_record_list(&mut out, records)?;
        }
        StoreWalActionFrameRef::SetAuxMetadata { bytes } => {
            out.push(7);
            write_bytes(&mut out, bytes)?;
        }
        StoreWalActionFrameRef::BulkStampXmax {
            collection,
            stamp,
            branch_epoch,
            entity_ids,
        } => {
            out.push(8);
            write_string(&mut out, collection)?;
            out.extend_from_slice(&stamp.to_le_bytes());
            match branch_epoch {
                Some(epoch) => {
                    out.push(1);
                    out.extend_from_slice(&epoch.to_le_bytes());
                }
                None => out.push(0),
            }
            write_u64_list(&mut out, entity_ids)?;
        }
        StoreWalActionFrameRef::BulkDeleteEntityRecords {
            collection,
            entity_ids,
        } => {
            out.push(9);
            write_string(&mut out, collection)?;
            write_u64_list(&mut out, entity_ids)?;
        }
    }
    Ok(out)
}

/// The collection of an upsert action and how many entity records it has,
/// without a look at the records. `None` for an action of another kind.
pub fn store_wal_entity_record_target(bytes: &[u8]) -> io::Result<Option<(&str, usize)>> {
    let [STORE_WAL_ACTION_VERSION, kind, ..] = bytes else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid store WAL action header",
        ));
    };
    if !matches!(kind, 3 | 5) {
        return Ok(None);
    }
    let mut position = 2;
    let length = read_u32(bytes, &mut position)? as usize;
    let name = bytes[position..]
        .get(..length)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated store WAL field"))?;
    let collection = std::str::from_utf8(name)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    position += length;
    let count = match kind {
        3 => 1,
        _ => read_u32(bytes, &mut position)? as usize,
    };
    Ok(Some((collection, count)))
}

/// Visit borrowed entity records and their byte offsets within an upsert action.
/// Other action kinds carry no retained row proof. No record payload is cloned.
pub fn visit_store_wal_entity_records(
    bytes: &[u8],
    mut visit: impl FnMut(&str, usize, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    if bytes.len() < 2 || bytes[0] != STORE_WAL_ACTION_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid store WAL action header",
        ));
    }
    if !matches!(bytes[1], 3 | 5) {
        return Ok(());
    }
    fn field<'a>(bytes: &'a [u8], position: &mut usize) -> io::Result<(usize, &'a [u8])> {
        let length = read_u32(bytes, position)? as usize;
        let start = *position;
        let end = start.checked_add(length).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "store WAL field length overflow",
            )
        })?;
        let value = bytes.get(start..end).ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "truncated store WAL field")
        })?;
        *position = end;
        Ok((start, value))
    }
    let mut position = 2;
    let (_, collection) = field(bytes, &mut position)?;
    let collection = std::str::from_utf8(collection)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let count = if bytes[1] == 3 {
        1
    } else {
        read_u32(bytes, &mut position)? as usize
    };
    if count > bytes.len().saturating_sub(position) / std::mem::size_of::<u32>() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "implausible store WAL record count",
        ));
    }
    for _ in 0..count {
        let (offset, record) = field(bytes, &mut position)?;
        visit(collection, offset, record)?;
    }
    if position != bytes.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing store WAL action bytes",
        ));
    }
    Ok(())
}

/// Where the action that begins in `bytes` ends according to its own content,
/// which gives the length of every field. Beyond `bytes` if they are cut off.
/// `None` if they are no action, or not one that tells its length.
pub(crate) fn store_wal_action_end(bytes: &[u8]) -> Option<usize> {
    const NUMBER: usize = size_of::<u32>();
    let number = |at: usize| {
        let field = bytes.get(at..at + NUMBER)?;
        Some(u32::from_le_bytes(field.try_into().ok()?) as usize)
    };
    let cut_off = Some(bytes.len() + 1);
    let kind = match bytes {
        [] | [STORE_WAL_ACTION_VERSION] => return cut_off,
        [STORE_WAL_ACTION_VERSION, kind @ 1..=9, ..] => *kind,
        _ => return None,
    };
    let Some(length) = number(2) else {
        return cut_off;
    };
    let mut end = 2 + NUMBER + length;
    // Every kind but 7 begins with the name of its collection.
    let name = &bytes[2 + NUMBER..end.min(bytes.len())];
    let no_text = |error: std::str::Utf8Error| error.error_len().is_some() || end <= bytes.len();
    if kind != 7 && std::str::from_utf8(name).is_err_and(no_text) {
        return None;
    }
    let ids = |at: usize| Some(at + NUMBER + number(at).map_or(0, |count| count * 8));
    let records = match kind {
        1 | 2 | 7 => return Some(end),
        3 => 1,
        4 => return Some(end + 8),
        8 => {
            let branch = if bytes.get(end + 8) == Some(&1) { 8 } else { 0 };
            return ids(end + 8 + 1 + branch);
        }
        9 => return ids(end),
        _ => {
            let count = number(end);
            end += NUMBER;
            count.unwrap_or(0)
        }
    };
    for _ in 0..records {
        match number(end) {
            // No record is empty: these are bytes that were never written.
            Some(0) => return None,
            Some(length) => end += NUMBER + length,
            None => return Some(end + NUMBER),
        }
    }
    Some(end)
}

pub fn decode_store_wal_action_frame(bytes: &[u8]) -> io::Result<StoreWalActionFrame> {
    if bytes.len() < 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "store wal action too short",
        ));
    }
    if bytes[0] != STORE_WAL_ACTION_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported store wal version: {}", bytes[0]),
        ));
    }

    let mut pos = 2usize;
    match bytes[1] {
        1 => Ok(StoreWalActionFrame::CreateCollection {
            name: read_string(bytes, &mut pos)?,
        }),
        2 => Ok(StoreWalActionFrame::DropCollection {
            name: read_string(bytes, &mut pos)?,
        }),
        3 => Ok(StoreWalActionFrame::UpsertEntityRecord {
            collection: read_string(bytes, &mut pos)?,
            record: read_bytes(bytes, &mut pos)?,
        }),
        4 => {
            let collection = read_string(bytes, &mut pos)?;
            let entity_id = read_u64(bytes, &mut pos)?;
            Ok(StoreWalActionFrame::DeleteEntityRecord {
                collection,
                entity_id,
            })
        }
        5 => {
            let collection = read_string(bytes, &mut pos)?;
            let records = read_record_list(bytes, &mut pos, "bulk upsert wal action")?;
            Ok(StoreWalActionFrame::BulkUpsertEntityRecords {
                collection,
                records,
            })
        }
        6 => {
            let collection = read_string(bytes, &mut pos)?;
            let records = read_record_list(bytes, &mut pos, "refresh collection wal action")?;
            Ok(StoreWalActionFrame::RefreshCollection {
                collection,
                records,
            })
        }
        7 => {
            let value = read_bytes(bytes, &mut pos)?;
            if pos != bytes.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "trailing auxiliary metadata WAL bytes",
                ));
            }
            Ok(StoreWalActionFrame::SetAuxMetadata { bytes: value })
        }
        8 => {
            let collection = read_string(bytes, &mut pos)?;
            let stamp = read_u64(bytes, &mut pos)?;
            let has_branch = read_u8(bytes, &mut pos)?;
            let branch_epoch = match has_branch {
                0 => None,
                1 => Some(read_u64(bytes, &mut pos)?),
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "bulk stamp xmax wal action: invalid branch flag",
                    ));
                }
            };
            let entity_ids = read_u64_list(bytes, &mut pos, "bulk stamp xmax wal action")?;
            if pos != bytes.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "trailing bulk stamp xmax WAL bytes",
                ));
            }
            Ok(StoreWalActionFrame::BulkStampXmax {
                collection,
                stamp,
                branch_epoch,
                entity_ids,
            })
        }
        9 => {
            let collection = read_string(bytes, &mut pos)?;
            let entity_ids = read_u64_list(bytes, &mut pos, "bulk delete wal action")?;
            if pos != bytes.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "trailing bulk delete WAL bytes",
                ));
            }
            Ok(StoreWalActionFrame::BulkDeleteEntityRecords {
                collection,
                entity_ids,
            })
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported store wal action tag: {other}"),
        )),
    }
}

fn write_record_list(out: &mut Vec<u8>, records: &[Vec<u8>]) -> io::Result<()> {
    let count = u32::try_from(records.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "store wal action record count exceeds u32",
        )
    })?;
    out.extend_from_slice(&count.to_le_bytes());
    for record in records {
        write_bytes(out, record)?;
    }
    Ok(())
}

fn read_record_list(data: &[u8], pos: &mut usize, label: &'static str) -> io::Result<Vec<Vec<u8>>> {
    if data.len().saturating_sub(*pos) < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{label}: missing record count"),
        ));
    }
    let count = read_u32(data, pos)? as usize;
    // Every record needs at least its u32 byte-length prefix. Reject an
    // impossible count before reserving a potentially enormous record vector.
    if count > data.len().saturating_sub(*pos) / std::mem::size_of::<u32>() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{label}: implausible record count"),
        ));
    }
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        records.push(read_bytes(data, pos)?);
    }
    Ok(records)
}

fn write_u64_list(out: &mut Vec<u8>, ids: &[u64]) -> io::Result<()> {
    let count = u32::try_from(ids.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "store wal action entity_id count exceeds u32",
        )
    })?;
    out.extend_from_slice(&count.to_le_bytes());
    for &id in ids {
        out.extend_from_slice(&id.to_le_bytes());
    }
    Ok(())
}

fn read_u64_list(data: &[u8], pos: &mut usize, label: &'static str) -> io::Result<Vec<u64>> {
    if data.len().saturating_sub(*pos) < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{label}: missing entity_id count"),
        ));
    }
    let count = read_u32(data, pos)? as usize;
    if count > data.len().saturating_sub(*pos) / std::mem::size_of::<u64>() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{label}: implausible entity_id count"),
        ));
    }
    let mut ids = Vec::with_capacity(count);
    for _ in 0..count {
        ids.push(read_u64(data, pos)?);
    }
    Ok(ids)
}

fn read_u8(data: &[u8], pos: &mut usize) -> io::Result<u8> {
    let byte = *data.get(*pos).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "unexpected eof while reading u8",
        )
    })?;
    *pos += 1;
    Ok(byte)
}

fn write_string(out: &mut Vec<u8>, value: &str) -> io::Result<()> {
    write_bytes(out, value.as_bytes())
}

fn write_bytes(out: &mut Vec<u8>, value: &[u8]) -> io::Result<()> {
    let len = u32::try_from(value.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "store wal action field exceeds u32",
        )
    })?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(value);
    Ok(())
}

fn read_u32(data: &[u8], pos: &mut usize) -> io::Result<u32> {
    if data.len().saturating_sub(*pos) < 4 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "unexpected eof while reading u32",
        ));
    }
    let value = u32::from_le_bytes([data[*pos], data[*pos + 1], data[*pos + 2], data[*pos + 3]]);
    *pos += 4;
    Ok(value)
}

fn read_u64(data: &[u8], pos: &mut usize) -> io::Result<u64> {
    if data.len().saturating_sub(*pos) < 8 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "unexpected eof while reading u64",
        ));
    }
    let value = u64::from_le_bytes([
        data[*pos],
        data[*pos + 1],
        data[*pos + 2],
        data[*pos + 3],
        data[*pos + 4],
        data[*pos + 5],
        data[*pos + 6],
        data[*pos + 7],
    ]);
    *pos += 8;
    Ok(value)
}

fn read_string(data: &[u8], pos: &mut usize) -> io::Result<String> {
    let bytes = read_bytes(data, pos)?;
    String::from_utf8(bytes).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

fn read_bytes(data: &[u8], pos: &mut usize) -> io::Result<Vec<u8>> {
    let len = read_u32(data, pos)? as usize;
    if data.len().saturating_sub(*pos) < len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "unexpected eof while reading bytes",
        ));
    }
    let value = data[*pos..*pos + len].to_vec();
    *pos += len;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_wal_action_frames_round_trip() {
        let frames = [
            StoreWalActionFrame::CreateCollection {
                name: "users".into(),
            },
            StoreWalActionFrame::DropCollection { name: "old".into() },
            StoreWalActionFrame::UpsertEntityRecord {
                collection: "users".into(),
                record: vec![1, 2, 3],
            },
            StoreWalActionFrame::DeleteEntityRecord {
                collection: "users".into(),
                entity_id: 42,
            },
            StoreWalActionFrame::BulkUpsertEntityRecords {
                collection: "users".into(),
                records: vec![vec![1], vec![2]],
            },
            StoreWalActionFrame::RefreshCollection {
                collection: "users".into(),
                records: vec![vec![3], vec![4]],
            },
            StoreWalActionFrame::BulkStampXmax {
                collection: "users".into(),
                stamp: 99,
                branch_epoch: None,
                entity_ids: vec![1, 2, 3],
            },
            StoreWalActionFrame::BulkStampXmax {
                collection: "users".into(),
                stamp: 100,
                branch_epoch: Some(7),
                entity_ids: vec![4, 5],
            },
            StoreWalActionFrame::BulkDeleteEntityRecords {
                collection: "users".into(),
                entity_ids: vec![10, 20, 30],
            },
        ];

        for frame in frames {
            let encoded = encode_store_wal_action_frame(&frame).unwrap();
            assert_eq!(encoded[0], STORE_WAL_ACTION_VERSION);
            assert_eq!(decode_store_wal_action_frame(&encoded).unwrap(), frame);
        }
    }

    #[test]
    fn record_lists_reject_impossible_counts_before_allocation() {
        for tag in [5, 6, 9] {
            let mut bytes = vec![STORE_WAL_ACTION_VERSION, tag];
            write_string(&mut bytes, "data").expect("collection");
            bytes.extend_from_slice(&u32::MAX.to_le_bytes());
            assert_eq!(
                decode_store_wal_action_frame(&bytes)
                    .expect_err("impossible count")
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
        {
            let mut bytes = vec![STORE_WAL_ACTION_VERSION, 8];
            write_string(&mut bytes, "data").expect("collection");
            bytes.extend_from_slice(&42u64.to_le_bytes());
            bytes.push(0);
            bytes.extend_from_slice(&u32::MAX.to_le_bytes());
            assert_eq!(
                decode_store_wal_action_frame(&bytes)
                    .expect_err("impossible bulk stamp count")
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
        // Reject invalid branch_epoch flag (> 1) and trailing bytes on tags 8 & 9.
        {
            let mut bad_flag = vec![STORE_WAL_ACTION_VERSION, 8];
            write_string(&mut bad_flag, "data").expect("collection");
            bad_flag.extend_from_slice(&1u64.to_le_bytes());
            bad_flag.push(2);
            bad_flag.extend_from_slice(&0u32.to_le_bytes());
            assert_eq!(
                decode_store_wal_action_frame(&bad_flag)
                    .expect_err("invalid branch flag")
                    .kind(),
                io::ErrorKind::InvalidData
            );

            let mut trailing_stamp =
                encode_store_wal_action_frame(&StoreWalActionFrame::BulkStampXmax {
                    collection: "data".into(),
                    stamp: 7,
                    branch_epoch: None,
                    entity_ids: vec![1],
                })
                .expect("encode stamp");
            trailing_stamp.push(0xAA);
            assert_eq!(
                decode_store_wal_action_frame(&trailing_stamp)
                    .expect_err("trailing stamp bytes")
                    .kind(),
                io::ErrorKind::InvalidData
            );

            let mut trailing_del =
                encode_store_wal_action_frame(&StoreWalActionFrame::BulkDeleteEntityRecords {
                    collection: "data".into(),
                    entity_ids: vec![1],
                })
                .expect("encode del");
            trailing_del.push(0xBB);
            assert_eq!(
                decode_store_wal_action_frame(&trailing_del)
                    .expect_err("trailing del bytes")
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
        let valid = StoreWalActionFrame::BulkUpsertEntityRecords {
            collection: "data".into(),
            records: vec![Vec::new(); 64],
        };
        let encoded = encode_store_wal_action_frame(&valid).expect("empty opaque records");
        assert_eq!(
            decode_store_wal_action_frame(&encoded).expect("exact count bound"),
            valid
        );
    }

    #[test]
    fn store_wal_action_frames_preserve_legacy_errors() {
        assert_eq!(
            decode_store_wal_action_frame(&[STORE_WAL_ACTION_VERSION])
                .unwrap_err()
                .to_string(),
            "store wal action too short"
        );
        assert_eq!(
            decode_store_wal_action_frame(&[99, 1])
                .unwrap_err()
                .to_string(),
            "unsupported store wal version: 99"
        );
        assert_eq!(
            decode_store_wal_action_frame(&[STORE_WAL_ACTION_VERSION, 99])
                .unwrap_err()
                .to_string(),
            "unsupported store wal action tag: 99"
        );
    }

    #[test]
    fn b73_store_wal_tx_batch_envelope_round_trip_and_strict_validation() {
        assert_ne!(
            STORE_WAL_TX_BATCH_MAGIC[0], STORE_WAL_ACTION_VERSION,
            "batch envelope magic must stay disjoint from legacy single-action version byte"
        );
        let a1 = encode_store_wal_action_frame(&StoreWalActionFrame::CreateCollection {
            name: "accounts".into(),
        })
        .unwrap();
        let a2 = encode_store_wal_action_frame(&StoreWalActionFrame::UpsertEntityRecord {
            collection: "accounts".into(),
            record: vec![10, 20, 30, 40],
        })
        .unwrap();
        let a3 = encode_store_wal_action_frame(&StoreWalActionFrame::DeleteEntityRecord {
            collection: "accounts".into(),
            entity_id: 9,
        })
        .unwrap();
        assert!(!is_store_wal_tx_batch_envelope(&a1));

        let envelope = encode_store_wal_tx_batch(&[a1.clone(), a2.clone(), a3.clone()]).unwrap();
        assert!(is_store_wal_tx_batch_envelope(&envelope));
        let decoded = decode_store_wal_tx_batch_slices(&envelope).unwrap();
        assert_eq!(decoded, vec![a1.as_slice(), a2.as_slice(), a3.as_slice()]);

        // Every truncated prefix must fail cleanly.
        for cut in 0..envelope.len() {
            assert!(
                decode_store_wal_tx_batch_slices(&envelope[..cut]).is_err(),
                "truncated prefix len={cut} must be rejected"
            );
        }

        // Any 1-bit corruption anywhere in the envelope must fail CRC/magic/version.
        for pos in [0, 7, 8, 10, 14, envelope.len() / 2, envelope.len() - 1] {
            let mut bad = envelope.clone();
            bad[pos] ^= 0x01;
            assert!(
                decode_store_wal_tx_batch_slices(&bad).is_err(),
                "corrupted byte at {pos} must be rejected"
            );
        }

        // Trailing bytes (even with recomputed CRC) must be rejected.
        let mut with_trailing = envelope[..envelope.len() - 4].to_vec();
        with_trailing.push(0xAA);
        let crc = crc32fast::hash(&with_trailing);
        with_trailing.extend_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_store_wal_tx_batch_slices(&with_trailing)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );

        // Zero count and impossible count (with valid CRC) must be rejected before allocation.
        for bogus_count in [0u32, u32::MAX] {
            let mut bad = Vec::new();
            bad.extend_from_slice(&STORE_WAL_TX_BATCH_MAGIC);
            bad.extend_from_slice(&STORE_WAL_TX_BATCH_VERSION.to_le_bytes());
            bad.extend_from_slice(&bogus_count.to_le_bytes());
            let crc = crc32fast::hash(&bad);
            bad.extend_from_slice(&crc.to_le_bytes());
            assert_eq!(
                decode_store_wal_tx_batch_slices(&bad).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }

        // Empty batch, empty action, and nested batch envelopes must be rejected.
        assert!(encode_store_wal_tx_batch(&[]).is_err());
        assert!(encode_store_wal_tx_batch(&[Vec::new()]).is_err());
        assert!(encode_store_wal_tx_batch(&[envelope]).is_err());
    }
}
