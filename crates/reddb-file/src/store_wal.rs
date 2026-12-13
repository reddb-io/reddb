//! UnifiedStore WAL action frame contract.
//!
//! `reddb-server` owns the semantic meaning of each action. This module owns
//! the persisted byte envelope: version byte, action tag, string framing,
//! record framing, and scalar byte order.

use std::io;

pub const STORE_WAL_ACTION_VERSION: u8 = 1;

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

fn invalid_data(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn invalid_input(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

fn eof(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, msg)
}

pub fn encode_store_wal_action_frame(frame: &StoreWalActionFrame) -> io::Result<Vec<u8>> {
    use StoreWalActionFrame as Own;
    use StoreWalActionFrameRef as Ref;
    let borrowed = match frame {
        Own::CreateCollection { name } => Ref::CreateCollection { name },
        Own::DropCollection { name } => Ref::DropCollection { name },
        Own::UpsertEntityRecord { collection, record } => {
            Ref::UpsertEntityRecord { collection, record }
        }
        Own::DeleteEntityRecord {
            collection,
            entity_id,
        } => Ref::DeleteEntityRecord {
            collection,
            entity_id: *entity_id,
        },
        Own::BulkUpsertEntityRecords {
            collection,
            records,
        } => Ref::BulkUpsertEntityRecords {
            collection,
            records,
        },
        Own::RefreshCollection {
            collection,
            records,
        } => Ref::RefreshCollection {
            collection,
            records,
        },
        Own::SetAuxMetadata { bytes } => Ref::SetAuxMetadata { bytes },
        Own::BulkStampXmax {
            collection,
            stamp,
            branch_epoch,
            entity_ids,
        } => Ref::BulkStampXmax {
            collection,
            stamp: *stamp,
            branch_epoch: *branch_epoch,
            entity_ids,
        },
        Own::BulkDeleteEntityRecords {
            collection,
            entity_ids,
        } => Ref::BulkDeleteEntityRecords {
            collection,
            entity_ids,
        },
    };
    encode_store_wal_action_frame_ref(&borrowed)
}

pub fn encode_store_wal_action_frame_ref(
    frame: &StoreWalActionFrameRef<'_>,
) -> io::Result<Vec<u8>> {
    use StoreWalActionFrameRef as Ref;
    let exact_len = match frame {
        Ref::CreateCollection { name } | Ref::DropCollection { name } => 6 + name.len(),
        Ref::UpsertEntityRecord { collection, record } => 10 + collection.len() + record.len(),
        Ref::DeleteEntityRecord { collection, .. } => 14 + collection.len(),
        Ref::BulkUpsertEntityRecords {
            collection,
            records,
        }
        | Ref::RefreshCollection {
            collection,
            records,
        } => 10 + collection.len() + records.iter().map(|r| 4 + r.len()).sum::<usize>(),
        Ref::SetAuxMetadata { bytes } => 6 + bytes.len(),
        Ref::BulkStampXmax {
            collection,
            branch_epoch,
            entity_ids,
            ..
        } => 19 + collection.len() + usize::from(branch_epoch.is_some()) * 8 + entity_ids.len() * 8,
        Ref::BulkDeleteEntityRecords {
            collection,
            entity_ids,
        } => 10 + collection.len() + entity_ids.len() * 8,
    };
    let mut out = Vec::with_capacity(exact_len);
    out.push(STORE_WAL_ACTION_VERSION);
    match frame {
        Ref::CreateCollection { name } => {
            out.push(1);
            write_string(&mut out, name)?;
        }
        Ref::DropCollection { name } => {
            out.push(2);
            write_string(&mut out, name)?;
        }
        Ref::UpsertEntityRecord { collection, record } => {
            out.push(3);
            write_string(&mut out, collection)?;
            write_bytes(&mut out, record)?;
        }
        Ref::DeleteEntityRecord {
            collection,
            entity_id,
        } => {
            out.push(4);
            write_string(&mut out, collection)?;
            out.extend_from_slice(&entity_id.to_le_bytes());
        }
        Ref::BulkUpsertEntityRecords {
            collection,
            records,
        } => {
            out.push(5);
            write_string(&mut out, collection)?;
            write_record_list(&mut out, records)?;
        }
        Ref::RefreshCollection {
            collection,
            records,
        } => {
            out.push(6);
            write_string(&mut out, collection)?;
            write_record_list(&mut out, records)?;
        }
        Ref::SetAuxMetadata { bytes } => {
            out.push(7);
            write_bytes(&mut out, bytes)?;
        }
        Ref::BulkStampXmax {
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
        Ref::BulkDeleteEntityRecords {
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

/// Fast O(1) peek of the number of entity records inside an upsert action frame.
/// Returns `None` for non-upsert actions or malformed headers.
pub fn store_wal_entity_record_count(bytes: &[u8]) -> Option<usize> {
    if bytes.len() < 2 || bytes[0] != STORE_WAL_ACTION_VERSION {
        return None;
    }
    match bytes[1] {
        3 => Some(1),
        5 => {
            let mut pos = 2usize;
            let name_len = read_u32(bytes, &mut pos).ok()? as usize;
            pos = pos.checked_add(name_len)?;
            Some(read_u32(bytes, &mut pos).ok()? as usize)
        }
        _ => Some(0),
    }
}

/// Visit borrowed entity records and their byte offsets within an upsert action.
/// Other action kinds carry no retained row proof. No record payload is cloned.
pub fn visit_store_wal_entity_records(
    bytes: &[u8],
    mut visit: impl FnMut(&str, usize, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    if bytes.len() < 2 || bytes[0] != STORE_WAL_ACTION_VERSION {
        return Err(invalid_data("invalid store WAL action header"));
    }
    if !matches!(bytes[1], 3 | 5) {
        return Ok(());
    }
    fn field<'a>(bytes: &'a [u8], pos: &mut usize) -> io::Result<(usize, &'a [u8])> {
        let len = read_u32(bytes, pos)? as usize;
        let start = *pos;
        let end = start
            .checked_add(len)
            .ok_or_else(|| invalid_data("store WAL field length overflow"))?;
        let value = bytes
            .get(start..end)
            .ok_or_else(|| eof("truncated store WAL field"))?;
        *pos = end;
        Ok((start, value))
    }
    let mut pos = 2;
    let (_, collection) = field(bytes, &mut pos)?;
    let collection = std::str::from_utf8(collection)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    let count = if bytes[1] == 3 {
        1
    } else {
        read_u32(bytes, &mut pos)? as usize
    };
    if count > bytes.len().saturating_sub(pos) / 4 {
        return Err(invalid_data("implausible store WAL record count"));
    }
    for _ in 0..count {
        let (offset, record) = field(bytes, &mut pos)?;
        visit(collection, offset, record)?;
    }
    if pos != bytes.len() {
        return Err(invalid_data("trailing store WAL action bytes"));
    }
    Ok(())
}

fn ensure_consumed(pos: usize, len: usize, msg: &'static str) -> io::Result<()> {
    if pos != len {
        Err(invalid_data(msg))
    } else {
        Ok(())
    }
}

pub fn decode_store_wal_action_frame(bytes: &[u8]) -> io::Result<StoreWalActionFrame> {
    if bytes.len() < 2 {
        return Err(invalid_data("store wal action too short"));
    }
    if bytes[0] != STORE_WAL_ACTION_VERSION {
        return Err(invalid_data(format!(
            "unsupported store wal version: {}",
            bytes[0]
        )));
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
        4 => Ok(StoreWalActionFrame::DeleteEntityRecord {
            collection: read_string(bytes, &mut pos)?,
            entity_id: read_u64(bytes, &mut pos)?,
        }),
        5 => Ok(StoreWalActionFrame::BulkUpsertEntityRecords {
            collection: read_string(bytes, &mut pos)?,
            records: read_record_list(bytes, &mut pos, "bulk upsert wal action")?,
        }),
        6 => Ok(StoreWalActionFrame::RefreshCollection {
            collection: read_string(bytes, &mut pos)?,
            records: read_record_list(bytes, &mut pos, "refresh collection wal action")?,
        }),
        7 => {
            let value = read_bytes(bytes, &mut pos)?;
            ensure_consumed(pos, bytes.len(), "trailing auxiliary metadata WAL bytes")?;
            Ok(StoreWalActionFrame::SetAuxMetadata { bytes: value })
        }
        8 => {
            let collection = read_string(bytes, &mut pos)?;
            let stamp = read_u64(bytes, &mut pos)?;
            let branch_epoch = match read_u8(bytes, &mut pos)? {
                0 => None,
                1 => Some(read_u64(bytes, &mut pos)?),
                _ => {
                    return Err(invalid_data(
                        "bulk stamp xmax wal action: invalid branch flag",
                    ))
                }
            };
            let entity_ids = read_u64_list(bytes, &mut pos, "bulk stamp xmax wal action")?;
            ensure_consumed(pos, bytes.len(), "trailing bulk stamp xmax WAL bytes")?;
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
            ensure_consumed(pos, bytes.len(), "trailing bulk delete WAL bytes")?;
            Ok(StoreWalActionFrame::BulkDeleteEntityRecords {
                collection,
                entity_ids,
            })
        }
        other => Err(invalid_data(format!(
            "unsupported store wal action tag: {other}"
        ))),
    }
}

fn write_record_list(out: &mut Vec<u8>, records: &[Vec<u8>]) -> io::Result<()> {
    let count = u32::try_from(records.len())
        .map_err(|_| invalid_input("store wal action record count exceeds u32"))?;
    out.extend_from_slice(&count.to_le_bytes());
    for record in records {
        write_bytes(out, record)?;
    }
    Ok(())
}

fn read_checked_count(
    data: &[u8],
    pos: &mut usize,
    label: &'static str,
    item: &'static str,
    min_width: usize,
) -> io::Result<usize> {
    if data.len().saturating_sub(*pos) < 4 {
        return Err(invalid_data(format!("{label}: missing {item} count")));
    }
    let count = read_u32(data, pos)? as usize;
    if count > data.len().saturating_sub(*pos) / min_width {
        return Err(invalid_data(format!("{label}: implausible {item} count")));
    }
    Ok(count)
}

fn read_record_list(data: &[u8], pos: &mut usize, label: &'static str) -> io::Result<Vec<Vec<u8>>> {
    let count = read_checked_count(data, pos, label, "record", 4)?;
    (0..count).map(|_| read_bytes(data, pos)).collect()
}

fn write_u64_list(out: &mut Vec<u8>, ids: &[u64]) -> io::Result<()> {
    let count = u32::try_from(ids.len())
        .map_err(|_| invalid_input("store wal action entity_id count exceeds u32"))?;
    out.extend_from_slice(&count.to_le_bytes());
    for &id in ids {
        out.extend_from_slice(&id.to_le_bytes());
    }
    Ok(())
}

fn read_u64_list(data: &[u8], pos: &mut usize, label: &'static str) -> io::Result<Vec<u64>> {
    let count = read_checked_count(data, pos, label, "entity_id", 8)?;
    (0..count).map(|_| read_u64(data, pos)).collect()
}

fn read_u8(data: &[u8], pos: &mut usize) -> io::Result<u8> {
    let byte = *data
        .get(*pos)
        .ok_or_else(|| eof("unexpected eof while reading u8"))?;
    *pos += 1;
    Ok(byte)
}

fn write_string(out: &mut Vec<u8>, value: &str) -> io::Result<()> {
    write_bytes(out, value.as_bytes())
}

fn write_bytes(out: &mut Vec<u8>, value: &[u8]) -> io::Result<()> {
    let len = u32::try_from(value.len())
        .map_err(|_| invalid_input("store wal action field exceeds u32"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(value);
    Ok(())
}

fn read_fixed<const N: usize>(
    data: &[u8],
    pos: &mut usize,
    err: &'static str,
) -> io::Result<[u8; N]> {
    let end = pos.checked_add(N).ok_or_else(|| eof(err))?;
    let slice = data.get(*pos..end).ok_or_else(|| eof(err))?;
    *pos = end;
    Ok(slice.try_into().expect("checked length"))
}

fn read_u32(data: &[u8], pos: &mut usize) -> io::Result<u32> {
    Ok(u32::from_le_bytes(read_fixed(
        data,
        pos,
        "unexpected eof while reading u32",
    )?))
}

fn read_u64(data: &[u8], pos: &mut usize) -> io::Result<u64> {
    Ok(u64::from_le_bytes(read_fixed(
        data,
        pos,
        "unexpected eof while reading u64",
    )?))
}

fn read_string(data: &[u8], pos: &mut usize) -> io::Result<String> {
    String::from_utf8(read_bytes(data, pos)?)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

fn read_bytes(data: &[u8], pos: &mut usize) -> io::Result<Vec<u8>> {
    let len = read_u32(data, pos)? as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| eof("unexpected eof while reading bytes"))?;
    let slice = data
        .get(*pos..end)
        .ok_or_else(|| eof("unexpected eof while reading bytes"))?;
    *pos = end;
    Ok(slice.to_vec())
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
        let assert_invalid = |bytes: &[u8], msg: &str| {
            assert_eq!(
                decode_store_wal_action_frame(bytes).expect_err(msg).kind(),
                io::ErrorKind::InvalidData
            );
        };
        for tag in [5, 6, 9] {
            let mut bytes = vec![STORE_WAL_ACTION_VERSION, tag];
            write_string(&mut bytes, "data").expect("collection");
            bytes.extend_from_slice(&u32::MAX.to_le_bytes());
            assert_invalid(&bytes, "impossible count");
        }
        let mut stamp_huge = vec![STORE_WAL_ACTION_VERSION, 8];
        write_string(&mut stamp_huge, "data").expect("collection");
        stamp_huge.extend_from_slice(&42u64.to_le_bytes());
        stamp_huge.push(0);
        stamp_huge.extend_from_slice(&u32::MAX.to_le_bytes());
        assert_invalid(&stamp_huge, "impossible bulk stamp count");

        let mut bad_flag = vec![STORE_WAL_ACTION_VERSION, 8];
        write_string(&mut bad_flag, "data").expect("collection");
        bad_flag.extend_from_slice(&1u64.to_le_bytes());
        bad_flag.push(2);
        bad_flag.extend_from_slice(&0u32.to_le_bytes());
        assert_invalid(&bad_flag, "invalid branch flag");

        for (frame, trailer) in [
            (
                StoreWalActionFrame::BulkStampXmax {
                    collection: "data".into(),
                    stamp: 7,
                    branch_epoch: None,
                    entity_ids: vec![1],
                },
                0xAAu8,
            ),
            (
                StoreWalActionFrame::BulkDeleteEntityRecords {
                    collection: "data".into(),
                    entity_ids: vec![1],
                },
                0xBBu8,
            ),
        ] {
            let mut encoded = encode_store_wal_action_frame(&frame).expect("encode");
            encoded.push(trailer);
            assert_invalid(&encoded, "trailing bytes");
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
        for (bytes, expected) in [
            (
                &[STORE_WAL_ACTION_VERSION][..],
                "store wal action too short",
            ),
            (&[99, 1][..], "unsupported store wal version: 99"),
            (
                &[STORE_WAL_ACTION_VERSION, 99][..],
                "unsupported store wal action tag: 99",
            ),
        ] {
            assert_eq!(
                decode_store_wal_action_frame(bytes)
                    .unwrap_err()
                    .to_string(),
                expected
            );
        }
    }
}
