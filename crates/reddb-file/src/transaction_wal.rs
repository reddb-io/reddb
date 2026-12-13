//! Transaction WAL record envelope.
//!
//! The runtime owns transaction semantics; this module owns the persisted
//! record envelope: fixed header, payload length, and checksum.

use crate::{RdbFileError, RdbFileResult};

pub const TRANSACTION_WAL_RECORD_HEADER_LEN: usize = 32;
pub const TRANSACTION_WAL_RECORD_LEN_LEN: usize = 4;
pub const TRANSACTION_WAL_RECORD_CHECKSUM_LEN: usize = 1;
pub const TRANSACTION_WAL_RECORD_MIN_LEN: usize = TRANSACTION_WAL_RECORD_HEADER_LEN
    + TRANSACTION_WAL_RECORD_LEN_LEN
    + TRANSACTION_WAL_RECORD_CHECKSUM_LEN;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionWalRecordFrame {
    pub lsn: u64,
    pub txn_id: u64,
    pub prev_lsn: Option<u64>,
    pub timestamp: u64,
    pub entry_type_payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactionWalEntryPayload {
    Begin,
    Commit,
    Abort,
    Insert {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Update {
        key: Vec<u8>,
        old_value: Vec<u8>,
        new_value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
        old_value: Vec<u8>,
    },
    Checkpoint {
        active_txns: Vec<u64>,
    },
    Savepoint {
        name: String,
    },
    RollbackToSavepoint {
        name: String,
    },
    Compensate {
        original_lsn: u64,
    },
    End,
}

pub fn encode_transaction_wal_record_frame(frame: &TransactionWalRecordFrame) -> Vec<u8> {
    let mut buf = Vec::with_capacity(transaction_wal_record_encoded_len(
        frame.entry_type_payload.len(),
    ));
    for v in [
        frame.lsn,
        frame.txn_id,
        frame.prev_lsn.unwrap_or(0),
        frame.timestamp,
    ] {
        buf.extend(&v.to_le_bytes());
    }
    buf.extend(&(frame.entry_type_payload.len() as u32).to_le_bytes());
    buf.extend(&frame.entry_type_payload);
    buf.push(transaction_wal_record_checksum(&buf));
    buf
}

pub fn decode_transaction_wal_record_frame(
    data: &[u8],
) -> RdbFileResult<TransactionWalRecordFrame> {
    if data.len() < TRANSACTION_WAL_RECORD_MIN_LEN {
        return Err(invalid("transaction WAL record too short"));
    }
    let mut offset = 0;
    let lsn = read_u64(data, &mut offset, "missing transaction WAL entry LSN")?;
    let txn_id = read_u64(data, &mut offset, "missing transaction WAL entry txn id")?;
    let prev_raw = read_u64(data, &mut offset, "missing transaction WAL entry prev_lsn")?;
    let timestamp = read_u64(data, &mut offset, "missing transaction WAL entry timestamp")?;
    let payload_len = read_u32(
        data,
        &mut offset,
        "missing transaction WAL entry payload length",
    )? as usize;
    let entry_type_payload = read_bytes(
        data,
        &mut offset,
        payload_len,
        "truncated transaction WAL entry payload",
    )?
    .to_vec();
    let stored = *data
        .get(offset)
        .ok_or_else(|| invalid("missing transaction WAL entry checksum"))?;
    if stored != transaction_wal_record_checksum(&data[..offset]) {
        return Err(invalid("transaction WAL record checksum mismatch"));
    }
    if offset + TRANSACTION_WAL_RECORD_CHECKSUM_LEN != data.len() {
        return Err(invalid("transaction WAL record has trailing bytes"));
    }
    Ok(TransactionWalRecordFrame {
        lsn,
        txn_id,
        prev_lsn: (prev_raw != 0).then_some(prev_raw),
        timestamp,
        entry_type_payload,
    })
}

pub fn transaction_wal_record_encoded_len(payload_len: usize) -> usize {
    TRANSACTION_WAL_RECORD_MIN_LEN + payload_len
}

pub fn encode_transaction_wal_entry_payload(payload: &TransactionWalEntryPayload) -> Vec<u8> {
    use TransactionWalEntryPayload as P;
    let mut buf = Vec::new();
    match payload {
        P::Begin => buf.push(0),
        P::Commit => buf.push(1),
        P::Abort => buf.push(2),
        P::Insert { key, value } => {
            buf.push(3);
            put_bytes(&mut buf, key);
            put_bytes(&mut buf, value);
        }
        P::Update {
            key,
            old_value,
            new_value,
        } => {
            buf.push(4);
            put_bytes(&mut buf, key);
            put_bytes(&mut buf, old_value);
            put_bytes(&mut buf, new_value);
        }
        P::Delete { key, old_value } => {
            buf.push(5);
            put_bytes(&mut buf, key);
            put_bytes(&mut buf, old_value);
        }
        P::Checkpoint { active_txns } => {
            buf.push(6);
            buf.extend(&(active_txns.len() as u32).to_le_bytes());
            for txn in active_txns {
                buf.extend(&txn.to_le_bytes());
            }
        }
        P::Savepoint { name } => {
            buf.push(7);
            put_bytes(&mut buf, name.as_bytes());
        }
        P::RollbackToSavepoint { name } => {
            buf.push(8);
            put_bytes(&mut buf, name.as_bytes());
        }
        P::Compensate { original_lsn } => {
            buf.push(9);
            buf.extend(&original_lsn.to_le_bytes());
        }
        P::End => buf.push(10),
    }
    buf
}

pub fn decode_transaction_wal_entry_payload(
    data: &[u8],
) -> RdbFileResult<(TransactionWalEntryPayload, usize)> {
    use TransactionWalEntryPayload as P;
    if data.is_empty() {
        return Err(invalid("empty transaction WAL entry payload"));
    }
    let mut offset = 0;
    let tag = read_bytes(
        data,
        &mut offset,
        1,
        "missing transaction WAL entry payload tag",
    )?[0];
    let payload = match tag {
        0 => P::Begin,
        1 => P::Commit,
        2 => P::Abort,
        3 => P::Insert {
            key: take_field(data, &mut offset, "insert key")?,
            value: take_field(data, &mut offset, "insert value")?,
        },
        4 => P::Update {
            key: take_field(data, &mut offset, "update key")?,
            old_value: take_field(data, &mut offset, "update old value")?,
            new_value: take_field(data, &mut offset, "update new value")?,
        },
        5 => P::Delete {
            key: take_field(data, &mut offset, "delete key")?,
            old_value: take_field(data, &mut offset, "delete old value")?,
        },
        6 => {
            let count = read_u32(
                data,
                &mut offset,
                "missing transaction WAL checkpoint txn count",
            )? as usize;
            let active_txns = (0..count)
                .map(|_| {
                    read_u64(
                        data,
                        &mut offset,
                        "truncated transaction WAL checkpoint transaction id",
                    )
                })
                .collect::<RdbFileResult<Vec<_>>>()?;
            P::Checkpoint { active_txns }
        }
        7 => P::Savepoint {
            name: take_string_field(data, &mut offset, "savepoint name")?,
        },
        8 => P::RollbackToSavepoint {
            name: take_string_field(data, &mut offset, "rollback-to-savepoint name")?,
        },
        9 => P::Compensate {
            original_lsn: read_u64(
                data,
                &mut offset,
                "truncated transaction WAL compensate original LSN",
            )?,
        },
        10 => P::End,
        _ => return Err(invalid("invalid transaction WAL entry payload tag")),
    };
    Ok((payload, offset))
}

fn transaction_wal_record_checksum(bytes: &[u8]) -> u8 {
    bytes.iter().fold(0, |acc, &byte| acc ^ byte)
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend(&(bytes.len() as u32).to_le_bytes());
    out.extend(bytes);
}

fn take_field(data: &[u8], offset: &mut usize, field: &'static str) -> RdbFileResult<Vec<u8>> {
    let len = u32::from_le_bytes(read_array::<4>(
        data,
        offset,
        &format!("missing transaction WAL {field} length"),
    )?) as usize;
    Ok(read_bytes(
        data,
        offset,
        len,
        &format!("truncated transaction WAL {field}"),
    )?
    .to_vec())
}

fn take_string_field(
    data: &[u8],
    offset: &mut usize,
    field: &'static str,
) -> RdbFileResult<String> {
    Ok(String::from_utf8_lossy(&take_field(data, offset, field)?).to_string())
}

fn read_u32(data: &[u8], offset: &mut usize, context: &str) -> RdbFileResult<u32> {
    Ok(u32::from_le_bytes(read_array::<4>(data, offset, context)?))
}

fn read_u64(data: &[u8], offset: &mut usize, context: &str) -> RdbFileResult<u64> {
    Ok(u64::from_le_bytes(read_array::<8>(data, offset, context)?))
}

fn read_array<const N: usize>(
    data: &[u8],
    offset: &mut usize,
    context: &str,
) -> RdbFileResult<[u8; N]> {
    Ok(read_bytes(data, offset, N, context)?
        .try_into()
        .expect("checked length"))
}

fn read_bytes<'a>(
    data: &'a [u8],
    offset: &mut usize,
    len: usize,
    context: &str,
) -> RdbFileResult<&'a [u8]> {
    let end = offset.saturating_add(len);
    let bytes = data.get(*offset..end).ok_or_else(|| invalid(context))?;
    *offset = end;
    Ok(bytes)
}

fn invalid(message: impl Into<String>) -> RdbFileError {
    RdbFileError::InvalidOperation(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_wal_record_frame_round_trips() {
        let frame = TransactionWalRecordFrame {
            lsn: 42,
            txn_id: 7,
            prev_lsn: Some(41),
            timestamp: 1234,
            entry_type_payload: b"payload".to_vec(),
        };
        assert_eq!(
            decode_transaction_wal_record_frame(&encode_transaction_wal_record_frame(&frame))
                .unwrap(),
            frame
        );
    }

    #[test]
    fn transaction_wal_record_frame_rejects_checksum_mismatch() {
        let frame = TransactionWalRecordFrame {
            lsn: 1,
            txn_id: 2,
            prev_lsn: None,
            timestamp: 3,
            entry_type_payload: b"x".to_vec(),
        };
        let mut bytes = encode_transaction_wal_record_frame(&frame);
        *bytes.last_mut().unwrap() ^= 0xff;
        assert!(decode_transaction_wal_record_frame(&bytes)
            .unwrap_err()
            .to_string()
            .contains("checksum mismatch"));
    }

    #[test]
    fn transaction_wal_entry_payload_round_trips() {
        use TransactionWalEntryPayload as P;
        for payload in [
            P::Begin,
            P::Commit,
            P::Abort,
            P::Insert {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
            P::Update {
                key: b"k".to_vec(),
                old_value: b"old".to_vec(),
                new_value: b"new".to_vec(),
            },
            P::Delete {
                key: b"k".to_vec(),
                old_value: b"v".to_vec(),
            },
            P::Checkpoint {
                active_txns: vec![1, 2, 3],
            },
            P::Savepoint { name: "sp1".into() },
            P::RollbackToSavepoint { name: "sp1".into() },
            P::Compensate { original_lsn: 9 },
            P::End,
        ] {
            let bytes = encode_transaction_wal_entry_payload(&payload);
            let (decoded, consumed) = decode_transaction_wal_entry_payload(&bytes).unwrap();
            assert_eq!((decoded, consumed), (payload, bytes.len()));
        }
    }

    #[test]
    fn transaction_wal_entry_payload_rejects_truncated_insert() {
        let err = decode_transaction_wal_entry_payload(&[3, 4, 0, 0, 0, b'k']).unwrap_err();
        assert!(err
            .to_string()
            .contains("truncated transaction WAL insert key"));
    }
}
