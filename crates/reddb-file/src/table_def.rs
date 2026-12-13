//! Persisted SQL table-definition payload codec (`RTBL`).
//!
//! [`reddb_types`] owns the logical table vocabulary and validation. This
//! module owns only the durable byte layout of a serialized table definition.
//!
//! `reddb-file` already owns this table definition as the opaque
//! `table_def_hex` field of `PhysicalCollectionContract`; this codec gives that
//! hex blob a structured home.
//!
//! Strings are varint-length-prefixed UTF-8; counts are LEB128 varints; fixed
//! integers are little-endian. DO NOT change magic/order/width — these bytes
//! live in existing `.rdb` files.

use reddb_types::{
    ColumnDef, Constraint, ConstraintType, DataType, IndexDef, IndexType, TableDef, TableDefError,
};
use std::collections::HashMap;

/// Magic prefix for a serialized table definition.
pub const TABLE_DEF_MAGIC: [u8; 4] = *b"RTBL";

// ============================================================================
// Encode
// ============================================================================

/// Serialize a table-definition payload to bytes.
pub fn encode_table_def(table: &TableDef) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&TABLE_DEF_MAGIC);
    buf.extend_from_slice(&table.version.to_le_bytes());
    write_string(&mut buf, &table.name);
    buf.extend_from_slice(&table.created_at.to_le_bytes());
    buf.extend_from_slice(&table.updated_at.to_le_bytes());
    write_list(&mut buf, &table.columns, write_column);
    write_list(&mut buf, &table.primary_key, |b, s| write_string(b, s));
    write_list(&mut buf, &table.indexes, write_index);
    write_list(&mut buf, &table.constraints, write_constraint);
    buf
}

fn write_list<T>(buf: &mut Vec<u8>, items: &[T], mut f: impl FnMut(&mut Vec<u8>, &T)) {
    write_varint(buf, items.len() as u64);
    for item in items {
        f(buf, item);
    }
}

fn write_column(buf: &mut Vec<u8>, col: &ColumnDef) {
    write_string(buf, &col.name);
    buf.push(col.data_type.to_byte());
    buf.push(u8::from(col.nullable));
    if let Some(ref default) = col.default {
        buf.push(1);
        write_varint(buf, default.len() as u64);
        buf.extend_from_slice(default);
    } else {
        buf.push(0);
    }
    if let Some(dim) = col.vector_dim {
        buf.push(1);
        buf.extend_from_slice(&dim.to_le_bytes());
    } else {
        buf.push(0);
    }
    buf.push(u8::from(col.compress));
    write_list(buf, &col.enum_variants, |b, s| write_string(b, s));
    buf.push(col.decimal_precision);
    if let Some(element_type) = col.element_type {
        buf.push(1);
        buf.push(element_type.to_byte());
    } else {
        buf.push(0);
    }
    write_varint(buf, col.metadata.len() as u64);
    for (k, v) in &col.metadata {
        write_string(buf, k);
        write_string(buf, v);
    }
}

fn write_index(buf: &mut Vec<u8>, idx: &IndexDef) {
    write_string(buf, &idx.name);
    buf.push(idx.index_type as u8);
    buf.push(u8::from(idx.unique));
    write_list(buf, &idx.columns, |b, s| write_string(b, s));
}

fn write_constraint(buf: &mut Vec<u8>, constraint: &Constraint) {
    write_string(buf, &constraint.name);
    buf.push(constraint.constraint_type as u8);
    write_list(buf, &constraint.columns, |b, s| write_string(b, s));
    if let Some(ref table) = constraint.ref_table {
        buf.push(1);
        write_string(buf, table);
        write_list(
            buf,
            constraint.ref_columns.as_deref().unwrap_or(&[]),
            |b, s| write_string(b, s),
        );
    } else {
        buf.push(0);
    }
}

// ============================================================================
// Decode
// ============================================================================

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], TableDefError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or(TableDefError::TruncatedData)?;
        let slice = self
            .data
            .get(self.pos..end)
            .ok_or(TableDefError::TruncatedData)?;
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, TableDefError> {
        Ok(self.take(1)?[0])
    }

    fn bool(&mut self) -> Result<bool, TableDefError> {
        Ok(self.u8()? != 0)
    }

    fn u32(&mut self) -> Result<u32, TableDefError> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("u32 checked"),
        ))
    }

    fn u64(&mut self) -> Result<u64, TableDefError> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("u64 checked"),
        ))
    }

    fn varint(&mut self) -> Result<u64, TableDefError> {
        let (mut result, mut shift) = (0u64, 0u32);
        loop {
            let byte = self.u8()?;
            if shift >= 64 {
                return Err(TableDefError::VarintOverflow);
            }
            result |= ((byte & 0x7F) as u64) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                return Ok(result);
            }
        }
    }

    fn bytes(&mut self) -> Result<Vec<u8>, TableDefError> {
        let len = usize::try_from(self.varint()?).map_err(|_| TableDefError::TruncatedData)?;
        Ok(self.take(len)?.to_vec())
    }

    fn string(&mut self) -> Result<String, TableDefError> {
        String::from_utf8(self.bytes()?).map_err(|_| TableDefError::TruncatedData)
    }

    fn list<T>(
        &mut self,
        mut f: impl FnMut(&mut Self) -> Result<T, TableDefError>,
    ) -> Result<Vec<T>, TableDefError> {
        let count = self.varint()?;
        let mut out = Vec::new();
        for _ in 0..count {
            out.push(f(self)?);
        }
        Ok(out)
    }
}

/// Deserialize a table-definition payload from bytes.
pub fn decode_table_def(data: &[u8]) -> Result<TableDef, TableDefError> {
    let mut r = Reader { data, pos: 0 };
    if r.take(4)? != TABLE_DEF_MAGIC {
        return Err(TableDefError::InvalidMagic);
    }
    let version = r.u32()?;
    let name = r.string()?;
    let created_at = r.u64()?;
    let updated_at = r.u64()?;
    let columns = r.list(read_column)?;
    let primary_key = r.list(Reader::string)?;
    let indexes = r.list(read_index)?;
    let constraints = r.list(read_constraint)?;
    Ok(TableDef {
        name,
        version,
        created_at,
        updated_at,
        columns,
        primary_key,
        indexes,
        constraints,
    })
}

fn read_column(r: &mut Reader<'_>) -> Result<ColumnDef, TableDefError> {
    let name = r.string()?;
    let data_type = DataType::from_byte(r.u8()?).ok_or(TableDefError::InvalidDataType)?;
    let nullable = r.bool()?;
    let default = if r.bool()? { Some(r.bytes()?) } else { None };
    let vector_dim = if r.bool()? { Some(r.u32()?) } else { None };
    let compress = r.bool()?;
    let enum_variants = r.list(Reader::string)?;
    let decimal_precision = r.u8()?;
    let element_type = if r.bool()? {
        Some(DataType::from_byte(r.u8()?).ok_or(TableDefError::InvalidDataType)?)
    } else {
        None
    };
    let meta_count = r.varint()?;
    let mut metadata = HashMap::new();
    for _ in 0..meta_count {
        let (k, v) = (r.string()?, r.string()?);
        metadata.insert(k, v);
    }
    Ok(ColumnDef {
        name,
        data_type,
        nullable,
        default,
        vector_dim,
        compress,
        enum_variants,
        decimal_precision,
        element_type,
        metadata,
    })
}

fn read_index(r: &mut Reader<'_>) -> Result<IndexDef, TableDefError> {
    Ok(IndexDef {
        name: r.string()?,
        index_type: IndexType::from_byte(r.u8()?).ok_or(TableDefError::InvalidIndexType)?,
        unique: r.bool()?,
        columns: r.list(Reader::string)?,
    })
}

fn read_constraint(r: &mut Reader<'_>) -> Result<Constraint, TableDefError> {
    let name = r.string()?;
    let constraint_type =
        ConstraintType::from_byte(r.u8()?).ok_or(TableDefError::InvalidConstraintType)?;
    let columns = r.list(Reader::string)?;
    let (ref_table, ref_columns) = if r.bool()? {
        (Some(r.string()?), Some(r.list(Reader::string)?))
    } else {
        (None, None)
    };
    Ok(Constraint {
        name,
        constraint_type,
        columns,
        ref_table,
        ref_columns,
    })
}

// ============================================================================
// Varint + string primitives (LEB128, varint-prefixed UTF-8)
// ============================================================================

fn write_varint(buf: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn write_string(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    write_varint(buf, bytes.len() as u64);
    buf.extend_from_slice(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_def_rejects_bad_input() {
        assert_eq!(
            decode_table_def(&[0u8; 2]),
            Err(TableDefError::TruncatedData)
        );
        let encoded = encode_table_def(&TableDef::new("t"));
        let mut bad = encoded.clone();
        bad[0] = b'X';
        assert_eq!(decode_table_def(&bad), Err(TableDefError::InvalidMagic));
        assert_eq!(
            decode_table_def(&encoded[..encoded.len() - 1]),
            Err(TableDefError::TruncatedData)
        );
    }

    #[test]
    fn table_def_does_not_preallocate_untrusted_counts() {
        let mut encoded = TABLE_DEF_MAGIC.to_vec();
        encoded.extend_from_slice(&1u32.to_le_bytes());
        write_string(&mut encoded, "t");
        encoded.extend_from_slice(&[0u8; 16]);
        write_varint(&mut encoded, u64::MAX);
        assert_eq!(
            decode_table_def(&encoded),
            Err(TableDefError::TruncatedData)
        );
    }
}
