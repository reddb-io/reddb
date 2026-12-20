//! Portable entity frames with a record-local reference vocabulary.
use super::{write_native_varu32, NativeEntityRecordFrame, ENTITY_RECORD_MAGIC};

impl NativeEntityRecordFrame<'_> {
    /// Whether the frame uses the plain encoding without a reference vocabulary.
    pub fn has_plain_header(bytes: &[u8]) -> bool {
        bytes.starts_with(ENTITY_RECORD_MAGIC)
    }

    /// Framing bytes including any portable reference vocabulary.
    pub fn header_bytes(&self) -> usize {
        let n = self.reference_names.len();
        if n == 0 {
            12
        } else {
            12 + n + ((usize::BITS - n.leading_zeros()) as usize).div_ceil(7)
        }
    }
}

pub fn encode_native_record_with_names_into(
    out: &mut Vec<u8>,
    entity: &[u8],
    metadata: Option<&[u8]>,
    names: &[u8],
) {
    let metadata = metadata.unwrap_or(&[]);
    out.reserve(17 + names.len() + entity.len() + metadata.len());
    if names.is_empty() {
        out.extend_from_slice(ENTITY_RECORD_MAGIC);
    } else {
        out.extend_from_slice(b"RER2");
        write_native_varu32(
            out,
            names.len().try_into().expect("bounded record vocabulary"),
        );
        out.extend_from_slice(names);
    }
    out.extend_from_slice(&(entity.len() as u32).to_le_bytes());
    out.extend_from_slice(entity);
    out.extend_from_slice(&(metadata.len() as u32).to_le_bytes());
    out.extend_from_slice(metadata);
}

pub fn encode_native_record_with_names(
    entity: &[u8],
    metadata: Option<&[u8]>,
    names: &[u8],
) -> Vec<u8> {
    let metadata_slice = metadata.unwrap_or(&[]);
    let mut out = Vec::with_capacity(17 + names.len() + entity.len() + metadata_slice.len());
    encode_native_record_with_names_into(&mut out, entity, metadata, names);
    out
}
