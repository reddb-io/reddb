//! A checkpoint owns a fresh dictionary per collection. The first 256 short
//! vocabularies declare slots in encounter order. Only repeat records use RER3.
use super::*;
use std::collections::HashMap;

fn vocabulary(record: &[u8]) -> Option<&[u8]> {
    if !record.starts_with(b"RER2") {
        return None;
    }
    let len = usize::from(*record.get(4)?);
    if !(1..128).contains(&len) {
        return None;
    }
    record.get(5..5 + len)
}

#[derive(Default)]
pub struct SnapshotNamesWriter(HashMap<Vec<u8>, u8>);

impl SnapshotNamesWriter {
    pub fn write_record(&mut self, out: &mut Vec<u8>, record: &[u8]) {
        if let Some(names) = vocabulary(record) {
            if let Some(slot) = self.0.get(names) {
                let body = &record[5 + names.len()..];
                out.extend_from_slice(&((5 + body.len()) as u32).to_le_bytes());
                out.extend_from_slice(b"RER3");
                out.push(*slot);
                out.extend_from_slice(body);
                return;
            }
            if let Ok(slot) = u8::try_from(self.0.len()) {
                self.0.insert(names.to_vec(), slot);
            }
        }
        encode_native_dump_entity_record(out, record);
    }
}

#[derive(Default)]
pub struct SnapshotNamesReader<'a>(Vec<&'a [u8]>);

impl<'a> SnapshotNamesReader<'a> {
    pub fn frame(&mut self, record: &'a [u8]) -> RdbFileResult<NativeEntityRecordFrame<'a>> {
        if record.starts_with(b"RER3") {
            let names = record
                .get(4)
                .and_then(|slot| self.0.get(usize::from(*slot)))
                .ok_or_else(|| {
                    RdbFileError::InvalidOperation("undefined snapshot vocabulary".into())
                })?;
            return decode_record_body(record, 5, names);
        }
        let frame = decode_native_entity_record_frame(record)?.ok_or_else(|| {
            RdbFileError::InvalidOperation("invalid compact snapshot frame".into())
        })?;
        // Each eligible RER2 declares the next slot until the dictionary is full.
        // The writer uses RER3 for every subsequent use of a registered name set.
        if self.0.len() < 256 {
            if let Some(names) = vocabulary(record) {
                self.0.push(names);
            }
        }
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_slots_stay_local_and_full_dictionaries_inline_new_names() {
        let mut writer = SnapshotNamesWriter::default();
        let mut bytes = Vec::new();
        let mut expected = Vec::new();
        for n in (0..=256u16).chain([0, 255, 256]) {
            let names = [2, (n >> 8) as u8, n as u8];
            let frame = encode_native_record_with_names(b"row", None, &names);
            writer.write_record(&mut bytes, &frame);
            expected.push(names);
        }
        let mut reader = SnapshotNamesReader::default();
        let mut pos = 0;
        for (i, names) in expected.iter().enumerate() {
            let record = decode_native_dump_entity_record(&bytes, &mut pos).unwrap();
            assert_eq!(record.starts_with(b"RER3"), i == 257 || i == 258);
            if i == 257 {
                assert!(SnapshotNamesReader::default().frame(record).is_err());
            }
            let frame = reader.frame(record).unwrap();
            assert_eq!(frame.reference_names, names);
            assert_eq!(frame.entity, b"row");
        }
    }
}
