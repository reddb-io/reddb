use super::*;

// Bound expansion before the physical decoder allocates a TOAST value.
// Encrypted Vault values do not expand; this budget covers compressed row text.
const VAULT_IMPORT_EXPANSION_BYTES_MAX: usize = 16 * 1024 * 1024;

impl UnifiedStore {
    /// Validate external Vault records before using the trusted physical decoder.
    /// Counts and lengths are bounded by the payload, and nested values use the
    /// same depth limit as query literals. This does not change the storage format.
    pub(crate) fn deserialize_vault_entity_record(
        data: &[u8],
        format_version: u32,
    ) -> Result<(UnifiedEntity, Option<Metadata>), StoreError> {
        if !is_supported_store_version(format_version) {
            return Err(vault_import_error(
                "unsupported native vault storage format",
            ));
        }
        let frame = reddb_file::decode_native_entity_record_frame(data)
            .map_err(|error| StoreError::Serialization(error.to_string()))?
            .ok_or_else(|| vault_import_error("vault dump requires a native record frame"))?;
        let frame_size = frame
            .entity
            .len()
            .checked_add(frame.metadata.len())
            .and_then(|size| size.checked_add(frame.header_bytes()));
        if frame_size != Some(data.len()) {
            return Err(vault_import_error("trailing native vault record bytes"));
        }
        let mut entity = VaultImportReader::new(frame.entity);
        entity.reference_names = frame.reference_names;
        entity.validate_entity(format_version)?;
        if !frame.metadata.is_empty() {
            let mut metadata = VaultImportReader::new(frame.metadata);
            let count = metadata.count_fixed()?;
            for _ in 0..count {
                metadata.bytes_fixed()?;
                metadata.validate_metadata_value(0)?;
            }
            metadata.finish()?;
        }
        Self::deserialize_entity_record(data, format_version)
    }
}

struct VaultImportReader<'a> {
    remaining: &'a [u8],
    expansion_bytes: usize,
    reference_names: &'a [u8],
}

impl<'a> VaultImportReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            remaining: data,
            expansion_bytes: 0,
            reference_names: &[],
        }
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], StoreError> {
        if count > self.remaining.len() {
            return Err(vault_import_error("truncated native vault record"));
        }
        let (value, remaining) = self.remaining.split_at(count);
        self.remaining = remaining;
        Ok(value)
    }

    fn byte(&mut self) -> Result<u8, StoreError> {
        Ok(self.take(1)?[0])
    }

    fn variable(&mut self, bits: u32) -> Result<u64, StoreError> {
        let mut value = 0;
        let mut shift = 0;
        loop {
            let byte = self.byte()?;
            let payload = u64::from(byte & 0x7f);
            if shift >= bits || payload > (u64::MAX >> (64 - bits)) >> shift {
                return Err(vault_import_error("native vault varint overflow"));
            }
            value |= payload << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
        }
    }

    fn size_variable(&mut self) -> Result<usize, StoreError> {
        usize::try_from(self.variable(32)?)
            .map_err(|_| vault_import_error("native vault size overflow"))
    }

    fn size_fixed(&mut self) -> Result<usize, StoreError> {
        let bytes = self.take(4)?;
        let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        usize::try_from(count).map_err(|_| vault_import_error("native vault size overflow"))
    }

    fn count_variable(&mut self) -> Result<usize, StoreError> {
        let count = self.size_variable()?;
        self.check_count(count)
    }

    fn count_fixed(&mut self) -> Result<usize, StoreError> {
        let count = self.size_fixed()?;
        self.check_count(count)
    }

    fn check_count(&self, count: usize) -> Result<usize, StoreError> {
        if count > self.remaining.len() {
            return Err(vault_import_error("native vault count exceeds payload"));
        }
        Ok(count)
    }

    fn bytes_variable(&mut self) -> Result<(), StoreError> {
        let size = self.size_variable()?;
        self.take(size)?;
        Ok(())
    }

    fn bytes_fixed(&mut self) -> Result<(), StoreError> {
        let size = self.size_fixed()?;
        self.take(size)?;
        Ok(())
    }

    fn finish(&self) -> Result<(), StoreError> {
        if !self.remaining.is_empty() {
            return Err(vault_import_error("trailing native vault payload bytes"));
        }
        Ok(())
    }

    fn validate_entity(&mut self, format_version: u32) -> Result<(), StoreError> {
        self.variable(64)?;
        // Paged RER2 rows may intern the table name and the column names
        // independently. Match the entity codec and bound each expansion.
        match self.byte()? {
            0 => self.bytes_variable()?,
            6 => self.reference_name()?,
            _ => return Err(vault_import_error("vault dump requires table rows")),
        }
        self.variable(64)?;
        let data_type = self.byte()?;
        if !matches!(data_type, 0 | 6 | 7) {
            return Err(vault_import_error("vault dump requires rows"));
        }
        let field_count = self.count_variable()?;
        for _ in 0..field_count {
            match data_type {
                6 => self.bytes_variable()?,
                7 => self.reference_name()?,
                _ => {}
            }
            self.validate_value(0)?;
        }
        self.variable(64)?; // created_at
        self.variable(64)?; // updated_at
        let embedding_count = self.count_variable()?;
        for _ in 0..embedding_count {
            self.bytes_variable()?;
            let dimension = self.size_variable()?;
            let size = dimension
                .checked_mul(4)
                .ok_or_else(|| vault_import_error("native vault vector size overflow"))?;
            self.take(size)?;
            self.bytes_variable()?;
        }
        let reference_count = self.count_variable()?;
        for _ in 0..reference_count {
            self.variable(64)?;
            self.variable(64)?;
            self.byte()?;
            if format_version >= STORE_VERSION_V2 {
                self.bytes_variable()?;
                self.take(4)?;
                self.variable(64)?;
            }
        }
        self.variable(64)?; // sequence_id
        if format_version >= STORE_VERSION_V8 && self.byte()? != 0 {
            self.variable(64)?;
        }
        if format_version >= STORE_VERSION_V9 {
            self.variable(64)?; // xmin
            self.variable(64)?; // xmax
        }
        if format_version >= reddb_file::STORE_VERSION_V14 {
            // A versioned dump must carry the provenance flag even when
            // the row does not belong to a branch. The entity decoder
            // checks the ordering and validity of the deletion stamps.
            match self.byte()? {
                0 => {}
                1 => {
                    self.variable(64)?; // origin
                    for _ in 0..self.count_variable()? {
                        self.variable(64)?; // epoch
                        self.variable(64)?; // xid
                    }
                }
                _ => return Err(vault_import_error("invalid branch provenance flag")),
            }
        }
        self.finish()
    }

    fn reference_name(&mut self) -> Result<(), StoreError> {
        let mut offset = 0;
        let name = reddb_file::native_value::NativeReader::new(self.remaining, &mut offset)
            .with_reference_names(self.reference_names)
            .reference_name()
            .map_err(|_| vault_import_error("invalid reference name offset"))?;
        self.take(offset)?;
        self.charge_expansion(name.len())
    }

    fn charge_expansion(&mut self, bytes: usize) -> Result<(), StoreError> {
        self.expansion_bytes = self
            .expansion_bytes
            .checked_add(bytes)
            .filter(|size| *size <= VAULT_IMPORT_EXPANSION_BYTES_MAX)
            .ok_or_else(|| vault_import_error("native vault value expansion exceeds limit"))?;
        Ok(())
    }

    fn validate_value(&mut self, depth: u32) -> Result<(), StoreError> {
        vault_import_depth(depth)?;
        match self.byte()? {
            0 => {}
            1 | 27 => {
                self.take(1)?;
            }
            2..=4 | 7 | 8 | 21 | 26 | 29 | 32 | 36 | 43 => {
                self.take(8)?;
            }
            5 | 6 | 12 | 14 | 15 | 19 | 20 | 46 | 48..=50 | 52 => {
                self.bytes_variable()?;
            }
            9 => {
                let version = self.byte()?;
                self.take(if version == 4 { 4 } else { 16 })?;
            }
            10 => {
                self.take(6)?;
            }
            11 => {
                let dimension = self.size_variable()?;
                let size = dimension
                    .checked_mul(4)
                    .ok_or_else(|| vault_import_error("native vault vector size overflow"))?;
                self.take(size)?;
            }
            13 | 31 => {
                self.take(16)?;
            }
            16 | 17 | 45 => {
                self.bytes_variable()?;
                self.take(8)?;
            }
            18 | 38 | 41 => {
                self.take(3)?;
            }
            22 | 24 | 25 | 30 | 34 | 35 | 42 | 47 => {
                self.take(4)?;
            }
            23 | 40 => {
                self.take(5)?;
            }
            28 => {
                let count = self.count_variable()?;
                for _ in 0..count {
                    self.validate_value(depth + 1)?;
                }
            }
            33 | 37 | 39 => {
                self.take(2)?;
            }
            44 => {
                self.bytes_variable()?;
                self.bytes_variable()?;
            }
            51 => {
                self.bytes_variable()?;
                self.take(9)?;
            }
            tag @ 0xd0..=0xd5 => {
                self.reference_name()?;
                if tag & 1 == 0 {
                    self.take(8)?;
                } else {
                    self.variable(64)?;
                }
            }
            0xd6..=0xd8 => {
                self.bytes_variable()?;
                self.variable(64)?;
            }
            0xda | 0xdb => {
                self.variable(64)?;
            }
            tag @ 0xdc..=0xdf => {
                let count = self.count_variable()?;
                self.charge_expansion(count.saturating_mul(std::mem::size_of::<Value>()))?;
                if tag >= 0xde {
                    self.take(count.saturating_mul(8))?;
                } else {
                    for _ in 0..count {
                        self.variable(64)?;
                    }
                }
            }
            0x85 | 0x86 => {
                let original_size = self.size_variable()?;
                self.charge_expansion(original_size)?;
                self.bytes_variable()?;
            }
            _ => return Err(vault_import_error("unknown native vault value tag")),
        }
        Ok(())
    }

    fn validate_metadata_value(&mut self, depth: u32) -> Result<(), StoreError> {
        vault_import_depth(depth)?;
        let tag = self.byte()?;
        match tag {
            0 => {}
            1 => {
                self.take(1)?;
            }
            2 | 3 | 8 => {
                self.take(8)?;
            }
            4 | 5 => self.bytes_fixed()?,
            6 | 7 => {
                let count = self.count_fixed()?;
                for _ in 0..count {
                    if tag == 7 {
                        self.bytes_fixed()?;
                    }
                    self.validate_metadata_value(depth + 1)?;
                }
            }
            9 => {
                self.take(16)?;
            }
            10 => self.validate_metadata_reference()?,
            11 => {
                let count = self.count_fixed()?;
                for _ in 0..count {
                    self.validate_metadata_reference()?;
                }
            }
            _ => return Err(vault_import_error("unknown native vault metadata tag")),
        }
        Ok(())
    }

    fn validate_metadata_reference(&mut self) -> Result<(), StoreError> {
        if self.byte()? > 4 {
            return Err(vault_import_error(
                "unknown native vault metadata reference",
            ));
        }
        self.bytes_fixed()?;
        self.take(8)?;
        Ok(())
    }
}

fn vault_import_depth(depth: u32) -> Result<(), StoreError> {
    if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        return Err(vault_import_error(
            "native vault nesting exceeds depth limit",
        ));
    }
    Ok(())
}

fn vault_import_error(message: &str) -> StoreError {
    StoreError::Serialization(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vault_import_validation_preserves_v8_v9_and_current_records() {
        let mut row = RowData::new(Vec::new());
        row.named = Some(Box::new(HashMap::from([
            ("key".into(), Value::text("token")),
            ("value".into(), Value::Secret(vec![1, 2, 3])),
            ("version".into(), Value::Integer(1)),
            ("tombstone".into(), Value::Boolean(false)),
            ("op".into(), Value::text("put")),
            ("_vault_tenant".into(), Value::text("acme")),
        ])));
        let mut entity = UnifiedEntity::new(
            EntityId::new(5),
            EntityKind::TableRow {
                table: "app".into(),
                row_id: 5,
            },
            EntityData::Row(row),
        );
        entity.created_at = 10;
        entity.updated_at = 20;
        entity.sequence_id = 30;
        entity.set_logical_id(EntityId::new(7));
        entity
            .embeddings_mut()
            .push(EmbeddingSlot::new("slot", vec![1.0, 2.0], "model"));
        entity.cross_refs_mut().push(CrossRef::new(
            EntityId::new(5),
            EntityId::new(8),
            "other",
            RefType::RelatedTo,
        ));
        let metadata = Metadata::with_fields(HashMap::from([(
            "tags".into(),
            MetadataValue::Array(vec![MetadataValue::Object(HashMap::from([(
                "scope".into(),
                MetadataValue::String("backup".into()),
            )]))]),
        )]));
        for (format_version, branched) in [
            (STORE_VERSION_V8, false),
            (STORE_VERSION_V9, false),
            (STORE_VERSION_CURRENT, false),
            (STORE_VERSION_CURRENT, true),
        ] {
            if branched {
                entity.set_branch_origin(3);
                entity.set_branch_xmax(4, 101);
                entity.set_branch_xmax(5, 102);
            }
            let bytes =
                UnifiedStore::serialize_entity_record(&entity, Some(&metadata), format_version);
            let (decoded, metadata) =
                UnifiedStore::deserialize_vault_entity_record(&bytes, format_version)
                    .expect("valid versioned native record");
            assert_eq!(decoded.branch_version(), entity.branch_version());
            assert_eq!(
                UnifiedStore::serialize_entity_record(&decoded, metadata.as_ref(), format_version),
                bytes,
            );
            let frame = reddb_file::decode_native_entity_record_frame(&bytes)
                .expect("frame")
                .expect("native frame");
            for size in 0..frame.entity.len() {
                let truncated = reddb_file::native_store::encode_native_record_with_names(
                    &frame.entity[..size],
                    Some(frame.metadata),
                    frame.reference_names,
                );
                assert!(
                    UnifiedStore::deserialize_vault_entity_record(&truncated, format_version)
                        .is_err(),
                    "format {format_version}, truncated at {size}",
                );
            }
        }
    }
}
