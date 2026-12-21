//! Streaming recovery of the existing native store dump.
//!
//! Hosts rebuild their own collection managers, derived indexes and catalog.
//! Callbacks must populate a private recovery target: an error can follow an
//! earlier callback, so a partially restored target must never be published.
use super::{
    entity::UnifiedEntity,
    entity_codec::SnapshotRowDecodeContext,
    metadata::Metadata,
    metadata_codec::{
        deserialize_entity_frame_with_context, deserialize_entity_record,
        deserialize_entity_record_with_context,
    },
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub trait SnapshotVisitor {
    fn collection(&mut self, name: &str) -> Result<(), String>;
    /// A collection header exposes the persisted record count before visiting
    /// its contents. Existing visitors can continue to use `collection`.
    fn collection_with_count(&mut self, name: &str, _entity_count: u32) -> Result<(), String> {
        self.collection(name)
    }
    /// Opt-in hook allowing private store restoration to receive pre-compacted
    /// columnar rows (aligned with declared table schemas when available in V10+
    /// auxiliary metadata) and flush each collection as one batch.
    fn accepts_precompacted_rows(&self) -> bool {
        false
    }
    /// Called immediately after `collection_with_count` when pre-peeked V10+
    /// contracts declare a unique column schema for the collection.
    fn declared_schema(&mut self, _collection: &str, _schema: Arc<Vec<String>>) {}
    fn entity(
        &mut self,
        collection: &str,
        entity: UnifiedEntity,
        metadata: Option<Metadata>,
    ) -> Result<(), String>;
    /// Called after every entity in the current collection has been visited.
    fn finish_collection(&mut self, _name: &str) -> Result<(), String> {
        Ok(())
    }
    fn verified_uuid_table(&mut self, _name: &str, _signature: [u8; 32]) {}
    fn cross_ref(&mut self, cross_ref: reddb_file::NativeDumpCrossRef) -> Result<(), String>;
    fn auxiliary(&mut self, bytes: &[u8]) -> Result<(), String>;
}

/// Fast O(N_records) framing-only pre-scan for V10+ snapshots that locates the
/// trailing `auxiliary` collection-contract blob before decoding collection
/// records. Any parse or framing error is silently ignored so the authoritative
/// main pass reports the canonical error at its exact offset.
fn peek_snapshot_declared_schemas(bytes: &[u8], version: u32) -> HashMap<String, Arc<Vec<String>>> {
    let mut schemas = HashMap::new();
    if version < reddb_file::STORE_VERSION_V10 {
        return schemas;
    }
    let mut pos = 8usize;
    let Ok(collection_count) = reddb_file::decode_native_dump_count(bytes, &mut pos) else {
        return schemas;
    };
    if check_count(collection_count, bytes, pos, 2).is_err() {
        return schemas;
    }
    for _ in 0..collection_count {
        let Ok(collection) = reddb_file::decode_native_dump_collection_header(bytes, &mut pos)
        else {
            return schemas;
        };
        if check_count(collection.entity_count, bytes, pos, 4).is_err() {
            return schemas;
        }
        for _ in 0..collection.entity_count {
            if reddb_file::decode_native_dump_entity_record(bytes, &mut pos).is_err() {
                return schemas;
            }
        }
    }
    if pos < bytes.len() {
        let Ok(ref_count) = reddb_file::decode_native_dump_count(bytes, &mut pos) else {
            return schemas;
        };
        if check_count(ref_count, bytes, pos, 4).is_err() {
            return schemas;
        }
        for _ in 0..ref_count {
            if reddb_file::decode_native_dump_cross_ref(bytes, &mut pos).is_err() {
                return schemas;
            }
        }
    }
    if pos >= bytes.len() {
        return schemas;
    }
    let Ok(auxiliary) = reddb_file::decode_native_dump_entity_record(bytes, &mut pos) else {
        return schemas;
    };
    if auxiliary.first() != Some(&b'[') {
        return schemas;
    }
    let Ok(contracts) = crate::catalog::codec::deserialize_collection_contracts(auxiliary) else {
        return schemas;
    };
    for contract in contracts {
        if contract.name.starts_with("red.") || contract.name.starts_with("red_") {
            continue;
        }
        if contract.declared_columns.is_empty() {
            continue;
        }
        let cols: Vec<String> = contract
            .declared_columns
            .into_iter()
            .map(|c| c.name)
            .collect();
        if cols.iter().collect::<HashSet<_>>().len() != cols.len() {
            continue;
        }
        schemas.insert(contract.name, Arc::new(cols));
    }
    schemas
}

/// Validate integrity before visiting collections, then decode one record at a
/// time. Empty collections and the optional legacy tails retain native behavior.
pub fn visit_snapshot(bytes: &[u8], visitor: &mut impl SnapshotVisitor) -> Result<u32, String> {
    let version = reddb_file::decode_native_store_header(bytes).map_err(|err| err.to_string())?;
    let payload =
        reddb_file::native_store_payload_decoded(bytes, version).map_err(|err| err.to_string())?;
    let bytes = payload.as_ref();
    let use_precompacted = visitor.accepts_precompacted_rows();
    let declared_schemas = if use_precompacted {
        peek_snapshot_declared_schemas(bytes, version)
    } else {
        HashMap::new()
    };
    let mut decode_ctx = SnapshotRowDecodeContext::default();
    let mut position = 8;
    let count = reddb_file::decode_native_dump_count(bytes, &mut position)
        .map_err(|err| err.to_string())?;
    // Each collection header has at least a name length and an entity count.
    check_count(count, bytes, position, 2)?;
    let is_compact = matches!(
        version,
        reddb_file::native_store::COMPACT_SNAPSHOT_VERSION
            | reddb_file::native_store::FOREIGN_KEY_SNAPSHOT_VERSION
    );
    for _ in 0..count {
        let collection = reddb_file::decode_native_dump_collection_header(bytes, &mut position)
            .map_err(|err| err.to_string())?;
        visitor.collection_with_count(&collection.name, collection.entity_count)?;
        if use_precompacted {
            let canonical = super::system_collection_names::canonical_or_self(&collection.name);
            let declared = declared_schemas.get(canonical).cloned();
            if let Some(ref schema) = declared {
                visitor.declared_schema(canonical, Arc::clone(schema));
            }
            decode_ctx.reset_collection(canonical, declared);
        }
        // V7+ records have a u32 length; legacy entities use at least one byte.
        check_count(
            collection.entity_count,
            bytes,
            position,
            if version >= 7 { 4 } else { 1 },
        )?;
        let mut names = reddb_file::native_store::SnapshotNamesReader::default();
        for _ in 0..collection.entity_count {
            let (entity, metadata) = if version >= reddb_file::STORE_VERSION_V7 {
                let record = reddb_file::decode_native_dump_entity_record(bytes, &mut position)
                    .map_err(|err| err.to_string())?;
                if is_compact {
                    let frame = names.frame(record).map_err(|err| err.to_string())?;
                    if use_precompacted {
                        deserialize_entity_frame_with_context(
                            frame,
                            reddb_file::STORE_VERSION_V14,
                            &mut decode_ctx,
                        )
                    } else {
                        super::metadata_codec::deserialize_entity_frame(
                            frame,
                            reddb_file::STORE_VERSION_V14,
                        )
                    }
                } else if use_precompacted {
                    deserialize_entity_record_with_context(record, version, &mut decode_ctx)
                } else {
                    deserialize_entity_record(record, version)
                }
                .map_err(|err| format!("Entity record deserialization error: {err}"))?
            } else {
                (
                    super::entity_codec::read_entity_binary(bytes, &mut position, version)
                        .map_err(|err| err.to_string())?,
                    None,
                )
            };
            visitor.entity(&collection.name, entity, metadata)?;
        }
        visitor.finish_collection(&collection.name)?;
    }
    if position < bytes.len() {
        let count = reddb_file::decode_native_dump_count(bytes, &mut position)
            .map_err(|err| err.to_string())?;
        // Source, target, type and target-collection length are each >= 1 byte.
        check_count(count, bytes, position, 4)?;
        for _ in 0..count {
            let cross_ref = reddb_file::decode_native_dump_cross_ref(bytes, &mut position)
                .map_err(|err| err.to_string())?;
            visitor.cross_ref(cross_ref)?;
        }
    }
    if version >= reddb_file::STORE_VERSION_V10 && position < bytes.len() {
        let auxiliary = reddb_file::decode_native_dump_entity_record(bytes, &mut position)
            .map_err(|err| err.to_string())?;
        if !auxiliary.is_empty() {
            visitor.auxiliary(auxiliary)?;
        }
        if let Some(tables) =
            reddb_file::native_resume::decode_verified_uuid_tables(&bytes[position..], count)
        {
            for (name, signature) in tables {
                visitor.verified_uuid_table(&name, signature);
            }
        }
    }
    Ok(version)
}

fn check_count(count: u32, bytes: &[u8], position: usize, size_min: usize) -> Result<(), String> {
    if u64::from(count) > (bytes.len().saturating_sub(position) / size_min) as u64 {
        return Err("snapshot count exceeds the remaining payload".into());
    }
    Ok(())
}
