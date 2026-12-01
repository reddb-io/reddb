//! A numeric key projection of a document HASH index for indexed joins.
use super::*;
use crate::storage::unified::hash_index::JoinHashCandidates;
use reddb_engine::query::runtime::values::runtime_value_number;
use reddb_types::Value;
use std::sync::atomic::Ordering;

const UNCOVERED: [u8; 1] = [0];
const POSTINGS_MAX: usize = 256;
pub(in crate::runtime) const PROBE_KEYS_MAX: usize = 64;

pub(in crate::runtime) fn join_storage_name(index: &str) -> String {
    format!(
        "\0reddb/document-hash-join/{}",
        hex::encode(Sha256::digest(index))
    )
}

pub(super) fn projection_identity(
    hash_identity: &SecondaryIndexIdentity,
) -> SecondaryIndexIdentity {
    let mut definition = Sha256::new();
    definition.update(b"document-hash-join-numeric-v1");
    definition.update(hash_identity.definition);
    SecondaryIndexIdentity {
        codec_version: 1,
        definition: definition.finalize().into(),
    }
}

pub(super) struct JoinProjection(pub(super) Arc<HashProjection>);

impl JoinProjection {
    pub(super) fn supports(column: &str) -> bool {
        !column.contains('.')
            && !matches!(
                column,
                "body"
                    | "rid"
                    | "entity_id"
                    | "collection"
                    | "kind"
                    | "tenant"
                    | "created_at"
                    | "updated_at"
                    | "red_collection"
                    | "red_kind"
            )
    }
}

impl SecondaryIndexProjector for JoinProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        // Retained versions can still be visible (for example an aborted
        // delete). Leave visibility to the reader's snapshot.
        let uncovered = |key: &mut [u8]| {
            key[0] = UNCOVERED[0];
            Ok(Some(UNCOVERED.len()))
        };
        let EntityData::Row(row) = &entity.data else {
            return uncovered(key);
        };
        let schema = row.schema.as_ref().or(self.0.schema.as_ref());
        let field = |name: &str| {
            row.get_field(name).or_else(|| {
                let position = schema?.iter().position(|column| column == name)?;
                row.columns.get(position)
            })
        };
        let Some(Value::Json(body)) = field("body") else {
            return uncovered(key);
        };
        let Some(fields) = crate::document_body::container_field_names(body) else {
            return uncovered(key);
        };
        // Literal dotted keys can shadow the alias-qualified field in the
        // executor. Legacy JSON and ambiguous rows make the batch ineligible.
        if fields.iter().any(|name| name.contains('.'))
            || row.iter_fields().any(|(name, _)| name.contains('.'))
            || schema.is_some_and(|names| names.iter().any(|name| name.contains('.')))
        {
            return uncovered(key);
        }
        let column = &self.0.columns[0];
        let number = if fields.contains(column) {
            let Some(value) = crate::document_body::read_body_field(body, column) else {
                return uncovered(key);
            };
            runtime_value_number(&value)
        } else {
            field(column).and_then(runtime_value_number)
        };
        Ok(number.map(|value| {
            let bytes = posting_key(value.to_bits());
            key[..bytes.len()].copy_from_slice(&bytes);
            bytes.len()
        }))
    }
}

fn posting_key(bits: u64) -> [u8; 9] {
    let mut key = [1; 9];
    key[1..].copy_from_slice(&bits.to_le_bytes());
    key
}

impl RuntimeHashIndex {
    pub(super) fn join_postings(
        &self,
        keys: &[u64],
    ) -> Result<Option<JoinHashCandidates>, HashIndexError> {
        let Some((name, identity)) = &self.join_index else {
            return Ok(None);
        };
        if keys.len() > PROBE_KEYS_MAX {
            return Ok(None);
        }
        let Some(inner) = self.runtime.upgrade() else {
            return Err(read_error("runtime closed"));
        };
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let Some(reservation) =
            runtime.try_reserve_query_buffer(POSTINGS_MAX * std::mem::size_of::<(u64, EntityId)>())
        else {
            return Ok(None);
        };
        let generation = self.generation.load(Ordering::Acquire);
        let store = runtime.db().store();
        let Some(index) = store.secondary_index_unfenced(&self.collection, name, identity) else {
            return Ok(None);
        };
        {
            // This projection currently covers only a published base. The
            // ordinary HASH overlay has different key semantics.
            let overlay = self.overlay.read();
            if !overlay.is_authoritative()
                || !overlay.touched.is_empty()
                || !self.retired.read().is_empty()
            {
                return Ok(None);
            }
        }
        if index
            .candidates(&UNCOVERED)
            .map_err(storage_error)?
            .next_id()
            .map_err(storage_error)?
            .is_some()
        {
            return Ok(None);
        }
        let mut postings = Vec::with_capacity(POSTINGS_MAX);
        for &key in keys {
            let mut cursor = index.candidates(&posting_key(key)).map_err(storage_error)?;
            while let Some(id) = cursor.next_id().map_err(storage_error)? {
                if postings.len() == POSTINGS_MAX {
                    return Ok(None);
                }
                postings.push((key, id));
            }
        }
        if self.generation.load(Ordering::Acquire) != generation {
            return Ok(None);
        }
        Ok(Some(JoinHashCandidates {
            postings,
            _reservation: Box::new(reservation),
        }))
    }
}
