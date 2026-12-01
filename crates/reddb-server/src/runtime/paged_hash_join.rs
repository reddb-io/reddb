//! Fixed-width keys of a document HASH projection for indexed joins.
use super::*;
use reddb_engine::query::runtime::values::{runtime_value_number, runtime_value_text_cow};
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
    join_identity(hash_identity, 2, b"document-hash-join-numeric-text-v2")
}

fn join_identity(
    hash_identity: &SecondaryIndexIdentity,
    codec_version: u32,
    domain: &[u8],
) -> SecondaryIndexIdentity {
    let mut definition = Sha256::new();
    definition.update(domain);
    definition.update(hash_identity.definition);
    SecondaryIndexIdentity {
        codec_version,
        definition: definition.finalize().into(),
    }
}

pub(in crate::runtime) fn join_hash_key(value: &Value) -> Option<JoinHashKey> {
    // Keep the class precedence of runtime_join_lookup_key. UTF-8 bytes
    // preserve its case and normalization semantics.
    if let Some(number) = runtime_value_number(value) {
        Some(JoinHashKey::Number(number.to_bits()))
    } else if matches!(value, Value::Boolean(_)) {
        None
    } else {
        runtime_value_text_cow(value)
            .map(|text| JoinHashKey::Text(Sha256::digest(text.as_bytes()).into()))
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
        let posting = if fields.contains(column) {
            let Some(value) = crate::document_body::read_body_field(body, column) else {
                return uncovered(key);
            };
            join_hash_key(&value)
        } else {
            field(column).and_then(join_hash_key)
        };
        Ok(posting.map(|value| write_posting_key(value, key).len()))
    }
}

fn write_posting_key(value: JoinHashKey, key: &mut [u8]) -> &[u8] {
    match value {
        JoinHashKey::Number(bits) => {
            key[0] = 1;
            key[1..9].copy_from_slice(&bits.to_le_bytes());
            &key[..9]
        }
        JoinHashKey::Text(digest) => {
            key[0] = 2;
            key[1..33].copy_from_slice(&digest);
            &key[..33]
        }
    }
}

impl RuntimeHashIndex {
    pub(super) fn join_postings(
        &self,
        keys: &[JoinHashKey],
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
        let Some(reservation) = runtime.try_reserve_query_buffer(
            POSTINGS_MAX * std::mem::size_of::<(JoinHashKey, EntityId)>(),
        ) else {
            return Ok(None);
        };
        let generation = self.generation.load(Ordering::Acquire);
        let store = runtime.db().store();
        let index = store.secondary_index_unfenced(&self.collection, name, identity);
        // V1 has the same numeric representation and coverage marker, but
        // cannot establish absence of text. Never reuse it to publish V2.
        let index = index.or_else(|| {
            if keys.iter().all(|key| matches!(key, JoinHashKey::Number(_))) {
                let numeric_identity =
                    join_identity(&self.identity, 1, b"document-hash-join-numeric-v1");
                store.secondary_index_unfenced(&self.collection, name, &numeric_identity)
            } else {
                None
            }
        });
        let Some(index) = index else {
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
        let mut key_bytes = [0; 33];
        for &key in keys {
            let mut cursor = index
                .candidates(write_posting_key(key, &mut key_bytes))
                .map_err(storage_error)?;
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
