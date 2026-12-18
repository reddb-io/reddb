//! Relocate only physical addresses inside the authoritative catalog record.
use super::*;
use crate::runtime::{table_projection_key, verify_table_projection};
use crate::storage::{unified::UnifiedStore, UnifiedEntity};

#[derive(Default)]
pub(super) struct InternalMetadata {
    pub root: u32,
    pub physical: Option<Record>,
    // Projection addresses belong to the old file. A compacted primary
    // generates its own frames on the next eligible checkpoint.
    pub cleared_projections: BTreeMap<Vec<u8>, Vec<u8>>,
}

pub(super) struct Record {
    pub key: Vec<u8>,
    entity: UnifiedEntity,
    metadata: Option<crate::storage::unified::metadata::Metadata>,
    version: u32,
}

pub(super) fn read(source: &Arc<Source>, catalog: &Catalog) -> Result<InternalMetadata> {
    let Some(root) = catalog
        .roots
        .iter()
        .find(|root| root.collection == "red.storage.metadata")
    else {
        return Ok(InternalMetadata::default());
    };
    if root.root_page == 0 {
        return Ok(InternalMetadata::default());
    }
    let tree = source.tree(root.root_page)?;
    let mut cursor = tree.cursor_first()?;
    let mut latest = InternalMetadata {
        root: root.root_page,
        ..Default::default()
    };
    // Keep only keys until we know the winning row. Never claim retired
    // frames from an older copy left by an interrupted metadata upsert.
    let mut projections: BTreeMap<_, _> = catalog
        .roots
        .iter()
        .map(|root| (table_projection_key(&root.collection), None))
        .collect();
    while let Some((key, value)) = cursor.next_with_budget(32 * 1024 * 1024)? {
        let (entity, metadata) =
            UnifiedStore::deserialize_entity_record(&value, catalog.header.format_version)?;
        let Some(row) = entity.data.as_row() else {
            continue;
        };
        let Some(reddb_types::Value::Text(name)) = row.get_field("key") else {
            continue;
        };
        if let Some(slot) = projections.get_mut(&**name) {
            *slot = Some(key);
            continue;
        }
        if &**name != "physical" {
            continue;
        }
        // Physical identities are monotonically ordered; latest record wins,
        // matching the runtime's interrupted upsert recovery semantics.
        latest.physical = Some(Record {
            key,
            entity,
            metadata,
            version: catalog.header.format_version,
        });
    }
    for key in projections.into_values().flatten() {
        let value = tree
            .get_with_budget(&key, 32 * 1024 * 1024)?
            .ok_or("missing SQL projection record")?;
        let (entity, metadata) =
            UnifiedStore::deserialize_entity_record(&value, catalog.header.format_version)?;
        let record = Record {
            key,
            entity,
            metadata,
            version: catalog.header.format_version,
        };
        let document = record.document()?;
        if document.is_empty() {
            continue;
        }
        verify_table_projection(document, |location| {
            let length = location.length as usize;
            let mut bytes = Vec::with_capacity(length);
            let mut id = location.page_id;
            while bytes.len() < length {
                source.claim(id)?;
                let page = source.raw_page(id, true)?;
                ensure(
                    page.page_type()? == PageType::ColumnBlock,
                    "invalid SQL projection page type",
                )?;
                let take = (length - bytes.len()).min(page.content().len());
                bytes.extend_from_slice(&page.content()[..take]);
                id = id.checked_add(1).ok_or("SQL projection page overflow")?;
            }
            Ok(bytes)
        })?;
        latest
            .cleared_projections
            .insert(record.key.clone(), record.rewrite(String::new())?);
    }
    Ok(latest)
}

impl InternalMetadata {
    pub fn document(&self) -> Result<Option<&str>> {
        self.physical.as_ref().map(Record::document).transpose()
    }
}

impl Record {
    fn document(&self) -> Result<&str> {
        match self
            .entity
            .data
            .as_row()
            .and_then(|row| row.get_field("value"))
        {
            Some(reddb_types::Value::Text(value)) => Ok(value),
            _ => Err("invalid internal metadata record".into()),
        }
    }

    pub fn rewrite(mut self, document: String) -> Result<Vec<u8>> {
        let crate::storage::EntityData::Row(row) = &mut self.entity.data else {
            return Err("physical metadata is not a row".into());
        };
        let value = reddb_types::Value::text(document);
        if let Some(named) = &mut row.named {
            named.insert("value".into(), value.clone());
        }
        if let Some(schema) = &row.schema {
            let index = schema
                .iter()
                .position(|name| name == "value")
                .ok_or("physical metadata has no value column")?;
            row.columns[index] = value;
        }
        Ok(UnifiedStore::serialize_entity_record(
            &self.entity,
            self.metadata.as_ref(),
            self.version,
        ))
    }
}
