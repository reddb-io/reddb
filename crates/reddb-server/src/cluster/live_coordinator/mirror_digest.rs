use super::*;

impl LiveClusterCoordinator {
    pub(super) fn mirror_digest(
        &self,
        runtime: &RedDBRuntime,
        store: &UnifiedStore,
        wire: &WireRangeOwnership,
        term: u64,
    ) -> Option<(u64, Vec<u8>)> {
        let coll = store.get_collection(&wire.collection)?;
        // V11..V14 have identical ordinary table rows after decoding. The
        // V14 provenance tail is optional and plain_entity rejects branches.
        if !(reddb_file::STORE_VERSION_V11..=reddb_file::STORE_VERSION_V14)
            .contains(&store.format_version())
        {
            let rows = self.snapshot_rows(store, wire, term).ok()?;
            return Some((
                rows.len() as u64,
                digests(runtime, &rows, &BTreeSet::new())?.0,
            ));
        }

        // Keep owned copies until the scan releases its locks. Text shares its
        // backing storage and only the normalized image needs serialization.
        let mut rows = Vec::new();
        self.scan_snapshot_range(&coll, wire, |entity| rows.push(entity.clone()))
            .ok()?;
        let count = rows.len() as u64;
        let entities = rows.into_iter().map(|entity| {
            if !plain_entity(&entity, &wire.collection)
                || !matches!(&entity.data, crate::storage::EntityData::Row(_))
            {
                return None;
            }
            let metadata = Self::snapshot_metadata(&coll, entity.id).ok()?;
            Some((entity, metadata))
        });
        let (digest, _) = digest_entities(runtime, entities, &BTreeSet::new())?;
        Some((count, digest))
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::tests::two_mirrored_ranges;
    use super::*;
    use crate::storage::{Metadata, MetadataValue};

    #[test]
    fn mirror_digest_matches_snapshot_with_metadata_and_large_text() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY, payload TEXT)"#)
            .unwrap();
        rt.execute_query(&format!(
            r#"INSERT INTO "kv" (id, payload) VALUES (2, '{}'), (3, 'b'), (6, 'c'), (12, 'd')"#,
            "x".repeat(100_000)
        ))
        .unwrap();
        let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
        let store = rt.db().store();
        for (range, version) in [
            (lower, reddb_file::STORE_VERSION_V11),
            (upper, reddb_file::STORE_VERSION_V14),
        ] {
            store.set_format_version(version);
            let wire = WireRangeOwnership::from_range(&range);
            let check = || {
                let rows = peer.snapshot_rows(&store, &wire, 1).unwrap();
                let digest = digests(&rt, &rows, &BTreeSet::new()).unwrap().0;
                let actual = peer.mirror_digest(&rt, &store, &wire, 1).unwrap();
                assert_eq!(actual, (rows.len() as u64, digest));
                (rows, actual)
            };
            let (rows, before) = check();
            assert_eq!(rows.len(), 2);
            let mut metadata = Metadata::new();
            metadata.set("rank", MetadataValue::Int(7));
            store
                .set_metadata("kv", EntityId::new(rows[0].entity_id), metadata)
                .unwrap();
            let (_, after) = check();
            assert_ne!(before, after);
        }
    }
}
