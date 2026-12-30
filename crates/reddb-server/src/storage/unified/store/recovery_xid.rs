use super::*;

pub(super) struct RecoveryXidSummary {
    pub high_water_mark: u64,
    pub roots: std::collections::BTreeMap<String, u32>,
}

impl UnifiedStore {
    pub(super) fn base_xid_high_water_mark(
        &self,
        collections: &HashMap<String, Arc<SegmentManager>>,
        reserved: &HashMap<String, reddb_engine::storage::manager::BackingReservation<'_>>,
    ) -> Option<u64> {
        let summary = self.recovery_xid_summary.read();
        for (name, manager) in collections {
            let root = match reserved.get(name) {
                Some(reservation) => reservation.root_page(),
                None => manager.backing_root_page(),
            };
            if let Some(root) = root {
                if summary.as_ref()?.roots.get(name) != Some(&root) {
                    return None;
                }
            }
        }
        Some(
            summary
                .as_ref()
                .map_or(0, |summary| summary.high_water_mark),
        )
    }

    pub(crate) fn startup_xid_high_water_mark(&self) -> Option<u64> {
        self.base_xid_high_water_mark(&self.resident.collections.read(), &HashMap::new())
    }

    pub(crate) fn remember_startup_xid_high_water_mark(&self, high_water_mark: u64) {
        assert!(self.snapshot_manager.get().is_none());
        let roots = self
            .resident
            .collections
            .read()
            .iter()
            .filter_map(|(name, manager)| {
                manager.backing_root_page().map(|root| (name.clone(), root))
            })
            .collect();
        *self.recovery_xid_summary.write() = Some(RecoveryXidSummary {
            high_water_mark,
            roots,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_catalog_reuses_complete_identity_scan_for_xid_floor() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("legacy.rdb");
        {
            let store = UnifiedStore::open(&path).expect("");
            store.create_collection("rows").expect("");
            store.create_collection("other").expect("");
            let mut deleted = UnifiedEntity::table_row(EntityId::new(1), "rows", 1, vec![]);
            deleted.xmin = 8000;
            deleted.xmax = 12000;
            store.insert("rows", deleted).expect("");
            let mut later = UnifiedEntity::table_row(EntityId::new(2), "other", 2, vec![]);
            later.xmin = 90000;
            store.insert("other", later).expect("");
            store.persist().expect("");
        }
        let config = UnifiedStoreConfig {
            page_cache_slots: Some(8),
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("");
            assert_eq!(store.startup_xid_high_water_mark(), Some(90000));
            let mut overlay = UnifiedEntity::table_row(EntityId::new(3), "rows", 3, vec![]);
            overlay.xmin = 100000;
            store.insert("rows", overlay).expect("");
            store.persist().expect("");
        }
        let store = UnifiedStore::open_with_config(&path, config).expect("");
        assert_eq!(store.startup_xid_high_water_mark(), Some(100000));
    }

    #[test]
    fn xid_summary_preserves_imported_and_deleted_headers_across_reopen() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("headers.rdb");
        let config = UnifiedStoreConfig {
            page_cache_slots: Some(32),
            resident_memory_bytes_max: Some(2 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        };
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("");
        store.create_collection("rows").expect("");
        let mut old = UnifiedEntity::table_row(EntityId::new(1), "rows", 1, vec![]);
        old.xmin = 8000;
        old.xmax = 12000;
        store.insert("rows", old).expect("");
        store.persist().expect("");
        assert_eq!(store.startup_xid_high_water_mark(), Some(12000));
        drop(store);

        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("");
        assert_eq!(store.startup_xid_high_water_mark(), Some(12000));
        let mut imported = UnifiedEntity::table_row(EntityId::new(2), "rows", 2, vec![]);
        imported.xmin = 90000;
        store.insert("rows", imported).expect("");
        store.persist().expect("");
        assert_eq!(store.startup_xid_high_water_mark(), Some(90000));
        assert!(store.delete("rows", EntityId::new(1)).expect(""));
        assert!(store.delete("rows", EntityId::new(2)).expect(""));
        store.persist().expect("");
        drop(store);
        let reopened = UnifiedStore::open_with_config(&path, config).expect("");
        assert_eq!(reopened.startup_xid_high_water_mark(), Some(90000));
    }
}
