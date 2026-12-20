//! Publish an unversioned keyed replacement and its metadata in one WAL batch.

use super::commit::{StoreWalAction, StoreWalCaptureGuard};
use super::*;

/// Result of staging an unversioned keyed row write (insert or replacement +
/// optional metadata) in memory under caller-held `vault_publication_lock`
/// without awaiting `fdatasync` yet (`B-48`).
pub(crate) struct StagedKeyedRow {
    pub(crate) id: EntityId,
    pub(crate) wal_actions: Vec<StoreWalAction>,
    pub(crate) entity_bytes: Vec<u8>,
    pub(crate) metadata_json: Option<reddb_wire::replication::ChangeRecordJsonValue>,
    pub(crate) rollback_before: Option<StoreWalAction>,
}

impl UnifiedStore {
    /// Execute a boot-time configuration seeding closure (`set_config_tree`,
    /// `heal_critical_keys`, `apply_config_file`) inside a single captured WAL
    /// commit instead of issuing one synchronous WAL fsync per leaf key.
    pub(crate) fn with_batched_config_seed<T>(
        &self,
        f: impl FnOnce() -> T,
    ) -> Result<T, StoreError> {
        if self.is_read_only() || Self::deferred_store_wal_capture_active() {
            return Ok(f());
        }
        let _publication = self.vault_publication_lock.lock();
        let session = self
            .config
            .embedded_wal_path
            .as_deref()
            .map(|path| {
                self.embedded_commit_session
                    .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path))
            })
            .or_else(|| self.embedded_commit_session.get());
        if let Some(session) = session {
            session
                .check()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        let capture = StoreWalCaptureGuard::begin(session);
        let (out, needs_registry_flush) = self.with_deferred_paged_registry_flush(f);
        let actions = capture.finish();
        if !actions.actions.is_empty() {
            self.finish_paged_write(actions.actions)?;
        }
        if needs_registry_flush {
            self.flush_paged_registry()?;
        }
        Ok(out)
    }

    /// Publish the boot-time `system.*` replacements together, retaining the
    /// prior rows for rollback if the embedded WAL publication fails.
    pub(crate) fn write_system_config_batch(
        &self,
        rows: Vec<(UnifiedEntity, Vec<EntityId>)>,
    ) -> Result<(), StoreError> {
        assert!(!Self::deferred_store_wal_capture_active());
        let _publication = self.vault_publication_lock.lock();
        let path = self
            .config
            .embedded_wal_path
            .as_deref()
            .expect("embedded system config");
        let session = self
            .embedded_commit_session
            .get_or_init(|| crate::storage::EmbeddedRdbArtifact::group_commit_session(path));
        session
            .check()
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        let mut before = Vec::new();
        for (_, previous) in &rows {
            for id in previous {
                let entity = self
                    .get("red.config", *id)
                    .ok_or(StoreError::EntityNotFound(*id))?;
                let metadata = self.get_metadata("red.config", *id);
                before.push((
                    *id,
                    StoreWalAction::upsert_entity(
                        "red.config",
                        &entity,
                        metadata.as_ref(),
                        self.format_version(),
                    ),
                ));
            }
        }
        let mut inserted = Vec::new();
        let capture = StoreWalCaptureGuard::begin(Some(session));
        let staged = (|| {
            for (mut entity, previous) in rows {
                entity.id = self.next_entity_id();
                inserted.push(entity.id);
                self.insert_auto("red.config", entity)?;
                self.delete_batch("red.config", &previous)?;
            }
            Ok(())
        })();
        let actions = capture.finish();
        let committed = staged.and_then(|()| self.finish_paged_write(actions.actions));
        if let Err(error) = committed {
            for id in inserted.into_iter().chain(before.iter().map(|(id, _)| *id)) {
                self.apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: "red.config".to_string(),
                        entity_id: id.raw(),
                    },
                    true,
                )?;
            }
            if !before.is_empty() {
                self.get_collection("red.config")
                    .expect("system config collection")
                    .force_seal()?;
                for (_, action) in before {
                    self.apply_replayed_action(&action, true)?;
                }
            }
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn write_keyed_row(
        &self,
        collection: &str,
        mut entity: UnifiedEntity,
        metadata: Option<Metadata>,
        previous: Option<EntityId>,
    ) -> Result<EntityId, StoreError> {
        assert!(
            !Self::deferred_store_wal_capture_active(),
            "keyed writes cannot nest WAL captures"
        );
        if self.commit.is_some()
            && self.effective_durability_mode() == DurabilityMode::WalDurableGrouped
        {
            entity.id = self.next_entity_id();
            let id = entity.id;
            self.publish_rows(RowPublication {
                versioned_update: None,
                replacements: Vec::new(),
                inserts: vec![(collection.to_string(), entity, metadata)],
                deletes: previous
                    .into_iter()
                    .map(|id| (collection.to_string(), id))
                    .collect(),
            })?;
            return Ok(id);
        }
        let mut publication = Some(self.vault_publication_lock.lock());
        let session =
            if let Some(path) = self.config.embedded_wal_path.as_deref() {
                Some(self.embedded_commit_session.get_or_init(|| {
                    crate::storage::EmbeddedRdbArtifact::group_commit_session(path)
                }))
            } else {
                self.embedded_commit_session.get()
            };
        if let Some(session) = session {
            session
                .check()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        let before = if let Some(previous) = previous {
            let entity = self
                .try_get(collection, previous, usize::MAX)?
                .ok_or(StoreError::EntityNotFound(previous))?;
            let metadata = self.try_get_metadata(collection, previous, usize::MAX)?;
            Some(StoreWalAction::upsert_entity(
                collection,
                &entity,
                metadata.as_ref(),
                self.format_version(),
            ))
        } else {
            None
        };
        entity.id = self.next_entity_id();
        let id = entity.id;
        let capture = StoreWalCaptureGuard::begin(session);
        let staged = (|| {
            self.insert_auto(collection, entity)?;
            if let Some(metadata) = metadata {
                self.set_metadata(collection, id, metadata)?;
            }
            if let Some(previous) = previous {
                self.delete(collection, previous)?;
                self.resident.context_index.remove_entity(previous);
            }
            Ok(())
        })();
        let actions = capture.finish();
        // Keep a failed ticket alive through rollback: checkpoint's FIFO fence
        // must still observe the failure while staged rows are being restored.
        let mut pending = None;
        let committed = staged.and_then(|()| {
            pending = self.enqueue_grouped_actions(&actions.actions)?;
            if let Some(pending) = &mut pending {
                // Checkpoint drains these queued actions before replacing the WAL.
                drop(publication.take());
                self.complete_grouped_actions(pending, &actions.actions)
            } else {
                // Retain each backend's durability contract, including the
                // page flush after a committed WAL batch in paged Strict mode.
                self.finish_paged_write(actions.actions)
            }
        });
        if let Err(error) = committed {
            let _publication = self.vault_publication_lock.lock();
            self.rollback_staged_keyed_row(collection, id, before.as_ref())?;
            return Err(error);
        }
        Ok(id)
    }

    /// Stage an unversioned keyed insert or replacement (+ optional metadata)
    /// into in-memory storage and capture its [`StoreWalAction`]s without
    /// flushing the WAL yet (`B-48`).
    ///
    /// Caller MUST hold `self.vault_publication_lock` continuously from this
    /// call through WAL enqueue (and optional fused Primary outbox enqueue) so
    /// no checkpoint can observe the staged data without its matching WAL batch.
    pub(crate) fn write_keyed_row_staged(
        &self,
        collection: &str,
        mut entity: UnifiedEntity,
        metadata: Option<Metadata>,
        previous: Option<EntityId>,
    ) -> Result<StagedKeyedRow, StoreError> {
        assert!(
            !Self::deferred_store_wal_capture_active(),
            "keyed writes cannot nest WAL captures"
        );
        debug_assert!(self.vault_publication_lock.is_owned_by_current_thread());
        let session =
            if let Some(path) = self.config.embedded_wal_path.as_deref() {
                Some(self.embedded_commit_session.get_or_init(|| {
                    crate::storage::EmbeddedRdbArtifact::group_commit_session(path)
                }))
            } else {
                self.embedded_commit_session.get()
            };
        if let Some(session) = session {
            session
                .check()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        }
        let rollback_before = if let Some(previous) = previous {
            let prior = self
                .try_get(collection, previous, usize::MAX)?
                .ok_or(StoreError::EntityNotFound(previous))?;
            let prior_meta = self.try_get_metadata(collection, previous, usize::MAX)?;
            Some(StoreWalAction::upsert_entity(
                collection,
                &prior,
                prior_meta.as_ref(),
                self.format_version(),
            ))
        } else {
            None
        };
        let metadata_json = metadata.as_ref().map(|meta| {
            crate::replication::cdc::server_json_to_wire_json(
                crate::application::entity::metadata_to_json(meta),
            )
        });
        entity.id = self.next_entity_id();
        let id = entity.id;
        let capture = StoreWalCaptureGuard::begin(session);
        let staged = (|| {
            self.insert_auto(collection, entity)?;
            if let Some(metadata) = metadata {
                self.set_metadata(collection, id, metadata)?;
            }
            if let Some(previous) = previous {
                self.delete(collection, previous)?;
                self.resident.context_index.remove_entity(previous);
            }
            Ok(())
        })();
        let actions = capture.finish();
        if let Err(error) = staged {
            let _ = self.rollback_staged_keyed_row(collection, id, rollback_before.as_ref());
            return Err(error);
        }
        let stored = self
            .get(collection, id)
            .ok_or(StoreError::EntityNotFound(id))?;
        let entity_bytes = Self::serialize_entity(&stored, self.format_version());
        Ok(StagedKeyedRow {
            id,
            wal_actions: actions.actions,
            entity_bytes,
            metadata_json,
            rollback_before,
        })
    }

    /// Undo a staged keyed write after WAL enqueue or `fdatasync` failure,
    /// restoring any replaced row + metadata into a fresh segment.
    ///
    /// Caller MUST hold `self.vault_publication_lock`.
    pub(crate) fn rollback_staged_keyed_row(
        &self,
        collection: &str,
        id: EntityId,
        rollback_before: Option<&StoreWalAction>,
    ) -> Result<(), StoreError> {
        debug_assert!(self.vault_publication_lock.is_owned_by_current_thread());
        self.apply_replayed_action(
            &StoreWalAction::DeleteEntityRecord {
                collection: collection.to_string(),
                entity_id: id.raw(),
            },
            true,
        )?;
        if let Some(before) = rollback_before {
            // A deleted flat slot retains its tombstone. Restore into a
            // fresh growing segment so it cannot hide the restored row.
            if let Some(manager) = self.get_collection(collection) {
                manager.force_seal()?;
            }
            self.apply_replayed_action(before, true)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(value: &str) -> UnifiedEntity {
        let mut entity = UnifiedEntity::table_row(EntityId::new(0), "keys", 0, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![Value::text("item"), Value::text(value)],
            vec!["key".into(), "value".into()],
        ));
        entity
    }

    // Paged opening hits the pre-existing Windows mandatory-lock limitation;
    // the baseline reproduction is retained with the architecture evidence.
    #[cfg(unix)]
    #[test]
    fn strict_paged_keyed_writes_flush_pages_before_acknowledgement() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("paged.rdb");
        let store = UnifiedStore::open_with_config(
            &path,
            UnifiedStoreConfig::default().with_durability_mode(DurabilityMode::Strict),
        )
        .expect("paged store");
        let previous = store
            .write_keyed_row("keys", row("original"), None, None)
            .expect("insert");
        assert_eq!(store.pager().expect("pager").dirty_page_count(), 0);
        store
            .write_keyed_row("keys", row("replacement"), None, Some(previous))
            .expect("replace");
        assert_eq!(store.pager().expect("pager").dirty_page_count(), 0);
    }

    #[test]
    fn failed_keyed_publication_restores_value_metadata_and_capture_state() {
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let mut store = UnifiedStore::new();
            let metadata = Metadata::with_fields(HashMap::from([(
                "label".into(),
                MetadataValue::String("original".into()),
            )]));
            let previous = store
                .write_keyed_row("keys", row("original"), Some(metadata.clone()), None)
                .expect("seed");
            let before = store.get("keys", previous).expect("previous");
            let directory = tempfile::tempdir().expect("directory");
            // Opening a directory as the artifact deterministically fails on both platforms.
            store.config.embedded_wal_path = Some(directory.path().to_path_buf());
            store.config.durability_mode = mode;
            assert!(store
                .write_keyed_row("keys", row("replacement"), None, Some(previous))
                .is_err());
            assert!(!UnifiedStore::deferred_store_wal_capture_active());
            let restored = store.get("keys", previous).expect("restored previous");
            assert_eq!(
                restored.data.as_row().unwrap().get_field("value"),
                before.data.as_row().unwrap().get_field("value")
            );
            assert_eq!(
                store.get_metadata("keys", previous).unwrap().fields,
                metadata.fields
            );
            assert_eq!(store.get_collection("keys").unwrap().count(), 1);
            // An IO failure fences this session even after in-memory rollback.
            store.config.embedded_wal_path = None;
            assert!(store
                .write_keyed_row("keys", row("retry"), None, Some(previous))
                .is_err());
            let reloaded = UnifiedStore::load_from_bytes_with_config(
                &store.to_binary_dump_bytes().expect("encode test snapshot"),
                UnifiedStoreConfig::default(),
            )
            .expect("reload restored image");
            reloaded
                .write_keyed_row("keys", row("retry"), None, Some(previous))
                .expect("new session");
            assert_eq!(reloaded.get_collection("keys").unwrap().count(), 1);
        }
    }

    #[test]
    fn interrupted_keyed_staging_fences_writes_and_keeps_the_durable_original() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("interrupted.rdb");
        crate::storage::EmbeddedRdbArtifact::create(&path).expect("artifact");
        let mut config = UnifiedStoreConfig::default();
        config.embedded_wal_path = Some(path.clone());
        config.durability_mode = DurabilityMode::Strict;
        let store = UnifiedStore::with_config(config);
        let previous = store
            .write_keyed_row("keys", row("original"), None, None)
            .expect("seed");
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _publication = store.vault_publication_lock.lock();
            let session = store.embedded_commit_session.get().expect("session");
            let _capture = StoreWalCaptureGuard::begin(Some(session));
            store
                .insert_auto("keys", row("unpublished"))
                .expect("stage new");
            store.delete("keys", previous).expect("stage deletion");
            panic!("injected interruption before WAL publication");
        }));
        assert!(panic.is_err());
        assert!(!UnifiedStore::deferred_store_wal_capture_active());
        assert!(store
            .write_keyed_row("keys", row("must not ACK"), None, None)
            .is_err());
        assert!(crate::storage::EmbeddedRdbArtifact::write_snapshot(
            &path,
            &store.to_binary_dump_bytes().expect("encode test snapshot")
        )
        .is_err());
        let open = crate::storage::EmbeddedRdbArtifact::open(&path).expect("durable outcome");
        let recovered = UnifiedStore::new();
        for payload in crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&open).expect("wal") {
            recovered
                .apply_encoded_store_wal_action(&payload)
                .expect("replay");
        }
        assert_eq!(recovered.get_collection("keys").unwrap().count(), 1);
        assert_eq!(
            recovered
                .get("keys", previous)
                .unwrap()
                .data
                .as_row()
                .unwrap()
                .get_field("value"),
            Some(&Value::text("original"))
        );
    }

    #[test]
    fn b48_write_keyed_row_staged_rollback_restores_previous_row_and_metadata() {
        let store = UnifiedStore::new();
        let metadata = Metadata::with_fields(HashMap::from([(
            "label".into(),
            MetadataValue::String("original".into()),
        )]));
        let previous = store
            .write_keyed_row("keys", row("original"), Some(metadata.clone()), None)
            .expect("seed");
        {
            let _publication = store.vault_publication_lock.lock();
            let replacement_meta = Metadata::with_fields(HashMap::from([(
                "label".into(),
                MetadataValue::String("replacement".into()),
            )]));
            let staged = store
                .write_keyed_row_staged(
                    "keys",
                    row("replacement"),
                    Some(replacement_meta),
                    Some(previous),
                )
                .expect("stage replacement");
            assert_ne!(staged.id, previous);
            assert!(staged.metadata_json.is_some());
            assert!(staged.rollback_before.is_some());
            assert!(!staged.entity_bytes.is_empty());

            store
                .rollback_staged_keyed_row("keys", staged.id, staged.rollback_before.as_ref())
                .expect("rollback staged keyed replacement");
        }
        let restored = store.get("keys", previous).expect("previous restored");
        assert_eq!(
            restored.data.as_row().unwrap().get_field("value"),
            Some(&Value::text("original"))
        );
        assert_eq!(
            store.get_metadata("keys", previous).unwrap().fields,
            metadata.fields
        );
        assert_eq!(store.get_collection("keys").unwrap().count(), 1);
    }
}
