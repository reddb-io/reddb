use super::*;

impl UnifiedStore {
    pub fn read_native_physical_state(&self) -> Result<NativePhysicalState, StoreError> {
        let header = self.physical_file_header().ok_or_else(|| {
            StoreError::Serialization("native physical header is not available".to_string())
        })?;

        let collection_roots = self.read_native_collection_roots(header.collection_roots_page)?;
        let manifest = if header.manifest_page != 0 {
            self.read_native_manifest_summary(header.manifest_page).ok()
        } else {
            None
        };
        let registry = if header.registry_page != 0 {
            self.read_native_registry_summary(header.registry_page).ok()
        } else {
            None
        };
        let recovery = if header.recovery_page != 0 {
            self.read_native_recovery_summary(header.recovery_page).ok()
        } else {
            None
        };
        let catalog = if header.catalog_page != 0 {
            self.read_native_catalog_summary(header.catalog_page).ok()
        } else {
            None
        };
        let metadata_state = if header.metadata_state_page != 0 {
            self.read_native_metadata_state_summary(header.metadata_state_page)
                .ok()
        } else {
            None
        };
        let vector_artifact_pages = if header.vector_artifact_page != 0 {
            self.read_native_vector_artifact_store(header.vector_artifact_page)
                .ok()
        } else {
            None
        };

        Ok(NativePhysicalState {
            header,
            collection_roots,
            manifest,
            registry,
            recovery,
            catalog,
            metadata_state,
            vector_artifact_pages,
        })
    }

    /// The pages of a stored artifact, if they hold what its entry says. A
    /// power cut could leave older files with an entry whose pages were given
    /// to somebody else.
    fn native_artifact_pages(&self, entry: &NativeVectorArtifactPageSummary) -> Option<Vec<u32>> {
        let read = || -> Result<Vec<u32>, String> {
            let pager = self.pager.as_ref().ok_or("no pages")?;
            let (mut pages, mut bytes, mut checksum) = (Vec::new(), 0, 0);
            let mut current = entry.root_page;
            while current != 0 {
                if pages.len() >= entry.page_count as usize {
                    return Err("more pages than its entry says".into());
                }
                let page = pager.read_page(current).map_err(|err| err.to_string())?;
                let content = &page.as_bytes()[crate::storage::engine::HEADER_SIZE..];
                let (next, chunk) =
                    reddb_file::decode_native_blob_page(content).map_err(|err| err.to_string())?;
                pages.push(current);
                bytes += chunk.len() as u64;
                checksum = reddb_engine::storage::crc32::crc32_update(checksum, &chunk);
                current = next;
            }
            if bytes != entry.byte_len || u64::from(checksum) != entry.checksum {
                return Err("other content than its entry says".into());
            }
            Ok(pages)
        };
        read()
            .inspect_err(|error| {
                tracing::warn!(
                    collection = %entry.collection, kind = %entry.artifact_kind, %error,
                    "a stored search index is not usable and is written again"
                );
            })
            .ok()
    }

    /// Give back the pages of an artifact that no entry names any more. The
    /// allocator gets them after the publication of the catalog.
    fn free_native_artifact(&self, pages: &[u32]) -> Result<(), StoreError> {
        let Some(pager) = &self.pager else {
            return Ok(());
        };
        let failed = |err: PagerError| StoreError::Io(std::io::Error::other(err.to_string()));
        // Older files can also name pages here that are free already.
        let used = pager.pages_in_use(pages).map_err(failed)?;
        for &page in pages.iter().filter(|page| used.contains(page)) {
            pager.free_page(page).map_err(failed)?;
        }
        Ok(())
    }

    /// Always to new pages: the old ones belong to the published catalog.
    fn write_native_blob_chain(&self, payload: &[u8]) -> Result<(u32, u32, u64), StoreError> {
        let Some(pager) = &self.pager else {
            return Ok((0, 0, 0));
        };
        let chunk_capacity = reddb_file::native_blob_chunk_capacity(
            crate::storage::engine::PAGE_SIZE,
            crate::storage::engine::HEADER_SIZE,
        );
        let mut pages = payload
            .chunks(chunk_capacity)
            .map(|_| pager.allocate_page(crate::storage::engine::PageType::NativeMeta))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| StoreError::Serialization(err.to_string()))?;
        let ids: Vec<u32> = pages.iter().map(|page| page.page_id()).collect();
        for (index, chunk) in payload.chunks(chunk_capacity).enumerate() {
            let next_page = ids.get(index + 1).copied().unwrap_or(0);
            let data = reddb_file::encode_native_blob_page(next_page, chunk);
            let start = crate::storage::engine::HEADER_SIZE;
            pages[index].as_bytes_mut()[start..start + data.len()].copy_from_slice(&data);
        }
        for (id, page) in ids.iter().zip(pages) {
            pager
                .write_page(*id, page)
                .map_err(|err| StoreError::Serialization(err.to_string()))?;
        }
        Ok((
            ids.first().copied().unwrap_or(0),
            ids.len() as u32,
            u64::from(crate::storage::engine::crc32(payload)),
        ))
    }

    pub fn read_native_blob_chain(&self, root_page: u32) -> Result<Vec<u8>, StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let Some(pager) = &self.pager else {
            return Err(StoreError::Serialization(
                "native blob chain requires paged mode".to_string(),
            ));
        };
        if root_page == 0 {
            return Ok(Vec::new());
        }
        let mut current = root_page;
        let mut payload = Vec::new();
        while current != 0 {
            let page = pager
                .read_page(current)
                .map_err(|err| StoreError::Serialization(err.to_string()))?;
            let bytes = page.as_bytes();
            let content = &bytes[crate::storage::engine::HEADER_SIZE..];
            let (next_page, chunk) = reddb_file::decode_native_blob_page(content)
                .map_err(|err| StoreError::Serialization(err.to_string()))?;
            payload.extend_from_slice(&chunk);
            current = next_page;
        }
        Ok(payload)
    }

    /// The list and each changed artifact go to new pages, because the published
    /// header names the old ones.
    pub fn write_native_vector_artifact_store(
        &self,
        artifacts: &[(String, String, Vec<u8>)],
        existing_page: Option<u32>,
    ) -> Result<(u32, u64, Vec<NativeVectorArtifactPageSummary>), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let Some(pager) = &self.pager else {
            return Ok((0, 0, Vec::new()));
        };

        // This data is derived. Older versions cut the list at the end of its
        // page, and such a list must not stop this publication: its artifacts
        // are written again to new pages, and the old ones stay as they are.
        let existing_page = existing_page.filter(|page| *page != 0);
        let before = existing_page.and_then(|page| {
            self.read_native_vector_artifact_store(page)
                .inspect_err(|error| {
                    tracing::warn!(%error, "writing the unreadable list of native artifacts again");
                })
                .ok()
        });
        let mut existing = before.clone().unwrap_or_default();
        let mut room = reddb_file::NATIVE_VECTOR_ARTIFACT_STORE_ENTRY_CAPACITY;
        let artifacts = artifacts.iter().take_while(|(collection, kind, _)| {
            let bytes = reddb_file::native_vector_artifact_entry_bytes(collection, kind);
            let left = room.checked_sub(bytes);
            room = left.unwrap_or(0);
            left.is_some()
        });
        // A page with other content belongs to somebody else.
        let existing_page = existing_page.filter(|page| {
            pager.read_page(*page).is_ok_and(|page| {
                page.as_bytes()[crate::storage::engine::HEADER_SIZE..]
                    .starts_with(reddb_file::NATIVE_VECTOR_ARTIFACT_MAGIC)
            })
        });
        let mut summaries = Vec::new();
        for (collection, artifact_kind, bytes) in artifacts {
            let previous = existing.iter().position(|entry| {
                entry.collection == *collection && entry.artifact_kind == *artifact_kind
            });
            let previous = previous.map(|index| existing.swap_remove(index));
            let pages = previous
                .as_ref()
                .and_then(|entry| self.native_artifact_pages(entry));
            if let (Some(entry), Some(_)) = (&previous, &pages) {
                if entry.byte_len == bytes.len() as u64
                    && entry.checksum == u64::from(crate::storage::engine::crc32(bytes))
                {
                    summaries.extend(previous);
                    continue;
                }
            }
            let (root_page, page_count, checksum) = self.write_native_blob_chain(bytes)?;
            self.free_native_artifact(&pages.unwrap_or_default())?;
            summaries.push(NativeVectorArtifactPageSummary {
                collection: collection.clone(),
                artifact_kind: artifact_kind.clone(),
                root_page,
                page_count,
                byte_len: bytes.len() as u64,
                checksum,
            });
        }
        for entry in &existing {
            let pages = self.native_artifact_pages(entry).unwrap_or_default();
            self.free_native_artifact(&pages)?;
        }

        let data = reddb_file::encode_native_vector_artifact_store_page(&summaries);
        let checksum = reddb_file::native_store_page_checksum(&data);
        if let Some(page) = existing_page {
            if before.as_ref() == Some(&summaries) {
                return Ok((page, checksum, summaries));
            }
            self.free_native_artifact(&[page])?;
        }
        let mut page = pager
            .allocate_page(crate::storage::engine::PageType::NativeMeta)
            .map_err(|err| StoreError::Serialization(err.to_string()))?;
        let page_id = page.page_id();
        let bytes = page.as_bytes_mut();
        let content_start = crate::storage::engine::HEADER_SIZE;
        let copy_len = data.len().min(bytes.len() - content_start);
        bytes[content_start..content_start + copy_len].copy_from_slice(&data[..copy_len]);
        pager
            .write_page(page_id, page)
            .map_err(|err| StoreError::Serialization(err.to_string()))?;
        Ok((page_id, checksum, summaries))
    }

    pub fn read_native_vector_artifact_store(
        &self,
        page_id: u32,
    ) -> Result<Vec<NativeVectorArtifactPageSummary>, StoreError> {
        let Some(pager) = &self.pager else {
            return Err(StoreError::Serialization(
                "native vector artifact store requires paged mode".to_string(),
            ));
        };
        if page_id == 0 {
            return Ok(Vec::new());
        }
        let page = pager
            .read_page(page_id)
            .map_err(|err| StoreError::Serialization(err.to_string()))?;
        let bytes = page.as_bytes();
        let content = &bytes[crate::storage::engine::HEADER_SIZE..];
        reddb_file::decode_native_vector_artifact_store_page(content)
            .map_err(|err| StoreError::Serialization(err.to_string()))
    }

    pub fn read_native_vector_artifact_blob(
        &self,
        page_id: u32,
        collection: &str,
        artifact_kind: Option<&str>,
    ) -> Result<Option<(NativeVectorArtifactPageSummary, Vec<u8>)>, StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let artifact_kind = artifact_kind.unwrap_or("hnsw");
        let summaries = self.read_native_vector_artifact_store(page_id)?;
        let Some(summary) = summaries.into_iter().find(|summary| {
            summary.collection == collection && summary.artifact_kind == artifact_kind
        }) else {
            return Ok(None);
        };
        let bytes = self.read_native_blob_chain(summary.root_page)?;
        Ok(Some((summary, bytes)))
    }
}

#[cfg(test)]
mod tests {
    use super::super::impl_pages::checkpoint_overlap;
    use super::*;
    use crate::storage::engine::{Page, PageType, HEADER_SIZE, PAGE_SIZE};

    type Artifact = (String, String, Vec<u8>);

    /// As many bytes of `value` as fit into `pages` pages.
    fn artifact(kind: &str, value: u8, pages: usize) -> Artifact {
        let capacity = reddb_file::native_blob_chunk_capacity(PAGE_SIZE, HEADER_SIZE);
        ("rows".into(), kind.into(), vec![value; capacity * pages])
    }

    fn list_page(store: &UnifiedStore) -> Option<u32> {
        let header = store.physical_file_header().expect("physical header");
        (header.vector_artifact_page != 0).then_some(header.vector_artifact_page)
    }

    fn write_artifacts(store: &UnifiedStore, artifacts: &[Artifact]) -> Result<(), StoreError> {
        let (page, checksum, _) =
            store.write_native_vector_artifact_store(artifacts, list_page(store))?;
        let mut header = store.physical_file_header().expect("physical header");
        header.vector_artifact_page = page;
        header.vector_artifact_checksum = checksum;
        store.publish_physical_header_with_catalog(header);
        Ok(())
    }

    fn publish_artifacts(store: &UnifiedStore, artifacts: &[Artifact]) -> u32 {
        store
            .flush_paged_registry_with(|| write_artifacts(store, artifacts))
            .expect("publish artifacts");
        list_page(store).expect("a list of artifacts")
    }

    fn read_artifacts(store: &UnifiedStore) -> Vec<Artifact> {
        let Some(page) = list_page(store) else {
            return Vec::new();
        };
        let list = store
            .read_native_vector_artifact_store(page)
            .expect("read the list");
        list.into_iter()
            .map(|entry| {
                assert!(store.native_artifact_pages(&entry).is_some(), "{entry:?}");
                let bytes = store.read_native_blob_chain(entry.root_page).unwrap();
                (entry.collection, entry.artifact_kind, bytes)
            })
            .collect()
    }

    fn assert_no_lost_page(path: &Path) {
        let report = crate::storage::compact::scrub_paged(path).expect("scrub");
        assert_eq!(report.unclassified_pages, 0);
    }

    #[test]
    fn native_blob_retirement_survives_reopen_and_reuses_pages() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("retired-blob.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        let large = artifact("text.fulltext", 7, 4);
        let small = artifact("text.fulltext", 9, 1);
        publish_artifacts(&store, std::slice::from_ref(&large));
        // The first publication has no previous allocatable catalog root.
        // Prime the copy-on-write root swap before measuring blob churn.
        store.persist().expect("rotate catalog with unchanged blob");
        let size = std::fs::metadata(&path).expect("allocated file").len();
        let page = publish_artifacts(&store, std::slice::from_ref(&small));
        let (pending, published) = store
            .pager()
            .expect("pager")
            .deferred_reclamation_pages()
            .expect("quarantine");
        // Four of the artifact and the one of the list.
        assert_eq!(pending.len(), 5, "the old pages must remain quarantined");
        assert_eq!(published.len(), 5);
        drop(store);

        let store = UnifiedStore::open(&path).expect("reopen published quarantine");
        assert_eq!(list_page(&store), Some(page));
        assert_eq!(read_artifacts(&store), std::slice::from_ref(&small));
        store.flush_paged_registry().expect("release old pages");
        assert!(
            store
                .pager()
                .expect("pager")
                .free_page_count()
                .expect("free pages")
                >= 3,
            "one reclaimed page hosts the allocator trunk"
        );
        // Every artifact gets new pages, and its old ones are free two
        // publications later. After that warmup, equal churn must plateau.
        let maximum_size = size + 15 * PAGE_SIZE as u64;
        let mut plateau = None;
        for cycle in 0..8 {
            publish_artifacts(&store, std::slice::from_ref(&large));
            publish_artifacts(&store, std::slice::from_ref(&small));
            let current_size = std::fs::metadata(&path).expect("reused allocation").len();
            assert!(
                current_size <= maximum_size,
                "cycle {cycle}: allocated {current_size} bytes, maximum {maximum_size}"
            );
            let free = store
                .pager()
                .expect("pager")
                .free_page_count()
                .expect("free pages");
            if cycle >= 3 {
                assert_eq!(
                    Some((current_size, free)),
                    plateau,
                    "equal churn must preserve allocation and free-page accounting"
                );
            }
            plateau = Some((current_size, free));
        }
        publish_artifacts(&store, &[]);
        store
            .flush_paged_registry()
            .expect("release dropped artifact");
        assert!(read_artifacts(&store).is_empty());
        assert!(store
            .pager()
            .expect("pager")
            .deferred_reclamation_pages()
            .expect("released quarantine")
            .0
            .is_empty());
        // Trunk pages are also reclaimed on allocation; check actual reuse
        // rather than counting only the free IDs stored inside those trunks.
        publish_artifacts(&store, std::slice::from_ref(&large));
        assert!(std::fs::metadata(&path).expect("reuse after drop").len() <= maximum_size);
        assert_eq!(read_artifacts(&store), [large]);
        store.persist().expect("save");
        drop(store);
        assert_no_lost_page(&path);
    }

    #[test]
    fn an_unchanged_artifact_keeps_its_pages() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(&directory.path().join("same.rdb")).expect("paged store");
        let artifacts = [artifact("hnsw", 1, 2), artifact("ivf", 2, 3)];
        let page = publish_artifacts(&store, &artifacts);
        let before = store.read_native_vector_artifact_store(page).unwrap();
        assert_eq!(publish_artifacts(&store, &artifacts), page);
        let after = store.read_native_vector_artifact_store(page).unwrap();
        assert_eq!(before, after);
        let changed = [artifact("hnsw", 1, 2), artifact("ivf", 3, 3)];
        let page = publish_artifacts(&store, &changed);
        let after = store.read_native_vector_artifact_store(page).unwrap();
        assert_eq!(before[0], after[0]);
        assert_ne!(before[1].root_page, after[1].root_page);
        assert_eq!(read_artifacts(&store), changed);
    }

    /// The power goes off while larger artifacts are being published, after
    /// all their pages have reached the disk.
    #[test]
    fn an_interrupted_publication_keeps_the_stored_artifacts() {
        for old in [vec![], vec![artifact("hnsw", 1, 2), artifact("ivf", 2, 2)]] {
            let directory = tempfile::tempdir().expect("temporary store");
            let path = directory.path().join("cut.rdb");
            let store = UnifiedStore::open(&path).expect("paged store");
            if !old.is_empty() {
                publish_artifacts(&store, &old);
            }
            store.persist().expect("save");
            let new = [artifact("hnsw", 3, 4), artifact("ivf", 4, 3)];
            let answer = store.flush_paged_registry_with(|| {
                write_artifacts(&store, &new)?;
                store.pager().unwrap().flush().expect("pages on the disk");
                Err(StoreError::Io(std::io::Error::other("power cut")))
            });
            assert!(answer.is_err());
            drop(store);

            let store = UnifiedStore::open(&path).expect("open after the cut");
            assert_eq!(read_artifacts(&store), old);
            for artifacts in [&new[..], &new[..1], &new[..]] {
                publish_artifacts(&store, artifacts);
                store.persist().expect("save after the cut");
                assert_eq!(read_artifacts(&store), artifacts);
            }
            drop(store);
            assert_no_lost_page(&path);
        }
    }

    fn copy_folder(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_folder(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }

    /// The power goes off when only the catalog is missing on the disk. The
    /// header must not name the new pages by then, because they are free again.
    #[test]
    fn a_header_waits_for_the_catalog_with_its_pages() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("cut.rdb");
        let old = vec![artifact("hnsw", 1, 2)];
        let new = [artifact("hnsw", 3, 4), artifact("ivf", 4, 3)];
        let (ready, stopped) = std::sync::mpsc::channel();
        let (first, second) = (old.clone(), new.clone());
        std::thread::spawn(move || {
            let store = UnifiedStore::open(&path).expect("paged store");
            publish_artifacts(&store, &first);
            store.persist().expect("save");
            checkpoint_overlap::stop_before_next_catalog(ready);
            publish_artifacts(&store, &second);
        });
        stopped.recv().expect("stopped before the catalog");

        let after = tempfile::tempdir().expect("folder after the cut");
        copy_folder(directory.path(), after.path());
        let path = after.path().join("cut.rdb");
        let store = UnifiedStore::open(&path).expect("open after the cut");
        assert_eq!(read_artifacts(&store), old);
        for artifacts in [&new[..], &old[..]] {
            publish_artifacts(&store, artifacts);
            store.persist().expect("save after the cut");
            assert_eq!(read_artifacts(&store), artifacts);
        }
        drop(store);
        assert_no_lost_page(&path);
    }

    /// Files of earlier versions can name pages that a power cut gave to
    /// somebody else. Their owner keeps them, and a save works again.
    #[test]
    fn an_artifact_with_a_foreign_page_is_written_again() {
        let directory = tempfile::tempdir().expect("temporary store");
        let path = directory.path().join("foreign.rdb");
        let store = UnifiedStore::open(&path).expect("paged store");
        let artifacts = [artifact("hnsw", 1, 3), artifact("ivf", 2, 2)];
        let page = publish_artifacts(&store, &artifacts);
        let list = store.read_native_vector_artifact_store(page).unwrap();
        let tail = store.native_artifact_pages(&list[0]).unwrap()[2];
        let pager = store.pager().unwrap();
        let mut foreign = Page::new(PageType::Overflow, tail);
        foreign.as_bytes_mut()[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(b"RDR2");
        pager.write_page(tail, foreign).unwrap();
        assert!(store.native_artifact_pages(&list[0]).is_none());

        for artifacts in [&artifacts[..], &artifacts[1..], &artifacts[..]] {
            publish_artifacts(&store, artifacts);
            store.persist().expect("save");
            assert_eq!(read_artifacts(&store), artifacts);
        }
        drop(store);
        let store = UnifiedStore::open(&path).expect("open again");
        assert_eq!(read_artifacts(&store), artifacts);
        let pager = store.pager().unwrap();
        let kept = pager.read_page(tail).unwrap();
        assert_eq!(&kept.as_bytes()[HEADER_SIZE..HEADER_SIZE + 4], b"RDR2");
        assert!(pager.pages_in_use(&[tail]).unwrap().contains(&tail));
    }

    /// The list itself belongs to somebody else.
    #[test]
    fn a_foreign_list_of_artifacts_is_left_alone() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = UnifiedStore::open(&directory.path().join("list.rdb")).expect("paged store");
        let artifacts = [artifact("hnsw", 1, 2)];
        let page = publish_artifacts(&store, &artifacts);
        let pager = store.pager().unwrap();
        let mut foreign = Page::new(PageType::Overflow, page);
        foreign.as_bytes_mut()[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(b"RDR2");
        pager.write_page(page, foreign).unwrap();
        assert_ne!(publish_artifacts(&store, &artifacts), page);
        assert_eq!(read_artifacts(&store), artifacts);
        let kept = pager.read_page(page).unwrap();
        assert_eq!(&kept.as_bytes()[HEADER_SIZE..HEADER_SIZE + 4], b"RDR2");
    }
}
