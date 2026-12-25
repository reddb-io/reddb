//! Candidate-only seeks over an immutable collection and its paired key index.
use super::collection_read::{read_error, CollectionCursor, EncodedRecord};
use crate::storage::btree::{BTree, BTreeCursor};
use crate::storage::entity::EntityId;
use crate::storage::error::{StorageIntegrityError, StoreError};
use crate::storage::page_store::PageStore;
use reddb_file::native_key_index;
use std::ops::ControlFlow;
use std::sync::Arc;

type Fingerprint = [u8; native_key_index::FINGERPRINT_BYTES];

pub(super) struct KeyCursor<P: PageStore> {
    /// Also keeps a checkpoint from changing the two trees in place while the
    /// rows found in the key index are still being read.
    records: Arc<BTree<P>>,
    candidates: Candidates<P>,
}

enum Candidates<P: PageStore> {
    /// Every row of the key. Most keys have one row or none, and finding them
    /// borrows the pages of the index; a streaming cursor copies its leaf.
    Found(std::vec::IntoIter<EntityId>),
    /// The rows of the key fill more leaves than a borrowed visit reads.
    Streamed {
        cursor: BTreeCursor<P>,
        fingerprint: Fingerprint,
    },
}

fn decode(candidate: &[u8]) -> Result<(Fingerprint, EntityId), StoreError> {
    native_key_index::decode_candidate(candidate)
        .map(|(fingerprint, id)| (fingerprint, EntityId::new(id)))
        .map_err(|error| {
            StoreError::StorageIntegrity(StorageIntegrityError::new(
                "collection-key-index",
                "candidate",
                None,
                error.to_string(),
            ))
        })
}

impl<P: PageStore> KeyCursor<P> {
    pub(super) fn new(
        records: Arc<BTree<P>>,
        index: &BTree<P>,
        key: &str,
    ) -> Result<Self, StoreError> {
        let fingerprint = native_key_index::fingerprint(key);
        let start = native_key_index::encode_candidate(&fingerprint, 0);
        let mut found = Vec::new();
        let complete = index
            .try_visit_keys_from_borrowed(&start, |candidate| {
                let (other, id) = decode(candidate)?;
                if other != fingerprint {
                    return Ok(ControlFlow::Break(()));
                }
                found.push(id);
                Ok::<_, StoreError>(ControlFlow::Continue(()))
            })
            .map_err(read_error)??;
        let candidates = if complete {
            Candidates::Found(found.into_iter())
        } else {
            Candidates::Streamed {
                cursor: index
                    .cursor_seek(&start)
                    .map_err(read_error)?
                    .with_immutable_leaves(),
                fingerprint,
            }
        };
        Ok(Self {
            records,
            candidates,
        })
    }

    fn skip_candidate(&mut self) -> Result<bool, StoreError> {
        match &mut self.candidates {
            Candidates::Found(ids) => Ok(ids.next().is_some()),
            Candidates::Streamed { cursor, .. } => cursor.skip_next().map_err(read_error),
        }
    }
}

impl<P: PageStore> CollectionCursor for KeyCursor<P> {
    fn peek_id(&mut self) -> Result<Option<EntityId>, StoreError> {
        match &mut self.candidates {
            Candidates::Found(ids) => Ok(ids.as_slice().first().copied()),
            Candidates::Streamed {
                cursor,
                fingerprint,
            } => {
                let Some(key) = cursor.peek_key().map_err(read_error)? else {
                    return Ok(None);
                };
                let (other, id) = decode(&key)?;
                Ok((other == *fingerprint).then_some(id))
            }
        }
    }

    fn next_record(&mut self, limit_bytes: usize) -> Result<Option<EncodedRecord>, StoreError> {
        let Some(id) = self.peek_id()? else {
            return Ok(None);
        };
        let bytes = self
            .records
            .get_with_budget(&id.raw().to_be_bytes(), limit_bytes)
            .map_err(read_error)?
            .ok_or_else(|| {
                StoreError::StorageIntegrity(StorageIntegrityError::new(
                    "collection-key-index",
                    id.raw().to_string(),
                    None,
                    "candidate references a missing physical record",
                ))
            })?;
        // Read/limit failures above preserve the candidate for a bounded retry.
        self.skip_candidate()?;
        Ok(Some(EncodedRecord { id, bytes }))
    }

    fn skip_record(&mut self) -> Result<bool, StoreError> {
        if self.peek_id()?.is_none() {
            return Ok(false);
        }
        self.skip_candidate()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::storage::collection_read::{CollectionRead, PagedCollection};
    use crate::storage::page::{Page, PageType};
    use crate::storage::pager::PagerError;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
    use std::sync::Mutex;

    /// Lends its pages like the page cache does, and counts the copies.
    #[derive(Default)]
    pub(crate) struct Pages {
        pages: Mutex<BTreeMap<u32, Arc<Page>>>,
        last: AtomicU32,
        copies: AtomicUsize,
    }

    impl Pages {
        fn page(&self, id: u32) -> Arc<Page> {
            Arc::clone(&self.pages.lock().unwrap()[&id])
        }
    }

    impl PageStore for Pages {
        fn read_page(&self, id: u32) -> Result<Page, PagerError> {
            self.copies.fetch_add(1, Ordering::Relaxed);
            Ok(Page::clone(&self.page(id)))
        }
        fn with_read_page<R>(
            &self,
            id: u32,
            read: impl for<'p> FnOnce(&'p Page) -> R,
        ) -> Result<R, PagerError> {
            Ok(read(&self.page(id)))
        }
        fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
            self.pages.lock().unwrap().insert(id, Arc::new(page));
            Ok(())
        }
        fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
            let page = Page::new(kind, self.last.fetch_add(1, Ordering::Relaxed) + 1);
            self.write_page(page.page_id(), page.clone())?;
            Ok(page)
        }
        fn free_page(&self, id: u32) -> Result<(), PagerError> {
            self.pages.lock().unwrap().remove(&id);
            Ok(())
        }
        fn page_count(&self) -> Result<u32, PagerError> {
            Ok(self.last.load(Ordering::Relaxed) + 1)
        }
    }

    #[test]
    fn a_key_finds_all_its_rows_without_copying_a_page() {
        let pages = Arc::new(Pages::default());
        let records = Arc::new(BTree::new(Arc::clone(&pages)));
        let index = Arc::new(BTree::new(Arc::clone(&pages)));
        let mut expected: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        let mut keys: Vec<String> = (0..2000).map(|n| format!("one {n}")).collect();
        for (key, rows) in [("two", 2), ("forty", 40), ("very many", 4000)] {
            keys.extend(std::iter::repeat_n(key.to_string(), rows));
        }
        for n in 0..keys.len() {
            // Every key once, in an order that mixes them.
            let key = &keys[n * 3571 % keys.len()];
            let id = n as u64 + 1;
            records.insert(&id.to_be_bytes(), key.as_bytes()).unwrap();
            let fingerprint = native_key_index::fingerprint(key);
            index
                .insert(&native_key_index::encode_candidate(&fingerprint, id), b"")
                .unwrap();
            expected.entry(key.clone()).or_default().push(id);
        }
        assert_eq!(expected.len(), 2003);
        assert_eq!(expected["very many"].len(), 4000);
        for n in 0..500 {
            expected.insert(format!("absent {n}"), Vec::new());
        }

        let collection = PagedCollection::with_key_index(records, index);
        for (key, ids) in &expected {
            pages.copies.store(0, Ordering::Relaxed);
            let mut cursor = collection.key_cursor(key).unwrap().expect("key index");
            for (position, id) in ids.iter().enumerate() {
                assert_eq!(cursor.peek_id().unwrap(), Some(EntityId::new(*id)), "{key}");
                if position % 2 == 1 {
                    assert!(cursor.skip_record().unwrap(), "{key}");
                    continue;
                }
                // A read that fails keeps its place.
                assert!(cursor.next_record(1).is_err(), "{key}");
                let record = cursor.next_record(1024).unwrap().expect("record");
                assert_eq!((record.id.raw(), record.bytes), (*id, key.clone().into()));
            }
            assert_eq!(cursor.peek_id().unwrap(), None, "{key}");
            assert!(cursor.next_record(1024).unwrap().is_none(), "{key}");
            assert!(!cursor.skip_record().unwrap(), "{key}");
            if ids.len() <= 40 {
                assert_eq!(pages.copies.load(Ordering::Relaxed), 0, "{key}");
            }
        }
    }
}
