//! Change a published tree in memory while its readers and writers go on, and
//! exchange the finished pages in one short step.
//!
//! A [`StagedTree`] runs the ordinary tree code on a page store that sits on
//! top of the tree's own. Pages of the published tree stay as they are: their
//! changed images wait in memory. A new page is in nobody's way, because
//! nothing names it, and goes to the pager as soon as it is finished.
//!
//! [`BTree::exchange`] then replaces the changed pages. What is left for it is
//! an entry in the page cache and one in the proofs for each page: checksums,
//! digests and the old images are prepared before.
//!
//! The host keeps every other change of the tree out from `stage` to
//! `exchange`. The exchange proves that nothing changed, page by page, and
//! declines otherwise.

use super::*;
use std::collections::BTreeMap;

type Digest = [u8; 32];

fn staged_error(page_id: u32, detail: &str) -> PagerError {
    PagerError::InvalidDatabase(format!("page {page_id} of a staged tree: {detail}"))
}

#[derive(Default)]
struct StagedState {
    /// Pages of the published tree, with the digest they were changed from.
    changed: BTreeMap<u32, (Digest, Page)>,
    /// Pages this tree took, not in the file yet.
    added: BTreeMap<u32, Page>,
    /// Pages this tree took whose image the pager already has.
    written: BTreeMap<u32, Digest>,
    /// Pages of the published tree this one gives back.
    freed: BTreeMap<u32, Digest>,
}

/// The published pages of a tree with the changes of a [`StagedTree`] over
/// them.
pub struct StagedPages<P: PageStore> {
    base: Arc<page_proofs::TreePageStore<P>>,
    state: parking_lot::RwLock<StagedState>,
}

impl<P: PageStore> StagedPages<P> {
    fn pager(&self) -> &P {
        self.base.inner()
    }

    fn read_written(&self, page_id: u32, digest: Digest) -> Result<Page, PagerError> {
        let page = self.pager().read_page(page_id)?;
        if page.page_id() != page_id || page.image_digest() != digest {
            return Err(staged_error(page_id, "its image is not the one written"));
        }
        Ok(page)
    }
}

impl<P: PageStore> PageStore for StagedPages<P> {
    fn read_page(&self, page_id: u32) -> Result<Page, PagerError> {
        self.with_read_page(page_id, |page| page.clone())
    }

    fn with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError> {
        let written = {
            let state = self.state.read_recursive();
            if let Some(page) = state
                .changed
                .get(&page_id)
                .map(|(_, page)| page)
                .or_else(|| state.added.get(&page_id))
            {
                return Ok(read(page));
            }
            if state.freed.contains_key(&page_id) {
                return Err(staged_error(page_id, "read after it was given back"));
            }
            state.written.get(&page_id).copied()
        };
        match written {
            Some(digest) => Ok(read(&self.read_written(page_id, digest)?)),
            None => self.base.with_read_page(page_id, read),
        }
    }

    /// Checksum and digest wait for the end: a leaf can be written many times.
    fn write_page(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        if page.page_id() != page_id {
            return Err(staged_error(page_id, "write address mismatch"));
        }
        let mut state = self.state.write();
        if let Some((_, staged)) = state.changed.get_mut(&page_id) {
            *staged = page;
            return Ok(());
        }
        if state.freed.contains_key(&page_id) {
            return Err(staged_error(page_id, "written after it was given back"));
        }
        if state.written.remove(&page_id).is_some() || state.added.contains_key(&page_id) {
            state.added.insert(page_id, page);
            return Ok(());
        }
        let before = self.base.digest_of(page_id)?;
        state.changed.insert(page_id, (before, page));
        Ok(())
    }

    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        let page = self.pager().allocate_page(kind)?;
        self.state
            .write()
            .added
            .insert(page.page_id(), page.clone());
        Ok(page)
    }

    fn allocate_initialized_pages(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<u32>, PagerError> {
        Ok(self
            .allocate_initialized_pages_with_digests(page_type, count, bypass_cache, fill)?
            .into_iter()
            .map(|(id, _)| id)
            .collect())
    }

    fn allocate_initialized_pages_with_digests(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<(u32, [u8; 32])>, PagerError> {
        let pages = self.pager().allocate_initialized_pages_with_digests(
            page_type,
            count,
            bypass_cache,
            fill,
        )?;
        self.state.write().written.extend(pages.iter().copied());
        Ok(pages)
    }

    fn free_page(&self, page_id: u32) -> Result<(), PagerError> {
        let mut state = self.state.write();
        if state.added.remove(&page_id).is_some() || state.written.remove(&page_id).is_some() {
            return self.pager().free_page(page_id);
        }
        let before = match state.changed.remove(&page_id) {
            Some((before, _)) => before,
            None if state.freed.contains_key(&page_id) => {
                return Err(staged_error(page_id, "given back twice"))
            }
            None => self.base.digest_of(page_id)?,
        };
        state.freed.insert(page_id, before);
        Ok(())
    }

    fn page_count(&self) -> Result<u32, PagerError> {
        self.pager().page_count()
    }

    fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
        Ok(())
    }

    fn prefetch_hint(&self, page_id: u32) {
        self.base.prefetch_hint(page_id)
    }
}

/// A page of the published tree and the image that replaces it.
pub(super) struct ExchangedPage {
    pub(super) page_id: u32,
    pub(super) before: Digest,
    pub(super) after: Digest,
    pub(super) page: Page,
}

/// Everything [`BTree::exchange`] needs, prepared.
pub struct TreeExchange {
    before_root: u32,
    root: u32,
    rightmost_leaf: Option<(u32, Vec<u8>)>,
    pub(super) changed: Vec<ExchangedPage>,
    pub(super) added: Vec<(u32, Digest)>,
    pub(super) freed: Vec<(u32, Digest)>,
}

impl TreeExchange {
    /// Pages the exchange replaces with everything else standing still.
    pub fn changed_pages(&self) -> usize {
        self.changed.len()
    }

    /// Pages that are already in place and only get their proof.
    pub fn added_pages(&self) -> usize {
        self.added.len()
    }

    /// The pages that belong to the tree once it is exchanged.
    pub fn new_pages(&self) -> impl Iterator<Item = u32> + '_ {
        self.added.iter().map(|&(page_id, _)| page_id)
    }

    pub fn is_empty(&self) -> bool {
        self.changed.is_empty() && self.added.is_empty() && self.freed.is_empty()
    }
}

/// A published tree with changes that only its owner sees.
pub struct StagedTree<P: PageStore> {
    tree: BTree<StagedPages<P>>,
    before_root: u32,
}

impl<P: PageStore> std::ops::Deref for StagedTree<P> {
    type Target = BTree<StagedPages<P>>;
    fn deref(&self) -> &Self::Target {
        &self.tree
    }
}

impl<P: PageStore> StagedTree<P> {
    fn pages(&self) -> &StagedPages<P> {
        self.tree.pager.inner()
    }

    /// Published pages changed so far. The host ends the piece by this
    /// number: it is what the exchange takes its time for.
    pub fn changed_pages(&self) -> usize {
        let state = self.pages().state.read_recursive();
        state.changed.len() + state.freed.len()
    }

    /// Bytes of page images in memory.
    pub fn bytes(&self) -> usize {
        let state = self.pages().state.read_recursive();
        (state.changed.len() + state.added.len()) * PAGE_SIZE
    }

    /// Everything of the exchange that nobody has to wait for: checksums and
    /// digests, the images that a crash restores, and the new pages.
    pub fn finish(self) -> BTreeResult<TreeExchange> {
        let pages = self.pages();
        let pager = pages.pager();
        let state = std::mem::take(&mut *pages.state.write());
        let mut changed = Vec::with_capacity(state.changed.len());
        for (page_id, (before, mut page)) in state.changed {
            page.update_checksum();
            let after = page.image_digest();
            if before == after {
                continue;
            }
            pager.keep_old_image(page_id)?;
            changed.push(ExchangedPage {
                page_id,
                before,
                after,
                page,
            });
        }
        let mut added: Vec<_> = state.written.into_iter().collect();
        for (page_id, mut page) in state.added {
            page.update_checksum();
            added.push((page_id, page.image_digest()));
            pager.write_prepared_page(page_id, page)?;
        }
        let rightmost_leaf = self
            .tree
            .rightmost_leaf
            .read()
            .map_err(|_| BTreeError::LockPoisoned("rightmost leaf".into()))?
            .clone();
        Ok(TreeExchange {
            before_root: self.before_root,
            root: self.tree.root_page_id(),
            rightmost_leaf,
            changed,
            added,
            freed: state.freed.into_iter().collect(),
        })
    }

    /// Forget the changes and give the new pages back.
    pub fn discard(self) -> BTreeResult<()> {
        let pages = self.pages();
        let state = std::mem::take(&mut *pages.state.write());
        for page_id in state.added.into_keys().chain(state.written.into_keys()) {
            pages.pager().free_page(page_id)?;
        }
        Ok(())
    }
}

impl<P: PageStore> BTree<P> {
    /// A copy of this tree to change beside its readers. It holds no pages
    /// until they change.
    pub fn stage(&self) -> BTreeResult<StagedTree<P>> {
        if !self.has_page_proofs() {
            return Err(BTreeError::Corrupted(
                "only a tree with page proofs can be staged".into(),
            ));
        }
        let before_root = self.root_page_id();
        let pages = Arc::new(StagedPages {
            base: Arc::clone(&self.pager),
            state: parking_lot::RwLock::default(),
        });
        Ok(StagedTree {
            tree: BTree::with_root(pages, before_root),
            before_root,
        })
    }

    /// Put the pages of a finished [`StagedTree`] in the place of the old
    /// ones. Readers of this tree see all of them or none. Answers `false`,
    /// with everything as before and the new pages given back, if the tree
    /// is no longer the one that was staged.
    pub fn exchange(&self, change: TreeExchange) -> BTreeResult<bool> {
        let _writer = self.writer.lock();
        let TreeExchange {
            before_root,
            root,
            rightmost_leaf,
            changed,
            added,
            freed,
        } = change;
        let exchanged = self.root_page_id() == before_root
            && self.pager.exchange(changed, &added, &freed, || {
                self.root_page_id.store(root, AtomicOrdering::Release);
            })?;
        if !exchanged {
            for (page_id, _) in added {
                self.pager.inner().free_page(page_id)?;
            }
            return Ok(false);
        }
        *self
            .rightmost_leaf
            .write()
            .map_err(|_| BTreeError::LockPoisoned("rightmost leaf".into()))? = rightmost_leaf;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeSet, HashMap};
    use std::sync::Mutex;

    /// Keeps every image, so that two stores can be compared page by page.
    #[derive(Default)]
    struct Pages {
        next: AtomicU32,
        pages: Mutex<HashMap<u32, Page>>,
        freed: Mutex<BTreeSet<u32>>,
        old_images: Mutex<BTreeSet<u32>>,
    }

    impl PageStore for Pages {
        fn read_page(&self, id: u32) -> Result<Page, PagerError> {
            self.pages
                .lock()
                .expect("pages")
                .get(&id)
                .cloned()
                .ok_or_else(|| staged_error(id, "missing page"))
        }
        fn write_page(&self, id: u32, mut page: Page) -> Result<(), PagerError> {
            page.update_checksum();
            self.pages.lock().expect("pages").insert(id, page);
            Ok(())
        }
        fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
            let page = Page::new(kind, self.next.fetch_add(1, AtomicOrdering::Relaxed) + 1);
            self.write_page(page.page_id(), page.clone())?;
            Ok(page)
        }
        fn free_page(&self, id: u32) -> Result<(), PagerError> {
            assert!(self.freed.lock().expect("freed").insert(id), "freed twice");
            Ok(())
        }
        fn page_count(&self) -> Result<u32, PagerError> {
            Ok(self.next.load(AtomicOrdering::Relaxed) + 1)
        }
        fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
            Ok(())
        }
        fn keep_old_image(&self, id: u32) -> Result<(), PagerError> {
            self.old_images.lock().expect("old images").insert(id);
            Ok(())
        }
    }

    fn key(id: u64) -> Vec<u8> {
        id.to_be_bytes().to_vec()
    }

    /// Some rows fill a leaf quickly, one in fifty has pages of its own.
    fn value(id: u64, generation: u64) -> Vec<u8> {
        let length = if id % 50 == 7 {
            40_000
        } else {
            40 + (id * 31 + generation * 17) as usize % 300
        };
        let mut random = id * 7_919 + generation * 104_729 + 1;
        (0..length)
            .map(|_| {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                random as u8
            })
            .collect()
    }

    fn published(rows: u64) -> (Arc<Pages>, BTree<Pages>) {
        let pages = Arc::new(Pages::default());
        let tree = BTree::new_verified(Arc::clone(&pages)).expect("tree");
        let rows: Vec<_> = (0..rows)
            .map(|id| (key(id * 2), value(id * 2, 0)))
            .collect();
        tree.bulk_insert_sorted(&rows).expect("rows");
        tree.seal_page_proofs().expect("published");
        (pages, tree)
    }

    /// Changed, new and removed rows all over the tree, in key order.
    struct Change {
        removed: Vec<Vec<u8>>,
        written: Vec<(Vec<u8>, Vec<u8>)>,
    }

    fn changes(rows: u64, generation: u64) -> Change {
        let mut change = Change {
            removed: Vec::new(),
            written: Vec::new(),
        };
        for id in 0..rows * 2 + 400 {
            let random = (id * 2_654_435_761 + generation * 40_503) >> 7;
            let there = id % 2 == 0 && id < rows * 2;
            // A run of neighbours goes, so that leaves are merged.
            if there && generation == 1 && (500..900).contains(&id) {
                change.removed.push(key(id));
            } else if (there && random % 11 == 0) || (!there && generation == 1 && random % 5 == 0)
            {
                change.written.push((key(id), value(id, generation)));
            }
        }
        change
    }

    fn apply<P: PageStore>(tree: &BTree<P>, change: &Change) {
        let removed: Vec<&[u8]> = change.removed.iter().map(Vec::as_slice).collect();
        assert!(tree.change_sorted(&removed, &[]).expect("removed rows"));
        tree.upsert_batch_sorted(&change.written).expect("rows");
    }

    fn rows(tree: &BTree<Pages>) -> Vec<(Vec<u8>, Vec<u8>)> {
        tree.range(&[], &[0xff; 9]).expect("rows")
    }

    #[test]
    fn an_exchange_leaves_the_pages_an_ordinary_change_leaves() {
        const ROWS: u64 = 3_000;
        let (plain_pages, plain) = published(ROWS);
        let (pages, tree) = published(ROWS);
        for generation in 1..=3 {
            let change = changes(ROWS, generation);
            apply(&plain, &change);

            let before = rows(&tree);
            let proof = tree.sealed_primary_image();
            let staged = tree.stage().expect("staged");
            apply(&staged, &change);
            assert!(staged.changed_pages() > 20 && staged.bytes() > 0);
            assert_eq!(rows(&tree), before, "nobody sees a staged row");
            let exchange = staged.finish().expect("finished");
            assert_eq!(rows(&tree), before, "nobody sees a finished row");
            assert_eq!(tree.sealed_primary_image(), proof);
            let old_images = pages.old_images.lock().expect("old images").clone();
            assert!(exchange
                .changed
                .iter()
                .all(|page| old_images.contains(&page.page_id)));
            assert!(exchange.changed_pages() > 20);
            // Only the first change brings new keys, so only it has to split leaves.
            assert!(generation > 1 || exchange.added_pages() > 0);
            assert!(tree.exchange(exchange).expect("exchanged"));

            let plain_proof = plain.seal_page_proofs().expect("sealed").expect("proof");
            let proof = tree.seal_page_proofs().expect("sealed").expect("proof");
            assert_eq!(rows(&tree), rows(&plain));
            assert_eq!(plain_proof.0, proof.0, "the same root");
            assert_eq!(
                plain_proof.1.reference.digest, proof.1.reference.digest,
                "the proof covers every page: generation {generation}"
            );
            assert_eq!(
                *plain_pages.freed.lock().expect("freed"),
                *pages.freed.lock().expect("freed"),
                "the same pages are given back"
            );

            // The tree goes on from what the exchange left in memory.
            let next = 1_000_000 + generation;
            for tree in [&plain, &tree] {
                tree.insert(&key(next), &value(next, 0)).expect("append");
                tree.seal_page_proofs().expect("sealed");
            }
            assert_eq!(rows(&tree), rows(&plain));
        }
    }

    #[test]
    fn a_tree_that_changed_since_declines_an_exchange() {
        let (pages, tree) = published(1_000);
        let change = changes(1_000, 1);
        let staged = tree.stage().expect("staged");
        apply(&staged, &change);
        let exchange = staged.finish().expect("finished");
        let (row, _) = &change.written[change.written.len() / 2];
        tree.upsert(row, b"written by somebody else").expect("row");
        let before = rows(&tree);
        let added: Vec<u32> = exchange.added.iter().map(|(id, _)| *id).collect();
        assert!(!added.is_empty());
        assert!(!tree.exchange(exchange).expect("declined"));
        assert_eq!(rows(&tree), before);
        let freed = pages.freed.lock().expect("freed").clone();
        assert!(added.iter().all(|id| freed.contains(id)), "no page is lost");
        tree.seal_page_proofs().expect("the tree is still usable");
    }

    #[test]
    fn a_discarded_change_leaves_nothing() {
        let (pages, tree) = published(1_000);
        let before = rows(&tree);
        let proof = tree.sealed_primary_image();
        let count = pages.page_count().expect("count");
        let staged = tree.stage().expect("staged");
        apply(&staged, &changes(1_000, 1));
        staged.discard().expect("discarded");
        assert_eq!(rows(&tree), before);
        assert_eq!(tree.sealed_primary_image(), proof);
        let freed = pages.freed.lock().expect("freed").clone();
        let taken = pages.page_count().expect("count");
        assert!(taken > count);
        assert!((count..taken).all(|id| freed.contains(&id)));
    }

    #[test]
    fn an_empty_tree_takes_its_first_rows_in_an_exchange() {
        let pages = Arc::new(Pages::default());
        let tree = BTree::new_verified(Arc::clone(&pages)).expect("tree");
        let staged = tree.stage().expect("staged");
        let first: Vec<_> = (0..2_000).map(|id| (key(id), value(id, 0))).collect();
        staged.bulk_insert_sorted(&first).expect("rows");
        let exchange = staged.finish().expect("finished");
        assert_eq!(exchange.changed_pages(), 0, "nothing stands still for it");
        assert!(tree.exchange(exchange).expect("exchanged"));
        assert_eq!(rows(&tree), first);
        tree.seal_page_proofs().expect("sealed");
        assert_eq!(rows(&tree), first);
    }
}
