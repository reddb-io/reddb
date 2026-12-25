//! Page operations used by the shared B-tree and overflow algorithms.
use super::page::{Page, PageType};
use super::page_cache::RingBufferContext;
use super::pager::{Pager, PagerError, WalBarrier};
use reddb_file::VfsFile;

pub trait PageStore {
    fn read_page(&self, page_id: u32) -> Result<Page, PagerError>;
    /// Inspect a page by shared reference without cloning its 16 KiB buffer on
    /// resident hits (`M-15` Slice 1). Default falls back to [`Self::read_page`].
    fn with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError>
    where
        Self: Sized,
    {
        let page = self.read_page(page_id)?;
        Ok(read(&page))
    }
    fn read_page_with_strategy(
        &self,
        page_id: u32,
        _strategy: &mut RingBufferContext,
    ) -> Result<Page, PagerError> {
        self.read_page(page_id)
    }
    fn write_page(&self, page_id: u32, page: Page) -> Result<(), PagerError>;
    fn write_page_with_strategy(
        &self,
        page_id: u32,
        page: Page,
        _strategy: &mut RingBufferContext,
    ) -> Result<(), PagerError> {
        self.write_page(page_id, page)
    }
    /// [`Self::write_page`] for an image whose checksum is up to date.
    fn write_prepared_page(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        self.write_page(page_id, page)
    }
    /// Keep what a crash restores for a page that is about to be replaced.
    /// The write does so itself; this is for a caller that has the time now
    /// and must be quick then.
    fn keep_old_image(&self, _page_id: u32) -> Result<(), PagerError> {
        Ok(())
    }
    fn allocate_page(&self, page_type: PageType) -> Result<Page, PagerError>;
    /// Allocate `count` pages of `page_type`, invoke `fill(&ids, &mut pages)`
    /// once on the freshly allocated pages, checksum them once, and persist
    /// them in a single batched operation (`B-114b`).
    ///
    /// When `bypass_cache` is `true` and the underlying store has an active
    /// unpublished ownership epoch, pages are streamed directly to storage
    /// without polluting the page cache or paying redundant blank-page
    /// clone/checksum/digest passes.
    fn allocate_initialized_pages(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        mut fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<u32>, PagerError>
    where
        Self: Sized,
    {
        if count == 0 {
            return Ok(Vec::new());
        }
        let _ = bypass_cache;
        let mut pages = Vec::with_capacity(count);
        let mut ids = Vec::with_capacity(count);
        for _ in 0..count {
            let page = self.allocate_page(page_type)?;
            ids.push(page.page_id());
            pages.push(page);
        }
        fill(&ids, &mut pages);
        for (id, page) in ids.iter().copied().zip(pages) {
            self.write_page(id, page)?;
        }
        Ok(ids)
    }
    /// Like [`Self::allocate_initialized_pages`], additionally returning each
    /// page's post-checksum BLAKE3 image digest so callers (`TreePageStore` or
    /// off-lock pre-writers) avoid re-reading or re-hashing freshly written
    /// pages (`B-114b`).
    fn allocate_initialized_pages_with_digests(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        mut fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<(u32, [u8; 32])>, PagerError>
    where
        Self: Sized,
    {
        if count == 0 {
            return Ok(Vec::new());
        }
        let _ = bypass_cache;
        let mut pages = Vec::with_capacity(count);
        let mut ids = Vec::with_capacity(count);
        for _ in 0..count {
            let page = self.allocate_page(page_type)?;
            ids.push(page.page_id());
            pages.push(page);
        }
        fill(&ids, &mut pages);
        let mut out = Vec::with_capacity(count);
        for (id, mut page) in ids.into_iter().zip(pages) {
            page.update_checksum();
            let digest = page.image_digest();
            self.write_page(id, page)?;
            out.push((id, digest));
        }
        Ok(out)
    }
    fn free_page(&self, page_id: u32) -> Result<(), PagerError>;
    fn page_count(&self) -> Result<u32, PagerError>;
    /// A generation proof retains old paths until its new root is published.
    fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
        Err(PagerError::InvalidDatabase(
            "page generation proofs require deferred reclamation".into(),
        ))
    }
    fn prefetch_hint(&self, _page_id: u32) {}
    /// [`Self::read_page`] that never waits: `None` only while a dirty image
    /// another thread's ownership epoch evicted is on its way to the file.
    /// A store without such an epoch always answers.
    fn try_read_page(&self, page_id: u32) -> Result<Option<Page>, PagerError> {
        self.read_page(page_id).map(Some)
    }
    /// Strategy-aware counterpart of [`Self::try_read_page`].
    fn try_read_page_with_strategy(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Option<Page>, PagerError> {
        self.read_page_with_strategy(page_id, strategy).map(Some)
    }
    /// Non-blocking zero-clone counterpart of [`Self::try_read_page`] (`M-15` Slice 1).
    fn try_with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<Option<R>, PagerError>
    where
        Self: Sized,
    {
        Ok(self.try_read_page(page_id)?.map(|page| read(&page)))
    }
    /// Between two [`Self::try_read_page`] calls that declined. The caller
    /// holds nothing the store's writers need.
    fn wait_to_retry_read(&self) {}
    /// Enters the store's ownership epoch, if it has one. Callers that hold
    /// their own lock across store calls take this first, so they never wait
    /// for the epoch while holding what its owner needs.
    fn ownership_guard(&self) -> Option<parking_lot::ReentrantMutexGuard<'_, ()>> {
        None
    }
}

impl<F: VfsFile, W: WalBarrier> PageStore for Pager<F, W> {
    fn read_page(&self, id: u32) -> Result<Page, PagerError> {
        self.read_page(id)
    }
    fn with_read_page<R>(
        &self,
        id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError> {
        self.with_read_page(id, read)
    }
    fn read_page_with_strategy(
        &self,
        id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Page, PagerError> {
        self.read_page_with_strategy(id, strategy)
    }
    fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
        self.write_page(id, page)
    }
    fn write_page_with_strategy(
        &self,
        id: u32,
        page: Page,
        strategy: &mut RingBufferContext,
    ) -> Result<(), PagerError> {
        self.write_page_with_strategy(id, page, strategy)
    }
    fn write_prepared_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
        self.write_prepared_page(id, page)
    }
    fn keep_old_image(&self, id: u32) -> Result<(), PagerError> {
        self.keep_old_image(id)
    }
    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        self.allocate_page(kind)
    }
    fn allocate_initialized_pages(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<u32>, PagerError> {
        self.allocate_initialized_pages(page_type, count, bypass_cache, fill)
    }
    fn allocate_initialized_pages_with_digests(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<(u32, [u8; 32])>, PagerError> {
        self.allocate_initialized_pages_with_digests(page_type, count, bypass_cache, fill)
    }
    fn free_page(&self, id: u32) -> Result<(), PagerError> {
        self.free_page(id)
    }
    fn page_count(&self) -> Result<u32, PagerError> {
        self.page_count()
    }
    fn try_read_page(&self, id: u32) -> Result<Option<Page>, PagerError> {
        self.try_read_page(id)
    }
    fn try_read_page_with_strategy(
        &self,
        id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Option<Page>, PagerError> {
        self.try_read_page_with_strategy(id, strategy)
    }
    fn try_with_read_page<R>(
        &self,
        id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<Option<R>, PagerError> {
        self.try_with_read_page(id, read)
    }
    fn wait_to_retry_read(&self) {
        self.wait_to_retry_read()
    }
    fn ownership_guard(&self) -> Option<parking_lot::ReentrantMutexGuard<'_, ()>> {
        Some(self.lock_ownership_mutations())
    }

    fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
        self.enable_deferred_reclamation()
    }
}
