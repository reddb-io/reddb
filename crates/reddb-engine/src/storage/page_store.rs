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
    fn allocate_page(&self, page_type: PageType) -> Result<Page, PagerError>;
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
    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        self.allocate_page(kind)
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
