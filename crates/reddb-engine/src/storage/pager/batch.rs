//! Exclusive-owner batches prepared in the original double-write zone.
use super::*;

impl<F: VfsFile, W: WalBarrier> Pager<F, W> {
    pub(super) fn batch_active(&self) -> Result<bool, PagerError> {
        Ok(self
            .staged_pages_active
            .load(std::sync::atomic::Ordering::Acquire))
    }

    pub(super) fn bounded_writeback(&self) -> Result<bool, PagerError> {
        Ok(self.batch_active()? || self.file_read()?.max_read_buffer_bytes() < 2 * PAGE_SIZE)
    }

    /// The host must exclude readers and other mutations through completion.
    /// Prepare at most one native DWB frame; neither old homes nor allocator
    /// roots are changed while images are staged. This is not SQL isolation.
    /// Guarded formats require independent frame publication and cannot use
    /// this legacy preparation path.
    pub fn begin_write_batch(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if !self.dwb_enabled || self.batch_active()? {
            return Err(PagerError::InvalidDatabase(
                "write batch requires double-write protection and no active batch".into(),
            ));
        }
        if pager_io::requires_dwb_publication(&mut *self.file_write()?)? {
            return Err(PagerError::InvalidDatabase(
                "prepared batches cannot publish guarded DWB authority".into(),
            ));
        }
        self.sync()?;
        let _file = self.file_write()?;
        *self
            .staged_pages
            .lock()
            .map_err(|_| PagerError::LockPoisoned)? = Some(pager_io::StagedPageBatch::default());
        self.staged_pages_active
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// The complete original RDDW frame crosses its barrier before any home
    /// write. Existing recovery finishes all images after an interrupted commit.
    /// An error is ambiguous and fences this owner until reopen.
    pub fn commit_write_batch(&self) -> Result<(), PagerError> {
        let _ownership = self.lock_ownership_mutations();
        self.ensure_writeback_available()?;
        if !self.batch_active()? {
            return Err(PagerError::InvalidDatabase(
                "no prepared write batch".into(),
            ));
        }
        let result = (|| {
            self.flush()?;
            self.wal.flush_page_ownership().map_err(PagerError::Io)?;
            let mut file = self.file_write()?;
            let batch = self
                .staged_pages
                .lock()
                .map_err(|_| PagerError::LockPoisoned)?
                .take()
                .expect("active batch under exclusive mutation fence");
            self.staged_pages_active
                .store(false, std::sync::atomic::Ordering::Release);
            batch.publish(&mut *file)?;
            drop(file);
            if *self.header_dirty_lock()? {
                self.write_header_and_sync()?;
            }
            Ok(())
        })();
        if result.is_err() {
            self.writeback_failed
                .store(true, std::sync::atomic::Ordering::Release);
        }
        result
    }

    /// Discard only the live owner. Recovery discards incomplete staging or
    /// finishes a sealed frame; provisional cache contents are never exposed.
    pub fn fence_write_batch(&self) {
        self.writeback_failed
            .store(true, std::sync::atomic::Ordering::Release);
    }
}
