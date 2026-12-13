//! Transaction Manager
//!
//! Provides ACID transaction support for the RedDB storage engine.
//!
//! # Transaction Lifecycle
//!
//! 1. Begin: Allocate transaction ID, write Begin record to WAL
//! 2. Read/Write: Track page reads and buffer page writes
//! 3. Commit: Write Commit record to WAL, sync WAL
//! 4. Rollback: Write Rollback record to WAL, discard buffered writes
//!
//! # Isolation Level
//!
//! Currently implements Read Committed isolation:
//! - Reads see committed data at the start of the statement
//! - No dirty reads
//! - Possible non-repeatable reads
//!
//! # References
//!
//! - Turso `core/transaction.rs` - Transaction implementation
//! - SQLite transaction documentation

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use parking_lot::Mutex;
#[cfg(test)]
use parking_lot::MutexGuard;

use super::append_coordinator::WalAppendCoordinator;
use super::record::WalRecord;
use super::writer::WalWriter;
use crate::storage::engine::{Page, Pager, PAGE_SIZE};
use crate::storage::transaction::snapshot::SnapshotManager;

/// Transaction state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxState {
    /// Transaction is active and can perform operations
    Active,
    /// Transaction has been committed
    Committed,
    /// Transaction has been rolled back
    Aborted,
}

/// Transaction error types
#[derive(Debug, thiserror::Error)]
pub enum TxError {
    /// I/O error
    #[error("I/O error: {0}")]
    Io(io::Error),
    /// Pager error
    #[error("Pager error: {0}")]
    Pager(String),
    /// Internal lock was poisoned by a panic
    #[error("Lock poisoned: {0}")]
    LockPoisoned(&'static str),
    /// Transaction is not active
    #[error("Transaction is not active")]
    NotActive,
    /// Transaction already committed
    #[error("Transaction already committed")]
    AlreadyCommitted,
    /// Transaction already aborted
    #[error("Transaction already aborted")]
    AlreadyAborted,
    /// Write conflict
    #[error("Write conflict on page {0}")]
    WriteConflict(u32),
    /// Invalid page data
    #[error("Invalid page: {0}")]
    InvalidPage(String),
}

impl From<io::Error> for TxError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// A buffered page write
#[derive(Clone)]
struct BufferedWrite {
    page_id: u32,
    data: [u8; PAGE_SIZE],
}

/// A single transaction
///
/// Transactions buffer writes and commit them atomically to the WAL.
pub struct Transaction {
    /// Transaction ID
    id: u64,
    /// Transaction state
    state: TxState,
    /// Buffered page writes (page_id -> page data)
    write_set: HashMap<u32, BufferedWrite>,
    /// Pages read in this transaction (for conflict detection)
    read_set: Vec<u32>,
    /// Reference to the transaction manager
    manager: Arc<TransactionManager>,
}

impl Transaction {
    /// Get transaction ID
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Get transaction state
    pub fn state(&self) -> TxState {
        self.state
    }

    /// Check if transaction is active
    pub fn is_active(&self) -> bool {
        self.state == TxState::Active
    }

    /// Read a page through this transaction
    ///
    /// If the page has been written in this transaction, returns the buffered version.
    /// Otherwise, reads from the pager.
    pub fn read_page(&mut self, page_id: u32) -> Result<Page, TxError> {
        if self.state != TxState::Active {
            return Err(TxError::NotActive);
        }

        // Check write set first
        if let Some(buffered) = self.write_set.get(&page_id) {
            return Ok(Page::from_bytes(buffered.data));
        }

        // Track the read
        self.read_set.push(page_id);

        // Read from pager
        self.manager
            .pager
            .read_page(page_id)
            .map_err(|e| TxError::Pager(e.to_string()))
    }

    /// Write a page through this transaction
    ///
    /// The write is buffered and will be committed to the WAL on commit.
    pub fn write_page(&mut self, page_id: u32, page: Page) -> Result<(), TxError> {
        if self.state != TxState::Active {
            return Err(TxError::NotActive);
        }

        // Buffer the write
        let mut data = [0u8; PAGE_SIZE];
        data.copy_from_slice(page.as_bytes());

        self.write_set
            .insert(page_id, BufferedWrite { page_id, data });

        Ok(())
    }

    /// Commit the transaction
    ///
    /// Writes all buffered pages to the WAL, then writes a Commit record.
    ///
    /// **Read-only fast path:** when `write_set` is empty, the
    /// transaction wrote nothing, so there is nothing to make
    /// durable. We skip the WAL append, the `wal.sync()` (which costs
    /// ~100 µs of fsync), and the pager apply loop entirely. The
    /// transaction still transitions to `Committed` and unregisters
    /// from the manager so subsequent state checks work correctly.
    /// This mirrors postgres' optimisation in `RecordTransactionCommit`
    /// (`xact.c`) which skips `XLogFlush` when nothing was written.
    pub fn commit(mut self) -> Result<(), TxError> {
        if self.state != TxState::Active {
            return match self.state {
                TxState::Committed => Err(TxError::AlreadyCommitted),
                TxState::Aborted => Err(TxError::AlreadyAborted),
                _ => Err(TxError::NotActive),
            };
        }

        // ── Read-only fast path ─────────────────────────────────────
        // No writes → no WAL record → no fsync. Saves ~100 µs per
        // read-only commit and removes contention on the WAL writer
        // mutex for read-heavy workloads.
        if self.write_set.is_empty() {
            self.state = TxState::Committed;
            self.manager.unregister_transaction(self.id);
            self.manager.snapshot_manager.commit(self.id);
            return Ok(());
        }

        // ── Encode phase (no lock) ──────────────────────────────────
        // Encode every WAL record into one contiguous byte blob
        // OUTSIDE any lock. This is the bulk of the per-commit work
        // and pays no contention cost — the old path encoded each
        // record while holding `Mutex<WalWriter>`, which under 16-way
        // concurrency produced the park-convoy that bottlenecked
        // `concurrent` and `insert_sequential`.
        let mut blob = Vec::with_capacity(64 + self.write_set.len() * (PAGE_SIZE + 32));
        for (page_id, buffered) in &self.write_set {
            let record = WalRecord::PageWrite {
                tx_id: self.id,
                page_id: *page_id,
                data: buffered.data.to_vec(),
            };
            // Encode straight into the per-call blob scratch — no fresh Vec
            // per record. `blob` is owned by this commit frame and never
            // shared across appenders, so this is safe on the lock-free path.
            record.encode_into(&mut blob);
        }
        WalRecord::Commit { tx_id: self.id }.encode_into(&mut blob);

        // ── Reserve + enqueue (lock-free) ───────────────────────────
        // One atomic fetch_add reserves our LSN range; one
        // SegQueue::push hands the bytes to the leader. Both
        // operations are wait-free for the writer.
        let commit_lsn = self.manager.coordinator.reserve_and_enqueue(blob);

        // ── Wait for durability ─────────────────────────────────────
        // If `durable_lsn >= commit_lsn` already, the leader (some
        // earlier thread) covered us — return immediately. Otherwise
        // we either become the leader and drive the drain, or park
        // on the coordinator's parking_lot::Condvar until a leader
        // publishes a `durable_lsn` past our target.
        self.manager
            .coordinator
            .commit_at_least(commit_lsn, &self.manager.wal)
            .map_err(TxError::Io)?;

        // Apply writes to pager cache (for immediate visibility)
        for (page_id, buffered) in &self.write_set {
            let page = Page::from_bytes(buffered.data);
            self.manager
                .pager
                .write_page(*page_id, page)
                .map_err(|e| TxError::Pager(e.to_string()))?;
        }

        self.state = TxState::Committed;

        // Unregister from manager
        self.manager.unregister_transaction(self.id);
        self.manager.snapshot_manager.commit(self.id);

        Ok(())
    }

    /// Rollback the transaction
    ///
    /// Discards all buffered writes and writes a Rollback record to the WAL.
    pub fn rollback(mut self) -> Result<(), TxError> {
        if self.state != TxState::Active {
            return match self.state {
                TxState::Committed => Err(TxError::AlreadyCommitted),
                TxState::Aborted => Err(TxError::AlreadyAborted),
                _ => Err(TxError::NotActive),
            };
        }

        // Route rollback through the coordinator so its bytes land
        // in LSN order with any concurrent commits. Going around the
        // coordinator (direct `wal.lock().append`) would race with
        // the leader's `append_bytes` and corrupt the file.
        let blob = WalRecord::Rollback { tx_id: self.id }.encode();
        let target = self.manager.coordinator.reserve_and_enqueue(blob);
        self.manager
            .coordinator
            .commit_at_least(target, &self.manager.wal)
            .map_err(TxError::Io)?;

        // Clear write set
        self.write_set.clear();
        self.state = TxState::Aborted;

        // Unregister from manager
        self.manager.unregister_transaction(self.id);
        self.manager.snapshot_manager.rollback(self.id);

        Ok(())
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        // If transaction is still active when dropped, it means it was neither
        // committed nor rolled back. This is a bug, but we'll clean up anyway.
        if self.state == TxState::Active {
            // Best-effort rollback through the coordinator. We can't
            // bypass the coordinator with a direct `wal.lock()` here:
            // any in-flight reservations would still be holding LSN
            // slots ahead of us and the file would gain a hole. The
            // coordinator handles ordering correctly even from Drop.
            let blob = WalRecord::Rollback { tx_id: self.id }.encode();
            let target = self.manager.coordinator.reserve_and_enqueue(blob);
            let _ = self
                .manager
                .coordinator
                .commit_at_least(target, &self.manager.wal);
            self.manager.unregister_transaction(self.id);
            self.manager.snapshot_manager.rollback(self.id);
        }
    }
}

/// Transaction Manager
///
/// Coordinates transactions and manages the WAL.
pub struct TransactionManager {
    /// Pager for reading/writing pages
    pager: Arc<Pager>,
    /// WAL writer protected by a `parking_lot::Mutex`. The mutex is
    /// taken only by the leader-flush path inside the coordinator;
    /// concurrent writers no longer contend on it during the
    /// encode-and-append step. See [`WalAppendCoordinator`].
    wal: Mutex<WalWriter>,
    /// WAL file path
    wal_path: PathBuf,
    /// Active transaction IDs
    active_transactions: RwLock<Vec<u64>>,
    /// Shared XID authority used by row MVCC and page-level WAL transactions.
    snapshot_manager: Arc<SnapshotManager>,
    /// Lock-free append coordinator. Replaces the per-commit
    /// `wal.lock()` that used to serialise 16 concurrent writers
    /// (Roadmap #2 / issue #157). Writers reserve an LSN range via
    /// atomic fetch_add, push their encoded bytes onto a SegQueue,
    /// then call `commit_at_least` to wait for durability. The
    /// first thread into `commit_at_least` becomes the leader and
    /// drives the WAL drain + fsync; everyone else parks on the
    /// coordinator's condvar.
    coordinator: WalAppendCoordinator,
}

impl TransactionManager {
    /// Create a new transaction manager
    ///
    /// # Arguments
    ///
    /// * `pager` - The pager to use for page I/O
    /// * `wal_path` - Path to the WAL file
    pub fn new(pager: Arc<Pager>, wal_path: impl AsRef<Path>) -> io::Result<Self> {
        Self::new_with_snapshot_manager(pager, wal_path, Arc::new(SnapshotManager::new()))
    }

    /// Create a transaction manager using the provided snapshot/XID manager.
    pub fn new_with_snapshot_manager(
        pager: Arc<Pager>,
        wal_path: impl AsRef<Path>,
        snapshot_manager: Arc<SnapshotManager>,
    ) -> io::Result<Self> {
        let wal_path = wal_path.as_ref().to_path_buf();
        let wal = WalWriter::open(&wal_path)?;
        let initial_current = wal.current_lsn();
        let initial_durable = wal.durable_lsn();

        Ok(Self {
            pager,
            wal: Mutex::new(wal),
            wal_path,
            active_transactions: RwLock::new(Vec::new()),
            snapshot_manager,
            coordinator: WalAppendCoordinator::new(initial_current, initial_durable),
        })
    }

    #[cfg(test)]
    fn wal_writer(&self) -> Result<MutexGuard<'_, WalWriter>, TxError> {
        // parking_lot::Mutex does not poison on panic, so this is
        // infallible. We keep the `Result` return type to avoid
        // touching every call site, but the error variant is now
        // unreachable in normal operation. Tests that previously
        // poisoned the std::sync::Mutex deliberately have been
        // adjusted to assert the new non-poisoning behaviour.
        Ok(self.wal.lock())
    }

    fn active_transactions_write(&self) -> RwLockWriteGuard<'_, Vec<u64>> {
        self.active_transactions
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn active_transactions_read(&self) -> RwLockReadGuard<'_, Vec<u64>> {
        self.active_transactions
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Begin a new transaction
    pub fn begin(self: &Arc<Self>) -> Result<Transaction, TxError> {
        let tx_id = self.snapshot_manager.begin();

        // Route the Begin record through the coordinator (same
        // ordering guarantees as commit/rollback). Begin is not
        // strictly required to be durable before subsequent appends
        // — recovery treats a Begin without a matching Commit as a
        // rolled-back txn — so we don't wait on `commit_at_least`.
        // The bytes are queued and the next leader picks them up
        // alongside our own Commit record when we eventually commit.
        let blob = WalRecord::Begin { tx_id }.encode();
        let _begin_lsn = self.coordinator.reserve_and_enqueue(blob);

        // Register transaction
        {
            let mut active = self.active_transactions_write();
            active.push(tx_id);
        }

        Ok(Transaction {
            id: tx_id,
            state: TxState::Active,
            write_set: HashMap::new(),
            read_set: Vec::new(),
            manager: Arc::clone(self),
        })
    }

    /// Unregister a transaction (called on commit/rollback)
    fn unregister_transaction(&self, tx_id: u64) {
        let mut active = self.active_transactions_write();
        active.retain(|&id| id != tx_id);
    }

    /// Get list of active transaction IDs
    pub fn active_transactions(&self) -> Vec<u64> {
        self.active_transactions_read().clone()
    }

    /// Get WAL file path
    pub fn wal_path(&self) -> &Path {
        &self.wal_path
    }

    /// Get reference to pager
    pub fn pager(&self) -> &Arc<Pager> {
        &self.pager
    }

    /// Sync WAL to disk. Drains every byte that has been reserved
    /// via the coordinator — i.e. waits until the coordinator's
    /// `next_lsn` is durable.
    pub fn sync_wal(&self) -> io::Result<()> {
        let target = self.coordinator.next_lsn();
        self.coordinator.commit_at_least(target, &self.wal)
    }

    /// Check if there are active transactions
    pub fn has_active_transactions(&self) -> bool {
        !self.active_transactions_read().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::engine::PageType;

    struct TxFixture {
        _dir: tempfile::TempDir,
        wal_path: PathBuf,
        pager: Arc<Pager>,
        tm: Arc<TransactionManager>,
    }

    impl TxFixture {
        fn new(name: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("test.db");
            let wal_path = reddb_file::layout::wal_component_temp_path(
                dir.path(),
                "transaction",
                name,
                std::process::id(),
            );
            let pager = Arc::new(Pager::open_default(&db_path).unwrap());
            let tm = Arc::new(TransactionManager::new(Arc::clone(&pager), &wal_path).unwrap());
            Self {
                _dir: dir,
                wal_path,
                pager,
                tm,
            }
        }
        fn alloc_page(&self, byte100: Option<u8>) -> u32 {
            let mut page = self.pager.allocate_page(PageType::BTreeLeaf).unwrap();
            let id = page.page_id();
            if let Some(b) = byte100 {
                page.as_bytes_mut()[100] = b;
                self.pager.write_page(id, page).unwrap();
            }
            id
        }
        fn make_page(id: u32, offset: usize, val: u8) -> Page {
            let mut p = Page::new(PageType::BTreeLeaf, id);
            p.as_bytes_mut()[offset] = val;
            p
        }
    }

    #[test]
    fn test_commit_rollback_isolation_and_multiple_transactions() {
        let f = TxFixture::new("commit_rollback");
        let p1 = f.alloc_page(Some(0x11));
        let p2 = f.alloc_page(None);

        let mut tx = f.tm.begin().unwrap();
        assert!(tx.is_active());
        tx.write_page(p1, TxFixture::make_page(p1, 100, 0xAB))
            .unwrap();
        assert_eq!(tx.read_page(p1).unwrap().as_bytes()[100], 0xAB);
        assert_eq!(
            f.pager.read_page(p1).unwrap().as_bytes()[100],
            0x11,
            "uncommitted write must stay isolated"
        );
        tx.rollback().unwrap();
        assert_eq!(f.pager.read_page(p1).unwrap().as_bytes()[100], 0x11);

        let mut tx1 = f.tm.begin().unwrap();
        tx1.write_page(p1, TxFixture::make_page(p1, 100, 0xCD))
            .unwrap();
        assert_eq!(tx1.read_page(p1).unwrap().as_bytes()[100], 0xCD);
        tx1.commit().unwrap();
        assert_eq!(f.pager.read_page(p1).unwrap().as_bytes()[100], 0xCD);

        let mut tx2 = f.tm.begin().unwrap();
        tx2.write_page(p2, TxFixture::make_page(p2, 100, 0x22))
            .unwrap();
        tx2.commit().unwrap();
        assert_eq!(f.pager.read_page(p1).unwrap().as_bytes()[100], 0xCD);
        assert_eq!(f.pager.read_page(p2).unwrap().as_bytes()[100], 0x22);
    }

    #[test]
    fn test_active_tracking_snapshot_xid_and_panic_recovery() {
        let f = TxFixture::new("tracking");
        assert!(!f.tm.has_active_transactions());
        let tx1 = f.tm.begin().unwrap();
        let tx1_id = tx1.id();
        assert!(f.tm.has_active_transactions() && f.tm.active_transactions().contains(&tx1_id));
        let tx2 = f.tm.begin().unwrap();
        let tx2_id = tx2.id();
        assert_eq!(f.tm.active_transactions().len(), 2);
        tx1.commit().unwrap();
        assert!(
            !f.tm.active_transactions().contains(&tx1_id)
                && f.tm.active_transactions().contains(&tx2_id)
        );
        tx2.rollback().unwrap();
        assert!(!f.tm.has_active_transactions());

        let poison_target = Arc::clone(&f.tm);
        let _ = std::thread::spawn(move || {
            let _guard = poison_target.wal.lock();
            panic!("would-poison std::sync::Mutex");
        })
        .join();
        f.tm.begin()
            .expect("parking_lot must not poison on panic")
            .commit()
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let pager = Arc::new(Pager::open_default(&dir.path().join("snap.db")).unwrap());
        let wal_path = reddb_file::layout::wal_component_temp_path(
            dir.path(),
            "transaction",
            "snapshot-xid",
            std::process::id(),
        );
        let sm = Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        let row_xid = sm.begin();
        sm.commit(row_xid);
        let tm = Arc::new(
            TransactionManager::new_with_snapshot_manager(pager, &wal_path, Arc::clone(&sm))
                .unwrap(),
        );
        let tx = tm.begin().unwrap();
        assert_eq!(tx.id(), row_xid + 1);
        tx.commit().unwrap();
        assert_eq!(sm.peek_next_xid(), row_xid + 2);
    }

    #[test]
    fn read_only_commit_fast_path_and_subsequent_write_commit() {
        let f = TxFixture::new("ro_fast_path");
        let page_id = f.alloc_page(None);
        let durable_before = f.tm.wal_writer().unwrap().durable_lsn();
        let size_before = std::fs::metadata(&f.wal_path).unwrap().len();
        assert_eq!(size_before, reddb_file::WAL_FILE_HEADER_BYTES as u64);

        for _ in 0..100 {
            let tx = f.tm.begin().unwrap();
            let id = tx.id();
            tx.commit().unwrap();
            assert!(!f.tm.active_transactions().contains(&id));
        }
        assert_eq!(
            f.tm.wal_writer().unwrap().durable_lsn(),
            durable_before,
            "RO commit must not advance durable_lsn"
        );
        assert_eq!(
            std::fs::metadata(&f.wal_path).unwrap().len(),
            size_before,
            "RO commits must not grow WAL"
        );

        let mut rw = f.tm.begin().unwrap();
        rw.write_page(page_id, TxFixture::make_page(page_id, 42, 0x77))
            .unwrap();
        rw.commit().unwrap();
        assert!(std::fs::metadata(&f.wal_path).unwrap().len() > 8);
        assert_eq!(f.pager.read_page(page_id).unwrap().as_bytes()[42], 0x77);
    }
}
