use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use parking_lot::{Mutex, MutexGuard};

use super::append_coordinator::WalAppendCoordinator;
use super::record::WalRecord;
use super::writer::WalWriter;
use crate::storage::engine::{Page, Pager, PAGE_SIZE};
use crate::storage::transaction::snapshot::SnapshotManager;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxState {
    Active,
    Committed,
    Aborted,
}

#[derive(Debug)]
pub enum TxError {
    Io(io::Error),
    Pager(String),
    LockPoisoned(&'static str),
    NotActive,
    AlreadyCommitted,
    AlreadyAborted,
    WriteConflict(u32),
    InvalidPage(String),
}

impl std::fmt::Display for TxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {}", e),
            Self::Pager(msg) => write!(f, "Pager error: {}", msg),
            Self::LockPoisoned(name) => write!(f, "Lock poisoned: {}", name),
            Self::NotActive => write!(f, "Transaction is not active"),
            Self::AlreadyCommitted => write!(f, "Transaction already committed"),
            Self::AlreadyAborted => write!(f, "Transaction already aborted"),
            Self::WriteConflict(page_id) => write!(f, "Write conflict on page {}", page_id),
            Self::InvalidPage(msg) => write!(f, "Invalid page: {}", msg),
        }
    }
}

impl std::error::Error for TxError {}

impl From<io::Error> for TxError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

#[derive(Clone)]
struct BufferedWrite {
    page_id: u32,
    data: [u8; PAGE_SIZE],
}

pub struct Transaction {
    id: u64,
    state: TxState,
    write_set: HashMap<u32, BufferedWrite>,
    read_set: Vec<u32>,
    manager: Arc<TransactionManager>,
}

impl Transaction {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn state(&self) -> TxState {
        self.state
    }

    pub fn is_active(&self) -> bool {
        self.state == TxState::Active
    }

    pub fn read_page(&mut self, page_id: u32) -> Result<Page, TxError> {
        if self.state != TxState::Active {
            return Err(TxError::NotActive);
        }

        if let Some(buffered) = self.write_set.get(&page_id) {
            return Ok(Page::from_bytes(buffered.data));
        }

        self.read_set.push(page_id);

        self.manager
            .pager
            .read_page(page_id)
            .map_err(|e| TxError::Pager(e.to_string()))
    }

    pub fn write_page(&mut self, page_id: u32, page: Page) -> Result<(), TxError> {
        if self.state != TxState::Active {
            return Err(TxError::NotActive);
        }

        let mut data = [0u8; PAGE_SIZE];
        data.copy_from_slice(page.as_bytes());

        self.write_set
            .insert(page_id, BufferedWrite { page_id, data });

        Ok(())
    }

    pub fn commit(mut self) -> Result<(), TxError> {
        if self.state != TxState::Active {
            return match self.state {
                TxState::Committed => Err(TxError::AlreadyCommitted),
                TxState::Aborted => Err(TxError::AlreadyAborted),
                _ => Err(TxError::NotActive),
            };
        }

        if self.write_set.is_empty() {
            self.state = TxState::Committed;
            self.manager.unregister_transaction(self.id);
            self.manager.snapshot_manager.commit(self.id);
            return Ok(());
        }

        let mut blob = Vec::with_capacity(64 + self.write_set.len() * (PAGE_SIZE + 32));
        for (page_id, buffered) in &self.write_set {
            let record = WalRecord::PageWrite {
                tx_id: self.id,
                page_id: *page_id,
                data: buffered.data.to_vec(),
            };
            record.encode_into(&mut blob);
        }
        WalRecord::Commit { tx_id: self.id }.encode_into(&mut blob);

        let commit_lsn = self.manager.coordinator.reserve_and_enqueue(blob);

        self.manager
            .coordinator
            .commit_at_least(commit_lsn, &self.manager.wal)
            .map_err(TxError::Io)?;

        for (page_id, buffered) in &self.write_set {
            let page = Page::from_bytes(buffered.data);
            self.manager
                .pager
                .write_page(*page_id, page)
                .map_err(|e| TxError::Pager(e.to_string()))?;
        }

        self.state = TxState::Committed;

        self.manager.unregister_transaction(self.id);
        self.manager.snapshot_manager.commit(self.id);

        Ok(())
    }

    pub fn rollback(mut self) -> Result<(), TxError> {
        if self.state != TxState::Active {
            return match self.state {
                TxState::Committed => Err(TxError::AlreadyCommitted),
                TxState::Aborted => Err(TxError::AlreadyAborted),
                _ => Err(TxError::NotActive),
            };
        }

        let blob = WalRecord::Rollback { tx_id: self.id }.encode();
        let target = self.manager.coordinator.reserve_and_enqueue(blob);
        self.manager
            .coordinator
            .commit_at_least(target, &self.manager.wal)
            .map_err(TxError::Io)?;

        self.write_set.clear();
        self.state = TxState::Aborted;

        self.manager.unregister_transaction(self.id);
        self.manager.snapshot_manager.rollback(self.id);

        Ok(())
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.state == TxState::Active {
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

pub struct TransactionManager {
    pager: Arc<Pager>,
    wal: Mutex<WalWriter>,
    wal_path: PathBuf,
    active_transactions: RwLock<Vec<u64>>,
    snapshot_manager: Arc<SnapshotManager>,
    coordinator: WalAppendCoordinator,
}

impl TransactionManager {
    pub fn new(pager: Arc<Pager>, wal_path: impl AsRef<Path>) -> io::Result<Self> {
        Self::new_with_snapshot_manager(pager, wal_path, Arc::new(SnapshotManager::new()))
    }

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

    fn wal_writer(&self) -> Result<MutexGuard<'_, WalWriter>, TxError> {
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

    pub fn begin(self: &Arc<Self>) -> Result<Transaction, TxError> {
        let tx_id = self.snapshot_manager.begin();

        let blob = WalRecord::Begin { tx_id }.encode();
        let _begin_lsn = self.coordinator.reserve_and_enqueue(blob);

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

    fn unregister_transaction(&self, tx_id: u64) {
        let mut active = self.active_transactions_write();
        active.retain(|&id| id != tx_id);
    }

    pub fn active_transactions(&self) -> Vec<u64> {
        self.active_transactions_read().clone()
    }

    pub fn wal_path(&self) -> &Path {
        &self.wal_path
    }

    pub fn pager(&self) -> &Arc<Pager> {
        &self.pager
    }

    pub fn sync_wal(&self) -> io::Result<()> {
        let target = self.coordinator.next_lsn();
        self.coordinator.commit_at_least(target, &self.wal)
    }

    pub fn has_active_transactions(&self) -> bool {
        !self.active_transactions_read().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::engine::PageType;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("value is present")
            .as_nanos();
        std::env::temp_dir().join(format!("reddb_tx_test_{}", timestamp))
    }

    fn cleanup(dir: &Path) {
        let _ = fs::remove_dir_all(dir);
    }

    fn temp_wal_path(dir: &Path, name: &str) -> PathBuf {
        reddb_file::layout::wal_component_temp_path(dir, "transaction", name, std::process::id())
    }

    #[test]
    fn test_transaction_commit() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let wal_path = temp_wal_path(&dir, "commit");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));

        let page = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        let page_id = page.page_id();

        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let mut tx = tm.begin().expect("begin() should succeed");
        assert!(tx.is_active());

        let mut page = Page::new(PageType::BTreeLeaf, page_id);
        page.as_bytes_mut()[100] = 0xAB;
        tx.write_page(page_id, page)
            .expect("write_page() should succeed");

        let read_page = tx.read_page(page_id).expect("read_page() should succeed");
        assert_eq!(read_page.as_bytes()[100], 0xAB);

        tx.commit().expect("commit() should succeed");

        let final_page = pager
            .read_page(page_id)
            .expect("read_page() should succeed");
        assert_eq!(final_page.as_bytes()[100], 0xAB);

        cleanup(&dir);
    }

    #[test]
    fn test_transaction_rollback() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let wal_path = temp_wal_path(&dir, "rollback");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));

        let mut page = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        let page_id = page.page_id();
        page.as_bytes_mut()[100] = 0x11;
        pager
            .write_page(page_id, page)
            .expect("write_page() should succeed");

        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let mut tx = tm.begin().expect("begin() should succeed");

        let mut page = Page::new(PageType::BTreeLeaf, page_id);
        page.as_bytes_mut()[100] = 0xAB;
        tx.write_page(page_id, page)
            .expect("write_page() should succeed");

        let read_page = tx.read_page(page_id).expect("read_page() should succeed");
        assert_eq!(read_page.as_bytes()[100], 0xAB);

        tx.rollback().expect("rollback() should succeed");

        let final_page = pager
            .read_page(page_id)
            .expect("read_page() should succeed");
        assert_eq!(final_page.as_bytes()[100], 0x11);

        cleanup(&dir);
    }

    #[test]
    fn test_multiple_transactions() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let wal_path = temp_wal_path(&dir, "multiple");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));

        let page1 = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        let page2 = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        let page1_id = page1.page_id();
        let page2_id = page2.page_id();

        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let mut tx1 = tm.begin().expect("begin() should succeed");
        let mut page1 = Page::new(PageType::BTreeLeaf, page1_id);
        page1.as_bytes_mut()[100] = 0x11;
        tx1.write_page(page1_id, page1)
            .expect("write_page() should succeed");
        tx1.commit().expect("commit() should succeed");

        let mut tx2 = tm.begin().expect("begin() should succeed");
        let mut page2 = Page::new(PageType::BTreeLeaf, page2_id);
        page2.as_bytes_mut()[100] = 0x22;
        tx2.write_page(page2_id, page2)
            .expect("write_page() should succeed");
        tx2.commit().expect("commit() should succeed");

        let final_page1 = pager
            .read_page(page1_id)
            .expect("read_page() should succeed");
        let final_page2 = pager
            .read_page(page2_id)
            .expect("read_page() should succeed");
        assert_eq!(final_page1.as_bytes()[100], 0x11);
        assert_eq!(final_page2.as_bytes()[100], 0x22);

        cleanup(&dir);
    }

    #[test]
    fn test_transaction_isolation() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let wal_path = temp_wal_path(&dir, "isolation");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));

        let mut page = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        let page_id = page.page_id();
        page.as_bytes_mut()[100] = 0x00;
        pager
            .write_page(page_id, page)
            .expect("write_page() should succeed");

        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let mut tx1 = tm.begin().expect("begin() should succeed");
        let mut page1 = Page::new(PageType::BTreeLeaf, page_id);
        page1.as_bytes_mut()[100] = 0x11;
        tx1.write_page(page_id, page1)
            .expect("write_page() should succeed");

        let tx1_read = tx1.read_page(page_id).expect("read_page() should succeed");
        assert_eq!(tx1_read.as_bytes()[100], 0x11);

        let pager_read = pager
            .read_page(page_id)
            .expect("read_page() should succeed");
        assert_eq!(pager_read.as_bytes()[100], 0x00);

        tx1.commit().expect("commit() should succeed");

        let final_read = pager
            .read_page(page_id)
            .expect("read_page() should succeed");
        assert_eq!(final_read.as_bytes()[100], 0x11);

        cleanup(&dir);
    }

    #[test]
    fn test_active_transaction_tracking() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let wal_path = temp_wal_path(&dir, "tracking");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));
        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        assert!(!tm.has_active_transactions());

        let tx1 = tm.begin().expect("begin() should succeed");
        let tx1_id = tx1.id();
        assert!(tm.has_active_transactions());
        assert!(tm.active_transactions().contains(&tx1_id));

        let tx2 = tm.begin().expect("begin() should succeed");
        let tx2_id = tx2.id();
        assert_eq!(tm.active_transactions().len(), 2);

        tx1.commit().expect("commit() should succeed");
        assert!(!tm.active_transactions().contains(&tx1_id));
        assert!(tm.active_transactions().contains(&tx2_id));

        tx2.rollback().expect("rollback() should succeed");
        assert!(!tm.has_active_transactions());

        cleanup(&dir);
    }

    #[test]
    fn page_wal_transactions_allocate_from_snapshot_manager() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let wal_path = temp_wal_path(&dir, "snapshot-xid");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));
        let snapshot_manager =
            Arc::new(crate::storage::transaction::snapshot::SnapshotManager::new());
        let row_xid = snapshot_manager.begin();
        snapshot_manager.commit(row_xid);

        let tm = Arc::new(
            TransactionManager::new_with_snapshot_manager(
                Arc::clone(&pager),
                &wal_path,
                Arc::clone(&snapshot_manager),
            )
            .expect("new() should succeed"),
        );

        let tx = tm.begin().expect("begin() should succeed");
        assert_eq!(tx.id(), row_xid + 1);
        tx.commit().expect("commit() should succeed");
        assert_eq!(snapshot_manager.peek_next_xid(), row_xid + 2);

        cleanup(&dir);
    }

    #[test]
    fn test_transaction_double_commit() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let wal_path = temp_wal_path(&dir, "double-commit");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));
        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let tx = tm.begin().expect("begin() should succeed");
        tx.commit().expect("commit() should succeed");

        cleanup(&dir);
    }

    #[test]
    fn test_begin_succeeds_after_panic_in_lock_holder() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("test.db");
        let wal_path = temp_wal_path(&dir, "panic-lock-holder");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));
        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let poison_target = Arc::clone(&tm);
        let _ = std::thread::spawn(move || {
            let _guard = poison_target.wal.lock();
            panic!("would-poison the wal mutex on std::sync");
        })
        .join();

        match tm.begin() {
            Ok(_) => {}
            Err(err) => panic!("begin must succeed despite prior panic: {err:?}"),
        }

        cleanup(&dir);
    }

    #[test]
    fn read_only_commit_does_not_advance_durable_lsn() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("ro_durable.db");
        let wal_path = temp_wal_path(&dir, "ro-durable");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));
        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let before = {
            let wal = tm.wal_writer().expect("wal_writer() should succeed");
            wal.durable_lsn()
        };

        let tx = tm.begin().expect("begin() should succeed");
        tx.commit().expect("commit() should succeed");

        let after = {
            let wal = tm.wal_writer().expect("wal_writer() should succeed");
            wal.durable_lsn()
        };
        assert_eq!(
            before, after,
            "read-only commit must not advance durable_lsn (was {} → {})",
            before, after
        );

        cleanup(&dir);
    }

    #[test]
    fn read_only_commit_does_not_grow_wal_file() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("ro_size.db");
        let wal_path = temp_wal_path(&dir, "ro-size");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));
        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let size_before = std::fs::metadata(&wal_path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(
            size_before,
            reddb_file::WAL_FILE_HEADER_BYTES as u64,
            "fresh WAL must be exactly the 8-byte header"
        );

        for _ in 0..100 {
            let tx = tm.begin().expect("begin() should succeed");
            tx.commit().expect("commit() should succeed");
        }

        let size_after = std::fs::metadata(&wal_path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(
            size_after, size_before,
            "100 read-only commits should not have written any WAL bytes"
        );
        cleanup(&dir);
    }

    #[test]
    fn read_only_commit_marks_transaction_committed() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("ro_state.db");
        let wal_path = temp_wal_path(&dir, "ro-state");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));
        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let tx = tm.begin().expect("begin() should succeed");
        let id = tx.id();
        tx.commit().expect("commit() should succeed");

        assert!(
            !tm.active_transactions().contains(&id),
            "RO-committed txn {id} must no longer be active in the manager"
        );

        cleanup(&dir);
    }

    #[test]
    fn writing_commit_still_syncs_after_ro_fast_path() {
        let dir = temp_dir();
        let _ = fs::create_dir_all(&dir);
        let db_path = dir.join("rw_after_ro.db");
        let wal_path = temp_wal_path(&dir, "rw-after-ro");

        let pager = Arc::new(Pager::open_default(&db_path).expect("open_default() should succeed"));
        let allocated = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        let page_id = allocated.page_id();
        let tm = Arc::new(
            TransactionManager::new(Arc::clone(&pager), &wal_path).expect("new() should succeed"),
        );

        let ro = tm.begin().expect("begin() should succeed");
        ro.commit().expect("commit() should succeed");

        let mut rw = tm.begin().expect("begin() should succeed");
        let mut page = Page::new(PageType::BTreeLeaf, page_id);
        page.as_bytes_mut()[42] = 0x77;
        rw.write_page(page_id, page)
            .expect("write_page() should succeed");
        rw.commit().expect("commit() should succeed");

        let size = std::fs::metadata(&wal_path)
            .expect("metadata() should succeed")
            .len();
        assert!(size > 8, "writing commit should grow the WAL");

        let read_back = pager
            .read_page(page_id)
            .expect("read_page() should succeed");
        assert_eq!(read_back.as_bytes()[42], 0x77);

        cleanup(&dir);
    }
}
