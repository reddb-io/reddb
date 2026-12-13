//! Checkpoint Manager
//!
//! Responsible for transferring committed transactions from the WAL to the main
//! database file. Checkpointing ensures durability and allows WAL truncation.
//!
//! # Algorithm
//!
//! 1. Read all WAL records sequentially
//! 2. Track transaction states (Begin, Commit, Rollback)
//! 3. For committed transactions, collect PageWrite records
//! 4. Apply committed pages to the Pager in LSN order
//! 5. Sync Pager to disk
//! 6. Update checkpoint LSN in database header
//! 7. Truncate WAL
//!
//! # References
//!
//! - Turso `core/storage/wal.rs:checkpoint()` - Checkpoint logic
//! - SQLite WAL documentation

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::Path;

use super::reader::WalReader;
use super::record::WalRecord;
use super::writer::WalWriter;
use crate::storage::engine::{Page, Pager, PAGE_SIZE};

/// Checkpoint mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointMode {
    /// Passive: Only checkpoint if no active writers
    Passive,
    /// Full: Wait for active writers to finish, then checkpoint all
    Full,
    /// Restart: Like Full, but also truncates the WAL
    Restart,
    /// Truncate: Checkpoint all and truncate WAL
    Truncate,
}

/// Checkpoint result statistics
#[derive(Debug, Clone, Default)]
pub struct CheckpointResult {
    /// Number of transactions processed
    pub transactions_processed: u64,
    /// Highest transaction id observed while scanning the WAL.
    pub max_transaction_id: u64,
    /// Number of pages checkpointed
    pub pages_checkpointed: u64,
    /// Number of records processed
    pub records_processed: u64,
    /// Final LSN after checkpoint
    pub checkpoint_lsn: u64,
    /// Whether WAL was truncated
    pub wal_truncated: bool,
}

/// Checkpoint error types
#[derive(Debug, thiserror::Error)]
pub enum CheckpointError {
    /// I/O error
    #[error("I/O error: {0}")]
    Io(io::Error),
    /// Pager error
    #[error("Pager error: {0}")]
    Pager(String),
    /// WAL is corrupted
    #[error("Corrupted WAL: {0}")]
    CorruptedWal(String),
    /// No WAL file found
    #[error("No WAL file found")]
    NoWal,
}

impl From<io::Error> for CheckpointError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Transaction state during checkpoint
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxState {
    Active,
    Committed,
    Aborted,
}

/// Pending page write from a transaction
#[derive(Debug)]
struct PendingWrite {
    tx_id: u64,
    page_id: u32,
    data: Vec<u8>,
    lsn: u64,
}

fn result_observe_tx_id(max_transaction_id: &mut u64, tx_id: u64) {
    *max_transaction_id = (*max_transaction_id).max(tx_id);
}

/// Checkpoint manager
///
/// Responsible for transferring committed transactions from the WAL to the main database file.
pub struct Checkpointer {
    /// Checkpoint mode
    mode: CheckpointMode,
}

impl Checkpointer {
    /// Create a new checkpointer with the given mode
    pub fn new(mode: CheckpointMode) -> Self {
        Self { mode }
    }

    /// Create a checkpointer with default mode (Full)
    pub fn default_mode() -> Self {
        Self::new(CheckpointMode::Full)
    }

    /// Perform a checkpoint
    ///
    /// Reads all records from the WAL and applies committed changes to the database.
    ///
    /// # Arguments
    ///
    /// * `pager` - The Pager to write committed pages to
    /// * `wal_path` - Path to the WAL file
    ///
    /// # Returns
    ///
    /// Checkpoint statistics or error
    pub fn checkpoint(
        &self,
        pager: &Pager,
        wal_path: &Path,
    ) -> Result<CheckpointResult, CheckpointError> {
        // Open WAL for reading
        let wal_reader = match WalReader::open(wal_path) {
            Ok(r) => r,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // No WAL file - nothing to checkpoint
                return Ok(CheckpointResult::default());
            }
            Err(e) => return Err(CheckpointError::Io(e)),
        };

        // Phase 1: Read and categorize all records
        let mut tx_states: HashMap<u64, TxState> = HashMap::new();
        let mut pending_writes: Vec<PendingWrite> = Vec::new();
        let mut records_processed: u64 = 0;
        let mut last_lsn: u64 = 0;
        let mut max_transaction_id: u64 = 0;

        for record_result in wal_reader.iter() {
            let (lsn, record) = record_result.map_err(CheckpointError::Io)?;
            records_processed += 1;
            last_lsn = lsn;

            match record {
                WalRecord::PageOwnership { .. } => {
                    return Err(CheckpointError::Io(io::Error::other(
                        "page ownership journal requires recovery before checkpoint",
                    )));
                }
                WalRecord::Begin { tx_id } => {
                    result_observe_tx_id(&mut max_transaction_id, tx_id);
                    tx_states.insert(tx_id, TxState::Active);
                }
                WalRecord::Commit { tx_id } => {
                    result_observe_tx_id(&mut max_transaction_id, tx_id);
                    tx_states.insert(tx_id, TxState::Committed);
                }
                WalRecord::Rollback { tx_id } => {
                    result_observe_tx_id(&mut max_transaction_id, tx_id);
                    tx_states.insert(tx_id, TxState::Aborted);
                }
                WalRecord::PageWrite {
                    tx_id,
                    page_id,
                    data,
                } => {
                    result_observe_tx_id(&mut max_transaction_id, tx_id);
                    pending_writes.push(PendingWrite {
                        tx_id,
                        page_id,
                        data,
                        lsn,
                    });
                }
                WalRecord::Checkpoint {
                    lsn: _checkpoint_lsn,
                } => {
                    // Checkpoint marker - we can skip records before this LSN
                    // For now, we process everything
                }
                WalRecord::TxCommitBatch { tx_id, .. } => {
                    result_observe_tx_id(&mut max_transaction_id, tx_id);
                    // Store-level logical commit batches are replayed by
                    // UnifiedStore, not by the pager page checkpoint path.
                }
                WalRecord::VectorInsert { .. } => {
                    // Vector-turbo logical inserts are replayed by the
                    // vector index layer, not by page checkpointing.
                    // Issue #694 — named crash boundary for #673.
                    crate::runtime::turbo_crash_inject::fire(
                        crate::runtime::turbo_crash_inject::InjectionPoint::MidCheckpoint,
                    );
                }
                WalRecord::ProbabilisticDelta { .. } => {
                    // Probabilistic sidecar deltas are replayed by the
                    // runtime after loading the latest full snapshot.
                }
                WalRecord::FullPageImage { tx_id, .. } => {
                    result_observe_tx_id(&mut max_transaction_id, tx_id);
                    // FPI records (gh-478) are consumed by the pager
                    // recovery path before redo, not by checkpoint
                    // accounting.
                }
            }
        }

        // Phase 2: Filter for committed transactions only
        let committed_txs: HashSet<u64> = tx_states
            .iter()
            .filter(|(_, state)| **state == TxState::Committed)
            .map(|(tx_id, _)| *tx_id)
            .collect();

        // Phase 3: Collect pages from committed transactions
        // Keep only the latest write for each page (from committed txs)
        let mut latest_writes: HashMap<u32, Vec<u8>> = HashMap::new();

        for write in pending_writes {
            if committed_txs.contains(&write.tx_id) {
                // Always overwrite with later writes (they have higher LSN)
                latest_writes.insert(write.page_id, write.data);
            }
        }

        // Phase 4 (PREPARE): Mark checkpoint in progress in header
        if !latest_writes.is_empty() {
            pager
                .set_checkpoint_in_progress(true, last_lsn)
                .map_err(|e| CheckpointError::Pager(e.to_string()))?;
        }

        // Phase 5 (APPLY): Write committed pages to Pager
        let mut pages_checkpointed: u64 = 0;

        for (page_id, data) in &latest_writes {
            // Reconstruct page from WAL data
            if data.len() != PAGE_SIZE {
                return Err(CheckpointError::CorruptedWal(format!(
                    "Page {} has wrong size: {} (expected {})",
                    page_id,
                    data.len(),
                    PAGE_SIZE
                )));
            }

            let mut page_data = [0u8; PAGE_SIZE];
            page_data.copy_from_slice(data);
            let page = Page::from_bytes(page_data);

            // Write to pager
            pager
                .write_page(*page_id, page)
                .map_err(|e| CheckpointError::Pager(e.to_string()))?;

            pages_checkpointed += 1;
        }

        // Phase 6: Sync Pager to disk
        pager
            .sync()
            .map_err(|e| CheckpointError::Pager(e.to_string()))?;

        // Phase 7 (COMPLETE): Clear in-progress flag and update checkpoint LSN
        if !latest_writes.is_empty() {
            pager
                .complete_checkpoint(last_lsn)
                .map_err(|e| CheckpointError::Pager(e.to_string()))?;
        }

        // Phase 8: Truncate WAL if requested
        let wal_truncated = matches!(
            self.mode,
            CheckpointMode::Restart | CheckpointMode::Truncate
        );

        if wal_truncated {
            let mut wal_writer = WalWriter::open(wal_path)?;
            wal_writer.truncate()?;

            // Write checkpoint marker with current LSN
            let checkpoint_record = WalRecord::Checkpoint { lsn: last_lsn };
            wal_writer.append(&checkpoint_record)?;
            wal_writer.sync()?;
        }

        Ok(CheckpointResult {
            transactions_processed: committed_txs.len() as u64,
            max_transaction_id,
            pages_checkpointed,
            records_processed,
            checkpoint_lsn: last_lsn,
            wal_truncated,
        })
    }

    /// Perform crash recovery
    ///
    /// Called on database open to apply any committed transactions from the WAL
    /// that weren't checkpointed before the crash. If a checkpoint was interrupted
    /// (checkpoint_in_progress flag set), re-applies all WAL records from scratch.
    ///
    /// # Arguments
    ///
    /// * `pager` - The Pager to recover into
    /// * `wal_path` - Path to the WAL file
    ///
    /// # Returns
    ///
    /// Recovery statistics or error
    pub fn recover(pager: &Pager, wal_path: &Path) -> Result<CheckpointResult, CheckpointError> {
        // Check if a checkpoint was interrupted
        if let Ok(header) = pager.header() {
            if header.checkpoint_in_progress {
                // Previous checkpoint was interrupted — re-apply everything from WAL
                // This is safe because page writes are idempotent (last-write-wins)
                let _ = pager.set_checkpoint_in_progress(false, 0);
            }
        }
        let checkpointer = Self::new(CheckpointMode::Truncate);
        checkpointer.checkpoint(pager, wal_path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::engine::{PageType, HEADER_SIZE};

    struct CkptFixture {
        _dir: tempfile::TempDir,
        pager: Pager,
        wal_path: std::path::PathBuf,
    }

    impl CkptFixture {
        fn new(name: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let pager = Pager::open_default(&dir.path().join("test.db")).unwrap();
            let wal_path = reddb_file::layout::wal_component_temp_path(
                dir.path(),
                "checkpoint",
                name,
                std::process::id(),
            );
            Self {
                _dir: dir,
                pager,
                wal_path,
            }
        }

        fn alloc(&self) -> u32 {
            self.pager
                .allocate_page(PageType::BTreeLeaf)
                .unwrap()
                .page_id()
        }

        fn write_tx(&self, tx_id: u64, write: Option<(u32, u8)>, commit: bool) {
            let mut w = WalWriter::open(&self.wal_path).unwrap();
            w.append(&WalRecord::Begin { tx_id }).unwrap();
            if let Some((page_id, marker)) = write {
                let mut page = Page::new(PageType::BTreeLeaf, page_id);
                page.as_bytes_mut()[HEADER_SIZE] = marker;
                w.append(&WalRecord::PageWrite {
                    tx_id,
                    page_id,
                    data: page.as_bytes().to_vec(),
                })
                .unwrap();
            }
            let end = if commit {
                WalRecord::Commit { tx_id }
            } else {
                WalRecord::Rollback { tx_id }
            };
            w.append(&end).unwrap();
            w.sync().unwrap();
        }
    }

    #[test]
    fn checkpoint_empty_committed_aborted_mixed_and_truncate() {
        let empty = CkptFixture::new("empty");
        let r = Checkpointer::default_mode()
            .checkpoint(&empty.pager, &empty.wal_path)
            .unwrap();
        assert_eq!((r.transactions_processed, r.pages_checkpointed), (0, 0));

        let committed = CkptFixture::new("committed");
        let pid = committed.alloc();
        committed.write_tx(1, Some((pid, 0x42)), true);
        let r = Checkpointer::new(CheckpointMode::Full)
            .checkpoint(&committed.pager, &committed.wal_path)
            .unwrap();
        assert_eq!(
            (
                r.transactions_processed,
                r.pages_checkpointed,
                r.records_processed
            ),
            (1, 1, 3)
        );
        assert_eq!(
            committed.pager.read_page(pid).unwrap().as_bytes()[HEADER_SIZE],
            0x42
        );

        let aborted = CkptFixture::new("aborted");
        let apid = aborted.alloc();
        aborted.write_tx(1, Some((apid, 0x42)), false);
        let r = Checkpointer::new(CheckpointMode::Full)
            .checkpoint(&aborted.pager, &aborted.wal_path)
            .unwrap();
        assert_eq!((r.transactions_processed, r.pages_checkpointed), (0, 0));
        assert_ne!(
            aborted.pager.read_page(apid).unwrap().as_bytes()[HEADER_SIZE],
            0x42
        );

        let mixed = CkptFixture::new("truncate");
        let (p1, p2) = (mixed.alloc(), mixed.alloc());
        mixed.write_tx(1, Some((p1, 0x11)), true);
        mixed.write_tx(2, Some((p2, 0x22)), false);
        mixed.write_tx(3, Some((p2, 0x33)), true);
        let r = Checkpointer::new(CheckpointMode::Full)
            .checkpoint(&mixed.pager, &mixed.wal_path)
            .unwrap();
        assert_eq!(
            (
                r.transactions_processed,
                r.max_transaction_id,
                r.pages_checkpointed
            ),
            (2, 3, 2)
        );
        assert_eq!(
            mixed.pager.read_page(p1).unwrap().as_bytes()[HEADER_SIZE],
            0x11
        );
        assert_eq!(
            mixed.pager.read_page(p2).unwrap().as_bytes()[HEADER_SIZE],
            0x33
        );

        let trunc = CkptFixture::new("full-page-images");
        trunc.write_tx(1, None, true);
        let result = Checkpointer::new(CheckpointMode::Truncate)
            .checkpoint(&trunc.pager, &trunc.wal_path)
            .unwrap();
        assert!(result.wal_truncated);
        let records: Vec<_> = WalReader::open(&trunc.wal_path)
            .unwrap()
            .iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].1,
            WalRecord::Checkpoint {
                lsn: result.checkpoint_lsn
            }
        );
    }
}
