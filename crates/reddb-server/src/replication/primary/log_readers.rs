//! Who still needs records of the replication log.
use super::{PrimaryReplication, ReplicationSlotInvalidationCause};
use std::io;
use std::sync::atomic::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogReaderKind {
    Replica,
    PostgresSlot,
    Fork,
    Backup,
}

impl LogReaderKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Replica => "replica",
            Self::PostgresSlot => "postgres_slot",
            Self::Fork => "fork",
            Self::Backup => "backup",
        }
    }
}

/// Needs every record behind `since_lsn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogReader {
    pub kind: LogReaderKind,
    pub name: String,
    pub since_lsn: u64,
}

impl PrimaryReplication {
    /// Every known reader, connected or not. `None` while the positions can't
    /// be saved: nothing may be removed then.
    pub(crate) fn log_readers(&self) -> Option<Vec<LogReader>> {
        let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
        if self.ensure_slot_metadata_durable().is_err() {
            return None;
        }
        let pins = self.rebuild_pins.lock();
        let mut readers: Vec<_> = slots
            .values()
            .filter_map(|slot| {
                let since_lsn = match slot.invalidation_reason {
                    None => slot.restart_lsn,
                    Some(_) => *pins.get(&slot.replica_id)?,
                };
                Some(LogReader {
                    kind: LogReaderKind::Replica,
                    name: slot.replica_id.clone(),
                    since_lsn,
                })
            })
            .collect();
        drop(pins);
        readers.extend(self.pg_slots.lock().readers()?);
        let backup = self.backup_pin.load(Ordering::Acquire);
        if backup > 0 {
            readers.push(LogReader {
                kind: LogReaderKind::Backup,
                name: "running backup".to_string(),
                since_lsn: backup,
            });
        }
        Some(readers)
    }

    /// The replica no longer holds the log and must be built again. `false`
    /// when it has moved on since `reader` was read.
    pub(crate) fn take_log_place(&self, reader: &LogReader) -> bool {
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = slots.get_mut(&reader.name) else {
            return false;
        };
        if slot.invalidation_reason.is_some() {
            let mut pins = self.rebuild_pins.lock();
            let held = pins.get(&reader.name) == Some(&reader.since_lsn);
            if held {
                pins.remove(&reader.name);
            }
            return held;
        }
        if slot.restart_lsn != reader.since_lsn {
            return false;
        }
        slot.mark_invalidated(
            ReplicationSlotInvalidationCause::Horizon,
            u128::from(crate::utils::now_unix_millis()),
        );
        self.persist_slots_locked(&slots);
        true
    }

    /// Remove the records up to `upto_lsn` from the log file, unless a reader
    /// needs them. Returns the position up to which they are gone, or 0.
    pub(crate) fn remove_log_through(&self, upto_lsn: u64) -> io::Result<u64> {
        // A restart must not find a place that is older than the log.
        self.flush_dirty_slots();
        self.prune_released_wal_through(upto_lsn)
    }

    #[cfg(test)]
    pub(crate) fn take_log_place_of(&self, replica_id: &str) {
        let readers = self.log_readers().expect("readers");
        let reader = readers.iter().find(|reader| reader.name == replica_id);
        assert!(self.take_log_place(reader.expect("a replica with a place")));
    }
}
