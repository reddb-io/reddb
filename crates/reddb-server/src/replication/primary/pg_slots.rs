//! PG slots use database-scoped cursors and share the native logical WAL retention floor.
use super::{LogReader, LogReaderKind, PrimaryReplication};
use crate::replication::metadata;
use crate::storage::unified::UnifiedStore;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;

const KEY: &str = "replication.pg_slots";
const MAX_SLOTS: usize = 1024;

#[derive(Clone, Serialize, Deserialize)]
struct Slot {
    database: String,
    confirmed: u64,
}

#[derive(Default)]
pub(super) struct PgSlots {
    slots: BTreeMap<String, Slot>,
    active: BTreeSet<String>,
    needs_sync: bool,
}

impl PgSlots {
    pub(super) fn load(store: &UnifiedStore) -> io::Result<Self> {
        let slots = metadata::read(store, KEY)?
            .map(|bytes| ::serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            slots,
            ..Self::default()
        })
    }

    fn recover_if_needed(&mut self, store: &UnifiedStore) -> io::Result<()> {
        if self.needs_sync {
            store.sync_control_metadata().map_err(io::Error::other)?;
            self.slots = Self::load(store)?.slots;
            self.needs_sync = false;
        }
        Ok(())
    }

    /// `None` when the stored positions are uncertain.
    pub(super) fn readers(&self) -> Option<Vec<LogReader>> {
        if self.needs_sync {
            return None;
        }
        let reader = |(name, slot): (&String, &Slot)| LogReader {
            kind: LogReaderKind::PostgresSlot,
            name: name.clone(),
            since_lsn: slot.confirmed,
        };
        Some(self.slots.iter().map(reader).collect())
    }

    pub(super) fn floor(&self) -> Option<u64> {
        if self.needs_sync {
            return Some(0);
        }
        self.slots.values().map(|slot| slot.confirmed).min()
    }
}

impl PrimaryReplication {
    fn edit_pg_slots<T>(
        &self,
        edit: impl FnOnce(&mut BTreeMap<String, Slot>, &BTreeSet<String>) -> io::Result<T>,
    ) -> io::Result<T> {
        let store = self
            .metadata_store
            .as_ref()
            .ok_or_else(|| io::Error::other("PG slots require a persistent primary"))?;
        let _publication = store.vault_publication_lock.lock();
        let mut state = self.pg_slots.lock();
        state.recover_if_needed(store)?;
        let mut next = state.slots.clone();
        let result = edit(&mut next, &state.active)?;
        let bytes = ::serde_json::to_vec(&next)?;
        if let Err(error) = metadata::write(store, KEY, &bytes) {
            // The WAL write may have succeeded before the control metadata sync failed.
            state.needs_sync = true;
            return Err(error);
        }
        state.slots = next;
        Ok(result)
    }

    pub(crate) fn create_pg_slot(
        &self,
        name: &str,
        database: &str,
        fence: Option<u64>,
    ) -> io::Result<u64> {
        self.edit_pg_slots(|slots, _| {
            if slots.contains_key(name) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "replication slot already exists",
                ));
            }
            if slots.len() >= MAX_SLOTS {
                return Err(io::Error::other("replication slot limit reached"));
            }
            let head = self.current_logical_lsn();
            let confirmed = fence.unwrap_or(head);
            if confirmed < head {
                let first = self
                    .logical_wal_spool
                    .as_ref()
                    .ok_or_else(|| io::Error::other("persistent logical WAL required"))?
                    .oldest_lsn()?;
                if first.is_none_or(|first| first > confirmed.saturating_add(1)) {
                    return Err(io::Error::other("snapshot precedes retained WAL"));
                }
            }
            slots.insert(
                name.to_string(),
                Slot {
                    database: database.to_string(),
                    confirmed,
                },
            );
            Ok(confirmed)
        })
    }

    pub(crate) fn drop_pg_slot(&self, name: &str, database: &str) -> io::Result<()> {
        self.edit_pg_slots(|slots, active| {
            if slots.get(name).is_none_or(|slot| slot.database != database) {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "replication slot does not exist in this database",
                ));
            }
            if active.contains(name) {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "replication slot is active",
                ));
            }
            slots.remove(name);
            Ok(())
        })
    }
}

pub(crate) struct ActivePgSlot<'a> {
    primary: &'a PrimaryReplication,
    name: String,
    pub confirmed: u64,
}

impl PrimaryReplication {
    pub(crate) fn open_pg_slot(&self, name: &str, database: &str) -> io::Result<ActivePgSlot<'_>> {
        let store = self
            .metadata_store
            .as_ref()
            .ok_or_else(|| io::Error::other("PG slots require a persistent primary"))?;
        let _publication = store.vault_publication_lock.lock();
        let mut state = self.pg_slots.lock();
        state.recover_if_needed(store)?;
        let confirmed = state
            .slots
            .get(name)
            .filter(|s| s.database == database)
            .map(|s| s.confirmed)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "replication slot does not exist in this database",
                )
            })?;
        if !state.active.insert(name.into()) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "replication slot is active",
            ));
        }
        Ok(ActivePgSlot {
            primary: self,
            name: name.into(),
            confirmed,
        })
    }
}

impl ActivePgSlot<'_> {
    pub(crate) fn acknowledge(&self, position: u64) -> io::Result<()> {
        self.primary.edit_pg_slots(|slots, _| {
            let slot = slots
                .get_mut(&self.name)
                .expect("active slot cannot be dropped");
            slot.confirmed = slot.confirmed.max(position);
            Ok(())
        })
    }
}

impl Drop for ActivePgSlot<'_> {
    fn drop(&mut self) {
        self.primary.pg_slots.lock().active.remove(&self.name);
    }
}
