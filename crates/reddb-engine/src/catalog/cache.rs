//! Immutable catalog reader snapshots; host metadata I/O stays outside cache locks.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[cfg(not(target_has_atomic = "64"))]
use portable_atomic::{AtomicU64, Ordering};
#[cfg(target_has_atomic = "64")]
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};

use super::CollectionContract;

pub type ContractMap = HashMap<String, Arc<CollectionContract>>;

#[derive(Default)]
struct CacheState {
    generation: u64,
    contracts: Option<Arc<ContractMap>>,
    foreign_key_tables: Option<HashSet<String>>,
    any_graph_rules: Option<bool>,
}

impl CacheState {
    fn advance_generation(&mut self) {
        self.foreign_key_tables = None;
        self.any_graph_rules = None;
        self.generation = self
            .generation
            .checked_add(1)
            .expect("collection contract cache generation overflow");
    }
}

/// Immutable reader snapshots with single-flight cold-start/post-DDL rebuild
/// coalescing (`Wave 5F-C`); metadata I/O never holds the reader `RwLock`.
#[derive(Default)]
pub struct CollectionContractCache {
    state: RwLock<CacheState>,
    /// Serializes concurrent cache-miss loaders so a 1,000-connection
    /// reconnect storm builds ONE shared `Arc<ContractMap>` instead of 1,000
    /// duplicate scans. Mutators (`invalidate`/`insert`/`remove`) only take
    /// `state.write()`, so they never block behind an in-flight load.
    load_lock: Mutex<()>,
    singleflight_coalesced: AtomicU64,
}

impl CollectionContractCache {
    /// Total concurrent cache-miss callers that coalesced onto an in-flight
    /// rebuild and received the already-published immutable `Arc<ContractMap>`.
    pub fn singleflight_coalesced_total(&self) -> u64 {
        self.singleflight_coalesced.load(Ordering::Relaxed)
    }

    pub fn get_or_load(&self, load: impl FnMut() -> Vec<CollectionContract>) -> Arc<ContractMap> {
        self.get_or_load_or_bypass(false, load)
    }

    /// Look up or populate the immutable catalog snapshot.
    ///
    /// When `bypass_if_contended` is `true` (used when the caller already holds
    /// an outer storage publication fence such as `vault_publication_lock`),
    /// attempts non-blocking `load_lock.try_lock()` instead of blocking behind
    /// another cache-miss loader that may itself be waiting for that outer
    /// fence (`B-56` AB-BA deadlock). Non-holding callers continue to use full
    /// single-flight coalescing.
    pub fn get_or_load_or_bypass(
        &self,
        bypass_if_contended: bool,
        mut load: impl FnMut() -> Vec<CollectionContract>,
    ) -> Arc<ContractMap> {
        if let Some(contracts) = self.state.read().contracts.as_ref() {
            return Arc::clone(contracts);
        }

        let _build_guard = if bypass_if_contended {
            self.load_lock.try_lock()
        } else {
            Some(self.load_lock.lock())
        };
        if _build_guard.is_some() {
            if let Some(contracts) = self.state.read().contracts.as_ref() {
                self.singleflight_coalesced.fetch_add(1, Ordering::Relaxed);
                return Arc::clone(contracts);
            }
        }

        loop {
            let generation = {
                let state = self.state.read();
                if let Some(contracts) = &state.contracts {
                    self.singleflight_coalesced.fetch_add(1, Ordering::Relaxed);
                    return Arc::clone(contracts);
                }
                state.generation
            };
            let contracts = Arc::new(
                load()
                    .into_iter()
                    .map(|contract| (contract.name.clone(), Arc::new(contract)))
                    .collect(),
            );
            let mut state = self.state.write();
            if let Some(published) = &state.contracts {
                return Arc::clone(published);
            }
            // Metadata may have changed after load() took its snapshot. Never
            // publish that snapshot across an invalidation or definition edit.
            if state.generation != generation {
                continue;
            }
            state.contracts = Some(Arc::clone(&contracts));
            return contracts;
        }
    }

    /// Derived from the same catalog generation as the forward table definitions.
    pub fn has_foreign_keys(
        &self,
        table: Option<&str>,
        load: impl FnMut() -> Vec<CollectionContract>,
    ) -> bool {
        self.has_foreign_keys_or_bypass(table, false, load)
    }

    /// Like [`Self::has_foreign_keys`], bypassing `load_lock` when contended if
    /// the caller already owns an outer storage publication fence (`B-56`).
    pub fn has_foreign_keys_or_bypass(
        &self,
        table: Option<&str>,
        bypass_if_contended: bool,
        mut load: impl FnMut() -> Vec<CollectionContract>,
    ) -> bool {
        let contains = |tables: &HashSet<String>| match table {
            Some(table) => tables.contains(table),
            None => !tables.is_empty(),
        };
        loop {
            if let Some(tables) = &self.state.read().foreign_key_tables {
                return contains(tables);
            }
            self.get_or_load_or_bypass(bypass_if_contended, &mut load);
            let mut state = self.state.write();
            let Some(contracts) = state.contracts.as_ref() else {
                continue;
            };
            let mut tables = HashSet::new();
            for contract in contracts.values() {
                for key in contract
                    .table_def
                    .iter()
                    .flat_map(|table| &table.constraints)
                {
                    if key.constraint_type.is_foreign_key() {
                        tables.insert(contract.name.clone());
                        if let Some(parent) = &key.ref_table {
                            tables.insert(parent.clone());
                        }
                    }
                }
            }
            let result = contains(&tables);
            state.foreign_key_tables = Some(tables);
            return result;
        }
    }

    /// Whether any graph has rules for its nodes and edges. Every `COMMIT` asks,
    /// so the answer is kept until a definition changes. `bypass_if_contended`
    /// is the one of [`Self::get_or_load_or_bypass`].
    pub fn has_graph_rules_or_bypass(
        &self,
        bypass_if_contended: bool,
        mut load: impl FnMut() -> Vec<CollectionContract>,
    ) -> bool {
        loop {
            if let Some(any) = self.state.read().any_graph_rules {
                return any;
            }
            self.get_or_load_or_bypass(bypass_if_contended, &mut load);
            let mut state = self.state.write();
            let Some(contracts) = state.contracts.as_ref() else {
                continue;
            };
            let any = contracts
                .values()
                .any(|contract| contract.graph_contract.is_some());
            state.any_graph_rules = Some(any);
            return any;
        }
    }

    pub fn invalidate(&self) {
        let mut state = self.state.write();
        state.advance_generation();
        state.contracts = None;
    }

    pub fn replace(&self, contracts: ContractMap) {
        let mut state = self.state.write();
        state.advance_generation();
        state.contracts = Some(Arc::new(contracts));
    }

    pub fn insert(&self, contract: CollectionContract) {
        let mut state = self.state.write();
        state.advance_generation();
        let contracts = state.contracts.get_or_insert_with(Arc::default);
        Arc::make_mut(contracts).insert(contract.name.clone(), Arc::new(contract));
    }

    pub fn remove(&self, name: &str) -> Option<CollectionContract> {
        let mut state = self.state.write();
        state.advance_generation();
        let contracts = state.contracts.get_or_insert_with(Arc::default);
        Arc::make_mut(contracts)
            .remove(name)
            .map(|contract| (*contract).clone())
    }
}
