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

#[derive(Default)]
pub struct CollectionContractCache {
    state: RwLock<CacheState>,
    load_lock: Mutex<()>,
    singleflight_coalesced: AtomicU64,
}

impl CollectionContractCache {
    pub fn singleflight_coalesced_total(&self) -> u64 {
        self.singleflight_coalesced.load(Ordering::Relaxed)
    }

    pub fn get_or_load(&self, load: impl FnMut() -> Vec<CollectionContract>) -> Arc<ContractMap> {
        self.get_or_load_or_bypass(false, load)
    }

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
            if state.generation != generation {
                continue;
            }
            state.contracts = Some(Arc::clone(&contracts));
            return contracts;
        }
    }

    pub fn has_foreign_keys(
        &self,
        table: Option<&str>,
        load: impl FnMut() -> Vec<CollectionContract>,
    ) -> bool {
        self.has_foreign_keys_or_bypass(table, false, load)
    }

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
