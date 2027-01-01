use std::sync::Arc;

use crate::ec::config::{EcFieldConfig, EcMode, EcRegistry};
use crate::ec::consolidation::{self, ConsolidationResult, EcStatus};
use crate::ec::transactions::{self, EcOperation};
use crate::storage::unified::devx::RedDB;
use crate::storage::unified::EntityId;

impl RedDB {
    fn ec_registry(&self) -> &Arc<EcRegistry> {
        self.ec_registry_slot
            .get_or_init(|| Box::new(Arc::new(EcRegistry::new())))
            .downcast_ref::<Arc<EcRegistry>>()
            .expect("RedDB ec_registry_slot holds Arc<EcRegistry>")
    }
    fn counter_runtime(&self) -> Result<Option<crate::RedDBRuntime>, Box<dyn std::error::Error>> {
        self.runtime
            .get()
            .map(|owner| {
                owner
                    .upgrade()
                    .ok_or_else(|| "counter runtime stopped".into())
            })
            .transpose()
    }
    pub fn ec_add(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>> {
        self.ec_mutate(collection, field, target_id, value, EcOperation::Add)
    }
    pub fn ec_sub(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>> {
        self.ec_mutate(collection, field, target_id, value, EcOperation::Sub)
    }
    pub fn ec_set(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>> {
        self.ec_mutate(collection, field, target_id, value, EcOperation::Set)
    }
    fn ec_mutate(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
        operation: EcOperation,
    ) -> Result<EntityId, Box<dyn std::error::Error>> {
        if let Some(runtime) = self.counter_runtime()? {
            return Ok(EntityId::new(runtime.ec_mutate(
                collection,
                field,
                target_id.raw(),
                value,
                operation,
                None,
            )?));
        }
        let config = self.ec_config_or_default(collection, field);
        let tx_collection = config.tx_collection_name();
        consolidation::counter_row(&self.store, &config, target_id.raw())?;
        let id = transactions::create_transaction(
            &self.store,
            &tx_collection,
            target_id.raw(),
            field,
            value,
            operation,
            None,
        )?;
        if config.mode == EcMode::Sync {
            let result = consolidation::consolidate(&self.store, &config, Some(target_id.raw()))?;
            if let Some(error) = result.error {
                return Err(format!(
                    "the amount is saved as transaction {id} but not applied yet: {error}"
                )
                .into());
            }
        }
        Ok(id)
    }
    pub fn ec_consolidate(
        &self,
        collection: &str,
        field: &str,
        target_id: Option<u64>,
    ) -> Result<ConsolidationResult, Box<dyn std::error::Error>> {
        if let Some(runtime) = self.counter_runtime()? {
            return Ok(runtime.ec_consolidate(collection, field, target_id)?);
        }
        let config = self.ec_config_or_default(collection, field);
        consolidation::consolidate(&self.store, &config, target_id)
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })
    }
    pub fn ec_consolidate_all(&self) -> Result<u64, Box<dyn std::error::Error>> {
        if let Some(runtime) = self.counter_runtime()? {
            return Ok(runtime.ec_consolidate_all()?);
        }
        Ok(consolidation::consolidate_all_with(
            self.ec_registry().all_configs(),
            |config| consolidation::consolidate(&self.store, config, None),
        )?)
    }
    pub fn ec_status(&self, collection: &str, field: &str, target_id: u64) -> EcStatus {
        if let Some(runtime) = self.runtime.get().and_then(|owner| owner.upgrade()) {
            return runtime.ec_status(collection, field, target_id);
        }
        let config = self.ec_config_or_default(collection, field);
        consolidation::get_ec_status(&self.store, &config, target_id)
    }
    pub fn ec_register(&self, config: EcFieldConfig) {
        if let Some(owner) = self.runtime.get() {
            if let Some(runtime) = owner.upgrade() {
                runtime.ec_register_field(config);
            }
        } else {
            self.ec_registry().register(config);
        }
    }
    fn ec_config_or_default(&self, collection: &str, field: &str) -> EcFieldConfig {
        self.ec_registry()
            .get(collection, field)
            .unwrap_or_else(|| EcFieldConfig::new(collection, field))
    }
}
