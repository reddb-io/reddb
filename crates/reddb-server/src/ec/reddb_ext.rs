use std::sync::Arc;

use crate::ec::config::{EcFieldConfig, EcMode, EcRegistry};
use crate::ec::consolidation::{self, ConsolidationResult, EcStatus};
use crate::ec::runtime_ext::{self, RedDBRuntimeEcExt};
use crate::ec::transactions::{self, EcOperation};
use crate::storage::unified::devx::RedDB;
use crate::storage::unified::EntityId;

fn ec_registry(db: &RedDB) -> &Arc<EcRegistry> {
    db.ec_registry_slot
        .get_or_init(|| Box::new(Arc::new(EcRegistry::new())))
        .downcast_ref::<Arc<EcRegistry>>()
        .expect("RedDB ec_registry_slot holds Arc<EcRegistry>")
}

fn counter_runtime(db: &RedDB) -> Result<Option<crate::RedDBRuntime>, Box<dyn std::error::Error>> {
    db.runtime
        .get()
        .map(|owner| {
            owner
                .upgrade()
                .ok_or_else(|| "counter runtime stopped".into())
        })
        .transpose()
}

fn ec_config_or_default(db: &RedDB, collection: &str, field: &str) -> EcFieldConfig {
    ec_registry(db)
        .get(collection, field)
        .unwrap_or_else(|| EcFieldConfig::new(collection, field))
}

fn ec_mutate(
    db: &RedDB,
    collection: &str,
    field: &str,
    target_id: EntityId,
    value: f64,
    operation: EcOperation,
) -> Result<EntityId, Box<dyn std::error::Error>> {
    crate::server_ports::install_server_ports();
    if let Some(runtime) = counter_runtime(db)? {
        return Ok(EntityId::new(runtime_ext::ec_mutate(
            &runtime,
            collection,
            field,
            target_id.raw(),
            value,
            operation,
            None,
        )?));
    }
    let config = ec_config_or_default(db, collection, field);
    let tx_collection = config.tx_collection_name();
    consolidation::counter_row(&db.store, &config, target_id.raw())?;
    let id = transactions::create_transaction(
        &db.store,
        &tx_collection,
        target_id.raw(),
        field,
        value,
        operation,
        None,
    )?;
    if config.mode == EcMode::Sync {
        let result = consolidation::consolidate(&db.store, &config, Some(target_id.raw()))?;
        if let Some(error) = result.error {
            return Err(format!(
                "the amount is saved as transaction {id} but not applied yet: {error}"
            )
            .into());
        }
    }
    Ok(id)
}

pub trait RedDBEcExt {
    fn ec_add(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>>;
    fn ec_sub(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>>;
    fn ec_set(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>>;
    fn ec_consolidate(
        &self,
        collection: &str,
        field: &str,
        target_id: Option<u64>,
    ) -> Result<ConsolidationResult, Box<dyn std::error::Error>>;
    fn ec_consolidate_all(&self) -> Result<u64, Box<dyn std::error::Error>>;
    fn ec_status(&self, collection: &str, field: &str, target_id: u64) -> EcStatus;
    fn ec_register(&self, config: EcFieldConfig);
}

impl RedDBEcExt for RedDB {
    fn ec_add(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>> {
        ec_mutate(self, collection, field, target_id, value, EcOperation::Add)
    }
    fn ec_sub(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>> {
        ec_mutate(self, collection, field, target_id, value, EcOperation::Sub)
    }
    fn ec_set(
        &self,
        collection: &str,
        field: &str,
        target_id: EntityId,
        value: f64,
    ) -> Result<EntityId, Box<dyn std::error::Error>> {
        ec_mutate(self, collection, field, target_id, value, EcOperation::Set)
    }
    fn ec_consolidate(
        &self,
        collection: &str,
        field: &str,
        target_id: Option<u64>,
    ) -> Result<ConsolidationResult, Box<dyn std::error::Error>> {
        if let Some(runtime) = counter_runtime(self)? {
            return Ok(runtime.ec_consolidate(collection, field, target_id)?);
        }
        let config = ec_config_or_default(self, collection, field);
        consolidation::consolidate(&self.store, &config, target_id)
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })
    }
    fn ec_consolidate_all(&self) -> Result<u64, Box<dyn std::error::Error>> {
        if let Some(runtime) = counter_runtime(self)? {
            return Ok(runtime_ext::ec_consolidate_all(&runtime)?);
        }
        Ok(consolidation::consolidate_all_with(
            ec_registry(self).all_configs(),
            |config| consolidation::consolidate(&self.store, config, None),
        )?)
    }
    fn ec_status(&self, collection: &str, field: &str, target_id: u64) -> EcStatus {
        if let Some(runtime) = self.runtime.get().and_then(|owner| owner.upgrade()) {
            return runtime.ec_status(collection, field, target_id);
        }
        let config = ec_config_or_default(self, collection, field);
        consolidation::get_ec_status(&self.store, &config, target_id)
    }
    fn ec_register(&self, config: EcFieldConfig) {
        crate::server_ports::install_server_ports();
        if let Some(owner) = self.runtime.get() {
            if let Some(runtime) = owner.upgrade() {
                runtime.ec_register_field(config);
            }
        } else {
            ec_registry(self).register(config);
        }
    }
}
