//! Stable Config keyed command execution.

use std::collections::HashMap;
use std::sync::Arc;

use crate::catalog::{CollectionModel, SchemaMode};
use crate::physical::{CollectionContract, ContractOrigin};
use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb_rql::ast::ConfigValueType;

use super::impl_core::{current_auth_identity, current_connection_id, current_tenant};
use super::*;

const CONFIG_HISTORY_LIMIT: usize = 16;

#[derive(Clone)]
struct ConfigVersion {
    id: EntityId,
    key: String,
    version: i64,
    value: Value,
    tombstone: bool,
    created_at_ms: i64,
    op: String,
    value_type: Option<ConfigValueType>,
    schema_version: Option<i64>,
    tags: Vec<String>,
}

impl super::keyed_spine::KeyedVersion for ConfigVersion {
    fn key(&self) -> &str {
        &self.key
    }

    fn version(&self) -> i64 {
        self.version
    }
}

impl ConfigVersion {
    fn from_keyed_row(version: super::keyed_spine::KeyedRowVersion, row: &RowData) -> Self {
        Self {
            id: version.id,
            key: version.key,
            version: version.version,
            value: version.value,
            tombstone: version.tombstone,
            created_at_ms: version.created_at_ms,
            op: version.op,
            value_type: row
                .get_field("value_type")
                .and_then(config_value_type_from_value),
            schema_version: super::keyed_spine::value_i64(row.get_field("schema_version")),
            tags: config_tags_from_value(row.get_field("tags")),
        }
    }
}

struct ConfigSecretRef {
    collection: String,
    key: String,
}

struct ConfigMutationEvidence {
    id: String,
    resource_type: String,
    managed: bool,
    mutability: crate::auth::registry::Mutability,
    matched_action: Option<String>,
    matched_resource: Option<String>,
    payload: Option<Value>,
}

enum ConfigMutationAuthz {
    Allowed(ConfigMutationEvidence),
    Denied {
        reason: String,
        evidence: ConfigMutationEvidence,
    },
}

impl RedDBRuntime {
    pub fn execute_config_command(
        &self,
        raw_query: &str,
        cmd: &reddb_rql::ast::ConfigCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        use reddb_rql::ast::ConfigCommand;
        if let ConfigCommand::Put { collection, .. }
        | ConfigCommand::Rotate { collection, .. }
        | ConfigCommand::Delete { collection, .. } = cmd
        {
            if self.current_xid().is_some() && !self.vcs_is_versioned(collection)? {
                return Err(RedDBError::InvalidOperation(
                    "CONFIG mutations are not supported inside an explicit transaction unless \
                     the collection is VERSIONED"
                        .to_string(),
                ));
            }
        }
        // `red.config` written through the keyed CONFIG surface (`PUT
        // CONFIG red.config …`, `/v1/config/red.config/…`, the MCP config
        // tools) takes the same gate as `SET CONFIG`: admin-only
        // namespaces, login-protection bounds, and a reload afterwards.
        let red_config_key = match cmd {
            ConfigCommand::Put {
                collection,
                key,
                value,
                ..
            }
            | ConfigCommand::Rotate {
                collection,
                key,
                value,
                ..
            } if is_red_config_collection(collection) => {
                // The parser keeps the single quotes of `'app.color'`, so that
                // key would be a new one that no setting reads.
                if key.contains('\'') {
                    let name = key.trim_matches('\'');
                    return Err(RedDBError::Query(format!(
                        "invalid config key {key}: write it without single quotes, for example `SET CONFIG {name} = ...`"
                    )));
                }
                self.authorize_keyed_red_config_write(key)?;
                crate::auth::login_config::validate(key, value).map_err(RedDBError::Query)?;
                Some(key.as_str())
            }
            ConfigCommand::Delete { collection, key } if is_red_config_collection(collection) => {
                self.authorize_keyed_red_config_write(key)?;
                Some(key.as_str())
            }
            _ => None,
        };
        let mut result = self.execute_config_command_versioned(raw_query, cmd);
        if result.is_ok()
            && red_config_key.is_some_and(|key| crate::auth::login_config::setting(key).is_some())
        {
            self.reload_login_settings();
        }
        // Reads of red.config redact sensitive values for non-admins, like
        // SHOW CONFIG.
        let red_config_read = match cmd {
            ConfigCommand::Get { collection, .. }
            | ConfigCommand::Resolve { collection, .. }
            | ConfigCommand::History { collection, .. }
            | ConfigCommand::List { collection, .. }
            | ConfigCommand::Watch { collection, .. } => is_red_config_collection(collection),
            _ => false,
        };
        if red_config_read {
            if let Ok(output) = result.as_mut() {
                self.redact_sensitive_config_records(&mut output.result);
            }
        }
        result
    }

    fn execute_config_command_versioned(
        &self,
        raw_query: &str,
        cmd: &reddb_rql::ast::ConfigCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        use reddb_rql::ast::ConfigCommand;
        if let ConfigCommand::Put { collection, .. }
        | ConfigCommand::Rotate { collection, .. }
        | ConfigCommand::Delete { collection, .. } = cmd
        {
            if self.vcs_is_versioned(collection)? {
                let store = self.db().store();
                let _publication = store.vault_publication_lock.lock();
                let (snapshot, _retention) = self.vcs_state_write_snapshot(collection)?;
                let _snapshot = super::execution_context::CurrentSnapshotGuard::install(snapshot);
                return self.with_versioned_graph_insert(|| {
                    self.execute_config_command_inner(raw_query, cmd)
                });
            }
        }
        self.execute_config_command_inner(raw_query, cmd)
    }

    fn execute_config_command_inner(
        &self,
        raw_query: &str,
        cmd: &reddb_rql::ast::ConfigCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        use reddb_rql::ast::ConfigCommand;

        match cmd {
            ConfigCommand::Put {
                collection,
                key,
                value,
                value_type,
                tags,
            } => self.config_write_result(
                raw_query,
                collection,
                key,
                value.clone(),
                *value_type,
                tags,
                "put",
            ),
            ConfigCommand::Rotate {
                collection,
                key,
                value,
                value_type,
                tags,
            } => self.config_write_result(
                raw_query,
                collection,
                key,
                value.clone(),
                *value_type,
                tags,
                "rotate",
            ),
            ConfigCommand::Get { collection, key } => {
                self.config_get_result(raw_query, collection, key)
            }
            ConfigCommand::Resolve { collection, key } => {
                self.config_resolve_result(raw_query, collection, key)
            }
            ConfigCommand::Delete { collection, key } => {
                self.config_delete_result(raw_query, collection, key)
            }
            ConfigCommand::History { collection, key } => {
                self.config_history_result(raw_query, collection, key)
            }
            ConfigCommand::List {
                collection,
                prefix,
                limit,
                offset,
            } => self.config_list_result(raw_query, collection, prefix.as_deref(), *limit, *offset),
            ConfigCommand::Watch {
                collection,
                key,
                prefix,
                from_lsn,
            } => self.config_watch_result(raw_query, collection, key, *prefix, *from_lsn),
            ConfigCommand::InvalidVolatileOperation { operation, .. } => {
                Err(invalid_config_volatility(operation))
            }
        }
    }

    pub(crate) fn validate_config_command_before_auth(
        &self,
        cmd: &reddb_rql::ast::ConfigCommand,
    ) -> RedDBResult<()> {
        use reddb_rql::ast::ConfigCommand;
        match cmd {
            ConfigCommand::Put {
                collection, key, ..
            }
            | ConfigCommand::Get { collection, key }
            | ConfigCommand::Resolve { collection, key }
            | ConfigCommand::Rotate {
                collection, key, ..
            }
            | ConfigCommand::Delete { collection, key }
            | ConfigCommand::History { collection, key }
            | ConfigCommand::Watch {
                collection, key, ..
            } => validate_red_config_content_key(collection, key)?,
            ConfigCommand::List {
                collection,
                prefix: Some(prefix),
                ..
            } => validate_red_config_content_key(collection, prefix)?,
            ConfigCommand::List { prefix: None, .. }
            | ConfigCommand::InvalidVolatileOperation { .. } => {}
        }
        match cmd {
            ConfigCommand::InvalidVolatileOperation { operation, .. } => {
                Err(invalid_config_volatility(operation))
            }
            ConfigCommand::Put { collection, .. }
            | ConfigCommand::Get { collection, .. }
            | ConfigCommand::Resolve { collection, .. }
            | ConfigCommand::Rotate { collection, .. }
            | ConfigCommand::Delete { collection, .. }
            | ConfigCommand::History { collection, .. }
            | ConfigCommand::List { collection, .. }
            | ConfigCommand::Watch { collection, .. } => {
                let snapshot = self.inner.db.snapshot().catalog_model_snapshot();
                let Some(actual_model) = snapshot
                    .collections
                    .iter()
                    .find(|c| c.name == *collection)
                    .map(|c| c.declared_model.unwrap_or(c.model))
                else {
                    return Ok(());
                };
                crate::runtime::ddl::polymorphic_resolver::ensure_model_match(
                    CollectionModel::CONFIG,
                    actual_model,
                )
            }
        }
    }

    fn config_resolve_result(
        &self,
        raw_query: &str,
        collection: &str,
        key: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        let latest = self.latest_config_version(collection, key)?;
        if let Err(reason) = self.check_config_capability("config:read", collection, key) {
            self.audit_config_resolve(
                collection,
                key,
                None,
                crate::runtime::audit_log::Outcome::Denied,
                &reason,
            );
            return Err(RedDBError::Query(reason));
        }

        let Some(version) = latest else {
            let reason = "not_found";
            self.audit_config_resolve(
                collection,
                key,
                None,
                crate::runtime::audit_log::Outcome::Denied,
                reason,
            );
            return Err(RedDBError::NotFound(format!(
                "config '{}.{}' not found",
                collection, key
            )));
        };
        if version.tombstone {
            let reason = "deleted";
            self.audit_config_resolve(
                collection,
                key,
                None,
                crate::runtime::audit_log::Outcome::Denied,
                reason,
            );
            return Err(RedDBError::NotFound(format!(
                "config '{}.{}' is deleted",
                collection, key
            )));
        }

        let secret_ref = parse_config_secret_ref(&version.value).inspect_err(|err| {
            self.audit_config_resolve(
                collection,
                key,
                None,
                crate::runtime::audit_log::Outcome::Error,
                &err.to_string(),
            );
        })?;

        match self.resolve_vault_secret_value(&secret_ref.collection, &secret_ref.key) {
            Ok(value) => {
                if value_looks_like_secret_ref(&value) {
                    let err = secret_ref_chain_error(
                        collection,
                        key,
                        &secret_ref.collection,
                        &secret_ref.key,
                    );
                    let reason = err.to_string();
                    self.audit_config_resolve(
                        collection,
                        key,
                        Some(&secret_ref),
                        crate::runtime::audit_log::Outcome::Error,
                        &reason,
                    );
                    return Err(err);
                }
                self.audit_config_resolve(
                    collection,
                    key,
                    Some(&secret_ref),
                    crate::runtime::audit_log::Outcome::Success,
                    "ok",
                );
                let mut result = UnifiedResult::with_columns(vec![
                    "collection".into(),
                    "key".into(),
                    "value".into(),
                    "resolved_store".into(),
                    "resolved_collection".into(),
                    "resolved_key".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("collection", Value::text(collection.to_string()));
                record.set("key", Value::text(key.to_string()));
                record.set("value", value);
                record.set("resolved_store", Value::text("vault"));
                record.set("resolved_collection", Value::text(secret_ref.collection));
                record.set("resolved_key", Value::text(secret_ref.key));
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "config_resolve",
                    engine: "config",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            Err(err) => {
                let reason = err.to_string();
                let outcome = if reason.contains("denied") {
                    crate::runtime::audit_log::Outcome::Denied
                } else {
                    crate::runtime::audit_log::Outcome::Error
                };
                self.audit_config_resolve(collection, key, Some(&secret_ref), outcome, &reason);
                Err(err)
            }
        }
    }

    fn config_write_result(
        &self,
        raw_query: &str,
        collection: &str,
        key: &str,
        value: Value,
        requested_type: Option<ConfigValueType>,
        tags: &[String],
        op: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        let mut evidence = match self.authorize_config_write_for_event(collection, key) {
            ConfigMutationAuthz::Allowed(evidence) => evidence,
            ConfigMutationAuthz::Denied {
                reason,
                mut evidence,
            } => {
                evidence.payload = Some(value.clone());
                let _ = self.emit_config_mutation_event(
                    crate::runtime::control_events::EventKind::ConfigWrite,
                    crate::runtime::control_events::Outcome::Denied,
                    "config:write",
                    collection,
                    key,
                    Some(reason.clone()),
                    &evidence,
                );
                return Err(RedDBError::Query(reason));
            }
        };
        if let Err(err) = self.check_write(crate::runtime::write_gate::WriteKind::Dml) {
            let _ = self.emit_config_mutation_event(
                crate::runtime::control_events::EventKind::ConfigWrite,
                crate::runtime::control_events::Outcome::Error,
                "config:write",
                collection,
                key,
                Some(err.to_string()),
                &evidence,
            );
            return Err(err);
        }
        // #712 / S5A: reject invalid values for the enforcement-mode
        // config key before any storage mutation. The allowlist lives
        // on PolicyEnforcementMode::parse so it stays in lockstep with
        // the evaluator's understanding of the modes.
        if is_enforcement_mode_config(collection, key) {
            if let Err(err) = validate_enforcement_mode_value(&value) {
                let _ = self.emit_config_mutation_event(
                    crate::runtime::control_events::EventKind::ConfigWrite,
                    crate::runtime::control_events::Outcome::Denied,
                    "config:write",
                    collection,
                    key,
                    Some(err.to_string()),
                    &evidence,
                );
                return Err(err);
            }
        }
        if let Err(err) = self.ensure_config_collection(collection) {
            let _ = self.emit_config_mutation_event(
                crate::runtime::control_events::EventKind::ConfigWrite,
                crate::runtime::control_events::Outcome::Error,
                "config:write",
                collection,
                key,
                Some(err.to_string()),
                &evidence,
            );
            return Err(err);
        }
        let latest = match self.latest_config_version(collection, key) {
            Ok(latest) => latest,
            Err(err) => {
                let _ = self.emit_config_mutation_event(
                    crate::runtime::control_events::EventKind::ConfigWrite,
                    crate::runtime::control_events::Outcome::Error,
                    "config:write",
                    collection,
                    key,
                    Some(err.to_string()),
                    &evidence,
                );
                return Err(err);
            }
        };
        let version = latest.as_ref().map(|version| version.version).unwrap_or(0) + 1;
        let (value_type, schema_version) = resolve_config_schema(latest.as_ref(), requested_type);
        if let Some(value_type) = value_type {
            if let Err(err) = validate_config_value_type(&value, value_type) {
                let _ = self.emit_config_mutation_event(
                    crate::runtime::control_events::EventKind::ConfigWrite,
                    crate::runtime::control_events::Outcome::Error,
                    "config:write",
                    collection,
                    key,
                    Some(err.to_string()),
                    &evidence,
                );
                return Err(err);
            }
        }
        evidence.payload = Some(value.clone());
        if let Some(reason) = self.secret_ref_guard_write_check(collection, key, &value) {
            let _ = self.emit_config_mutation_event(
                crate::runtime::control_events::EventKind::ConfigWrite,
                crate::runtime::control_events::Outcome::Denied,
                "config:write",
                collection,
                key,
                Some(reason.to_string()),
                &evidence,
            );
            return Err(reason);
        }
        let before = latest.as_ref().and_then(|version| {
            if version.tombstone {
                None
            } else {
                Some(reddb_types::Value::to_json(&version.value))
            }
        });
        let after = Some(reddb_types::Value::to_json(&value));
        let change_op = if latest.is_some() {
            crate::replication::cdc::ChangeOperation::Update
        } else {
            crate::replication::cdc::ChangeOperation::Insert
        };
        let id = match self.append_config_version(
            collection,
            key,
            value,
            version,
            false,
            op,
            value_type,
            schema_version,
            tags,
        ) {
            Ok(id) => id,
            Err(err) => {
                let _ = self.emit_config_mutation_event(
                    crate::runtime::control_events::EventKind::ConfigWrite,
                    crate::runtime::control_events::Outcome::Error,
                    "config:write",
                    collection,
                    key,
                    Some(err.to_string()),
                    &evidence,
                );
                return Err(err);
            }
        };
        self.record_kv_watch_event(change_op, collection, key, id.raw(), before, after);
        if let Err(err) = self.prune_config_history(collection, key) {
            let _ = self.emit_config_mutation_event(
                crate::runtime::control_events::EventKind::ConfigWrite,
                crate::runtime::control_events::Outcome::Error,
                "config:write",
                collection,
                key,
                Some(err.to_string()),
                &evidence,
            );
            return Err(err);
        }
        self.invalidate_result_cache();
        if let Err(err) = self.emit_config_mutation_event(
            crate::runtime::control_events::EventKind::ConfigWrite,
            crate::runtime::control_events::Outcome::Allowed,
            "config:write",
            collection,
            key,
            None,
            &evidence,
        ) {
            let _ = self.inner.db.snapshot().store().delete(collection, id);
            let _ = self.cdc_emit(
                crate::replication::cdc::ChangeOperation::Delete,
                collection,
                id.raw(),
                "config_row",
            );
            self.invalidate_result_cache();
            return Err(err);
        }
        // #712 / S5A: now that the write is durable and audited, push
        // the new mode into the live AuthStore so subsequent IAM
        // decisions honour it without waiting for a restart.
        if is_enforcement_mode_config(collection, key) {
            if let Some(auth_store) = self.inner.auth_store.read().clone() {
                if let Value::Text(text) =
                    &evidence.payload.as_ref().cloned().unwrap_or(Value::Null)
                {
                    if let Some(mode) =
                        crate::auth::enforcement_mode::PolicyEnforcementMode::parse(text)
                    {
                        auth_store
                            .try_set_enforcement_mode(mode)
                            .map_err(|error| RedDBError::Query(error.to_string()))?;
                    }
                }
            }
        }
        Ok(config_write_output(
            raw_query,
            collection,
            key,
            version,
            id,
            value_type,
            schema_version,
            tags,
            match op {
                "rotate" => "config_rotate",
                _ => "config_put",
            },
            1,
        ))
    }

    fn config_delete_result(
        &self,
        raw_query: &str,
        collection: &str,
        key: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        let mut evidence = match self.authorize_config_write_for_event(collection, key) {
            ConfigMutationAuthz::Allowed(evidence) => evidence,
            ConfigMutationAuthz::Denied { reason, evidence } => {
                let _ = self.emit_config_mutation_event(
                    crate::runtime::control_events::EventKind::ConfigDelete,
                    crate::runtime::control_events::Outcome::Denied,
                    "config:delete",
                    collection,
                    key,
                    Some(reason.clone()),
                    &evidence,
                );
                return Err(RedDBError::Query(reason));
            }
        };
        if let Err(err) = self.check_write(crate::runtime::write_gate::WriteKind::Dml) {
            let _ = self.emit_config_mutation_event(
                crate::runtime::control_events::EventKind::ConfigDelete,
                crate::runtime::control_events::Outcome::Error,
                "config:delete",
                collection,
                key,
                Some(err.to_string()),
                &evidence,
            );
            return Err(err);
        }
        if let Err(err) = self.ensure_config_collection(collection) {
            let _ = self.emit_config_mutation_event(
                crate::runtime::control_events::EventKind::ConfigDelete,
                crate::runtime::control_events::Outcome::Error,
                "config:delete",
                collection,
                key,
                Some(err.to_string()),
                &evidence,
            );
            return Err(err);
        }
        let latest = match self.latest_config_version(collection, key) {
            Ok(latest) => latest,
            Err(err) => {
                let _ = self.emit_config_mutation_event(
                    crate::runtime::control_events::EventKind::ConfigDelete,
                    crate::runtime::control_events::Outcome::Error,
                    "config:delete",
                    collection,
                    key,
                    Some(err.to_string()),
                    &evidence,
                );
                return Err(err);
            }
        };
        evidence.payload = latest.as_ref().map(|version| version.value.clone());
        let version = latest.as_ref().map(|version| version.version).unwrap_or(0) + 1;
        let value_type = latest.as_ref().and_then(|version| version.value_type);
        let schema_version = latest.as_ref().and_then(|version| version.schema_version);
        let id = match self.append_config_version(
            collection,
            key,
            Value::Null,
            version,
            true,
            "delete",
            value_type,
            schema_version,
            &[],
        ) {
            Ok(id) => id,
            Err(err) => {
                let _ = self.emit_config_mutation_event(
                    crate::runtime::control_events::EventKind::ConfigDelete,
                    crate::runtime::control_events::Outcome::Error,
                    "config:delete",
                    collection,
                    key,
                    Some(err.to_string()),
                    &evidence,
                );
                return Err(err);
            }
        };
        if let Some(before) = latest.as_ref().and_then(|version| {
            if version.tombstone {
                None
            } else {
                Some(reddb_types::Value::to_json(&version.value))
            }
        }) {
            self.record_kv_watch_event(
                crate::replication::cdc::ChangeOperation::Delete,
                collection,
                key,
                id.raw(),
                Some(before),
                None,
            );
        }
        if let Err(err) = self.prune_config_history(collection, key) {
            let _ = self.emit_config_mutation_event(
                crate::runtime::control_events::EventKind::ConfigDelete,
                crate::runtime::control_events::Outcome::Error,
                "config:delete",
                collection,
                key,
                Some(err.to_string()),
                &evidence,
            );
            return Err(err);
        }
        self.invalidate_result_cache();
        if let Err(err) = self.emit_config_mutation_event(
            crate::runtime::control_events::EventKind::ConfigDelete,
            crate::runtime::control_events::Outcome::Allowed,
            "config:delete",
            collection,
            key,
            None,
            &evidence,
        ) {
            let _ = self.inner.db.snapshot().store().delete(collection, id);
            let _ = self.cdc_emit(
                crate::replication::cdc::ChangeOperation::Delete,
                collection,
                id.raw(),
                "config_row",
            );
            self.invalidate_result_cache();
            return Err(err);
        }
        Ok(config_write_output(
            raw_query,
            collection,
            key,
            version,
            id,
            value_type,
            schema_version,
            &[],
            "delete",
            1,
        ))
    }

    fn config_get_result(
        &self,
        raw_query: &str,
        collection: &str,
        key: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_system_config_capability("config:read", collection, key)
            .map_err(RedDBError::Query)?;
        let latest = self.latest_config_version(collection, key)?;
        let mut result = UnifiedResult::with_columns(vec![
            "collection".into(),
            "key".into(),
            "value".into(),
            "version".into(),
            "value_type".into(),
            "schema_version".into(),
            "tags".into(),
            "tombstone".into(),
        ]);
        let mut record = UnifiedRecord::new();
        record.set("collection", Value::text(collection.to_string()));
        record.set("key", Value::text(key.to_string()));
        if let Some(version) = latest {
            record.set("value", version.value);
            record.set("version", Value::Integer(version.version));
            record.set("value_type", config_value_type_value(version.value_type));
            record.set(
                "schema_version",
                version
                    .schema_version
                    .map(Value::Integer)
                    .unwrap_or(Value::Null),
            );
            record.set("tags", config_tags_value(&version.tags));
            record.set("tombstone", Value::Boolean(version.tombstone));
        } else {
            record.set("value", Value::Null);
            record.set("version", Value::Null);
            record.set("value_type", Value::Null);
            record.set("schema_version", Value::Null);
            record.set("tags", Value::Null);
            record.set("tombstone", Value::Boolean(false));
        }
        result.push(record);
        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "config_get",
            engine: "config",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    fn config_history_result(
        &self,
        raw_query: &str,
        collection: &str,
        key: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_system_config_capability("config:read", collection, key)
            .map_err(RedDBError::Query)?;
        let versions = super::keyed_spine::history_versions(self.config_versions(collection, key)?);
        let mut result = UnifiedResult::with_columns(vec![
            "collection".into(),
            "key".into(),
            "version".into(),
            "value".into(),
            "value_type".into(),
            "schema_version".into(),
            "tags".into(),
            "tombstone".into(),
            "op".into(),
            "created_at_ms".into(),
        ]);
        for version in versions {
            let mut record = UnifiedRecord::new();
            record.set("collection", Value::text(collection.to_string()));
            record.set("key", Value::text(key.to_string()));
            record.set("version", Value::Integer(version.version));
            record.set("value", version.value);
            record.set("value_type", config_value_type_value(version.value_type));
            record.set(
                "schema_version",
                version
                    .schema_version
                    .map(Value::Integer)
                    .unwrap_or(Value::Null),
            );
            record.set("tags", Value::Null);
            record.set("tombstone", Value::Boolean(version.tombstone));
            record.set("op", Value::text(version.op));
            record.set("created_at_ms", Value::Integer(version.created_at_ms));
            result.push(record);
        }
        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "config_history",
            engine: "config",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    fn config_list_result(
        &self,
        raw_query: &str,
        collection: &str,
        prefix: Option<&str>,
        limit: Option<usize>,
        offset: usize,
    ) -> RedDBResult<RuntimeQueryResult> {
        let mut versions = self.latest_config_versions(collection, prefix)?;
        versions.sort_by(|left, right| left.key.cmp(&right.key));
        let mut result = UnifiedResult::with_columns(vec![
            "collection".into(),
            "key".into(),
            "value".into(),
            "version".into(),
            "value_type".into(),
            "schema_version".into(),
            "tags".into(),
            "tombstone".into(),
            "op".into(),
            "created_at_ms".into(),
        ]);
        for version in versions
            .into_iter()
            .filter(|version| {
                self.check_config_capability("config:read", collection, &version.key)
                    .is_ok()
            })
            .skip(offset)
            .take(limit.unwrap_or(usize::MAX))
        {
            let mut record = UnifiedRecord::new();
            record.set("collection", Value::text(collection.to_string()));
            record.set("key", Value::text(version.key));
            record.set("value", version.value);
            record.set("version", Value::Integer(version.version));
            record.set("value_type", config_value_type_value(version.value_type));
            record.set(
                "schema_version",
                version
                    .schema_version
                    .map(Value::Integer)
                    .unwrap_or(Value::Null),
            );
            record.set("tags", config_tags_value(&version.tags));
            record.set("tombstone", Value::Boolean(version.tombstone));
            record.set("op", Value::text(version.op));
            record.set("created_at_ms", Value::Integer(version.created_at_ms));
            result.push(record);
        }
        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "config_list",
            engine: "config",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    fn config_watch_result(
        &self,
        raw_query: &str,
        collection: &str,
        key: &str,
        prefix: bool,
        from_lsn: Option<u64>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let watch_key = if prefix {
            format!("{key}.*")
        } else {
            key.to_string()
        };
        let endpoint = match from_lsn {
            Some(lsn) => {
                format!("/collections/{collection}/config/{watch_key}/watch?since_lsn={lsn}")
            }
            None => format!("/collections/{collection}/config/{watch_key}/watch"),
        };
        let mut result = UnifiedResult::with_columns(vec![
            "collection".into(),
            "key".into(),
            "prefix".into(),
            "from_lsn".into(),
            "watch_url".into(),
            "streaming".into(),
        ]);
        let mut record = UnifiedRecord::new();
        record.set("collection", Value::text(collection.to_string()));
        record.set("key", Value::text(watch_key));
        record.set("prefix", Value::Boolean(prefix));
        record.set(
            "from_lsn",
            from_lsn
                .map(Value::UnsignedInteger)
                .unwrap_or(reddb_types::Value::Null),
        );
        record.set("watch_url", Value::text(endpoint));
        record.set("streaming", Value::Boolean(true));
        result.push(record);
        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "config_watch",
            engine: "config",
            result,
            affected_rows: 0,
            statement_type: "stream",
            bookmark: None,
            notice: None,
        })
    }

    pub(crate) fn ensure_config_collection(&self, collection: &str) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if store.get_collection(collection).is_none() {
            crate::runtime::ddl::polymorphic_resolver::create_if_missing(
                &self.inner.db.snapshot(),
                collection,
                CollectionModel::CONFIG,
            )?;
        }
        if let Some(contract) = self.inner.db.snapshot().collection_contract(collection) {
            crate::runtime::ddl::polymorphic_resolver::ensure_model_match(
                CollectionModel::CONFIG,
                contract.declared_model,
            )?;
            return Ok(());
        }
        // Two first values at once make one contract, with one creator.
        let _publication = store.vault_publication_lock.lock();
        if self.db().collection_contract(collection).is_some() {
            return Ok(());
        }
        let now = current_unix_ms();
        self.inner
            .db
            .snapshot()
            .save_collection_contract(CollectionContract {
                graph_contract: None,
                name: collection.to_string(),
                description: None,
                description_generated: false,
                declared_model: CollectionModel::CONFIG,
                schema_mode: SchemaMode::Dynamic,
                origin: ContractOrigin::Explicit,
                version: 1,
                created_at_unix_ms: now as u128,
                updated_at_unix_ms: now as u128,
                default_ttl_ms: None,
                vector_dimension: None,
                vector_metric: None,
                vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
                context_index_fields: Vec::new(),
                declared_columns: Vec::new(),
                table_def: None,
                timestamps_enabled: false,
                context_index_enabled: false,
                metrics_raw_retention_ms: None,
                pg_publications: Vec::new(),
                metrics_rollup_policies: Vec::new(),
                metrics_tenant_identity: None,
                metrics_namespace: None,
                append_only: false,
                subscriptions: Vec::new(),
                analytics_config: Vec::new(),
                session_key: None,
                session_gap_ms: None,
                retention_duration_ms: None,
                retention_column: None,
                analytical_storage: None,

                ai_policy: None,
            })
            .map(|_| ())
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    fn append_config_version(
        &self,
        collection: &str,
        key: &str,
        value: Value,
        version: i64,
        tombstone: bool,
        op: &str,
        value_type: Option<ConfigValueType>,
        schema_version: Option<i64>,
        tags: &[String],
    ) -> RedDBResult<EntityId> {
        let now = current_unix_ms() as i64;
        let fields = vec![
            ("key".to_string(), Value::text(key.to_string())),
            ("value".to_string(), value),
            ("version".to_string(), Value::Integer(version)),
            (
                "value_type".to_string(),
                config_value_type_value(value_type),
            ),
            (
                "schema_version".to_string(),
                schema_version.map(Value::Integer).unwrap_or(Value::Null),
            ),
            ("tombstone".to_string(), Value::Boolean(tombstone)),
            ("op".to_string(), Value::text(op.to_string())),
            ("created_at_ms".to_string(), Value::Integer(now)),
            ("tags".to_string(), config_tags_value(tags)),
        ];
        let mut row = RowData::new(Vec::new());
        row.named = Some(Box::new(fields.into_iter().collect()));
        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: Arc::from(collection),
                row_id: 0,
            },
            EntityData::Row(row),
        );
        if self.vcs_is_versioned(collection)? {
            let previous = self
                .latest_config_version(collection, key)?
                .map(|version| version.id);
            return self.insert_vcs_state_version(collection, entity, previous);
        }
        let id = self
            .inner
            .db
            .snapshot()
            .store()
            .insert(collection, entity)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.cdc_emit(
            crate::replication::cdc::ChangeOperation::Insert,
            collection,
            id.raw(),
            "config_row",
        )?;
        Ok(id)
    }

    fn latest_config_version(
        &self,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<ConfigVersion>> {
        let mut latest: Option<ConfigVersion> = None;
        self.visit_config_versions(collection, Some(key), false, |version| {
            super::keyed_spine::select_latest_version(&mut latest, version);
        })?;
        Ok(latest)
    }

    fn config_versions(&self, collection: &str, key: &str) -> RedDBResult<Vec<ConfigVersion>> {
        let mut versions = Vec::new();
        self.visit_config_versions(collection, Some(key), true, |version| {
            versions.push(version)
        })?;
        Ok(versions)
    }

    fn latest_config_versions(
        &self,
        collection: &str,
        prefix: Option<&str>,
    ) -> RedDBResult<Vec<ConfigVersion>> {
        let mut latest = std::collections::BTreeMap::new();
        self.visit_config_versions(collection, None, false, |version| {
            if prefix.is_none_or(|prefix| version.key.starts_with(prefix)) {
                super::keyed_spine::retain_latest_version(&mut latest, version);
            }
        })?;
        Ok(latest.into_values().collect())
    }

    fn visit_config_versions(
        &self,
        collection: &str,
        key: Option<&str>,
        include_superseded: bool,
        mut consume: impl FnMut(ConfigVersion),
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(());
        };
        let _publication = manager
            .has_backing()
            .then(|| store.vault_publication_lock.lock());
        let snapshot = self
            .vcs_is_versioned(collection)?
            .then(|| self.native_read_snapshot())
            .transpose()?;
        super::function_budget::try_scan(
            |visit| match key {
                Some(key) => manager.try_for_each_key_entity(key, visit),
                None => manager.try_for_each_entity(usize::MAX, visit),
            },
            |entity| {
                if let Some((context, _)) = &snapshot {
                    let mut creation;
                    let visible = if include_superseded {
                        creation = entity.clone();
                        creation.set_xmax(0);
                        let origin = creation
                            .branch_version()
                            .map_or(0, |version| version.origin);
                        creation.clear_branch_version();
                        creation.set_branch_origin(origin);
                        &creation
                    } else {
                        entity
                    };
                    if !super::impl_core::entity_visible_with_context(Some(context), visible) {
                        return true;
                    }
                }
                let EntityData::Row(row) = &entity.data else {
                    return true;
                };
                if key.is_some_and(|key| !matches!(row.get_field("key"), Some(Value::Text(stored)) if stored.as_ref() == key)) {
                    return true;
                }
                if let Some(version) = super::keyed_spine::row_version(entity.id, row, 0) {
                    consume(ConfigVersion::from_keyed_row(version, row));
                }
                true
            },
        )?;
        Ok(())
    }

    fn prune_config_history(&self, collection: &str, key: &str) -> RedDBResult<()> {
        if self.vcs_is_versioned(collection)? {
            return Ok(());
        }
        // Keep the existing retention policy and stable version ordering; the
        // decision needs identities, not every retained value's payload.
        let mut versions = Vec::new();
        self.visit_config_versions(collection, Some(key), true, |version| {
            versions.push((version.version, version.id));
        })?;
        if versions.len() <= CONFIG_HISTORY_LIMIT {
            return Ok(());
        }
        versions.sort_by_key(|(version, _)| *version);
        let drop_count = versions.len() - CONFIG_HISTORY_LIMIT;
        let store = self.inner.db.snapshot().store();
        for (_, id) in versions.into_iter().take(drop_count) {
            store
                .delete(collection, id)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            self.cdc_emit(
                crate::replication::cdc::ChangeOperation::Delete,
                collection,
                id.raw(),
                "config_row",
            )?;
        }
        Ok(())
    }

    fn authorize_config_write_for_event(&self, collection: &str, key: &str) -> ConfigMutationAuthz {
        let default_evidence = self.default_config_mutation_evidence(collection, key);
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return ConfigMutationAuthz::Allowed(default_evidence);
        };
        if !auth_store.iam_authorization_enabled() {
            return ConfigMutationAuthz::Allowed(default_evidence);
        }
        let Some((principal, role)) = current_auth_identity() else {
            return ConfigMutationAuthz::Denied {
                reason:
                    "IAM authorization is enabled; config capability check requires an authenticated principal"
                        .to_string(),
                evidence: default_evidence,
            };
        };
        let tenant = current_tenant();
        let principal_id = crate::auth::UserId::from_parts(tenant.as_deref(), &principal);
        let ctx = crate::auth::policies::EvalContext {
            principal_tenant: tenant.clone(),
            current_tenant: tenant.clone(),
            peer_ip: None,
            mfa_present: false,
            now_ms: crate::utils::now_unix_millis() as u128,
            principal_is_admin_role: role == crate::auth::Role::Admin,
            principal_is_platform_scoped: principal_id.tenant.is_none(),
        };
        let gate = crate::auth::managed_config::ManagedConfigGate::new(
            self.inner.config_registry.as_ref(),
        );
        let decision = if collection == "red.config" {
            gate.check_red_config_write(&auth_store, &principal_id, &ctx, key)
        } else {
            gate.check_write(&auth_store, &principal_id, &ctx, key)
        };
        match decision {
            crate::auth::managed_config::ManagedConfigDecision::Allow {
                entry_id,
                resource_type,
                managed,
                mutability,
                matched_action,
                matched_resource,
                ..
            } => {
                return ConfigMutationAuthz::Allowed(ConfigMutationEvidence {
                    id: entry_id,
                    resource_type,
                    managed,
                    mutability,
                    matched_action: Some(matched_action),
                    matched_resource: Some(matched_resource),
                    payload: None,
                });
            }
            crate::auth::managed_config::ManagedConfigDecision::Deny {
                entry_id,
                resource_type,
                managed,
                mutability,
                matched_action,
                matched_resource,
                reason,
                ..
            } => {
                return ConfigMutationAuthz::Denied {
                    reason: format!(
                        "permission denied: managed config mutation blocked for `{key}`: {reason}"
                    ),
                    evidence: ConfigMutationEvidence {
                        id: entry_id,
                        resource_type,
                        managed,
                        mutability,
                        matched_action: Some(matched_action),
                        matched_resource: Some(matched_resource),
                        payload: None,
                    },
                };
            }
            crate::auth::managed_config::ManagedConfigDecision::PassThrough { .. } => {}
        }

        let mut resource = crate::auth::policies::ResourceRef::new(
            "config",
            config_target_resource(collection, key),
        );
        if let Some(ref tenant) = tenant {
            resource = resource.with_tenant(tenant.clone());
        }
        if auth_store.check_policy_authz_with_role(
            &principal_id,
            "config:write",
            &resource,
            &ctx,
            role,
        ) {
            ConfigMutationAuthz::Allowed(default_evidence)
        } else {
            ConfigMutationAuthz::Denied {
                reason: format!(
                    "principal=`{}` action=`config:write` resource=`config:{}` denied by IAM policy",
                    principal,
                    config_target_resource(collection, key)
                ),
                evidence: default_evidence,
            }
        }
    }

    fn default_config_mutation_evidence(
        &self,
        collection: &str,
        key: &str,
    ) -> ConfigMutationEvidence {
        let id = if collection == "red.config" {
            format!("red.config.{key}")
        } else {
            key.to_string()
        };
        ConfigMutationEvidence {
            id,
            resource_type: crate::auth::managed_config::RESOURCE_TYPE_CONFIG_KEY.to_string(),
            managed: false,
            mutability: crate::auth::registry::Mutability::MutableViaGovernance,
            matched_action: None,
            matched_resource: None,
            payload: None,
        }
    }

    fn emit_config_mutation_event(
        &self,
        kind: crate::runtime::control_events::EventKind,
        outcome: crate::runtime::control_events::Outcome,
        action: &'static str,
        collection: &str,
        key: &str,
        reason: Option<String>,
        evidence: &ConfigMutationEvidence,
    ) -> RedDBResult<()> {
        use crate::runtime::control_events::{
            ActorRef, ControlEvent, ControlEventCtx, Sensitivity,
        };

        let tenant = current_tenant();
        let principal = current_auth_identity();
        let actor_user = principal
            .as_ref()
            .map(|(principal, _)| crate::auth::UserId::from_parts(tenant.as_deref(), principal));
        let actor = actor_user
            .as_ref()
            .map(ActorRef::User)
            .unwrap_or(ActorRef::Anonymous);
        let ctx = ControlEventCtx {
            actor,
            scope: tenant
                .as_ref()
                .map(|scope| std::borrow::Cow::Borrowed(scope.as_str())),
            request_id: Some(std::borrow::Cow::Owned(format!(
                "conn-{}",
                current_connection_id()
            ))),
            trace_id: None,
        };

        let mut fields = HashMap::new();
        fields.insert("id".to_string(), Sensitivity::raw(evidence.id.clone()));
        fields.insert(
            "resource_type".to_string(),
            Sensitivity::raw(evidence.resource_type.clone()),
        );
        fields.insert(
            "managed".to_string(),
            Sensitivity::raw(evidence.managed.to_string()),
        );
        fields.insert(
            "mutability".to_string(),
            Sensitivity::raw(config_mutability_label(evidence.mutability)),
        );
        fields.insert("collection".to_string(), Sensitivity::raw(collection));
        fields.insert("key".to_string(), Sensitivity::raw(key));
        fields.insert(
            "connection_id".to_string(),
            Sensitivity::raw(current_connection_id().to_string()),
        );
        if let Some((_, role)) = principal {
            fields.insert("actor_role".to_string(), Sensitivity::raw(role.as_str()));
        }
        if let Some(matched_action) = &evidence.matched_action {
            fields.insert(
                "matched_action".to_string(),
                Sensitivity::raw(matched_action.clone()),
            );
        }
        if let Some(matched_resource) = &evidence.matched_resource {
            fields.insert(
                "matched_resource".to_string(),
                Sensitivity::raw(matched_resource.clone()),
            );
        }
        if let Some(payload) = &evidence.payload {
            fields.insert(
                "payload".to_string(),
                config_payload_sensitivity(&evidence.resource_type, "payload", payload),
            );
        }

        let event = ControlEvent {
            kind,
            outcome,
            action: std::borrow::Cow::Borrowed(action),
            resource: Some(format!(
                "config:{}",
                config_target_resource(collection, key)
            )),
            reason,
            matched_policy_id: None,
            fields,
        };
        let ledger = self.inner.control_event_ledger.read();
        match ledger.emit(&ctx, event) {
            Ok(_) => Ok(()),
            Err(err) if self.inner.control_event_config.require_persistence() => {
                Err(RedDBError::Internal(err.to_string()))
            }
            Err(_) => Ok(()),
        }
    }

    pub(crate) fn check_config_capability(
        &self,
        action: &str,
        collection: &str,
        key: &str,
    ) -> Result<(), String> {
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        let Some((principal, role)) = current_auth_identity() else {
            return Err(
                "IAM authorization is enabled; config capability check requires an authenticated principal"
                    .to_string(),
            );
        };
        let tenant = current_tenant();
        let principal_id = crate::auth::UserId::from_parts(tenant.as_deref(), &principal);
        let mut resource = crate::auth::policies::ResourceRef::new(
            "config",
            config_target_resource(collection, key),
        );
        if let Some(ref tenant) = tenant {
            resource = resource.with_tenant(tenant.clone());
        }
        let ctx = crate::auth::policies::EvalContext {
            principal_tenant: tenant.clone(),
            current_tenant: tenant,
            peer_ip: None,
            mfa_present: false,
            now_ms: crate::utils::now_unix_millis() as u128,
            principal_is_admin_role: role == crate::auth::Role::Admin,
            principal_is_platform_scoped: principal_id.tenant.is_none(),
        };
        if action == "config:write" {
            let gate = crate::auth::managed_config::ManagedConfigGate::new(
                self.inner.config_registry.as_ref(),
            );
            let decision = if collection == "red.config" {
                gate.check_red_config_write(&auth_store, &principal_id, &ctx, key)
            } else {
                gate.check_write(&auth_store, &principal_id, &ctx, key)
            };
            match decision {
                crate::auth::managed_config::ManagedConfigDecision::PassThrough { .. } => {}
                crate::auth::managed_config::ManagedConfigDecision::Allow { .. } => return Ok(()),
                crate::auth::managed_config::ManagedConfigDecision::Deny { reason, .. } => {
                    return Err(format!(
                        "permission denied: managed config mutation blocked for `{key}`: {reason}"
                    ));
                }
            }
        }
        if auth_store.check_policy_authz_with_role(&principal_id, action, &resource, &ctx, role) {
            Ok(())
        } else {
            Err(format!(
                "principal=`{}` action=`{}` resource=`config:{}` denied by IAM policy",
                principal,
                action,
                config_target_resource(collection, key)
            ))
        }
    }

    fn check_system_config_capability(
        &self,
        action: &str,
        collection: &str,
        key: &str,
    ) -> Result<(), String> {
        if collection != "red.config" {
            return Ok(());
        }
        self.check_config_capability(action, collection, key)
    }

    pub fn config_watch_events_since(
        &self,
        collection: &str,
        key: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> Vec<crate::replication::cdc::KvWatchEvent> {
        super::rls_injection::admitted(
            self.kv_watch_events_since(collection, key, since_lsn, max_count),
        )
        .into_iter()
        .map(|event| self.policy_filter_config_watch_event(event))
        .collect()
    }

    pub fn config_watch_events_since_prefix(
        &self,
        collection: &str,
        prefix: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> Vec<crate::replication::cdc::KvWatchEvent> {
        super::rls_injection::admitted(
            self.kv_watch_events_since_prefix(collection, prefix, since_lsn, max_count),
        )
        .into_iter()
        .map(|event| self.policy_filter_config_watch_event(event))
        .collect()
    }

    fn policy_filter_config_watch_event(
        &self,
        mut event: crate::replication::cdc::KvWatchEvent,
    ) -> crate::replication::cdc::KvWatchEvent {
        if self
            .check_config_capability("config:read", &event.collection, &event.key)
            .is_err()
        {
            event.before = None;
            event.after = None;
        }
        event
    }

    /// `SecretRefGuard` write-side enforcement. When the inbound config
    /// value is a `secret_ref`, peek the vault target without auditing and
    /// reject the write if the target already resolves to another
    /// `secret_ref` (depth ≥ 2 or a self/mutual cycle). Returns `Some(err)`
    /// when the write must be refused; `None` otherwise.
    fn secret_ref_guard_write_check(
        &self,
        collection: &str,
        key: &str,
        value: &Value,
    ) -> Option<RedDBError> {
        if !value_looks_like_secret_ref(value) {
            return None;
        }
        let Ok(secret_ref) = parse_config_secret_ref(value) else {
            return None;
        };
        let unsealed = match self.peek_vault_unsealed(&secret_ref.collection, &secret_ref.key) {
            Ok(Some(value)) => value,
            Ok(None) => return None,
            Err(_) => return None,
        };
        if value_looks_like_secret_ref(&unsealed) {
            return Some(secret_ref_chain_error(
                collection,
                key,
                &secret_ref.collection,
                &secret_ref.key,
            ));
        }
        None
    }

    fn audit_config_resolve(
        &self,
        collection: &str,
        key: &str,
        secret_ref: Option<&ConfigSecretRef>,
        outcome: crate::runtime::audit_log::Outcome,
        reason: &str,
    ) {
        let actor = current_auth_identity()
            .map(|(principal, _)| principal)
            .unwrap_or_else(|| "anonymous".to_string());
        let request_id = match current_connection_id() {
            0 => "embedded".to_string(),
            id => format!("conn-{id}"),
        };
        let mut builder = crate::runtime::audit_log::AuditEvent::builder("config/resolve")
            .principal(actor.clone())
            .source(crate::runtime::audit_log::AuditAuthSource::Password)
            .resource(format!(
                "config:{}",
                config_target_resource(collection, key)
            ))
            .outcome(outcome)
            .correlation_id(request_id.clone())
            .fields([
                crate::runtime::audit_log::AuditFieldEscaper::field("actor", actor),
                crate::runtime::audit_log::AuditFieldEscaper::field("collection", collection),
                crate::runtime::audit_log::AuditFieldEscaper::field("key", key),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "target",
                    config_target_resource(collection, key),
                ),
                crate::runtime::audit_log::AuditFieldEscaper::field("reason", reason),
                crate::runtime::audit_log::AuditFieldEscaper::field("request_id", request_id),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "connection_id",
                    current_connection_id(),
                ),
            ]);
        if let Some(tenant) = current_tenant() {
            builder = builder.tenant(tenant);
        }
        if let Some(secret_ref) = secret_ref {
            builder = builder.fields([
                crate::runtime::audit_log::AuditFieldEscaper::field("resolved_store", "vault"),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "resolved_collection",
                    secret_ref.collection.as_str(),
                ),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "resolved_key",
                    secret_ref.key.as_str(),
                ),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "resolved_target",
                    format!("{}.{}", secret_ref.collection, secret_ref.key),
                ),
            ]);
        }
        self.audit_log().record_event(builder.build());
    }
}

/// Whether `collection` names `red.config` (any spelling of it).
fn is_red_config_collection(collection: &str) -> bool {
    reddb_engine::storage::system_collection_names::canonical_or_self(
        &collection.to_ascii_lowercase(),
    ) == "red.config"
}

pub(super) fn validate_red_config_content_key(collection: &str, key: &str) -> RedDBResult<()> {
    let normalized_collection = collection.to_ascii_lowercase();
    let is_red_config =
        reddb_engine::storage::system_collection_names::canonical_or_self(&normalized_collection)
            == "red.config";
    if is_red_config && key.starts_with("red.") {
        return Err(RedDBError::Query(format!(
            "config key `{key}` is invalid inside red.config: omit the redundant `red.` prefix"
        )));
    }
    Ok(())
}

/// `SecretRefGuard` — returns `true` when the storage value carries the
/// canonical `secret_ref` JSON shape (`{"type":"secret_ref", …}`). Drives
/// the depth-1 invariant: a value that looks like a secret_ref is treated
/// as indirection, never as terminal plaintext.
fn value_looks_like_secret_ref(value: &Value) -> bool {
    let Value::Json(bytes) = value else {
        return false;
    };
    let Ok(json) = crate::json::from_slice::<crate::json::Value>(bytes) else {
        return false;
    };
    let Some(object) = json.as_object() else {
        return false;
    };
    object.get("type").and_then(|value| value.as_str()) == Some("secret_ref")
}

fn secret_ref_chain_error(
    source_collection: &str,
    source_key: &str,
    target_collection: &str,
    target_key: &str,
) -> RedDBError {
    RedDBError::InvalidConfig(format!(
        "secret_ref chain rejected: config `{source_collection}.{source_key}` points at vault `{target_collection}.{target_key}` which is itself a secret_ref; depth-1 invariant requires the target to resolve to a non-secret_ref value"
    ))
}

fn parse_config_secret_ref(value: &Value) -> RedDBResult<ConfigSecretRef> {
    let Value::Json(bytes) = value else {
        return Err(RedDBError::InvalidConfig(
            "CONFIG value is not a SecretRef".to_string(),
        ));
    };
    let json = crate::json::from_slice::<crate::json::Value>(bytes).map_err(|err| {
        RedDBError::InvalidConfig(format!("CONFIG SecretRef is malformed: {err}"))
    })?;
    let Some(object) = json.as_object() else {
        return Err(RedDBError::InvalidConfig(
            "CONFIG SecretRef must be an object".to_string(),
        ));
    };
    let get_str = |field: &str| -> RedDBResult<&str> {
        object
            .get(field)
            .and_then(|value| value.as_str())
            .ok_or_else(|| RedDBError::InvalidConfig(format!("CONFIG SecretRef missing {field}")))
    };
    if get_str("type")? != "secret_ref" {
        return Err(RedDBError::InvalidConfig(
            "CONFIG value is not a SecretRef".to_string(),
        ));
    }
    if get_str("store")? != "vault" {
        return Err(RedDBError::InvalidConfig(
            "CONFIG SecretRef store is unsupported".to_string(),
        ));
    }
    Ok(ConfigSecretRef {
        collection: get_str("collection")?.to_string(),
        key: get_str("key")?.to_string(),
    })
}

fn config_target_resource(collection: &str, key: &str) -> String {
    if collection == "red.config" {
        format!("red.config/{}", key.to_ascii_lowercase())
    } else {
        format!("{collection}.{key}")
    }
}

fn config_write_output(
    raw_query: &str,
    collection: &str,
    key: &str,
    version: i64,
    id: EntityId,
    value_type: Option<ConfigValueType>,
    schema_version: Option<i64>,
    tags: &[String],
    statement: &'static str,
    affected_rows: u64,
) -> RuntimeQueryResult {
    let mut result = UnifiedResult::with_columns(vec![
        "ok".into(),
        "collection".into(),
        "key".into(),
        "version".into(),
        "value_type".into(),
        "schema_version".into(),
        "tags".into(),
        "id".into(),
    ]);
    let mut record = UnifiedRecord::new();
    record.set("ok", Value::Boolean(true));
    record.set("collection", Value::text(collection.to_string()));
    record.set("key", Value::text(key.to_string()));
    record.set("version", Value::Integer(version));
    record.set("value_type", config_value_type_value(value_type));
    record.set(
        "schema_version",
        schema_version.map(Value::Integer).unwrap_or(Value::Null),
    );
    record.set("tags", config_tags_value(tags));
    record.set("id", Value::Integer(id.raw() as i64));
    result.push(record);
    RuntimeQueryResult {
        query: raw_query.to_string(),
        mode: reddb_rql::modes::QueryMode::Sql,
        statement,
        engine: "config",
        result,
        affected_rows,
        statement_type: if statement == "delete" {
            "delete"
        } else {
            "update"
        },
        bookmark: None,
        notice: None,
    }
}

fn invalid_config_volatility(operation: &str) -> RedDBError {
    RedDBError::InvalidOperation(format!(
        "CONFIG does not support KV-only volatility operation {operation}"
    ))
}

fn resolve_config_schema(
    latest: Option<&ConfigVersion>,
    requested_type: Option<ConfigValueType>,
) -> (Option<ConfigValueType>, Option<i64>) {
    let previous_type = latest.and_then(|version| version.value_type);
    let previous_schema_version = latest.and_then(|version| version.schema_version);
    match requested_type {
        Some(value_type) if Some(value_type) != previous_type => (
            Some(value_type),
            Some(previous_schema_version.unwrap_or(0) + 1),
        ),
        Some(value_type) => (Some(value_type), previous_schema_version.or(Some(1))),
        None => (previous_type, previous_schema_version),
    }
}

fn validate_config_value_type(value: &Value, value_type: ConfigValueType) -> RedDBResult<()> {
    let valid = match value_type {
        ConfigValueType::Bool => matches!(value, Value::Boolean(_)),
        ConfigValueType::Int => matches!(
            value,
            Value::Integer(_) | Value::UnsignedInteger(_) | Value::BigInt(_)
        ),
        ConfigValueType::String => matches!(value, Value::Text(_)),
        ConfigValueType::Url => validate_config_url(value),
        ConfigValueType::Object => validate_config_json_shape(value, true),
        ConfigValueType::Array => {
            matches!(value, Value::Array(_) | Value::Vector(_))
                || validate_config_json_shape(value, false)
        }
    };
    if valid {
        Ok(())
    } else {
        Err(RedDBError::InvalidConfig(format!(
            "CONFIG value type mismatch: expected {}, got {}",
            value_type.as_str(),
            config_actual_value_type(value),
        )))
    }
}

/// `true` when `(collection, key)` addresses the policy enforcement
/// mode flag (#712 / S5A). The flag lives under `red.config` so the
/// rest of the config infrastructure (managed-config registry, audit,
/// history) governs it for free.
fn is_enforcement_mode_config(collection: &str, key: &str) -> bool {
    collection == "red.config" && key == "policy.enforcement_mode"
}

/// Reject any value the policy evaluator does not understand. Surfaced
/// as `InvalidConfig` so the SQL error path mirrors how other config
/// validation failures are reported.
fn validate_enforcement_mode_value(value: &Value) -> RedDBResult<()> {
    let text = match value {
        Value::Text(text) => text.as_ref(),
        _ => {
            return Err(RedDBError::InvalidConfig(format!(
                "config key `{}` must be a string ({} or {}); got {}",
                crate::auth::enforcement_mode::ENFORCEMENT_MODE_CONFIG_KEY,
                crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac.as_str(),
                crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly.as_str(),
                config_actual_value_type(value),
            )));
        }
    };
    if crate::auth::enforcement_mode::PolicyEnforcementMode::parse(text).is_some() {
        Ok(())
    } else {
        Err(RedDBError::InvalidConfig(format!(
            "config key `{}` accepts only `{}` or `{}`, got `{}`",
            crate::auth::enforcement_mode::ENFORCEMENT_MODE_CONFIG_KEY,
            crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac.as_str(),
            crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly.as_str(),
            text,
        )))
    }
}

fn validate_config_url(value: &Value) -> bool {
    let url = match value {
        Value::Url(value) => value.as_str(),
        Value::Text(value) => value.as_ref(),
        _ => return false,
    };
    url.starts_with("http://") || url.starts_with("https://") || url.starts_with("ftp://")
}

fn validate_config_json_shape(value: &Value, object: bool) -> bool {
    let Value::Json(bytes) = value else {
        return false;
    };
    let Ok(json) = crate::json::from_slice::<crate::json::Value>(bytes) else {
        return false;
    };
    matches!(
        (object, json),
        (true, crate::json::Value::Object(_)) | (false, crate::json::Value::Array(_))
    )
}

fn config_actual_value_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Boolean(_) => "bool",
        Value::Integer(_) | Value::UnsignedInteger(_) | Value::BigInt(_) => "int",
        Value::Text(_) => "string",
        Value::Url(_) => "url",
        Value::Json(bytes) => match crate::json::from_slice::<crate::json::Value>(bytes) {
            Ok(crate::json::Value::Object(_)) => "object",
            Ok(crate::json::Value::Array(_)) => "array",
            _ => "json",
        },
        Value::Array(_) | Value::Vector(_) => "array",
        _ => "other",
    }
}

fn config_value_type_value(value_type: Option<ConfigValueType>) -> Value {
    value_type
        .map(|value_type| Value::text(value_type.as_str()))
        .unwrap_or(Value::Null)
}

fn config_value_type_from_value(value: &Value) -> Option<ConfigValueType> {
    match value {
        Value::Text(value) => ConfigValueType::parse(value.as_ref()),
        _ => None,
    }
}

fn config_tags_value(tags: &[String]) -> Value {
    if tags.is_empty() {
        return Value::Null;
    }
    Value::Array(tags.iter().map(|tag| Value::text(tag.clone())).collect())
}

fn config_tags_from_value(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(|value| match value {
                Value::Text(tag) => Some(tag.to_string()),
                _ => None,
            })
            .collect(),
        Some(Value::Json(bytes)) => crate::json::from_slice::<crate::json::Value>(bytes)
            .ok()
            .and_then(|value| value.as_array().map(|values| values.to_vec()))
            .map(|values| {
                values
                    .into_iter()
                    .filter_map(|value| value.as_str().map(ToOwned::to_owned))
                    .collect()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn config_payload_sensitivity(
    resource_type: &str,
    field: &str,
    value: &Value,
) -> crate::runtime::control_events::Sensitivity {
    let payload = config_payload_bytes(value);
    if config_payload_raw_allowed(resource_type, field) {
        crate::runtime::control_events::Sensitivity::raw(
            String::from_utf8_lossy(&payload).into_owned(),
        )
    } else {
        crate::runtime::control_events::Sensitivity::hashed(&payload)
    }
}

fn config_payload_bytes(value: &Value) -> Vec<u8> {
    let json = reddb_types::Value::to_json(value);
    crate::serde_json::to_vec(&json).unwrap_or_else(|_| value.to_string().into_bytes())
}

fn config_payload_raw_allowed(resource_type: &str, field: &str) -> bool {
    const RAW_PAYLOAD_FIELDS: &[(&str, &str)] = &[("audit_surface", "payload")];
    RAW_PAYLOAD_FIELDS
        .iter()
        .any(|(allowed_type, allowed_field)| {
            *allowed_type == resource_type && *allowed_field == field
        })
}

fn config_mutability_label(mutability: crate::auth::registry::Mutability) -> &'static str {
    match mutability {
        crate::auth::registry::Mutability::Immutable => "immutable",
        crate::auth::registry::Mutability::MutableViaGovernance => "mutable_via_governance",
    }
}

fn current_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
