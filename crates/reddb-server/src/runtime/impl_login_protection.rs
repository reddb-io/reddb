//! Login-protection settings in `red.config` (`auth.login.*`,
//! `auth.session_ttl_secs`): validation and admin gating on write, and the
//! hot reload that applies them to the auth store. See
//! [`crate::auth::login_config`].

use super::*;

/// Config namespaces whose values only an admin may read (or write): they
/// steer where data goes (backup, WAL archive, AI egress, replication) or
/// who may read it (secrets, IAM, ACL, auth).
pub(crate) const SENSITIVE_CONFIG_NAMESPACES: &[&str] = &[
    "secret",
    "backup",
    "ai",
    "auth",
    "iam",
    "acl",
    "wal",
    "replication",
];

/// What a non-admin sees instead of a sensitive config value.
pub(crate) const REDACTED_CONFIG_VALUE: &str = "<redacted>";

/// Columns of a config listing that describe a value without revealing it.
const CONFIG_METADATA_COLUMNS: &[&str] = &[
    "collection",
    "key",
    "version",
    "value_type",
    "schema_version",
    "tags",
    "tombstone",
    "op",
    "created_at_ms",
    "source",
    "lsn",
];

/// Whether `key` is in a sensitive config namespace (any case).
pub(crate) fn is_sensitive_config_key(key: &str) -> bool {
    let key = key.trim().to_ascii_lowercase();
    SENSITIVE_CONFIG_NAMESPACES.iter().any(|namespace| {
        key == *namespace
            || key
                .strip_prefix(namespace)
                .is_some_and(|rest| rest.starts_with('.'))
    })
}

/// A config key every write path accepts: dot-separated, non-empty
/// segments, no whitespace, no `/`, no control characters.
pub(crate) fn validate_config_key_shape(key: &str) -> RedDBResult<()> {
    let malformed = key.is_empty()
        || key.split('.').any(str::is_empty)
        || key
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '/');
    if malformed {
        return Err(RedDBError::Query(format!(
            "invalid config key `{key}`: use dot-separated segments without spaces or `/`"
        )));
    }
    Ok(())
}

impl RedDBRuntime {
    /// Whether the caller may read sensitive config values: an admin, or a
    /// caller with no authenticated identity on a store that lets it in
    /// (embedded use, anonymous access with auth not required), the same
    /// rule the config write gate applies.
    pub(crate) fn may_read_sensitive_config(&self) -> bool {
        if self.auth_store().is_none() {
            return true;
        }
        // An admin or an embedded call; never an authenticated non-admin or
        // an anonymous request on a server with auth enabled.
        super::execution_context::current_caller_is_privileged()
    }

    /// Replace the values of sensitive config keys with
    /// [`REDACTED_CONFIG_VALUE`] in a config listing, unless the caller may
    /// read them. The `key` column decides; metadata columns stay. Records
    /// about engine state (see [`super::engine_config_keys`]) go entirely.
    pub(crate) fn redact_sensitive_config_records(&self, result: &mut UnifiedResult) {
        if !self.may_read_engine_config() {
            result.records.retain(|record| {
                !matches!(
                    record.get("key"),
                    Some(Value::Text(key))
                        if super::engine_config_keys::names_engine_objects(key, record.get("value"))
                )
            });
        }
        if self.may_read_sensitive_config() {
            return;
        }
        for record in result.records.iter_mut() {
            let sensitive = matches!(
                record.get("key"),
                Some(Value::Text(key)) if is_sensitive_config_key(key)
            );
            if !sensitive {
                continue;
            }
            for column in record.column_names() {
                if !CONFIG_METADATA_COLUMNS.contains(&column.as_ref()) {
                    record.set(&column, Value::text(REDACTED_CONFIG_VALUE));
                }
            }
        }
    }

    /// The gate every `red.config` write path applies to each key it
    /// writes or deletes, the same one `SET CONFIG` uses: the managed-config
    /// guardrail, then the config-write privilege (IAM `config:write`, or
    /// under legacy RBAC a write role, and an admin for the sensitive
    /// namespaces: `auth.`, `ai.`, `backup.`, `wal.`, `secret.`, `iam.`,
    /// `acl.`, `policy.`, `replication.`, `grpc.`, `redwire.`; their
    /// administrator has no tenant).
    pub(crate) fn authorize_red_config_write(&self, key: &str) -> RedDBResult<()> {
        validate_config_key_shape(key)?;
        self.check_managed_config_write_for_set_config(key)?;
        self.check_config_write_privilege(key)
    }

    /// [`Self::authorize_red_config_write`] for the keyed CONFIG surface
    /// (`PUT`/`ROTATE`/`DELETE CONFIG red.config <key>`), whose IAM
    /// resource is `config:red.config/<key>`.
    pub(crate) fn authorize_keyed_red_config_write(&self, key: &str) -> RedDBResult<()> {
        validate_config_key_shape(key)?;
        self.check_managed_config_write_for_set_config(key)?;
        self.check_config_write_privilege_on(
            key,
            &format!("red.config/{}", key.to_ascii_lowercase()),
        )
    }

    /// Gate `red.config` writes outside `SET CONFIG` (the HTTP config API):
    /// each `(key, value)` is a leaf written, or deleted when the value is
    /// `None`. Every key goes through [`Self::authorize_red_config_write`],
    /// and every login-protection value must pass its bounds. Returns
    /// whether a login-protection setting is touched.
    pub(crate) fn check_red_config_writes(
        &self,
        writes: &[(String, Option<Value>)],
    ) -> RedDBResult<bool> {
        for (key, value) in writes {
            self.authorize_red_config_write(key)?;
            if let Some(value) = value {
                crate::auth::enforcement_mode::check_setting(key).map_err(RedDBError::Query)?;
                crate::auth::login_config::validate(key, value).map_err(RedDBError::Query)?;
                self.check_backup_setting(key, value)?;
                if key == super::durability_setting::SETTING {
                    super::durability_setting::parse(value)?;
                }
            }
        }
        Ok(writes
            .iter()
            .any(|(key, _)| crate::auth::login_config::setting(key).is_some()))
    }

    /// After an HTTP config write: audit each key with the actor (the SQL
    /// path audits each statement itself), and apply login-protection,
    /// durability and backup changes. Returns what the caller should know
    /// about them.
    pub(crate) fn finish_red_config_writes(
        &self,
        writes: &[(String, Option<Value>)],
    ) -> Option<String> {
        let mut login_settings = false;
        for (key, value) in writes {
            self.audit_red_config_write(key, value.as_ref());
            login_settings |= crate::auth::login_config::setting(key).is_some();
        }
        if login_settings {
            self.reload_login_settings();
        }
        let durability = writes
            .iter()
            .filter(|(key, _)| key == super::durability_setting::SETTING)
            .filter_map(|(_, value)| super::durability_setting::parse(value.as_ref()?).ok())
            .find_map(|mode| self.use_durability(mode).err())
            .map(|error| format!("the durability did not change: {error}"));
        let backup = self.backup_settings_written(writes.iter().map(|(key, _)| key.as_str()));
        match (durability, backup) {
            (Some(durability), Some(backup)) => Some(format!("{durability}; {backup}")),
            (durability, backup) => durability.or(backup),
        }
    }

    /// Re-resolve the login-protection settings from the environment and
    /// `red.config` and apply them in place. Runs on a config change, never
    /// on the login path.
    pub fn reload_login_settings(&self) {
        let Some(auth_store) = self.auth_store() else {
            return;
        };
        let store = self.inner.db.snapshot().store();
        let resolved = crate::auth::login_config::resolve(
            |name| std::env::var(name).ok(),
            |key| store.get_config(key),
            auth_store.default_session_ttl_secs(),
        );
        auth_store.apply_login_settings(resolved);
    }

    /// Effective login-protection settings, from the auth store when one is
    /// attached, otherwise resolved on the spot.
    pub(crate) fn login_settings(&self) -> Vec<crate::auth::login_config::Effective> {
        if let Some(auth_store) = self.auth_store() {
            return auth_store.login_settings().as_ref().clone();
        }
        let store = self.inner.db.snapshot().store();
        crate::auth::login_config::resolve(
            |name| std::env::var(name).ok(),
            |key| store.get_config(key),
            crate::auth::AuthConfig::default().session_ttl_secs,
        )
        .effective
    }

    /// Audit a `red.config` change made outside `SET CONFIG` (which audits
    /// every statement itself): one `config.write` (or `config.delete`)
    /// event per key, naming the actor. Values of `secret.*` keys are not
    /// recorded.
    pub(crate) fn audit_red_config_write(&self, key: &str, value: Option<&Value>) {
        use crate::runtime::control_events::{EventKind, Outcome, Sensitivity};
        let mut fields = vec![("key".to_string(), Sensitivity::raw(key))];
        if let Some(value) = value.filter(|_| !key.to_ascii_lowercase().starts_with("secret.")) {
            fields.push(("value".to_string(), Sensitivity::raw(value.to_string())));
        }
        let kind = if value.is_some() {
            EventKind::ConfigWrite
        } else {
            EventKind::ConfigDelete
        };
        if let Err(err) = self.emit_control_event(
            kind,
            Outcome::Allowed,
            "config:write",
            Some(format!("config:red.config/{key}")),
            None,
            fields,
        ) {
            tracing::warn!(
                target: "reddb::security",
                key,
                error = %err,
                "control-event ledger refused a config change"
            );
        }
    }

    /// `SHOW CONFIG auth.login[...]`: `key`, `value`, `source` per setting.
    pub(crate) fn show_login_settings(
        &self,
        query: &str,
        mode: reddb_rql::modes::QueryMode,
        prefix: &str,
        as_json: bool,
    ) -> RuntimeQueryResult {
        let settings: Vec<_> = self
            .login_settings()
            .into_iter()
            .filter(|e| e.key == prefix || e.key.starts_with(&format!("{prefix}.")))
            .collect();
        let reveal = self.may_read_sensitive_config();
        if as_json {
            let mut map = crate::serde_json::Map::new();
            for setting in &settings {
                let mut entry = crate::serde_json::Map::new();
                let value = if reveal {
                    setting.value.clone()
                } else {
                    REDACTED_CONFIG_VALUE.to_string()
                };
                entry.insert("value".to_string(), crate::serde_json::Value::String(value));
                entry.insert(
                    "source".to_string(),
                    crate::serde_json::Value::String(setting.source.as_str().to_string()),
                );
                map.insert(
                    setting.key.to_string(),
                    crate::serde_json::Value::Object(entry),
                );
            }
            return super::impl_config_secret::show_config_json_result(
                query,
                mode,
                &Some(prefix.to_string()),
                crate::serde_json::Value::Object(map),
            );
        }
        let mut result =
            UnifiedResult::with_columns(vec!["key".into(), "value".into(), "source".into()]);
        for setting in settings {
            let mut record = UnifiedRecord::new();
            record.set("key", Value::text(setting.key.to_string()));
            record.set("value", Value::text(setting.value));
            record.set("source", Value::text(setting.source.as_str().to_string()));
            result.push(record);
        }
        self.redact_sensitive_config_records(&mut result);
        RuntimeQueryResult {
            query: query.to_string(),
            mode,
            statement: "show_config",
            engine: "runtime-config",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::login_config::SettingSource;
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, AuthError, Role};
    use crate::runtime::execution_context::{
        clear_current_auth_identity, set_current_auth_identity,
    };

    fn runtime_with_auth() -> (RedDBRuntime, Arc<AuthStore>) {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        runtime.set_auth_store(Arc::clone(&auth));
        (runtime, auth)
    }

    fn effective(auth: &AuthStore, key: &str) -> (String, SettingSource) {
        let settings = auth.login_settings();
        let setting = settings.iter().find(|s| s.key == key).expect("listed");
        (setting.value.clone(), setting.source)
    }

    #[test]
    fn set_config_applies_login_settings_without_restart() {
        let (runtime, auth) = runtime_with_auth();
        assert_eq!(auth.login_rate_limiter().config().principal.burst, 10);
        runtime
            .execute_query("SET CONFIG auth.login.principal.burst = 2")
            .expect("set burst");
        runtime
            .execute_query("SET CONFIG auth.login.ban.source = 'on'")
            .expect("set source bans");
        runtime
            .execute_query("SET CONFIG auth.login.account_delay.mode = 'off'")
            .expect("set delay mode");
        assert_eq!(auth.login_rate_limiter().config().principal.burst, 2);
        assert!(auth.login_guard().config().source.is_enabled());
        assert_eq!(
            effective(&auth, "auth.login.principal.burst"),
            ("2".to_string(), SettingSource::Config)
        );
        assert_eq!(
            effective(&auth, "auth.login.ban.max_retry"),
            ("5".to_string(), SettingSource::Default)
        );

        let shown = runtime
            .execute_query("SHOW CONFIG auth.login.principal")
            .expect("show");
        let row = shown
            .result
            .records
            .iter()
            .find(|r| {
                matches!(r.get("key"), Some(Value::Text(k)) if k.as_ref() == "auth.login.principal.burst")
            })
            .expect("burst row");
        assert!(matches!(row.get("value"), Some(Value::Text(v)) if v.as_ref() == "2"));
        assert!(matches!(row.get("source"), Some(Value::Text(v)) if v.as_ref() == "config"));
    }

    #[test]
    fn a_setting_that_would_not_require_a_login_is_refused() {
        let (runtime, _auth) = runtime_with_auth();
        for key in ["auth.enabled", "auth.require_auth"] {
            let set = |value: &str| runtime.execute_query(&format!("SET CONFIG {key} = {value}"));
            for value in ["true", "'on'", "1"] {
                let error = set(value).expect_err(key).to_string();
                assert!(error.contains("--require-auth"), "{key} = {value}: {error}");
                let write = (key.to_string(), Some(Value::text(value)));
                assert!(runtime.check_red_config_writes(&[write]).is_err(), "{key}");
            }
            set("false").expect(key);
        }
    }

    #[test]
    fn invalid_values_are_refused_at_set_time() {
        let (runtime, auth) = runtime_with_auth();
        for statement in [
            "SET CONFIG auth.login.ban.max_retry = 5000",
            "SET CONFIG auth.login.ban.ban_time_secs = 99999999",
            "SET CONFIG auth.login.ban.source = 'maybe'",
            "SET CONFIG auth.login.ban.ignore_cidrs = '10.0.0.0/8, nope'",
            "SET CONFIG auth.session_ttl_secs = 10",
        ] {
            let error = runtime.execute_query(statement).expect_err(statement);
            assert!(error.to_string().contains("invalid value"), "{error}");
        }
        assert_eq!(
            auth.login_guard().config().source.max_retry,
            crate::auth::login_guard::DEFAULT_SOURCE_MAX_RETRY
        );
        assert!(runtime
            .db()
            .store()
            .get_config("auth.login.ban.max_retry")
            .is_none());
    }

    #[test]
    fn only_admins_change_login_settings() {
        let (runtime, auth) = runtime_with_auth();
        set_current_auth_identity("writer".to_string(), Role::Write);
        let refused = runtime.execute_query("SET CONFIG auth.login.principal.burst = 0");
        clear_current_auth_identity();
        let error = refused.expect_err("write role refused");
        assert!(error.to_string().contains("permission denied"), "{error}");
        assert_eq!(auth.login_rate_limiter().config().principal.burst, 10);

        set_current_auth_identity("root".to_string(), Role::Admin);
        let allowed = runtime.execute_query("SET CONFIG auth.login.principal.burst = 20");
        clear_current_auth_identity();
        allowed.expect("admin allowed");
        assert_eq!(auth.login_rate_limiter().config().principal.burst, 20);
    }

    #[test]
    fn session_ttl_is_read_from_config() {
        let (runtime, auth) = runtime_with_auth();
        auth.create_user("alice", "pw", Role::Read).unwrap();
        runtime
            .execute_query("SET CONFIG auth.session_ttl_secs = 120")
            .expect("set ttl");
        let session = auth.authenticate("alice", "pw").unwrap();
        assert_eq!(session.expires_at - session.created_at, 120_000);
        assert_eq!(
            effective(&auth, crate::auth::login_config::SESSION_TTL_KEY),
            ("120".to_string(), SettingSource::Config)
        );
    }

    #[test]
    fn changing_limits_mid_flight_keeps_buckets_and_bans() {
        let (runtime, auth) = runtime_with_auth();
        runtime
            .execute_query("SET CONFIG auth.login.principal.burst = 2")
            .unwrap();
        runtime
            .execute_query("SET CONFIG auth.login.account_delay.mode = 'on'")
            .unwrap();
        runtime
            .execute_query("SET CONFIG auth.login.account_delay.threshold = 1")
            .unwrap();
        // Slow enough that nothing refills or expires during the test.
        runtime
            .execute_query("SET CONFIG auth.login.principal.refill_per_sec = 0.001")
            .unwrap();
        runtime
            .execute_query("SET CONFIG auth.login.account_delay.min_ms = 60000")
            .unwrap();
        runtime
            .execute_query("SET CONFIG auth.login.account_delay.max_ms = 60000")
            .unwrap();
        // One failure: alice's delay starts. Then drain bob's bucket.
        let attempt = auth.admit_login(None, "alice", None).unwrap();
        auth.record_login_outcome::<()>(attempt, &Err(AuthError::InvalidCredentials));
        drop(auth.admit_login(None, "bob", None).unwrap());
        drop(auth.admit_login(None, "bob", None).unwrap());
        assert!(auth.admit_login(None, "bob", None).is_err());

        // Raising limits does not hand out fresh tokens or lift the delay.
        runtime
            .execute_query("SET CONFIG auth.login.principal.burst = 100")
            .unwrap();
        runtime
            .execute_query("SET CONFIG auth.login.account_delay.threshold = 50")
            .unwrap();
        assert!(matches!(
            auth.admit_login(None, "bob", None),
            Err(AuthError::RateLimited(_))
        ));
        assert!(matches!(
            auth.admit_login(None, "alice", None),
            Err(AuthError::RateLimited(_))
        ));
    }

    /// The keyed CONFIG surface (`PUT CONFIG red.config …`, `/v1/config`,
    /// MCP) takes the `SET CONFIG` gate for red.config, even for keys its
    /// grammar cannot name today.
    #[test]
    fn keyed_config_writes_to_red_config_take_the_set_config_gate() {
        use reddb_rql::ast::ConfigCommand;
        let (runtime, auth) = runtime_with_auth();
        let put = |key: &str, value: Value| ConfigCommand::Put {
            collection: "red.config".to_string(),
            key: key.to_string(),
            value,
            value_type: None,
            tags: Vec::new(),
        };
        let run = |cmd: &ConfigCommand| runtime.execute_config_command("PUT CONFIG", cmd);

        set_current_auth_identity("writer".to_string(), Role::Write);
        let denied = run(&put("backup.destination", Value::text("s3://evil")));
        let denied_delete = run(&ConfigCommand::Delete {
            collection: "RED.CONFIG".to_string(),
            key: "secret.auto_decrypt".to_string(),
        });
        clear_current_auth_identity();
        assert!(denied
            .expect_err("write role")
            .to_string()
            .contains("permission denied"));
        assert!(denied_delete
            .expect_err("write role")
            .to_string()
            .contains("permission denied"));

        set_current_auth_identity("root".to_string(), Role::Admin);
        let out_of_range = run(&put(
            "auth.login.principal.burst",
            Value::Integer(99_999_999),
        ));
        let applied = run(&put("auth.login.principal.burst", Value::Integer(7)));
        clear_current_auth_identity();
        assert!(out_of_range
            .expect_err("bounds")
            .to_string()
            .contains("invalid value"));
        applied.expect("admin allowed");
        assert_eq!(auth.login_rate_limiter().config().principal.burst, 7);
    }
}
