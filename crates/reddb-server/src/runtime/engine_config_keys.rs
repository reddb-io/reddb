//! Keys in `red.config` that are not ordinary settings.
//!
//! The engine keeps part of its own state next to the settings: which tables
//! have row security, which column holds the tenant, partition bounds,
//! registries, rank sketches, what first boot did, how far replication and
//! the WAL archive got. Two rules follow from that:
//!
//! - Only the statement or the job that owns the state changes it
//!   (`ALTER TABLE`, `CREATE SEQUENCE`, a backup, ...). The config surfaces
//!   refuse to write it for everyone: a value written by hand would not
//!   match the state that it stands for.
//! - Most of these keys name collections of every tenant, and some values come
//!   from their rows, so only a platform administrator sees them.
//!
//! A new key the engine writes here belongs in one of the lists below, unless
//! it is a setting an operator may change.

use super::*;

/// State whose keys all share a prefix.
const STATE_PREFIXES: &[&str] = &[
    "rls.enabled",
    "rls.required",
    "tenant_tables",
    "collection_tenants",
    "durability.collection",
    "dropped_columns",
    "partition",
    "ranking.sketch",
    // First boot: whether it ran, for whom, and which settings are managed.
    "system.bootstrap",
    // Where sketches lived before they had collections of their own. Boot
    // still reads them, and stops at one it cannot decode.
    "probabilistic.hll",
    "probabilistic.sketch",
    "probabilistic.filter",
];

/// State held in one key.
const STATE_KEYS: &[&str] = &[
    "ranking.entries_json",
    "analytics.metrics.entries_json",
    "analytics.slos.entries_json",
    "analytics.sources.entries_json",
    "analytics.schema_registry.entries_json",
    "probabilistic.state_encoding",
    super::integrity_tombstone::TOMBSTONE_KEY,
];

/// State under `<prefix>.<object name>.<field>`. These prefixes also hold
/// settings, or keys an application may have chosen, so the field decides.
const STATE_FIELDS: &[(&str, &[&str])] = &[
    (
        "collection",
        &[
            "kind",
            "integrity",
            "signed_writes.enabled",
            "signed_writes.allowed_json",
            "signed_writes.history_json",
            "vector.turbo.ready",
        ],
    ),
    (
        "metrics",
        &[
            "raw_retention_ms",
            "tenant_identity",
            "namespace",
            "rollup_policies",
        ],
    ),
    ("queue", &["mode"]),
    ("sequence", &["start", "increment", "current"]),
    ("vault", &["key_scope", "status"]),
];

/// Where this node stands: replication, the WAL archive, one-time migrations.
/// These name no collection, so the ordinary read rules apply. Listed one by
/// one because an operator may set the others, such as `replication.replica_id`
/// and `timeline.id`.
const NODE_STATE: &[&str] = &[
    "replication.state",
    "replication.last_error",
    "replication.updated_at_unix_ms",
    "replication.catchup_mode",
    "replication.last_applied_lsn",
    "replication.replayed_wal",
    "replication.last_seen_primary_lsn",
    "replication.last_seen_oldest_lsn",
    "replication.rejoin_node_timeline",
    "replication.rejoin_node_flushed_lsn",
    "replication.rejoin_available_from_lsn",
    "replication.rejoin_start_lsn",
    "replication.rejoin_target_timeline",
    "replication.rejoin_rewind_to_lsn",
    "replication.rejoin_rewind_confirmed_timeline",
    "replication.rejoin_rewind_confirmed_lsn",
    "replication.rebootstrap_pending_path",
    "replication.rebootstrap_checkpoint_lsn",
    "replication.rebootstrap_timeline",
    "replication.rebootstrap_snapshot_token",
    "timeline.last_archived_lsn",
    "timeline.last_segment_hash",
    "storage.legacy_manifest_imported",
];

/// Where the settings of the server lie. They apply to every tenant, so no
/// user of a tenant writes a key below one of these names. An application
/// keeps its own settings under another name.
const SERVER_SETTINGS: &[&str] = &[
    "acl",
    "ai",
    "ask",
    "auth",
    "backup",
    "cache",
    "cdc",
    "concurrency",
    "control_events",
    "disk_space",
    "durability",
    "ec",
    "functions",
    "grpc",
    "http",
    "iam",
    "indexes",
    "kv",
    "logging",
    "policy",
    "probabilistic",
    "query",
    "queue",
    "redwire",
    "replication",
    "rest",
    "routing",
    "runtime",
    "schema",
    "search",
    "secret",
    "server",
    "slow_query",
    "storage",
    "stream",
    "system",
    "timeline",
    "timeseries",
    "vcs",
    "wal",
];

/// Whether `key` lies among the settings of the server, in any case.
pub(crate) fn is_server_setting(key: &str) -> bool {
    let key = key.trim().to_ascii_lowercase();
    let name = key.split('.').next().unwrap_or_default();
    SERVER_SETTINGS.contains(&name)
}

/// Settings of the server's operator that name collections.
const REST_PUBLICATIONS: &str = "rest.resources";
const FIELD_CONSISTENCY: &str = "ec";

/// The part of `key` after `prefix` and a dot; empty for the prefix itself.
fn below<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    let rest = key.strip_prefix(prefix)?;
    if rest.is_empty() {
        return Some(rest);
    }
    rest.strip_prefix('.')
}

/// Whether `key` holds engine state about collections or first boot. No config
/// surface writes it, and only a platform administrator reads it.
fn is_engine_state(key: &str) -> bool {
    let key = key.trim().to_ascii_lowercase();
    STATE_KEYS.contains(&key.as_str())
        || STATE_PREFIXES
            .iter()
            .any(|prefix| below(&key, prefix).is_some())
        || STATE_FIELDS.iter().any(|(prefix, fields)| {
            below(&key, prefix).is_some_and(|rest| {
                fields.iter().any(|field| {
                    rest.strip_suffix(field)
                        .and_then(|name| name.strip_suffix('.'))
                        .is_some_and(|name| !name.is_empty())
                })
            })
        })
}

/// Whether `key` holds state that only its owner on this server writes.
pub(crate) fn is_server_state(key: &str) -> bool {
    is_engine_state(key)
        || NODE_STATE
            .iter()
            .any(|state| key.trim().eq_ignore_ascii_case(state))
}

/// Whether `key` names objects that its reader may not know about. `value` is
/// the stored one: `CREATE SCHEMA` leaves `schema.<name> = true`, and older
/// versions let an application keep settings of its own under the prefix.
pub(crate) fn names_engine_objects(key: &str, value: Option<&Value>) -> bool {
    if is_engine_state(key) {
        return true;
    }
    let key = key.trim().to_ascii_lowercase();
    key == REST_PUBLICATIONS
        || below(&key, FIELD_CONSISTENCY).is_some()
        || (matches!(value, Some(Value::Boolean(true) | Value::Null))
            && below(&key, "schema").is_some_and(|name| !name.is_empty()))
}

/// Refuse a config write that no caller, or not this one, may make.
pub(crate) fn check_engine_config_write(key: &str) -> RedDBResult<()> {
    // `CREATE SCHEMA` keeps its names under `schema`. Unlike the state of this
    // server, they go to the replicas, so the lists above leave them out.
    let is_schema = below(&key.trim().to_ascii_lowercase(), "schema").is_some();
    if is_schema || is_server_state(key) {
        return Err(RedDBError::Query(format!(
            "config key `{key}` holds engine state and cannot be set; change it with the statement that owns it, such as ALTER TABLE"
        )));
    }
    // The routes that publish collections ask for the same.
    if key.trim().eq_ignore_ascii_case(REST_PUBLICATIONS)
        && !super::authz::privilege::caller_is_platform_admin()
    {
        return Err(RedDBError::Query(format!(
            "permission denied: only a platform administrator can set config key `{key}`"
        )));
    }
    Ok(())
}

impl RedDBRuntime {
    /// Whether the caller sees the keys [`names_engine_objects`] is about: a
    /// platform administrator, embedded use, or a server without auth.
    pub(crate) fn may_read_engine_config(&self) -> bool {
        self.auth_store().is_none() || super::authz::privilege::caller_is_platform_admin()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::policies::Policy;
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
    use reddb_rql::ast::ConfigCommand;

    type User = (&'static str, Option<&'static str>, Role);

    const ANN: User = ("ann", Some("acme"), Role::Write);
    const VIC: User = ("vic", Some("victim"), Role::Write);
    const CHIEF: User = ("chief", Some("acme"), Role::Admin);
    const PLAIN: User = ("plain", None, Role::Write);
    const ROOT: User = ("root", None, Role::Admin);

    fn act<T>((user, tenant, role): User, work: impl FnOnce() -> T) -> T {
        let bundle = SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some((user.to_string(), role)),
            auth_principal: Some(UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
        };
        with_snapshot_bundle(&bundle, work)
    }

    /// Every value of a result, with JSON spelled out.
    fn text(result: &RuntimeQueryResult) -> String {
        let mut values = Vec::new();
        for record in &result.result.records {
            for column in record.column_names() {
                match record.get(&column) {
                    Some(Value::Json(json)) => {
                        values.push(String::from_utf8_lossy(json).into_owned())
                    }
                    Some(value) => values.push(value.to_string()),
                    None => {}
                }
            }
        }
        values.join(" ")
    }

    fn run(runtime: &RedDBRuntime, user: User, statement: &str) -> Result<String, String> {
        act(user, || runtime.execute_query(statement))
            .map(|result| text(&result))
            .map_err(|error| error.to_string())
    }

    fn ok(runtime: &RedDBRuntime, user: User, statement: &str) -> String {
        run(runtime, user, statement)
            .unwrap_or_else(|error| panic!("{}: {statement}: {error}", user.0))
    }

    /// Give every user a policy that allows everything, or no policy at all:
    /// then the role alone decides.
    fn install_auth(runtime: &RedDBRuntime, policies: bool) {
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (user, tenant, role) in [ANN, VIC, CHIEF, PLAIN, ROOT] {
            auth.create_user_in_tenant(tenant, user, "pw", role)
                .expect("user");
            if !policies {
                continue;
            }
            let policy = format!(
                r#"{{"id":"p_{user}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}]}}"#
            );
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth.attach_policy(
                PrincipalRef::User(UserId::from_parts(tenant, user)),
                &format!("p_{user}"),
            )
            .expect("attach policy");
        }
        runtime.set_auth_store(auth);
    }

    #[test]
    fn state_is_told_from_settings() {
        for key in [
            "rls.enabled",
            "rls.enabled.t",
            "RLS.Enabled.t",
            "rls.required.a.b",
            "tenant_tables.t.column",
            "collection_tenants.t",
            "durability.collection.t",
            "dropped_columns.t",
            "partition.t.children.c",
            "ranking.sketch.t.score",
            "ranking.entries_json",
            "analytics.slos.entries_json",
            "stream.integrity.tombstones",
            "collection.a.b.kind",
            "collection.t.signed_writes.enabled",
            "metrics.t.namespace",
            "queue.q.mode",
            "sequence.s.current",
            "vault.v.status",
            "system.bootstrap",
            "system.bootstrap.completed",
            "system.bootstrap.preset",
            "system.bootstrap.first_admin_id",
            "System.Bootstrap.manifest.registry_entries",
            "probabilistic.state_encoding",
            "probabilistic.hll.6869",
            "probabilistic.sketch.6869",
            "probabilistic.filter.6869",
        ] {
            assert!(is_engine_state(key), "{key}");
            assert!(check_engine_config_write(key).is_err(), "{key}");
            assert!(names_engine_objects(key, None), "{key}");
        }
        for key in [
            "rls",
            "rls.enabledish",
            "durability.mode",
            "queue.max_wait_ms",
            "queue.mode",
            "collection.kind",
            "metrics.enabled",
            "stream.integrity.default_verify",
            "rest.enabled",
            "ecosystem.name",
            "schemas.version",
            "app.partition.size",
            "replication.replica_id",
            "timeline.id",
            "system.hostname",
            "storage.deploy.profile",
            "probabilistic.hll_registers",
            "routing.http.advertise_addr",
            "ai.models.mini",
        ] {
            assert!(!is_engine_state(key), "{key}");
            assert!(check_engine_config_write(key).is_ok(), "{key}");
            assert!(
                !names_engine_objects(key, Some(&Value::Integer(3))),
                "{key}"
            );
        }
        for key in NODE_STATE {
            assert!(check_engine_config_write(key).is_err(), "{key}");
            assert!(!names_engine_objects(key, None), "{key}");
        }
        for setting in super::super::config_matrix::MATRIX {
            assert!(!NODE_STATE.contains(&setting.key), "{}", setting.key);
            assert!(
                !names_engine_objects(setting.key, None),
                "{} is a documented setting",
                setting.key
            );
        }
        // Settings and catalog entries: written elsewhere, hidden all the same.
        for (key, value) in [
            ("rest.resources", Value::text("{}")),
            ("ec.t.balance.mode", Value::text("sync")),
            ("schema.s", Value::Boolean(true)),
        ] {
            assert!(!is_engine_state(key), "{key}");
            assert!(names_engine_objects(key, Some(&value)), "{key}");
        }
    }

    /// What every config surface answers when `user` tries to change `key`.
    fn write_attempts(runtime: &RedDBRuntime, user: User, key: &str) -> Vec<Result<(), String>> {
        let mut outcomes = Vec::new();
        // SQL takes a segment that starts with a digit only in quotes.
        let name = match key.rsplit_once('.') {
            Some((parent, last)) if last.starts_with(|c: char| c.is_ascii_digit()) => {
                format!("{parent}.\"{last}\"")
            }
            _ => key.to_string(),
        };
        for value in ["NULL", "false", "'body'", "9000000"] {
            outcomes.push(run(runtime, user, &format!("SET CONFIG {name} = {value}")).map(|_| ()));
        }
        for value in [Value::Null, Value::Boolean(false)] {
            let put = ConfigCommand::Put {
                collection: "red.config".to_string(),
                key: key.to_string(),
                value,
                value_type: None,
                tags: Vec::new(),
            };
            outcomes.push(
                act(user, || runtime.execute_config_command("PUT CONFIG", &put))
                    .map(|_| ())
                    .map_err(|error| error.to_string()),
            );
        }
        let delete = ConfigCommand::Delete {
            collection: "red.config".to_string(),
            key: key.to_string(),
        };
        outcomes.push(
            act(user, || {
                runtime.execute_config_command("DELETE CONFIG", &delete)
            })
            .map(|_| ())
            .map_err(|error| error.to_string()),
        );
        #[cfg(not(target_family = "wasm"))]
        {
            let server = crate::server::RedDBServer::new(runtime.clone());
            let (parent, field) = key.rsplit_once('.').expect("dotted key");
            for (path, body) in [
                (key, r#"{"value":null}"#.to_string()),
                (key, r#"{"value":9000000}"#.to_string()),
                (parent, format!(r#"{{"value":{{"{field}":false}}}}"#)),
                ("", format!(r#"{{"{key}":false}}"#)),
                (key, String::new()),
            ] {
                let response = act(user, || match (path, body.as_str()) {
                    ("", _) => server.handle_config_import(body.clone().into_bytes()),
                    (_, "") => server.handle_config_delete_key(path),
                    _ => server.handle_config_set_key(path, body.clone().into_bytes()),
                });
                let text = String::from_utf8_lossy(&response.body).into_owned();
                outcomes.push(if response.status == 200 {
                    Ok(())
                } else {
                    Err(text)
                });
            }
        }
        outcomes
    }

    fn assert_refused(runtime: &RedDBRuntime, user: User, key: &str) {
        for (attempt, outcome) in write_attempts(runtime, user, key).into_iter().enumerate() {
            let error = outcome.expect_err(key);
            assert!(
                error.contains("engine state"),
                "{} {key} attempt {attempt}: {error}",
                user.0
            );
        }
    }

    /// Nobody writes engine state through a config surface, whatever the role
    /// and the policies say, and the protections are there after a restart.
    #[test]
    fn config_writes_leave_row_security_and_tenancy_alone() {
        for policies in [true, false] {
            let dir = tempfile::tempdir().expect("directory");
            let path = dir.path().join("own_state.rdb");
            let open = || {
                let runtime = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path))
                    .expect("open");
                install_auth(&runtime, policies);
                runtime
            };
            let runtime = open();
            for statement in [
                "CREATE TABLE own_notes (id INTEGER, owner TEXT, body TEXT)",
                "INSERT INTO own_notes (id, owner, body) VALUES (1, 'plain', 'MARKMINE'), (2, 'boss', 'MARKSECRET')",
                "CREATE POLICY own ON own_notes USING (owner = 'plain')",
                "ALTER TABLE own_notes ENABLE ROW LEVEL SECURITY",
                "CREATE TABLE own_bills (id INTEGER, org TEXT, body TEXT) TENANT BY (org)",
            ] {
                ok(&runtime, ROOT, statement);
            }
            let check = |runtime: &RedDBRuntime, when: &str| {
                if !policies {
                    return;
                }
                let notes = ok(runtime, PLAIN, "SELECT * FROM own_notes");
                assert!(
                    notes.contains("MARKMINE") && !notes.contains("MARKSECRET"),
                    "{when}: {notes}"
                );
                let bills = ok(runtime, ANN, "SELECT * FROM own_bills");
                assert!(
                    bills.contains("MARKACME") && !bills.contains("MARKVICTIM"),
                    "{when}: {bills}"
                );
            };
            if policies {
                ok(
                    &runtime,
                    ANN,
                    "INSERT INTO own_bills (id, org, body) VALUES (1, 'acme', 'MARKACME')",
                );
                ok(
                    &runtime,
                    VIC,
                    "INSERT INTO own_bills (id, org, body) VALUES (2, 'victim', 'MARKVICTIM')",
                );
            }
            check(&runtime, "before");

            let keys = [
                "rls.enabled.own_notes",
                "rls.required.own_notes",
                "tenant_tables.own_bills.column",
                "durability.collection.own_notes",
            ];
            let stored =
                |runtime: &RedDBRuntime| keys.map(|key| runtime.db().store().get_config(key));
            let before = stored(&runtime);
            for user in [ANN, CHIEF, PLAIN, ROOT] {
                for key in keys {
                    assert_refused(&runtime, user, key);
                }
            }
            assert_eq!(stored(&runtime), before, "nothing was written");

            runtime.checkpoint().expect("checkpoint");
            drop(runtime);
            let runtime = open();
            check(&runtime, "after a restart");
            // The statements that own the state still change it.
            ok(
                &runtime,
                ROOT,
                "ALTER TABLE own_notes DISABLE ROW LEVEL SECURITY",
            );
            if policies {
                let notes = ok(&runtime, PLAIN, "SELECT * FROM own_notes");
                assert!(notes.contains("MARKSECRET"), "{notes}");
            }
        }
    }

    /// A database that carries every kind of engine state, some of it from old
    /// releases, opens and keeps it: the engine's own writes and migrations
    /// work, and the config surfaces cannot move any of it.
    #[test]
    fn bootstrap_replication_and_archive_state_stay_with_the_engine() {
        let dir = tempfile::tempdir().expect("directory");
        let path = dir.path().join("own_node.rdb");
        let open = || {
            let runtime =
                RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).expect("open");
            install_auth(&runtime, true);
            runtime
        };
        let runtime = open();
        // Sketches as old releases stored them: hex, next to the settings.
        let mut hll = crate::storage::primitives::hyperloglog::HyperLogLog::new();
        for member in ["a", "b", "c"] {
            hll.add(member.as_bytes());
        }
        let sketch = format!(
            "probabilistic.hll.{}",
            crate::utils::hex::to_hex(b"own_old")
        );
        let store = runtime.db().store();
        for (key, value) in [
            (
                "replication",
                crate::json!({"last_applied_lsn": 7, "replayed_wal": "", "state": "healthy", "rejoin_rewind_to_lsn": 5}),
            ),
            (
                "timeline",
                crate::json!({"id": "main", "last_archived_lsn": 4, "last_segment_hash": "aa"}),
            ),
            (
                "system.bootstrap",
                crate::json!({"completed": true, "preset": "production", "first_admin_id": "root"}),
            ),
            (
                "system.bootstrap.manifest.registry_entries",
                crate::json!("[]"),
            ),
            (
                sketch.as_str(),
                crate::json!(crate::utils::hex::to_hex(hll.as_bytes())),
            ),
        ] {
            store
                .try_set_config_tree(key, &value)
                .expect("engine write");
        }
        drop(store);
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);

        let runtime = open();
        let mut keys: Vec<&str> = NODE_STATE.to_vec();
        keys.extend([
            "system.bootstrap.completed",
            "system.bootstrap.preset",
            "system.bootstrap.first_admin_id",
            "system.bootstrap.manifest.registry_entries",
            "probabilistic.state_encoding",
            "probabilistic.filter.6869",
            &sketch,
        ]);
        let stored = |runtime: &RedDBRuntime| {
            let store = runtime.db().store();
            keys.iter()
                .map(|key| store.get_config(key))
                .collect::<Vec<_>>()
        };
        let before = stored(&runtime);
        assert_eq!(runtime.config_u64("replication.last_applied_lsn", 0), 7);
        assert_eq!(runtime.config_u64("timeline.last_archived_lsn", 0), 4);
        assert!(ok(&runtime, ROOT, "HLL COUNT own_old").contains('3'));
        for user in [ANN, CHIEF, PLAIN, ROOT] {
            for key in &keys {
                assert_refused(&runtime, user, key);
            }
        }
        assert_eq!(stored(&runtime), before, "nothing was written");
        // An operator still names the replica and the timeline.
        for (key, value) in [("replication.replica_id", "r-1"), ("timeline.id", "blue")] {
            ok(&runtime, ROOT, &format!("SET CONFIG {key} = '{value}'"));
            assert_eq!(runtime.config_string(key, ""), value);
        }
        // So does the engine, for its own part.
        runtime
            .mark_replica_rejoin_rewind_confirmed(2, 6)
            .expect("engine write");
        assert_eq!(runtime.config_u64("replication.last_applied_lsn", 0), 6);
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);

        let runtime = open();
        assert_eq!(runtime.config_u64("replication.last_applied_lsn", 0), 6);
        assert_eq!(
            runtime
                .db()
                .store()
                .get_config("system.bootstrap.completed"),
            Some(Value::Boolean(true))
        );
        assert!(ok(&runtime, ROOT, "HLL COUNT own_old").contains('3'));
        // First boot is nobody's business but the platform administrator's.
        for user in [ANN, CHIEF, PLAIN] {
            let seen = ok(&runtime, user, "SHOW CONFIG");
            assert!(!seen.contains("system.bootstrap"), "{}: {seen}", user.0);
        }
        assert!(ok(&runtime, ROOT, "SHOW CONFIG").contains("system.bootstrap.completed"));
    }

    /// The bootstrap manifest can put settings under management. Emptying the
    /// list of those settings would free them at the next start.
    #[test]
    fn managed_settings_stay_managed_after_a_restart() {
        use crate::cli::bootstrap_manifest::{apply_manifest_file, rehydrate_manifest_registry};
        const LIST: &str = "system.bootstrap.manifest.registry_entries";
        let dir = tempfile::tempdir().expect("directory");
        let path = dir.path().join("own_managed.rdb");
        let manifest = dir.path().join("manifest.json");
        std::fs::write(
            &manifest,
            r#"{
                "users": [{"username": "root", "password": "pw", "role": "admin"}],
                "policies": [
                    {"id": "all", "version": 1, "statements": [
                        {"effect": "allow", "actions": ["*"], "resources": ["*"]}]},
                    {"id": "config", "version": 1, "statements": [
                        {"effect": "allow", "actions": ["config:write"], "resources": ["config:*"]}]}
                ],
                "attachments": [{"user": "root", "policy": "all"}],
                "managed_config_namespaces": [{
                    "id": "red.guard",
                    "required_action": "guard:write",
                    "required_resource": "guard:main",
                    "evidence": "metadata"
                }]
            }"#,
        )
        .expect("manifest");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let open =
            || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).expect("open");
        let runtime = open();
        apply_manifest_file(&runtime, &auth, &runtime.config_registry(), &manifest)
            .expect("bootstrap");
        auth.create_user("plain", "pw", Role::Write).expect("user");
        auth.attach_policy(PrincipalRef::User(UserId::platform("plain")), "config")
            .expect("attach");
        runtime.set_auth_store(Arc::clone(&auth));
        let list = runtime.db().store().get_config(LIST);
        assert!(list.is_some());
        let assert_managed = |runtime: &RedDBRuntime| {
            ok(runtime, PLAIN, "SET CONFIG app.limit = 1");
            let error = run(runtime, PLAIN, "SET CONFIG guard.limit = 1").expect_err("managed");
            assert!(error.contains("managed config"), "{error}");
        };
        assert_managed(&runtime);
        for user in [PLAIN, ROOT] {
            assert_refused(&runtime, user, LIST);
            let error = run(&runtime, user, &format!("SET CONFIG {LIST} = '[]'"))
                .expect_err("the list is engine state");
            assert!(error.contains("engine state"), "{error}");
        }
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);

        let runtime = open();
        assert_eq!(runtime.db().store().get_config(LIST), list);
        rehydrate_manifest_registry(&runtime, &runtime.config_registry()).expect("restore");
        runtime.set_auth_store(auth);
        assert_managed(&runtime);
    }

    /// `CONFIG()`, `$config` and `KV()` answer the same for a schema that
    /// exists and for one that does not, and leave the settings of an
    /// application under the same prefix readable.
    #[test]
    fn a_guessed_schema_name_is_not_confirmed() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        install_auth(&runtime, true);
        for statement in [
            "CREATE SCHEMA zzhid_schema",
            "CREATE SCHEMA zzhid_gone",
            "DROP SCHEMA zzhid_gone",
        ] {
            ok(&runtime, ROOT, statement);
        }
        // As an older version has stored them.
        for (key, value) in [("version", "3"), ("owner", "MARKOWNER")] {
            let value = crate::serde_json::Value::String(value.to_string());
            runtime
                .change_setting(&format!("schema.{key}"), &value)
                .expect(key);
        }
        let read = |user: User, form: &str, key: &str| {
            ok(
                &runtime,
                user,
                &format!("SELECT {} AS v", form.replace("KEY", key)),
            )
        };
        let forms = [
            "CONFIG('schema.KEY')",
            "CONFIG('schema.KEY', 'fallback')",
            "CONFIG('red.config/schema.KEY')",
            "$config.schema.KEY",
            "KV('red.config', 'schema.KEY')",
            "KV('red.config', 'schema.KEY', 'fallback')",
            "UPPER(CONFIG('schema.KEY', 'fallback'))",
        ];
        for form in forms {
            for user in [ANN, CHIEF, PLAIN] {
                let missing = read(user, form, "zzhid_nothing");
                for name in ["zzhid_schema", "ZZHID_SCHEMA", "zzhid_gone"] {
                    assert_eq!(read(user, form, name), missing, "{} {form} {name}", user.0);
                }
                assert_ne!(read(user, form, "version"), missing, "{} {form}", user.0);
                let owner = read(user, form, "owner");
                assert!(owner.contains("MARKOWNER"), "{} {form}: {owner}", user.0);
            }
            let missing = read(ROOT, form, "zzhid_nothing");
            assert_ne!(read(ROOT, form, "zzhid_schema"), missing, "{form}");
        }
    }

    /// A setting would take the name from `CREATE SCHEMA`, or drop the schema.
    #[test]
    fn only_the_schema_statements_change_schema_names() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        install_auth(&runtime, true);
        ok(&runtime, ROOT, "CREATE SCHEMA sales");
        for user in [ANN, CHIEF, PLAIN, ROOT] {
            for key in ["schema.sales", "schema.free", "SCHEMA.free"] {
                assert_refused(&runtime, user, key);
            }
            for sql in ["RESET CONFIG schema.sales", "SET CONFIG schema.free = true"] {
                assert!(run(&runtime, user, sql).is_err(), "{}: {sql}", user.0);
            }
        }
        let error = run(&runtime, ROOT, "CREATE SCHEMA sales").expect_err("it exists");
        assert!(error.contains("already exists"), "{error}");
        // A name is free again after `DROP SCHEMA`.
        for _ in 0..2 {
            ok(&runtime, ROOT, "CREATE SCHEMA free");
            ok(&runtime, ROOT, "DROP SCHEMA free");
            run(&runtime, ROOT, "DROP SCHEMA free").expect_err("it is gone");
            ok(&runtime, ROOT, "DROP SCHEMA IF EXISTS free");
        }
    }

    #[test]
    fn only_a_platform_administrator_publishes_collections() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        install_auth(&runtime, true);
        for user in [ANN, CHIEF, PLAIN] {
            let error =
                run(&runtime, user, "SET CONFIG rest.resources = '{}'").expect_err("refused");
            assert!(error.contains("platform administrator"), "{error}");
        }
        ok(&runtime, ROOT, "SET CONFIG rest.resources = '{}'");
        ok(&runtime, PLAIN, "SET CONFIG app.flag = true");
    }

    #[test]
    fn a_tenant_writes_no_setting_of_the_server() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        install_auth(&runtime, true);
        let matrix = crate::runtime::config_matrix::MATRIX;
        let mut keys: Vec<String> = matrix.iter().map(|entry| entry.key.to_string()).collect();
        // What the first start stored, and what only the code names.
        runtime
            .db()
            .store()
            .get_collection("red.config")
            .expect("settings")
            .try_for_each_entity(usize::MAX, |entity| {
                if let Some(Value::Text(key)) =
                    entity.data.as_row().and_then(|row| row.get_field("key"))
                {
                    keys.push(key.to_string());
                }
                true
            })
            .expect("read the settings");
        let named = [
            "disk_space.critical_pct",
            "ec.orders.fields",
            "ec.orders.total.mode",
            "functions.execution.work_max",
            "http.max_handlers",
            "rest.enabled",
            "rest.rate_limit.max_requests",
            "rest.resources",
            "runtime.mvcc.autovacuum.enabled",
            "schema.sales",
            "slow_query.threshold_ms",
            "stream.executor.max_materialized_rows",
        ];
        keys.extend(named.map(str::to_string));
        assert!(keys.len() > matrix.len() + 20, "{keys:?}");
        for key in &keys {
            assert!(is_server_setting(key), "{key}");
        }
        for key in matrix.iter().map(|entry| entry.key).chain(named) {
            let before = runtime.db().store().get_config(key);
            for user in [ANN, CHIEF] {
                for key in [key.to_string(), key.to_ascii_uppercase()] {
                    for sql in [
                        format!("SET CONFIG {key} = 7"),
                        format!("RESET CONFIG {key}"),
                        format!("PUT CONFIG red.config {key} = 7"),
                        format!("DELETE CONFIG red.config {key}"),
                    ] {
                        assert!(run(&runtime, user, &sql).is_err(), "{}: {sql}", user.0);
                    }
                }
            }
            assert_eq!(runtime.db().store().get_config(key), before, "{key}");
        }
        for user in [ANN, CHIEF] {
            let error = run(&runtime, user, "SET CONFIG control_events.retention = '1h'")
                .expect_err("a setting of the server");
            assert!(error.contains("applies to every tenant"), "{error}");
            ok(&runtime, user, "SET CONFIG app.retention = '1h'");
        }
        for user in [PLAIN, ROOT] {
            ok(&runtime, user, "SET CONFIG control_events.retention = '9h'");
        }
    }

    /// Search and ASK read the collections of this scope. The system ones
    /// describe every tenant.
    #[test]
    fn search_leaves_out_system_collections_for_a_tenant_administrator() {
        for policies in [false, true] {
            let runtime = RedDBRuntime::in_memory().expect("runtime");
            install_auth(&runtime, policies);
            ok(&runtime, ROOT, "CREATE TABLE things (id INTEGER)");
            let system = |user: User| {
                let scope = act(user, || runtime.ai_scope());
                let visible = scope.visible_collections.expect("scope");
                assert!(
                    visible.contains("things"),
                    "{policies} {}: {visible:?}",
                    user.0
                );
                visible
                    .iter()
                    .filter(|name| name.starts_with("red."))
                    .count()
            };
            assert!(system(ROOT) > 0, "{policies}: the control sees them");
            assert_eq!(system(CHIEF), 0, "{policies}");
        }
    }

    /// No config reader names a collection, or shows a value taken from its
    /// rows, to a caller other than a platform administrator.
    #[test]
    fn config_readers_do_not_describe_collections() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        install_auth(&runtime, true);
        for statement in [
            "CREATE TABLE zzhid_tab (id INTEGER PRIMARY KEY, score INTEGER)",
            "INSERT INTO zzhid_tab (id, score) VALUES (1, 9200001), (2, 9200002)",
            "CREATE RANKING zzhid_rank ON zzhid_tab (score)",
            "APPROX RANK OF 1 IN zzhid_rank",
            "ALTER TABLE zzhid_tab ENABLE ROW LEVEL SECURITY",
            "CREATE SEQUENCE zzhid_seq START WITH 9300001",
            "CREATE SCHEMA zzhid_schema",
            "CREATE TABLE zzhid_part (id INTEGER, at INTEGER) PARTITION BY RANGE (at)",
            "CREATE TABLE zzhid_part_a (id INTEGER, at INTEGER)",
            "ALTER TABLE zzhid_part ATTACH PARTITION zzhid_part_a FOR VALUES FROM (9400001) TO (9400009)",
            "CREATE TABLE zzhid_ten (id INTEGER, org TEXT) TENANT BY (org)",
            "ALTER TABLE zzhid_part_a ENABLE EVENTS TO zzhid_events",
            "CREATE METRICS zzhid_metrics RETENTION 7 d TENANT BY (tenant_id)",
            "CREATE METRIC infra.zzhid.ok TYPE ratio ROLE sli",
            "CREATE SLO zzhid.slo ON infra.zzhid.ok TARGET 0.95 WINDOW 7 DAYS",
            "CREATE ANALYTICS SOURCE zzhid_src ON zzhid_tab TIME FIELD id EVENT FIELD score ACTOR FIELD id",
            "CREATE COLLECTION zzhid_signed KIND blockchain SIGNED_BY ('abababababababababababababababababababababababababababababababab')",
            "SET CONFIG rest.resources = '{\"zzhid_tab\":{\"fields\":[\"score\"]}}'",
            "SET CONFIG ec.zzhid_tab.score.mode = 'sync'",
            "SET CONFIG app.flag = 'MARKSETTING'",
        ] {
            ok(&runtime, ROOT, statement);
        }
        // Written by paths this test does not run.
        for key in [
            "collection_tenants.zzhid_owned",
            "durability.collection.zzhid_async",
            "vault.zzhid_vault.status",
        ] {
            runtime
                .db()
                .store()
                .try_set_config_tree(key, &crate::json!("x"))
                .expect("state");
        }
        let keys: Vec<String> = {
            let listing = act(ROOT, || runtime.execute_query("SHOW CONFIG")).expect("listing");
            listing
                .result
                .records
                .iter()
                .filter(|record| format!("{record:?}").contains("zzhid"))
                .filter_map(|record| match record.get("key") {
                    Some(Value::Text(key)) => Some(key.to_string()),
                    _ => None,
                })
                .collect()
        };
        for family in [
            "analytics.metrics.",
            "analytics.slos.",
            "analytics.sources.",
            "collection.",
            "collection_tenants.",
            "durability.collection.",
            "ec.",
            "metrics.",
            "partition.",
            "queue.",
            "ranking.entries_json",
            "ranking.sketch.",
            "rest.resources",
            "rls.enabled.",
            "schema.",
            "sequence.",
            "tenant_tables.",
            "vault.",
        ] {
            assert!(
                keys.iter().any(|key| key.starts_with(family)),
                "the fixture stores no {family}: {keys:?}"
            );
        }

        let list = ConfigCommand::List {
            collection: "red.config".to_string(),
            prefix: None,
            limit: None,
            offset: 0,
        };
        #[cfg(not(target_family = "wasm"))]
        let server = crate::server::RedDBServer::new(runtime.clone());
        let read = |user: User| {
            let mut seen = vec![
                ("SHOW CONFIG", ok(&runtime, user, "SHOW CONFIG")),
                ("AS JSON", ok(&runtime, user, "SHOW CONFIG AS JSON")),
                (
                    "LIST CONFIG",
                    act(user, || {
                        runtime.execute_config_command("LIST CONFIG", &list)
                    })
                    .map(|result| text(&result))
                    .expect("list"),
                ),
            ];
            #[cfg(not(target_family = "wasm"))]
            seen.push((
                "GET /config",
                String::from_utf8_lossy(&act(user, || server.handle_config_export()).body)
                    .into_owned(),
            ));
            seen
        };
        for (surface, seen) in read(ROOT) {
            assert!(seen.contains("zzhid_tab"), "{surface}: {seen}");
        }
        for user in [ANN, CHIEF, PLAIN] {
            for (surface, seen) in read(user) {
                assert!(seen.contains("MARKSETTING"), "{surface}: {seen}");
                for mark in ["zzhid", "9200001", "9200002", "9300001", "9400001"] {
                    assert!(!seen.contains(mark), "{} {surface}: {mark}", user.0);
                }
            }
            for key in &keys {
                let get = ConfigCommand::Get {
                    collection: "red.config".to_string(),
                    key: key.clone(),
                };
                let found = act(user, || runtime.execute_config_command("GET CONFIG", &get));
                assert!(
                    found.map_or(true, |found| found.result.records.is_empty()),
                    "{} GET CONFIG {key}",
                    user.0
                );
                #[cfg(not(target_family = "wasm"))]
                assert_eq!(
                    act(user, || server.handle_config_get_key(key)).status,
                    404,
                    "{} GET /config/{key}",
                    user.0
                );
                assert!(
                    !act(user, || {
                        crate::runtime::execution_context::config_read_permitted(key)
                    }),
                    "{} CONFIG('{key}')",
                    user.0
                );
            }
        }
    }
}
