//! Old versions stored the rows of a multi-row `INSERT` without column names.
//! After an upgrade they must answer like rows that have their names.
use std::path::Path;
use std::sync::Arc;

use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use reddb_server::storage::{EntityId, UnifiedEntity, UnifiedStore};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;

type Caller = Option<(Option<&'static str>, &'static str)>;

const ROWS: u64 = 40;
const ROOT: Caller = None;
const ANA: Caller = Some((Some("acme"), "ana"));
/// A user without a tenant must see no row of a table with tenancy.
const APP: Caller = Some((None, "app"));

fn open(path: &Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("paged fixture");
    RedDBRuntime::with_options(options).expect("runtime opens")
}

/// The answer as text, without the parts that always differ between tables.
fn run(runtime: &RedDBRuntime, caller: Caller, sql: &str) -> String {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
            clear_current_tenant();
        }
    }
    let _reset = Reset;
    if let Some((tenant, user)) = caller {
        set_current_auth_identity(user.to_string(), Role::Write);
        if let Some(tenant) = tenant {
            set_current_tenant(tenant.to_string());
        }
    }
    let answer = match runtime.execute_query(sql) {
        Ok(answer) => answer,
        Err(error) => return error.to_string(),
    };
    let mut rows: Vec<String> = answer
        .result
        .records
        .iter()
        .map(|record| {
            ["id", "n", "c", "org", "q"]
                .iter()
                .map(|name| format!("{name}={:?} ", record.get(name)))
                .collect()
        })
        .collect();
    if !sql.contains("ORDER BY") {
        rows.sort();
    }
    format!("{} changed, {rows:?}", answer.affected_rows)
}

fn values(id: u64) -> Vec<Value> {
    let c = if id % 7 == 0 {
        Value::Null
    } else {
        Value::Integer((id % 5) as i64)
    };
    let org = if id % 2 == 0 { "acme" } else { "globex" };
    vec![
        Value::Integer(id as i64),
        Value::text(format!("n{id}")),
        c,
        Value::text(org),
    ]
}

/// `old_*` holds rows without names, `new_*` the same rows from `INSERT`s.
fn fixture(path: &Path) {
    let runtime = open(path);
    let exec = |sql: &str| {
        runtime.execute_query(sql).expect(sql);
    };
    for (table, tenancy) in [("plain", ""), ("tenant", " TENANT BY (org)")] {
        for age in ["old", "new"] {
            exec(&format!(
                "CREATE TABLE {age}_{table} (id INTEGER, n TEXT, c INTEGER, org TEXT){tenancy}"
            ));
        }
        let store = runtime.db().store();
        let old = format!("old_{table}");
        for id in 0..ROWS {
            let entity = UnifiedEntity::table_row(
                EntityId::new(1_000_001 + id + if tenancy.is_empty() { 0 } else { ROWS }),
                old.as_str(),
                id + 1,
                values(id),
            );
            store.insert(&old, entity).expect("old row");
            let c = match &values(id)[2] {
                Value::Null => "NULL".to_string(),
                value => value.to_string(),
            };
            let org = if id % 2 == 0 { "acme" } else { "globex" };
            exec(&format!(
                "INSERT INTO new_{table} (id, n, c, org) VALUES ({id}, 'n{id}', {c}, '{org}')"
            ));
        }
        // A mixed table: these rows have names in both.
        for age in ["old", "new"] {
            exec(&format!(
                "INSERT INTO {age}_{table} (id, n, c, org) VALUES (100, 'n100', 3, 'acme')"
            ));
        }
        // Rows from before a new column hold fewer values than the table names.
        exec(&format!("ALTER TABLE new_{table} ADD COLUMN later INTEGER"));
        exec(&format!("ALTER TABLE old_{table} ADD COLUMN later INTEGER"));
    }
    runtime.checkpoint().expect("checkpoint");
}

fn rows_without_names(path: &Path) -> usize {
    let store = UnifiedStore::open(path).expect("store opens");
    let mut rows = 0;
    for table in ["old_plain", "old_tenant"] {
        store
            .get_collection(table)
            .expect(table)
            .for_each_entity(|entity| {
                let row = entity.data.as_row().expect("table row");
                rows += usize::from(row.named.is_none() && row.schema.is_none());
                true
            });
    }
    rows
}

const READS: &[&str] = &[
    "SELECT id, n, c, org FROM {t}",
    "SELECT COUNT(*) AS q FROM {t}",
    "SELECT COUNT(*) AS q FROM {t} WHERE LOWER(n) = 'n5'",
    "SELECT COUNT(*) AS q FROM {t} WHERE c IS NULL",
    "SELECT COUNT(*) AS q FROM {t} WHERE NOT (org = 'globex')",
    "SELECT COUNT(DISTINCT c) AS q FROM {t}",
    "SELECT COUNT(*) AS q FROM {t} WHERE later IS NULL",
    "SELECT SUM(id) AS q FROM {t}",
    "SELECT SUM(id * 2) AS q FROM {t}",
    "SELECT MAX(n) AS q FROM {t}",
    "SELECT c, COUNT(*) AS q FROM {t} GROUP BY c",
    "SELECT c, COUNT(*) AS q FROM {t} WHERE c IS NULL GROUP BY c",
    "SELECT c, MAX(id) AS q FROM {t} GROUP BY c",
    "SELECT c, COUNT(*) AS q FROM {t} GROUP BY c HAVING COUNT(*) > 2",
    "SELECT UPPER(org) AS q, COUNT(*) AS n FROM {t} GROUP BY UPPER(org)",
    "SELECT DISTINCT org FROM {t}",
    "SELECT id, n FROM {t} ORDER BY id DESC LIMIT 5",
    "SELECT id FROM {t} WHERE id BETWEEN 3 AND 6",
    "SELECT id, n FROM {t} WHERE id < 10",
    "SELECT id, n FROM {t} WHERE id < 10 ORDER BY id LIMIT 4",
    "SELECT id, c FROM {t} WHERE n = 'n7'",
    "SELECT COUNT(*) AS q FROM {t} WHERE id < 100",
];

const WRITES: &[&str] = &[
    "UPDATE {t} SET c = 9 WHERE id < 10",
    "UPDATE {t} SET c = id + 1 WHERE LENGTH(n) = 2",
    "UPDATE {t} SET later = 1 WHERE later IS NULL AND id > 30",
    "DELETE FROM {t} WHERE c = 4",
    "DELETE FROM {t} WHERE NOT (id < 38)",
];

#[test]
fn rows_without_names_answer_like_rows_with_names() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("old.rdb");
    fixture(&path);
    assert_eq!(
        rows_without_names(&path),
        2 * usize::try_from(ROWS).expect("few rows"),
        "the fixture must hold rows without names"
    );

    let mut wrong = Vec::new();
    let mut compare = |runtime: &RedDBRuntime, start: &str, caller: Caller, sql: &str| {
        for table in ["plain", "tenant"] {
            let [old, new] = ["old", "new"].map(|age| {
                run(
                    runtime,
                    caller,
                    &sql.replace("{t}", &format!("{age}_{table}")),
                )
            });
            if old != new {
                wrong.push(format!(
                    "{start} {caller:?} {table}: {sql}\n  {old}\n  {new}"
                ));
            }
        }
    };
    {
        let runtime = open(&path);
        for caller in [ROOT, ANA, APP] {
            for sql in READS {
                compare(&runtime, "first start,", caller, sql);
            }
        }
        for caller in [APP, ANA, ROOT] {
            for sql in WRITES.iter().chain(READS) {
                compare(&runtime, "writes,", caller, sql);
            }
        }
        runtime.checkpoint().expect("checkpoint");
    }
    let runtime = open(&path);
    for caller in [ROOT, ANA, APP] {
        for sql in READS {
            compare(&runtime, "second start,", caller, sql);
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
    // The control: a user without a tenant sees nothing, a tenant its own rows.
    let count = "SELECT COUNT(*) AS q FROM old_tenant";
    assert!(run(&runtime, APP, count).contains("Integer(0)"));
    assert!(!run(&runtime, ANA, count).contains("Integer(0)"));
}

/// A masked column and a column the user may not read must stay hidden.
#[test]
fn masks_and_denied_columns_hold_for_rows_without_names() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("old.rdb");
    fixture(&path);
    let runtime = open(&path);
    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        ..AuthConfig::default()
    }));
    auth.create_user("ben", "p", Role::Write).expect("user");
    runtime.set_auth_store(Arc::clone(&auth));
    let ben = PrincipalRef::User(UserId::platform("ben"));
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    let policy = r#"{"id":"ben","version":1,"statements":[
        {"effect":"allow","actions":["select"],"resources":["table:*","column:*"]},
        {"effect":"deny","actions":["select"],
         "resources":["column:old_plain.org","column:new_plain.org"]}]}"#;
    auth.put_policy(Policy::from_json_str(policy).expect("policy"))
        .expect("stored policy");
    auth.attach_policy(ben, "ben").expect("attached policy");
    for age in ["old", "new"] {
        runtime
            .execute_query(&format!(
                "ALTER TABLE {age}_plain ALTER COLUMN n SET MASKED WITH DEFAULT"
            ))
            .expect("mask");
    }
    for sql in [
        "SELECT * FROM {t} WHERE id < 5",
        "SELECT id, n FROM {t} WHERE id < 5",
        "SELECT id, org FROM {t} WHERE id < 5",
        "SELECT COUNT(*) AS q FROM {t} WHERE n = 'n5'",
        "SELECT COUNT(*) AS q FROM {t} WHERE org = 'acme'",
        "SELECT COUNT(*) AS q FROM {t}",
        "SELECT n, COUNT(*) AS q FROM {t} GROUP BY n",
        "SELECT org, COUNT(*) AS q FROM {t} GROUP BY org",
        "SELECT MAX(n) AS q FROM {t}",
        "SELECT MAX(org) AS q FROM {t}",
        "SELECT c, MAX(id) AS q FROM {t} GROUP BY c",
        "SELECT id, n FROM {t} ORDER BY id DESC LIMIT 5",
    ] {
        let [old, new] = ["old_plain", "new_plain"].map(|table| {
            run(&runtime, Some((None, "ben")), &sql.replace("{t}", table)).replace(table, "t")
        });
        assert_eq!(old, new, "{sql}");
        assert!(
            !old.contains("n3") && !old.contains("globex"),
            "{sql}: {old}"
        );
    }
}
