//! Row policies that ask who the caller is, on tables with and without
//! indexes: both must give and change the same rows.

use super::execution_context::{clear_current_tenant, set_current_tenant};
use super::masking::tests::{as_user, setup_auth_runtime};
use super::query_exec::{EXPRESSION_RESIDUAL_READS, INDEXED_AGGREGATES};
use super::RedDBRuntime;
use crate::auth::Role;

const ROWS: i64 = 600;

/// The same rows twice; only the first table of a pair has indexes.
const POLICIES: [(&str, bool, Option<&str>); 4] = [
    ("tenancy", true, None),
    ("owner", false, Some("owner = CURRENT_USER()")),
    ("either", false, Some("owner = CURRENT_USER() OR n < 20")),
    ("both", true, Some("owner = SESSION_USER() OR n < 20")),
];

const CALLERS: [(&str, Role); 2] = [("writer", Role::Write), ("analyst", Role::Read)];
const TENANTS: [Option<&str>; 3] = [Some("t1"), Some("t2"), None];

const CONDITIONS: [&str; 14] = [
    "id = 7",
    "id = 7.0",
    "id = -1",
    "note = 'n7'",
    "note = 'nothing'",
    "id BETWEEN 100 AND 112",
    "id >= 100 AND id < 112",
    "id IN (3, 4, 5, 6, 900)",
    "note = 'n7' AND id < 300",
    "id >= 100 AND id < 130 AND CAST(n AS TEXT) <> '3'",
    "id >= 100 AND id < 130 AND note IS NOT NULL",
    "id = 7 OR note = 'n8'",
    "NOT (id > 12)",
    "n = 5",
];

const READS: [&str; 9] = [
    "SELECT id, org, owner, n FROM {t} WHERE {c}",
    "SELECT id, n FROM {t} WHERE {c} ORDER BY n DESC, id LIMIT 3",
    "SELECT COUNT(*) AS found, SUM(n) AS total, MIN(id) AS low, MAX(id) AS high FROM {t} WHERE {c}",
    "SELECT owner, COUNT(*) AS found FROM {t} WHERE {c} GROUP BY owner",
    "SELECT DISTINCT note FROM {t} WHERE {c}",
    "SELECT num FROM side WHERE num IN (SELECT id FROM {t} WHERE {c})",
    "SELECT side.num FROM side JOIN {t} ON {t}.id = side.num WHERE {c}",
    "SELECT id FROM {t}_view WHERE {c}",
    "WITHIN TENANT 't2' SELECT id, org FROM {t} WHERE {c}",
];

fn answer(runtime: &RedDBRuntime, sql: &str) -> Result<Vec<String>, String> {
    let result = runtime
        .execute_query(sql)
        .map_err(|error| error.to_string())?;
    let mut rows: Vec<_> = result
        .result
        .records
        .iter()
        .map(|record| {
            let mut fields: Vec<_> = record
                .iter_fields()
                .map(|(name, value)| format!("{name}={value:?}"))
                .collect();
            fields.sort();
            fields.join(", ")
        })
        .collect();
    if !sql.contains("ORDER BY") {
        rows.sort();
    }
    rows.push(format!("changed {}", result.affected_rows));
    Ok(rows)
}

fn setup() -> (RedDBRuntime, impl Sized) {
    let (runtime, auth) = setup_auth_runtime();
    let admin = |sql: &str| {
        as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
    };
    let text = |values: &[&str], at: i64| match values[at as usize % values.len()] {
        "" => "NULL".to_string(),
        value => format!("'{value}'"),
    };
    let rows: Vec<_> = (0..ROWS)
        .map(|id| {
            let org = text(&["t1", "t2", "t1", "", "t2"], id * 7 / 3);
            let owner = text(&["writer", "analyst", "", "admin"], id * 5 / 2);
            format!("({id}, {org}, {owner}, 'n{}', {})", id % 40, id * 13 % 101)
        })
        .collect();
    admin("CREATE TABLE side (num INT)");
    let numbers: Vec<_> = (0..ROWS).map(|id| format!("({id})")).collect();
    admin(&format!(
        "INSERT INTO side (num) VALUES {}",
        numbers.join(", ")
    ));
    for (name, tenancy, policy) in POLICIES {
        for table in [name.to_string(), format!("{name}_scan")] {
            admin(&format!(
                "CREATE TABLE {table} (id INT, org TEXT, owner TEXT, note TEXT, n INT)"
            ));
            admin(&format!(
                "INSERT INTO {table} (id, org, owner, note, n) VALUES {}",
                rows.join(", ")
            ));
            admin(&format!(
                "CREATE VIEW {table}_view AS SELECT id, note, n FROM {table}"
            ));
            if tenancy {
                admin(&format!("ALTER TABLE {table} ENABLE TENANCY ON (org)"));
            }
            if let Some(policy) = policy {
                admin(&format!("CREATE POLICY few ON {table} USING ({policy})"));
                admin(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"));
            }
        }
        admin(&format!(
            "CREATE INDEX {name}_id ON {name} (id) USING BTREE"
        ));
        admin(&format!(
            "CREATE INDEX {name}_note ON {name} (note) USING HASH"
        ));
    }
    (runtime, auth)
}

/// Runs `check` as every caller, one after the other on the same connection.
fn as_each_caller(mut check: impl FnMut(&str, Option<&str>)) {
    for tenant in TENANTS {
        for (user, role) in CALLERS {
            match tenant {
                Some(tenant) => set_current_tenant(tenant.to_string()),
                None => clear_current_tenant(),
            }
            as_user(user, role, || check(user, tenant));
            clear_current_tenant();
        }
    }
}

// One test for each policy: together they take minutes in a debug build.
#[test]
fn reads_with_tenancy_give_the_same_rows_with_and_without_an_index() {
    reads_give_the_same_rows(POLICIES[0]);
}

#[test]
fn reads_of_own_rows_give_the_same_rows_with_and_without_an_index() {
    reads_give_the_same_rows(POLICIES[1]);
}

#[test]
fn reads_with_two_ways_in_give_the_same_rows_with_and_without_an_index() {
    reads_give_the_same_rows(POLICIES[2]);
}

#[test]
fn reads_with_tenancy_and_a_policy_give_the_same_rows_with_and_without_an_index() {
    reads_give_the_same_rows(POLICIES[3]);
}

fn reads_give_the_same_rows((name, tenancy, _): (&str, bool, Option<&str>)) {
    let (runtime, _auth) = setup();
    let mut wrong = Vec::new();
    let mut found = 0;
    // The same text for every caller, twice: plans and answers that are kept
    // from one caller must not reach the next.
    for _ in 0..2 {
        for read in READS {
            for condition in CONDITIONS {
                as_each_caller(|user, tenant| {
                    let sql = |table: &str| read.replace("{t}", table).replace("{c}", condition);
                    let scanned = answer(&runtime, &sql(&format!("{name}_scan")));
                    let indexed = answer(&runtime, &sql(name));
                    found += scanned.as_ref().map_or(0, |rows| rows.len() - 1);
                    // Without a tenant only the rows without one.
                    let foreign = tenancy
                        && tenant.is_none()
                        && !read.starts_with("WITHIN")
                        && indexed
                            .as_ref()
                            .is_ok_and(|rows| rows.iter().any(|row| row.contains("org=Text")));
                    if indexed != scanned || foreign {
                        wrong.push(format!(
                            "{user} {tenant:?} {}: {indexed:?} instead of {scanned:?}",
                            sql(name)
                        ));
                    }
                });
            }
        }
    }
    assert!(found > 250, "{found} rows");
    assert!(
        wrong.is_empty(),
        "{} wrong, first: {}",
        wrong.len(),
        wrong[..wrong.len().min(5)].join("\n")
    );
}

#[test]
fn writes_change_the_same_rows_with_and_without_an_index() {
    let (runtime, _auth) = setup();
    let mut wrong = Vec::new();
    let mut changed = 0;
    for (name, _, _) in POLICIES {
        for (at, condition) in CONDITIONS.into_iter().enumerate() {
            for write in [
                "UPDATE {t} SET n = n + 1 WHERE {c}",
                "UPDATE {t} SET note = 'n7' WHERE {c} AND n > 60",
                "DELETE FROM {t} WHERE {c} AND n > 50",
            ] {
                let tenant = TENANTS[at % 3];
                match tenant {
                    Some(tenant) => set_current_tenant(tenant.to_string()),
                    None => clear_current_tenant(),
                }
                let sql = |table: &str| write.replace("{t}", table).replace("{c}", condition);
                as_user("writer", Role::Write, || {
                    let scanned = answer(&runtime, &sql(&format!("{name}_scan")));
                    let indexed = answer(&runtime, &sql(name));
                    changed +=
                        usize::from(scanned.as_ref().is_ok_and(|rows| rows[0] != "changed 0"));
                    if scanned != indexed {
                        wrong.push(format!("{}: {indexed:?} instead of {scanned:?}", sql(name)));
                    }
                });
                clear_current_tenant();
            }
        }
        as_each_caller(|user, tenant| {
            let all = |table: &str| {
                answer(
                    &runtime,
                    &format!("SELECT id, org, owner, note, n FROM {table}"),
                )
            };
            if all(name) != all(&format!("{name}_scan")) {
                wrong.push(format!(
                    "{user} {tenant:?}: {name} differs after the writes"
                ));
            }
        });
    }
    assert!(changed > 20, "{changed} statements changed rows");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_policy_that_names_the_caller_keeps_the_index() {
    use super::index_store::MutationTestPhase;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let (runtime, _auth) = setup();
    let scanned = Arc::new(AtomicUsize::new(0));
    let rows = Arc::clone(&scanned);
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |_, phase| {
        if phase == MutationTestPhase::DmlTargetScanCandidate {
            rows.fetch_add(1, Ordering::Relaxed);
        }
    }));
    set_current_tenant("t1".to_string());
    for (name, _, _) in POLICIES {
        as_user("writer", Role::Write, || {
            for condition in ["id = 101", "note = 'n9'", "id BETWEEN 101 AND 104"] {
                let run = |sql: String| {
                    runtime.execute_query(&sql).expect(&sql);
                };
                let reads = EXPRESSION_RESIDUAL_READS.with(|reads| reads.get());
                run(format!("SELECT id FROM {name} WHERE {condition}"));
                assert!(
                    EXPRESSION_RESIDUAL_READS.with(|reads| reads.get()) > reads,
                    "SELECT {name} {condition}"
                );
                let aggregates = INDEXED_AGGREGATES.with(|answered| answered.get());
                run(format!(
                    "SELECT COUNT(*) AS n FROM {name} WHERE {condition}"
                ));
                assert!(
                    INDEXED_AGGREGATES.with(|answered| answered.get()) > aggregates,
                    "COUNT {name} {condition}"
                );
                run(format!("UPDATE {name} SET n = n + 1 WHERE {condition}"));
                run(format!("DELETE FROM {name} WHERE {condition}"));
                assert_eq!(scanned.load(Ordering::Relaxed), 0, "{name} {condition}");
            }
        });
    }
    clear_current_tenant();
}
