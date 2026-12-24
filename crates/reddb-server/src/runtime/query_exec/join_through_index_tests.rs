//! Every statement here runs twice, with the reads through the index and
//! without them. The rows, their order and the errors must be the same.
use crate::runtime::execution_context::{clear_current_connection_id, set_current_connection_id};
use crate::runtime::impl_core::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use crate::{RedDBOptions, RedDBRuntime};
use std::cell::Cell;

thread_local! {
    pub(super) static OFF: Cell<bool> = const { Cell::new(false) };
    /// Joins that read their large side through the index.
    pub(super) static READS: Cell<u64> = const { Cell::new(0) };
}

type Answer = Result<(Vec<String>, Vec<Vec<String>>), String>;

fn answer(runtime: &RedDBRuntime, sql: &str, off: bool) -> (Answer, u64) {
    runtime.invalidate_result_cache();
    OFF.set(off);
    READS.set(0);
    let result = runtime.execute_query(sql);
    OFF.set(false);
    let answer = result.map_err(|error| error.to_string()).map(|result| {
        let rows = result.result.records.iter().map(|row| {
            let mut fields: Vec<_> = row
                .iter_fields()
                .map(|(name, value)| format!("{name}={value:?}"))
                .collect();
            fields.sort();
            fields
        });
        (result.result.columns.clone(), rows.collect())
    });
    (answer, READS.get())
}

/// Returns the number of rows.
fn check(runtime: &RedDBRuntime, sql: &str, uses_index: Option<bool>) -> usize {
    compare(runtime, sql, uses_index, false)
}

/// For a table with changed rows. A scan gives these in another place than an
/// index does, in a query of one table too.
fn check_in_any_order(runtime: &RedDBRuntime, sql: &str) -> usize {
    compare(runtime, sql, None, true)
}

fn compare(runtime: &RedDBRuntime, sql: &str, uses_index: Option<bool>, any_order: bool) -> usize {
    let (mut expected, none) = answer(runtime, sql, true);
    assert_eq!(none, 0, "{sql}");
    let (mut actual, reads) = answer(runtime, sql, false);
    if any_order {
        for (_, rows) in [&mut expected, &mut actual].into_iter().flatten() {
            rows.sort();
        }
    }
    assert!(
        actual == expected,
        "{sql}\nthrough the index: {actual:?}\nbefore: {expected:?}"
    );
    if let Some(uses_index) = uses_index {
        assert_eq!(reads > 0, uses_index, "{sql}: {reads} reads, {actual:?}");
    }
    actual.map_or(0, |(_, rows)| rows.len())
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn insert(runtime: &RedDBRuntime, into: &str, rows: impl Iterator<Item = String>) {
    let rows: Vec<_> = rows.collect();
    for part in rows.chunks(500) {
        run(
            runtime,
            &format!("INSERT INTO {into} VALUES {}", part.join(", ")),
        );
    }
}

/// 2,500 customers and 6,000 orders. Customer 7 has half of the orders, some
/// orders have no customer, and customers from 300 on have none.
fn shop() -> RedDBRuntime {
    let runtime = open(RedDBOptions::in_memory());
    fill(&runtime);
    runtime
}

/// Without the background tasks. A write of theirs during a `JOIN` makes it
/// read both tables once, and that is not what these tests look at.
fn open(options: RedDBOptions) -> RedDBRuntime {
    let mut runtime = RedDBRuntime::with_options(options).expect("runtime");
    runtime.stop_background_tasks_for_test();
    runtime
}

fn fill(runtime: &RedDBRuntime) {
    for sql in [
        "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT, region TEXT, note TEXT, big BIGINT)",
        "CREATE TABLE orders (id INT PRIMARY KEY, customer INT, big BIGINT, code TEXT, total INT, note TEXT)",
        "CREATE TABLE picks (num INT PRIMARY KEY, label TEXT)",
        "CREATE INDEX orders_customer ON orders (customer) USING BTREE",
        "CREATE INDEX orders_big ON orders (big) USING BTREE",
        "CREATE INDEX orders_code ON orders (code) USING HASH",
    ] {
        run(runtime, sql);
    }
    insert(
        runtime,
        "customers (id, name, region, note, big)",
        (0..2_500).map(|id| {
            let big = match id % 9 {
                0 => "NULL".to_string(),
                _ => (id % 400).to_string(),
            };
            format!(
                "({id}, 'n{}', 'r{}', 'x{}', {big})",
                id % 450,
                id % 11,
                id % 5
            )
        }),
    );
    // A row without a value for `note`.
    run(
        runtime,
        "INSERT INTO customers (id, name, region) VALUES (9000, 'n42', 'r3')",
    );
    insert(
        runtime,
        "orders (id, customer, big, code, total, note)",
        (0..6_000).map(|id| {
            let mixed = (id * 7_919) % 6_000;
            let customer = match mixed % 20 {
                0 => "NULL".to_string(),
                1..=10 => "7".to_string(),
                _ => (mixed / 20).to_string(),
            };
            format!(
                "({id}, {customer}, {}, 'n{}', {}, 'x{}')",
                mixed % 700,
                mixed % 450,
                mixed % 1_000,
                mixed % 5
            )
        }),
    );
    insert(
        runtime,
        "picks (num, label)",
        (100..120).map(|num| format!("({num}, 'p{num}')")),
    );
}

const ONE: &str =
    "SELECT o.id, o.total, c.name FROM orders o JOIN customers c ON o.customer = c.id";

#[test]
fn a_join_with_a_small_side_reads_the_other_table_through_its_index() {
    let runtime = shop();
    for (rest, uses_index) in [
        ("WHERE c.id = 42", true),
        ("WHERE c.id = 42 AND o.total > 100", true),
        ("WHERE c.id IN (42, 43, 99999)", true),
        ("WHERE c.region = 'r3' AND c.id BETWEEN 20 AND 100", true),
        ("WHERE c.id = 99999", true),
        ("WHERE o.id = 17", true),
        ("WHERE o.id IN (17, 18, 19) AND c.region = 'r3'", true),
        ("WHERE c.id = 42 ORDER BY o.total DESC LIMIT 5", true),
        ("WHERE c.id = 42 LIMIT 5", true),
        // Half of the orders.
        ("WHERE c.id = 7", false),
        // More than 1,000 customers.
        ("WHERE c.id > 200", false),
        ("", false),
        // Not a comparison of one column with a value.
        ("WHERE c.id + 0 = 42", false),
        ("WHERE c.id = 42 OR o.id = 17", false),
        // `orders` has a `note` too.
        ("WHERE c.note = 'x3'", false),
        // Without the name of the table: only one of the two has the column.
        ("WHERE customer = 42", true),
        ("WHERE customer IN (42, 43) AND region = 'r3'", true),
        ("WHERE name = 'n42' AND total > 100", true),
        // Both have it. A joined row shows the key of its first table.
        ("WHERE id = 42", true),
        ("WHERE note = 'x3'", false),
        ("WHERE big = 42", false),
        // No table has it.
        ("WHERE nothing = 42", false),
    ] {
        check(&runtime, &format!("{ONE} {rest}"), Some(uses_index));
    }
    check(&runtime, &format!("{ONE} WHERE c.id = '42'"), None);
    assert!(check(&runtime, &format!("{ONE} WHERE c.id = 42"), Some(true)) > 1);
}

#[test]
fn every_kind_of_join_keeps_its_rows() {
    let runtime = shop();
    for (sql, uses_index) in [
        ("SELECT * FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42", true),
        ("SELECT * FROM customers c JOIN orders o ON o.customer = c.id WHERE c.id = 42", true),
        ("SELECT * FROM customers JOIN orders ON orders.customer = customers.id WHERE customers.id = 42", true),
        ("SELECT * FROM customers c LEFT JOIN orders o ON o.customer = c.id WHERE c.id BETWEEN 280 AND 320", true),
        ("SELECT * FROM orders o RIGHT JOIN customers c ON o.customer = c.id WHERE c.id BETWEEN 280 AND 320", true),
        ("SELECT * FROM customers c LEFT JOIN orders o ON o.customer = c.id WHERE c.id BETWEEN 280 AND 320 AND o.id IS NULL", true),
        ("SELECT * FROM orders o LEFT JOIN customers c ON o.customer = c.id WHERE c.id = 42", false),
        ("SELECT * FROM customers c RIGHT JOIN orders o ON o.customer = c.id WHERE c.id = 42", false),
        ("SELECT * FROM orders o FULL JOIN customers c ON o.customer = c.id WHERE c.id = 42", false),
        // A small table without conditions.
        ("SELECT * FROM picks p JOIN orders o ON o.customer = p.num", true),
        ("SELECT * FROM picks p LEFT JOIN orders o ON o.customer = p.num", true),
        // Text through HASH, and whole numbers of two sizes.
        ("SELECT * FROM orders o JOIN customers c ON o.code = c.name WHERE c.id = 42", true),
        ("SELECT * FROM orders o JOIN customers c ON o.customer = c.big WHERE c.id IN (42, 45, 447)", true),
        ("SELECT * FROM customers c LEFT JOIN orders o ON o.customer = c.big WHERE c.id IN (42, 45, 447)", true),
        ("SELECT * FROM orders o JOIN customers c ON o.big = c.id WHERE c.id < 9", true),
        // The same key twice on both sides, and one row without a key.
        ("SELECT * FROM orders o JOIN customers c ON o.customer = c.big WHERE c.id IN (42, 442, 45)", true),
        ("SELECT * FROM customers c LEFT JOIN orders o ON o.customer = c.big WHERE c.id IN (42, 442, 45)", true),
        ("SELECT * FROM orders o RIGHT JOIN customers c ON o.code = c.name WHERE c.id IN (42, 492, 942)", true),
        // Two types.
        ("SELECT * FROM orders o JOIN customers c ON o.code = c.id WHERE c.id = 42", false),
        // No table is named, as most people write it.
        ("SELECT label, code, total FROM picks JOIN orders ON num = customer WHERE num = 105", true),
        ("SELECT label, code, total FROM picks LEFT JOIN orders ON num = customer WHERE num IN (105, 119)", true),
        // One table twice.
        ("SELECT a.id, b.id, b.total FROM orders a JOIN orders b ON a.customer = b.id WHERE a.id < 30", true),
        // Only a qualified key of the inner join can narrow both reads.
        ("SELECT o.id, p.label FROM orders o JOIN customers c ON o.customer = c.id JOIN picks p ON p.num = c.id WHERE c.id = 105", true),
        ("SELECT o.id, p.label FROM orders o JOIN customers c ON o.customer = c.id JOIN picks p ON p.num = c.id WHERE c.id = 99999", true),
        ("SELECT o.id, p.label FROM orders o JOIN customers c ON o.customer = c.id JOIN picks p ON p.num = c.id WHERE p.num = 105", false),
        ("SELECT o.id, p.label FROM orders o JOIN customers c ON o.customer = c.id JOIN picks p ON p.num = c.id WHERE c.big = 105", false),
        ("SELECT o.id, p.label FROM orders o JOIN customers c ON o.customer = c.id LEFT JOIN picks p ON p.num = c.id WHERE c.id = 105", false),
    ] {
        check(&runtime, sql, Some(uses_index));
    }
    for sql in [
        "SELECT c.region, COUNT(*) AS n, SUM(o.total) AS s FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id < 6 GROUP BY c.region ORDER BY c.region",
        "SELECT COUNT(*) AS n FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42",
        "SELECT DISTINCT c.region FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id < 6",
        // Fails for the joined rows, and only for them.
        "SELECT o.id FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42 AND CAST(o.code AS INT) > 1",
        "SELECT o.id FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 99999 AND CAST(o.code AS INT) > 1",
    ] {
        check(&runtime, sql, None);
    }
}

/// A row can have a column that its table does not name. A joined row shows it
/// when the row of the other table has no value.
#[test]
fn a_bare_condition_finds_columns_that_no_table_names() {
    let runtime = shop();
    let sql = "SELECT total, name FROM orders JOIN customers ON orders.customer = customers.id                WHERE region = 'r3'";
    let before = check(&runtime, sql, Some(true));
    assert!(before > 0);
    // Customer 60 is in region r5, and its new order in region r3.
    run(
        &runtime,
        "INSERT INTO orders (id, customer, total, region) VALUES (9001, 60, 1, 'r3')",
    );
    assert_eq!(check(&runtime, sql, Some(false)), before + 1);
    // The row keeps its column.
    run(&runtime, "ALTER TABLE orders SET STRICT = true");
    assert_eq!(check(&runtime, sql, Some(false)), before + 1);
}

/// After a restart a table does not know which other columns its rows have.
#[test]
fn a_saved_table_uses_a_bare_condition_only_when_it_is_sure() {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("shop.rdb"))
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let seed = open(options.clone());
    fill(&seed);
    for sql in [
        "CREATE TABLE bills (bill INT PRIMARY KEY, buyer INT, total INT) STRICT",
        "CREATE TABLE buyers (buyer_id INT PRIMARY KEY, area TEXT) STRICT",
        "CREATE INDEX bills_buyer ON bills (buyer) USING BTREE",
        "INSERT INTO orders (id, customer, total, region) VALUES (9001, 60, 1, 'r3')",
    ] {
        run(&seed, sql);
    }
    insert(
        &seed,
        "bills (bill, buyer, total)",
        (0..3_000).map(|id| format!("({id}, {}, {id})", id % 1_000)),
    );
    insert(
        &seed,
        "buyers (buyer_id, area)",
        (0..1_200).map(|id| format!("({id}, 'a{}')", id % 400)),
    );
    seed.flush().expect("checkpoint");
    drop(seed);
    let mut runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        RedDBRuntime::with_options(options)
    })
    .expect("opened again");
    runtime.stop_background_tasks_for_test();
    let shop = "SELECT total, name FROM orders JOIN customers ON orders.customer = customers.id";
    let sql = format!("{shop} WHERE region = 'r3' AND orders.customer = 60");
    assert_eq!(check(&runtime, &sql, Some(false)), 1);
    check(
        &runtime,
        &format!("{shop} WHERE customer = 42"),
        Some(false),
    );
    // The key of the first table.
    assert_eq!(
        check(&runtime, &format!("{shop} WHERE id = 9001"), Some(true)),
        1
    );
    // `STRICT` tables have no other columns.
    let strict = "SELECT total, area FROM bills JOIN buyers ON buyer = buyer_id";
    assert!(check(&runtime, &format!("{strict} WHERE area = 'a7'"), Some(true)) > 0);
    assert_eq!(
        check(&runtime, &format!("{strict} WHERE buyer = 42"), Some(true)),
        3
    );
}

/// A document can have any field, so a bare `region` can be its own.
#[test]
fn a_bare_condition_beside_documents_is_not_used_early() {
    let runtime = shop();
    run(&runtime, "CREATE DOCUMENT visits");
    for id in 40..60 {
        run(
            &runtime,
            &format!(
                r#"INSERT INTO visits DOCUMENT VALUES ({{"customer":{id},"region":"r{}"}})"#,
                id % 3
            ),
        );
    }
    for sql in [
        "SELECT * FROM visits JOIN customers ON visits.customer = customers.id WHERE region = 'r2'",
        "SELECT * FROM customers JOIN visits ON visits.customer = customers.id WHERE region = 'r2'",
        "SELECT * FROM visits JOIN orders ON visits.customer = orders.customer WHERE region = 'r2'",
    ] {
        check(&runtime, sql, Some(false));
    }
}

#[test]
fn random_conditions_give_the_same_rows() {
    let runtime = shop();
    let mut state = 20_261_223_u64;
    let mut next = |below: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % below
    };
    let joins = ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"];
    let keys = [
        "o.customer = c.id",
        "c.id = o.customer",
        "o.code = c.name",
        "o.big = c.id",
        "o.customer = c.big",
    ];
    let mut reads = 0;
    for _ in 0..30 {
        let mut conditions = Vec::new();
        for _ in 0..next(4) {
            let (a, b) = (next(460), next(40));
            conditions.push(match next(16) {
                0 => format!("c.id = {a}"),
                1 => format!("c.id IN ({a}, {}, {})", a + 1, a + b),
                2 => format!("c.id BETWEEN {a} AND {}", a + b),
                3 => format!("c.id < {a}"),
                4 => format!("c.region = 'r{}'", b % 12),
                5 => format!("c.region <> 'r{}'", b % 12),
                6 => format!("c.note = 'x{}'", b % 6),
                7 => format!("c.big = {a}"),
                8 => format!("o.id = {a}"),
                9 => format!("o.id BETWEEN {a} AND {}", a + b),
                10 => format!("o.total < {a}"),
                11 => format!("customer = {a}"),
                12 => format!("region = 'r{}'", b % 12),
                13 => format!("name = 'n{a}'"),
                14 => format!("total BETWEEN {a} AND {}", a + b),
                _ => "o.id IS NOT NULL".to_string(),
            });
        }
        let tables = match next(2) {
            0 => ["orders o", "customers c"],
            _ => ["customers c", "orders o"],
        };
        let sql = format!(
            "SELECT * FROM {} {} {} ON {}{}{}",
            tables[0],
            joins[next(4) as usize],
            tables[1],
            keys[next(5) as usize],
            if conditions.is_empty() { "" } else { " WHERE " },
            conditions.join(" AND ")
        );
        check(&runtime, &sql, None);
        reads += READS.get();
    }
    assert!(reads > 0);
}

#[test]
fn changed_rows_are_found() {
    let runtime = shop();
    let sql = format!("{ONE} WHERE c.id = 42");
    let before = check(&runtime, &sql, Some(true));
    run(
        &runtime,
        "UPDATE orders SET customer = 42 WHERE id IN (5, 900, 3000)",
    );
    run(&runtime, "UPDATE orders SET total = 1 WHERE id = 17");
    run(&runtime, "DELETE FROM orders WHERE id = 900");
    let after = check_in_any_order(&runtime, &sql);
    assert!(after >= before, "{before} {after}");
    for id in [5, 17, 3000] {
        check_in_any_order(&runtime, &format!("{ONE} WHERE o.id = {id}"));
    }
}

#[test]
fn a_transaction_sees_its_own_changes_and_others_do_not() {
    let runtime = shop();
    let sql = format!("{ONE} WHERE c.id = 42");
    let left =
        "SELECT * FROM customers c LEFT JOIN orders o ON o.customer = c.id WHERE c.id IN (42, 320)";
    let before = check(&runtime, &sql, Some(true));
    let before_left = check(&runtime, left, Some(true));
    for end in ["ROLLBACK", "COMMIT"] {
        set_current_connection_id(901);
        run(&runtime, "BEGIN");
        assert_eq!(check_in_any_order(&runtime, &sql), before);
        for change in [
            "INSERT INTO orders (id, customer, total) VALUES (9001, 42, 3), (9002, 42, 4), (9003, 320, 5), (9004, NULL, 6)",
            // Order 1 comes to this customer, order 9002 leaves.
            "UPDATE orders SET customer = 42 WHERE id = 1",
            "UPDATE orders SET customer = 43 WHERE id = 9002",
        ] {
            run(&runtime, change);
        }
        assert_eq!(check_in_any_order(&runtime, &sql), before + 2, "{end}");
        // Customer 320 had one row without an order, now one with an order.
        assert_eq!(check_in_any_order(&runtime, left), before_left + 2, "{end}");
        run(&runtime, "DELETE FROM orders WHERE id = 9001");
        assert_eq!(check_in_any_order(&runtime, &sql), before + 1, "{end}");

        set_current_connection_id(902);
        assert_eq!(check_in_any_order(&runtime, &sql), before, "{end}");
        assert_eq!(check_in_any_order(&runtime, left), before_left, "{end}");

        set_current_connection_id(901);
        run(&runtime, end);
        clear_current_connection_id();
        let stays = usize::from(end == "COMMIT");
        assert_eq!(check_in_any_order(&runtime, &sql), before + stays, "{end}");
        assert_eq!(
            check_in_any_order(&runtime, left),
            before_left + stays,
            "{end}"
        );
    }
}

#[test]
fn row_policies_and_masks_hold() {
    let runtime = shop();
    let all = check(&runtime, &format!("{ONE} WHERE c.id < 40"), None);
    for sql in [
        "CREATE POLICY cheap ON orders FOR SELECT USING (total < 500)",
        "ALTER TABLE orders ENABLE ROW LEVEL SECURITY",
    ] {
        run(&runtime, sql);
    }
    let cheap = check(&runtime, &format!("{ONE} WHERE c.id < 6"), Some(true));
    assert!(cheap < all);
    for sql in [
        "CREATE POLICY no_r3 ON customers FOR SELECT USING (region <> 'r3' AND LENGTH(name) > 1)",
        "ALTER TABLE customers ENABLE ROW LEVEL SECURITY",
    ] {
        run(&runtime, sql);
    }
    // Both have cheap orders. Customer 22 is in region r0, customer 14 in r3.
    assert!(check(&runtime, &format!("{ONE} WHERE c.id = 22"), Some(true)) > 0);
    assert_eq!(check(&runtime, &format!("{ONE} WHERE c.id = 14"), None), 0);
    for sql in [
        "SELECT * FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42",
        "SELECT * FROM customers c LEFT JOIN orders o ON o.customer = c.id WHERE c.id BETWEEN 280 AND 320",
        "SELECT * FROM orders o JOIN customers c ON o.customer = c.id WHERE o.id < 40",
    ] {
        check(&runtime, sql, Some(true));
    }
    // A transaction's own rows are hidden too.
    set_current_connection_id(901);
    run(&runtime, "BEGIN");
    let seen = check_in_any_order(&runtime, &format!("{ONE} WHERE c.id = 22"));
    run(
        &runtime,
        "INSERT INTO orders (id, customer, total) VALUES (9001, 22, 3), (9002, 22, 900), (9003, 14, 3)",
    );
    for (customer, rows) in [(22, seen + 1), (14, 0)] {
        let sql = format!("{ONE} WHERE c.id = {customer}");
        assert_eq!(check_in_any_order(&runtime, &sql), rows, "{sql}");
    }
    run(&runtime, "ROLLBACK");
    clear_current_connection_id();
    // A policy with a subquery stays with the normal read.
    run(
        &runtime,
        "CREATE POLICY picked ON orders FOR SELECT USING (customer IN (SELECT num FROM picks))",
    );
    check(&runtime, &format!("{ONE} WHERE c.id IN (105, 42)"), None);

    for sql in [
        "CREATE TABLE people (id INT PRIMARY KEY, email TEXT MASKED WITH EMAIL)",
        "INSERT INTO people (id, email) VALUES (42, 'ann@example.com'), (43, 'bob@example.com')",
        "ALTER TABLE orders DISABLE ROW LEVEL SECURITY",
    ] {
        run(&runtime, sql);
    }
    set_current_auth_identity("reader".to_string(), crate::auth::Role::Read);
    let sql =
        "SELECT o.id, p.email FROM orders o JOIN people p ON o.customer = p.id WHERE p.id = 42";
    let (masked, reads) = answer(&runtime, sql, false);
    let same = answer(&runtime, sql, true).0;
    clear_current_auth_identity();
    assert_eq!(reads, 0, "{masked:?}");
    assert!(masked == same, "{masked:?} {same:?}");
    assert!(
        !format!("{masked:?}").contains("ann@example.com"),
        "{masked:?}"
    );
}

#[test]
fn a_tenant_sees_its_own_rows_only() {
    let runtime = open(RedDBOptions::in_memory());
    for sql in [
        "CREATE TABLE buyers (id INT PRIMARY KEY, org TEXT, name TEXT) TENANT BY (org)",
        "CREATE TABLE bills (id INT PRIMARY KEY, buyer INT, org TEXT) TENANT BY (org)",
        "CREATE INDEX bills_buyer ON bills (buyer) USING BTREE",
    ] {
        run(&runtime, sql);
    }
    for (org, first) in [("a", 0), ("b", 5_000)] {
        set_current_tenant(org.to_string());
        insert(
            &runtime,
            "buyers (id, org, name)",
            (first..first + 1_500).map(|id| format!("({id}, '{org}', '{org}{id}')")),
        );
        // Both tenants have bills for the same buyers.
        insert(
            &runtime,
            "bills (id, buyer, org)",
            (first..first + 3_000).map(|id| format!("({id}, {}, '{org}')", id % 1_000)),
        );
    }
    let sql =
        "SELECT b.id, b.org, c.name FROM bills b JOIN buyers c ON b.buyer = c.id WHERE c.id = 42";
    set_current_tenant("a".to_string());
    assert_eq!(check(&runtime, sql, Some(true)), 3);
    set_current_tenant("b".to_string());
    assert_eq!(check(&runtime, sql, None), 0);
    clear_current_tenant();
    check(&runtime, sql, None);
}

/// The plan of a join took two snapshots of the catalog. Each one parsed the
/// stored metadata and visited every row in memory.
#[test]
fn planning_a_join_reads_no_catalog() {
    let runtime = shop();
    let sql = "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id                WHERE c.id = 42";
    let _ = crate::catalog::take_catalog_reads_for_test();
    let (rows, reads) = answer(&runtime, sql, false);
    assert!(!rows.expect("join").1.is_empty());
    assert_eq!(reads, 1);
    assert_eq!(crate::catalog::take_catalog_reads_for_test(), (0, 0));

    // EXPLAIN still reads the catalog to name the indexes.
    run(&runtime, &format!("EXPLAIN {sql}"));
    assert!(crate::catalog::take_catalog_reads_for_test().1 > 0);
}

static WHY: std::sync::Mutex<std::collections::BTreeMap<(&'static str, String), u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

pub(super) fn why(reason: &'static str, table: &str) {
    eprintln!("DIAG why {reason}: {table}");
    *WHY.lock().unwrap().entry((reason, table.to_string())).or_default() += 1;
}

/// JOINs beside writers: how many read through the index.
#[test]
fn diag_joins_beside_a_writer() {
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("shop.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
    fill(&runtime);
    runtime.checkpoint().expect("checkpoint");
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    let runtime = RedDBRuntime::with_options(options).expect("again");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    let next = AtomicI64::new(100_000);
    let insert = |runtime: &RedDBRuntime| {
        let id = next.fetch_add(1, Relaxed);
        run(runtime, &format!("INSERT INTO orders (id, customer, big, code, total, note) VALUES ({id}, {}, 1, 'c', 1, 'x')", 300 + id % 2_000));
    };
    let update = |runtime: &RedDBRuntime| {
        let id = 300 + next.fetch_add(1, Relaxed) % 2_000;
        run(runtime, &format!("UPDATE customers SET note = 'y{id}' WHERE id = {id}"));
    };
    let both = |runtime: &RedDBRuntime| { insert(runtime); update(runtime) };
    let cases: [(&str, Option<&(dyn Fn(&RedDBRuntime) + Sync)>, u64); 7] = [
        ("no writer", None, 0),
        ("INSERT orders", Some(&insert), 0),
        ("UPDATE customers", Some(&update), 0),
        ("both", Some(&both), 0),
        ("both, 100 pairs per second", Some(&both), 10),
        ("both, 10 pairs per second", Some(&both), 100),
        ("no writer again", None, 0),
    ];
    for (name, write, pause) in cases {
        WHY.lock().unwrap().clear();
        let (stop, writes) = (AtomicBool::new(false), AtomicU64::new(0));
        let (mut used, mut fast, mut slow) = (0, 0.0f64, 0.0f64);
        let start = std::time::Instant::now();
        std::thread::scope(|scope| {
            if let Some(write) = write {
                let (runtime, stop, writes) = (&runtime, &stop, &writes);
                scope.spawn(move || {
                    set_current_connection_id(77);
                    while !stop.load(Relaxed) {
                        write(runtime);
                        writes.fetch_add(1, Relaxed);
                        std::thread::sleep(std::time::Duration::from_millis(pause));
                    }
                });
            }
            set_current_connection_id(78);
            for k in 0..1_000 {
                READS.set(0);
                let from = std::time::Instant::now();
                run(&runtime, &format!("SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = {}", 10 + k % 280));
                let took = from.elapsed().as_secs_f64() * 1_000.0;
                if READS.get() > 0 { used += 1; fast += took } else { slow += took }
            }
            stop.store(true, Relaxed);
        });
        eprintln!(
            "DIAG {name}: {used} of 1000 through the index, {:.2} ms each, the others {:.2} ms, {} writes in {:.1} s",
            fast / f64::from(used.max(1)), slow / f64::from((1_000 - used).max(1)),
            writes.load(Relaxed), start.elapsed().as_secs_f64()
        );
        for ((reason, table), count) in WHY.lock().unwrap().iter() {
            eprintln!("DIAG     {count} x {reason}: {table}");
        }
    }
}
