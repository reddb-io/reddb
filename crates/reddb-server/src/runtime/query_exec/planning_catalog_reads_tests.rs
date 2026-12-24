//! How often a statement takes a snapshot of the catalog, and how many entities
//! those snapshots visit. A snapshot visits every resident entity of every
//! collection, so a statement that takes one gets slower with the database.
use crate::{RedDBOptions, RedDBRuntime};

const ORDERS: usize = 2000;
const CUSTOMERS: usize = 200;
const PLACES: usize = 1000;
const DOCS: usize = 1000;
const PEOPLE: usize = 100;

const STATEMENTS: &[(&str, &str)] = &[
    ("primary key", "SELECT id, email FROM orders WHERE id = 42"),
    (
        "orders of one customer",
        "SELECT id, email FROM orders WHERE customer = 42",
    ),
    (
        "LIKE 'x%'",
        "SELECT id, email FROM orders WHERE email LIKE 'user100%'",
    ),
    (
        "newest of one customer",
        "SELECT id, email FROM orders WHERE customer = 42 ORDER BY created DESC LIMIT 5",
    ),
    (
        "join of one customer",
        "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42",
    ),
    (
        "geo count in 5 km",
        "SELECT COUNT(*) AS n FROM places WHERE GEO_DISTANCE(loc, -23.42, -46.47) <= 5",
    ),
    (
        "geo rows in 5 km",
        "SELECT doc_id FROM places WHERE GEO_DISTANCE(loc, -23.42, -46.47) <= 5",
    ),
    (
        "geo nearest 10",
        "SEARCH SPATIAL NEAREST -23.42 -46.47 K 10 COLLECTION places COLUMN loc",
    ),
    (
        "geo count in a polygon",
        "SELECT COUNT(*) AS n FROM places WHERE GEO_WITHIN(loc, POLYGON((-23.44 -46.49), (-23.40 -46.49), (-23.40 -46.45), (-23.44 -46.45)))",
    ),
    (
        "document count, index",
        "SELECT COUNT(*) AS n FROM docs WHERE score >= 900",
    ),
    (
        "document rows, index",
        "SELECT doc_id, region, score, amount FROM docs WHERE score >= 420 AND score < 430",
    ),
    (
        "document count, nested",
        "SELECT COUNT(*) AS n FROM docs WHERE profile.org = 'org_7'",
    ),
    (
        "document GROUP BY",
        "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM docs GROUP BY region",
    ),
    (
        "hybrid",
        "HYBRID FROM company WHERE department = 'Engineering' VECTOR SEARCH skills SIMILAR TO [1.0, 0.0] FUSION RRF LIMIT 10",
    ),
    (
        "vector",
        "VECTOR SEARCH skills SIMILAR TO [1.0, 0.0] LIMIT 10",
    ),
];

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn insert(runtime: &RedDBRuntime, into: &str, count: usize, row: impl Fn(usize) -> String) {
    let rows: Vec<_> = (0..count).map(row).collect();
    for part in rows.chunks(500) {
        run(
            runtime,
            &format!("INSERT INTO {into} VALUES {}", part.join(", ")),
        );
    }
}

fn seed(runtime: &RedDBRuntime) {
    for sql in [
        "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)",
        "CREATE TABLE orders (id INT PRIMARY KEY, customer INT, created INT, email TEXT)",
        "CREATE DOCUMENT places",
        "CREATE DOCUMENT docs",
        "CREATE TABLE company (id INT PRIMARY KEY, department TEXT)",
        "CREATE VECTOR skills DIM 2 METRIC cosine",
    ] {
        run(runtime, sql);
    }
    insert(runtime, "customers (id, name)", CUSTOMERS, |i| {
        format!("({i}, 'name {i}')")
    });
    insert(
        runtime,
        "orders (id, customer, created, email)",
        ORDERS,
        |i| format!("({i}, {}, {}, 'user{i}@example.com')", i % CUSTOMERS, i * 7),
    );
    insert(runtime, "places DOCUMENT", PLACES, |i| {
        let lat = -23.42 + i as f64 * 0.001;
        format!(r#"({{"doc_id":{i},"loc":{{"lat":{lat},"lon":-46.47}}}})"#)
    });
    insert(runtime, "docs DOCUMENT", DOCS, |i| {
        format!(
            r#"({{"doc_id":{i},"region":"r{}","score":{i},"amount":{},"profile":{{"org":"org_{}"}}}})"#,
            i % 5,
            i * 3,
            i % 50
        )
    });
    insert(runtime, "company (id, department)", PEOPLE, |i| {
        let department = if i % 2 == 0 { "Engineering" } else { "Sales" };
        format!("({i}, '{department}')")
    });
    insert(runtime, "skills VECTOR (dense, content)", PEOPLE, |i| {
        format!("([1.0, 0.{i:03}], 'person {i}')")
    });
    for sql in [
        "CREATE INDEX orders_customer ON orders (customer)",
        "CREATE INDEX orders_created ON orders (created)",
        "CREATE INDEX orders_email ON orders (email)",
        "CREATE INDEX places_loc ON places (loc) USING H3 (7)",
        "CREATE INDEX docs_score ON docs (score) USING BTREE",
    ] {
        run(runtime, sql);
    }
}

fn report(runtime: &mut RedDBRuntime, layout: &str) {
    runtime.stop_background_tasks_for_test();
    run(runtime, "SET CONFIG runtime.result_cache.enabled = false");
    for (name, sql) in STATEMENTS {
        // The first call may load an index.
        run(runtime, sql);
        let _ = crate::catalog::take_catalog_reads_for_test();
        let rows = runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .result
            .records
            .len();
        let (snapshots, entities) = crate::catalog::take_catalog_reads_for_test();
        println!("CATALOG | {layout} | {name} | {rows} | {snapshots} | {entities}");
        assert!(rows > 0, "{layout}: {sql}");
    }
}

#[test]
fn catalog_reads_of_common_statements_in_memory() {
    let mut runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    seed(&runtime);
    report(&mut runtime, "in memory");
}

#[test]
fn catalog_reads_of_common_statements_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(dir.path().join("data.rdb"));
    let mut runtime = RedDBRuntime::with_options(options.clone()).unwrap();
    seed(&runtime);
    report(&mut runtime, "on disk");
    runtime.checkpoint().unwrap();
    drop(runtime);
    let mut runtime = RedDBRuntime::with_options(options).unwrap();
    report(&mut runtime, "after a restart");
}
