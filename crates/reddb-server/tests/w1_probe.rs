use reddb_server::replication::cdc::ChangeRecord;
use reddb_server::replication::logical::{ApplyMode, LogicalChangeApplier};
use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};

fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> Result<Vec<String>, String> {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    result
        .map(|result| {
            let mut rows: Vec<String> = result
                .result
                .records
                .iter()
                .map(|record| {
                    let mut fields: Vec<String> = record
                        .iter_fields()
                        .filter(|(name, _)| !name.contains("_at") && !name.contains("ts"))
                        .map(|(name, value)| format!("{name}={value:?}"))
                        .collect();
                    fields.sort();
                    fields.join(",")
                })
                .collect();
            rows.sort();
            rows
        })
        .map_err(|error| error.to_string())
}

const SETUP: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
    "INSERT INTO t (id, n) VALUES (1, 1), (2, 2), (3, 3)",
    "CREATE TABLE plain (id INTEGER, n INTEGER)",
    "INSERT INTO plain (id, n) VALUES (1, 1), (2, 2), (3, 3)",
    "CREATE DOCUMENT d",
    r#"INSERT INTO d DOCUMENT VALUES ({"id":1,"n":1}), ({"id":2,"n":2})"#,
    "CREATE KV k",
    "KV PUT k.a = 1",
    "CREATE QUEUE q",
    "QUEUE PUSH q 'first'",
    "CREATE GRAPH g",
    "INSERT INTO g NODE (label, name) VALUES ('ana', 'Ana'), ('bob', 'Bob')",
    "CREATE VECTOR v DIM 2 METRIC cosine",
    "INSERT INTO v VECTOR (dense, content) VALUES ([1.0, 0.0], 'a')",
];
const READS: &[&str] = &[
    "SELECT id, n FROM t",
    "SELECT id, n FROM plain",
    "SELECT id, n FROM d",
    "KV GET k.a",
    "KV GET k.b",
    "SELECT * FROM g",
    "SELECT * FROM v",
    "SELECT COUNT(*) AS c FROM t",
    "QUEUE LEN q",
];
const WRITES: &[&str] = &[
    "INSERT INTO t (id, n) VALUES (9, 9)",
    "INSERT INTO t (id, n) VALUES (9, 9), (10, 10)",
    "INSERT INTO plain (id, n) VALUES (9, 9)",
    "INSERT INTO plain (id, n) VALUES (9, 9), (10, 10)",
    "INSERT INTO t (id, n) VALUES (9, 9) RETURNING id",
    "INSERT INTO t (id, n) SELECT id + 100, n FROM plain",
    "INSERT INTO t (id, n) VALUES (1, 50) ON CONFLICT (id) DO UPDATE SET n = 50",
    "INSERT INTO t (id, n) VALUES (12, 50) ON CONFLICT (id) DO UPDATE SET n = 50",
    "UPDATE t SET n = 50 WHERE id = 1",
    "UPDATE t SET n = n + 1 WHERE id = 1",
    "UPDATE t SET n = 50",
    "UPDATE t SET id = 77 WHERE id = 1",
    "UPDATE plain SET n = 50 WHERE id = 1",
    "UPDATE plain SET n = 50",
    "DELETE FROM t WHERE id = 1",
    "DELETE FROM t",
    "DELETE FROM plain WHERE n = 2",
    r#"INSERT INTO d DOCUMENT VALUES ({"id":9,"n":9})"#,
    r#"INSERT INTO d DOCUMENT VALUES ({"id":9,"n":9}), ({"id":10,"n":10})"#,
    "UPDATE d SET n = 50 WHERE id = 1",
    "UPDATE d SET n = 50",
    "DELETE FROM d WHERE id = 1",
    "KV PUT k.a = 50",
    "KV PUT k.b = 50",
    "KV INCR k.a",
    "KV DELETE k.a",
    "QUEUE PUSH q 'second'",
    "QUEUE POP q",
    "INSERT INTO g NODE (label, name) VALUES ('eva', 'Eva')",
    "INSERT INTO g EDGE (label, from, to) VALUES ('knows', 'ana', 'bob')",
    "INSERT INTO v VECTOR (dense, content) VALUES ([0.0, 1.0], 'b')",
    "DELETE FROM g WHERE label = 'ana'",
    "DELETE FROM v",
    "TRUNCATE TABLE t",
    "DROP TABLE plain",
    "ALTER TABLE plain DROP COLUMN n",
    "ALTER TABLE plain ADD COLUMN extra INTEGER",
    "CREATE TABLE fresh (id INTEGER)",
    "DROP QUEUE q",
    "DROP DOCUMENT d",
];

fn read(rt: &RedDBRuntime) -> Vec<(String, Result<Vec<String>, String>)> {
    READS
        .iter()
        .map(|sql| (sql.to_string(), run(rt, 2, sql)))
        .collect()
}

fn records(rt: &RedDBRuntime) -> Vec<ChangeRecord> {
    let plan = rt.primary_replica_file_plan().expect("file plan");
    let path = plan.wal_segment_path(1);
    if !path.exists() {
        return Vec::new();
    }
    reddb_file::PrimaryReplicaWalSegment::read_from_path(path)
        .expect("logical log")
        .records
        .iter()
        .map(|record| ChangeRecord::decode(&record.payload).expect("record"))
        .collect()
}

#[test]
fn w1_probe() {
    for sql in WRITES {
        for (way, steps) in [
            ("rollback", vec!["BEGIN", sql, "ROLLBACK"]),
            (
                "savepoint",
                vec![
                    "BEGIN",
                    "SAVEPOINT s",
                    sql,
                    "ROLLBACK TO SAVEPOINT s",
                    "COMMIT",
                ],
            ),
            (
                "aborted",
                vec![
                    "BEGIN",
                    sql,
                    "INSERT INTO t (id, n) VALUES (2, 2)",
                    "ROLLBACK",
                ],
            ),
            ("commit", vec!["BEGIN", sql, "COMMIT"]),
            // The change must reach the replica, or this check proves nothing.
            ("alone", vec![sql]),
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let open = |name: &str| RedDBOptions::persistent(directory.path().join(name));
            let primary = RedDBRuntime::with_options(
                open("primary.rdb").with_replication(ReplicationConfig::primary()),
            )
            .expect("primary");
            for sql in SETUP {
                if let Err(error) = run(&primary, 2, sql) {
                    println!("PROBE setup {sql}: {error}");
                }
            }
            let before = read(&primary);
            let old_records = records(&primary).len();
            let mut errors = Vec::new();
            for step in &steps {
                if let Err(error) = run(&primary, 1, step) {
                    errors.push(format!("{step}: {error}"));
                }
            }
            let after = read(&primary);
            let new_records: Vec<_> = records(&primary)
                .into_iter()
                .skip(old_records)
                .map(|record| {
                    format!(
                        "{:?} {} {}",
                        record.operation, record.collection, record.entity_kind
                    )
                })
                .collect();
            // The replica applies all of it.
            let replica = RedDBRuntime::with_options(open("replica.rdb")).expect("replica");
            let applier = LogicalChangeApplier::new(0);
            let mut apply_errors = Vec::new();
            for record in records(&primary) {
                if let Err(error) =
                    applier.apply(replica.db().as_ref(), &record, ApplyMode::Replica)
                {
                    apply_errors.push(error.to_string());
                }
            }
            let there = read(&replica);
            let changed: Vec<_> = before
                .iter()
                .zip(&after)
                .filter(|(a, b)| a != b)
                .map(|(a, b)| format!("{} {:?} -> {:?}", a.0, a.1, b.1))
                .collect();
            let differs: Vec<_> = after
                .iter()
                .zip(&there)
                .filter(|(a, b)| a != b)
                .map(|(a, b)| format!("{} primary {:?} replica {:?}", a.0, a.1, b.1))
                .collect();
            let verdict = match (way, changed.is_empty(), differs.is_empty()) {
                ("rollback" | "savepoint" | "aborted", false, _) => "NOT-UNDONE",
                (_, _, false) => "DIFFERS",
                ("rollback" | "savepoint" | "aborted", ..) if !new_records.is_empty() => "SENT",
                ("commit" | "alone", true, _) => "no-change",
                _ => "ok",
            };
            println!("PROBE {verdict} | {way} | {sql}");
            if verdict != "ok" || !apply_errors.is_empty() || !errors.is_empty() {
                println!("PROBE    errors {errors:?} apply {apply_errors:?}");
            }
            if verdict != "ok" {
                println!("PROBE    changed {changed:?}");
                println!("PROBE    differs {differs:?}");
                println!("PROBE    records {new_records:?}");
            }
        }
    }
}
