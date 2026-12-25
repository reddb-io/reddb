use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::time::Instant;

fn open(path: &std::path::Path) -> RedDBRuntime {
    let db = RedDBRuntime::with_options(RedDBOptions::persistent(path.to_path_buf())
        .with_memory_budget(1024 * 1024 * 1024)
        .with_bounded_disk_residency(true)).expect("open");
    run(&db, "SET CONFIG runtime.result_cache.enabled = false");
    db
}

fn run(db: &RedDBRuntime, sql: &str) {
    if let Err(error) = db.execute_query(sql) { panic!("{}: {error}", &sql[..sql.len().min(100)]); }
}

fn seed(db: &RedDBRuntime) {
    run(db, "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)");
    run(db, "CREATE TABLE orders (id INT PRIMARY KEY, customer INT, created INT, status TEXT, city INT, email TEXT, note TEXT)");
    for field in ["customer", "created", "status", "city", "email"] {
        run(db, &format!("CREATE INDEX orders_{field} ON orders ({field})"));
    }
    for start in (0..5000).step_by(500) {
        let values = (start..start+500).map(|id| format!("({id}, 'customer {id}')")).collect::<Vec<_>>();
        run(db, &format!("INSERT INTO customers (id, name) VALUES {}", values.join(", ")));
    }
    let status = ["paid","open","sent","done","late","held","void"];
    let suffix = "x".repeat(40);
    for start in (1usize..=100_000).step_by(500) {
        let values = (start..start+500).map(|id| {
            format!("({id}, {}, {}, '{}', {}, 'user{id}@example.com', 'note {id} {suffix}')",
                    id*31 % 5000, id*7919 % 100_000, status[id*13 % 7], id*17 % 100)
        }).collect::<Vec<_>>();
        run(db, &format!("INSERT INTO orders (id, customer, created, status, city, email, note) VALUES {}", values.join(", ")));
    }
    run(db, "CREATE TABLE batches (id INT, created INT)");
    run(db, "CREATE INDEX batches_created ON batches (created) USING BTREE");
    for start in (0..24_000).step_by(500) {
        let values = (start..start+500).map(|id| format!("({id}, {})",id/300)).collect::<Vec<_>>();
        run(db, &format!("INSERT INTO batches (id, created) VALUES {}",values.join(", ")));
    }
    // Without an index on `kind` or `id` conditions: only `created` is indexed.
    for rows in SIZES {
        run(db, &format!("CREATE TABLE t{rows} (id INT, kind INT, created INT)"));
        run(db, &format!("CREATE INDEX t{rows}_created ON t{rows} (created) USING BTREE"));
        for start in (0..rows).step_by(256) {
            let values = (start..rows.min(start + 256))
                .map(|id| format!("({id}, {}, {id})", id * 7919 % 20))
                .collect::<Vec<_>>();
            run(db, &format!("INSERT INTO t{rows} (id, kind, created) VALUES {}", values.join(", ")));
        }
    }
    db.checkpoint().expect("checkpoint");
}

const SIZES: [usize; 5] = [256, 2_368, 4_608, 16_704, 33_088];


fn sample(db: &RedDBRuntime, label: &str, sql: &str, n: usize) {
    let mut rows = Vec::new();
    let mut times = Vec::new();
    for round in 0..n {
        let start = Instant::now();
        let answer = db.execute_query(sql).unwrap_or_else(|e| panic!("{label}: {e}"));
        times.push(start.elapsed().as_nanos() as u64);
        let page = answer.result.records.iter().map(|r| {
            let num = |key: &str| match r.get(key) {
                Some(Value::Integer(i)) => Some(*i),
                None | Some(Value::Null) => None,
                other => panic!("{label} {key}: {other:?}")
            };
            (num("id").expect("id"),num("created"))
        }).collect::<Vec<_>>();
        if round == 0 { rows = page; } else { assert_eq!(page, rows, "{label} round {round}"); }
    }
    eprintln!("MEASURE {}", serde_json::json!({"label":label, "sql":sql, "ns":times, "rows":rows}));
}

#[test]
fn matched_release_pages() {
    let dir = tempfile::tempdir().expect("directory");
    let file = dir.path().join("orders.rdb");
    let setup = open(&file);
    seed(&setup);
    drop(setup);
    let newest = "SELECT id, created FROM orders ORDER BY created DESC LIMIT 10";
    let cursor = |n:i64| format!("SELECT id, created FROM orders WHERE created < {n} ORDER BY created DESC LIMIT 10");
    let db = open(&file);
    sample(&db,"first_newest",newest,1);
    sample(&db,"warm_newest",newest,11);
    drop(db);
    let db = open(&file);
    sample(&db,"first_cursor",&cursor(49507),1);
    sample(&db,"warm_cursor_49507",&cursor(49507),11);
    for bound in [500,7501,98514] {
        let sql = cursor(bound);
        sample(&db,&format!("prime_cursor_{bound}"),&sql,1);
        sample(&db,&format!("warm_cursor_{bound}"),&sql,11);
    }
    for bound in [0,1,9,10,11,100000] {
        sample(&db,&format!("boundary_{bound}"),&cursor(bound),1);
    }
    let rare = format!("SELECT id, created FROM orders WHERE note = 'note 100000 {}' ORDER BY created DESC LIMIT 10", "x".repeat(40));
    sample(&db,"prime_rare",&rare,1);
    sample(&db,"warm_rare",&rare,31);
    let nothing = "SELECT id, created FROM orders WHERE note = 'nothing' ORDER BY created DESC LIMIT 10";
    sample(&db,"prime_nothing",nothing,1);
    sample(&db,"warm_nothing",nothing,31);
    let deep = "SELECT id, created FROM orders ORDER BY created DESC LIMIT 10 OFFSET 1990";
    sample(&db,"prime_deep",deep,1);
    sample(&db,"warm_deep",deep,11);
    let most = "SELECT id, created FROM orders WHERE note <> 'nothing' ORDER BY created DESC LIMIT 10";
    sample(&db,"prime_most",most,1);
    sample(&db,"warm_most",most,11);
    for rows in SIZES {
        for (name, kind) in [("nothing", "= 99"), ("one_in_20", "= 3"), ("one_in_10", "< 2")] {
            let sql = format!("SELECT id, created FROM t{rows} WHERE kind {kind} ORDER BY created DESC LIMIT 10");
            sample(&db,&format!("prime_{name}_{rows}"),&sql,1);
            sample(&db,&format!("warm_{name}_{rows}"),&sql,101);
        }
    }

    let top = "SELECT id, created FROM batches ORDER BY created DESC LIMIT 10";
    let before = "SELECT id, created FROM batches WHERE created < 81 ORDER BY created DESC LIMIT 10";
    for (label,sql) in [
        ("ties",top),
        ("ties_offset","SELECT id, created FROM batches ORDER BY created DESC LIMIT 10 OFFSET 295"),
        ("ties_cursor","SELECT id, created FROM batches WHERE created < 79 ORDER BY created DESC LIMIT 10 OFFSET 295"),
        ("ties_asc","SELECT id, created FROM batches ORDER BY created ASC LIMIT 10 OFFSET 299")
    ] {
        sample(&db,&format!("prime_{label}"),sql,1);
        sample(&db,&format!("warm_{label}"),sql,11);
    }
    run(&db,"INSERT INTO batches (id, created) VALUES (90000, 80)");
    sample(&db,"insert",before,1);
    run(&db,"BEGIN");
    run(&db,"DELETE FROM batches WHERE id = 90000");
    run(&db,"INSERT INTO batches (id, created) VALUES (90001, 81)");
    sample(&db,"own",top,1);
    sample(&db,"strict",before,1);
    run(&db,"ROLLBACK");
    sample(&db,"undo",top,1);
    sample(&db,"undo_cursor",before,1);
    db.flush().expect("flush after rollback");
    drop(db);
    let db = open(&file);
    sample(&db,"recovered",top,1);
    run(&db,"INSERT INTO batches (id) VALUES (90002)");
    sample(&db,"missing",top,1);
    let nulls_last = "SELECT id, created FROM batches ORDER BY created DESC NULLS LAST LIMIT 10";
    sample(&db,"missing_last",nulls_last,1);
    db.flush().expect("publish missing value");
    drop(db);
    let db = open(&file);
    sample(&db,"missing_reopen",top,1);
    sample(&db,"last_reopen",nulls_last,1);
}
