//! `column IN (...)` in an `UPDATE` or a `DELETE` changes the same rows through
//! an index on disk as by reading the whole table (B-756).
use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_connection_id, clear_current_tenant,
    set_current_auth_identity, set_current_connection_id, set_current_tenant,
};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::path::Path;

fn open(path: &Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    RedDBRuntime::with_options(options).expect("open")
}

fn run(runtime: &RedDBRuntime, sql: &str) -> Result<u64, String> {
    runtime
        .execute_query(sql)
        .map(|done| done.affected_rows)
        .map_err(|error| error.to_string())
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    let found = runtime.execute_query(sql).expect(sql).result;
    let columns = found.columns;
    let row = |record: &reddb_server::storage::query::UnifiedRecord| {
        columns
            .iter()
            .map(|column| format!("{:?}", record.get(column)))
            .collect::<Vec<_>>()
            .join(" ")
    };
    found.records.iter().map(row).collect()
}

struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }

    fn list(&mut self, column: &str) -> String {
        let size = [1, 2, 5, 30, 150][self.below(5) as usize];
        let mut values: Vec<String> = (0..size)
            .map(|_| match column {
                "num" => self.below(900).to_string(),
                "grp" => self.below(50).to_string(),
                "email" => format!("'mail-{}'", self.below(900)),
                _ => format!("'name-{}'", self.below(70)),
            })
            .collect();
        match self.below(8) {
            0 => values.push("NULL".into()),
            1 => values.push(values[0].clone()),
            2 => values.push(if matches!(column, "num" | "grp") {
                "'7'".into()
            } else {
                "7".into()
            }),
            _ => {}
        }
        values.join(", ")
    }

    fn condition(&mut self) -> String {
        let column = ["num", "email", "grp", "name"][self.below(4) as usize];
        let list = self.list(column);
        let n = self.below(4);
        match self.below(8) {
            0 => format!("{column} IN ({list}) AND n >= {n}"),
            1 => format!("n <= {n} AND {column} IN ({list})"),
            2 => format!("{column} IN ({list}) AND num IN ({})", self.list("num")),
            3 => format!("{column} NOT IN ({list}) AND num < 40"),
            4 => format!("{column} IN ({list}) OR n = 3"),
            _ => format!("{column} IN ({list})"),
        }
    }

    /// A statement for the table `$t`. `next` is a key that no row has had.
    fn statement(&mut self, next: &mut u64) -> String {
        *next += 1;
        match self.below(12) {
            0 => format!("DELETE FROM $t WHERE num IN ({}, {})", self.below(900), self.below(900)),
            1 => format!("DELETE FROM $t WHERE {} AND n = 2", self.condition()),
            2 | 3 => format!(
                "INSERT INTO $t (num, email, grp, name, n) VALUES ({next}, 'mail-{next}', {}, 'name-{}', 0)",
                self.below(50),
                self.below(70)
            ),
            4 => format!("UPDATE $t SET num = {next} WHERE num IN ({})", self.below(900)),
            5 => format!(
                "UPDATE $t SET grp = {}, name = NULL WHERE {}",
                self.below(50),
                self.condition()
            ),
            6 => format!(
                "UPDATE $t SET name = 'name-{}' WHERE {}",
                self.below(70),
                self.condition()
            ),
            _ => format!("UPDATE $t SET n = n + 1 WHERE {}", self.condition()),
        }
    }
}

/// `fast` has an index on every column of a list, `walk` has none.
fn compare(runtime: &RedDBRuntime, random: &mut Random, next: &mut u64, statements: usize) {
    let same_rows = |after: &str| {
        let read = |table| {
            rows(
                runtime,
                &format!("SELECT num, email, grp, name, n FROM {table} ORDER BY num"),
            )
        };
        assert_eq!(read("fast"), read("walk"), "after {after}");
    };
    let mut open = false;
    for step in 0..statements {
        let sql = random.statement(next);
        let fast = run(runtime, &sql.replace("$t", "fast"));
        let walk = run(runtime, &sql.replace("$t", "walk"));
        match (&fast, &walk) {
            (Ok(fast), Ok(walk)) => assert_eq!(fast, walk, "{sql}"),
            (Err(_), Err(_)) => {}
            other => panic!("{sql}: {other:?}"),
        }
        if step % 5 == 0 {
            same_rows(&sql);
        }
        match random.below(10) {
            0 if !open => {
                run(runtime, "BEGIN").expect("begin");
                open = true;
            }
            1 if open => {
                run(runtime, "ROLLBACK").expect("rollback");
                open = false;
                same_rows("ROLLBACK");
            }
            2 if open => {
                run(runtime, "COMMIT").expect("commit");
                open = false;
            }
            _ => {}
        }
    }
    if open {
        run(runtime, "COMMIT").expect("commit");
    }
    same_rows("the last statement");
}

fn two_tables(path: &Path) {
    let runtime = open(path);
    for sql in [
        "CREATE TABLE fast (num INTEGER PRIMARY KEY, email TEXT, grp INTEGER, name TEXT, n INTEGER)",
        "CREATE UNIQUE INDEX fast_email ON fast (email) USING HASH",
        "CREATE INDEX fast_grp ON fast (grp) USING HASH",
        "CREATE INDEX fast_name ON fast (name) USING BTREE",
        "CREATE TABLE walk (num INTEGER, email TEXT, grp INTEGER, name TEXT, n INTEGER)",
    ] {
        run(&runtime, sql).expect(sql);
    }
    // Row 7 has texts that a number in a list can be equal to.
    let text = |kind: &str, is_seven: bool, number: i32| match is_seven {
        true => "'7'".to_string(),
        false => format!("'{kind}-{number}'"),
    };
    let values: Vec<String> = (0..600)
        .map(|num| {
            let email = text("mail", num == 7, num);
            let name = text("name", num % 60 == 7, num % 60);
            format!("({num}, {email}, {}, {name}, 0)", num % 40)
        })
        .collect();
    for table in ["fast", "walk"] {
        let sql = format!(
            "INSERT INTO {table} (num, email, grp, name, n) VALUES {}",
            values.join(", ")
        );
        assert_eq!(run(&runtime, &sql), Ok(600));
    }
    runtime.flush().expect("checkpoint");
}

#[test]
fn in_lists_change_the_same_rows_as_a_walk() {
    let dir = tempfile::tempdir().expect("folder");
    let path = dir.path().join("in.rdb");
    two_tables(&path);
    for seed in [1, 2, 3] {
        let mut random = Random(0x9E37_79B9_7F4A_7C15 ^ seed);
        let mut next = 1_000 * seed;
        let runtime = open(&path);
        set_current_connection_id(756);
        compare(&runtime, &mut random, &mut next, 120);
        runtime.flush().expect("checkpoint");
        compare(&runtime, &mut random, &mut next, 120);
        clear_current_connection_id();
    }
}

#[test]
fn in_lists_as_parameters_and_very_long_lists() {
    // Both deletes must find their 300 matches in a fresh pair of tables.
    for items in [4_000, 10_000] {
        check_long_delete(items);
    }
}

fn check_long_delete(items: i32) {
    let dir = tempfile::tempdir().expect("folder");
    let path = dir.path().join("in.rdb");
    two_tables(&path);
    let runtime = open(&path);
    let both = |sql: &str, params: &[Value]| {
        let [fast, walk] = ["fast", "walk"].map(|table| {
            runtime
                .execute_query_with_params(&sql.replace("$t", table), params)
                .map(|done| done.affected_rows)
                .map_err(|error| error.to_string().replace(table, "$t"))
        });
        assert_eq!(fast, walk, "{sql}");
        fast
    };
    let numbers = [5, 5, 599, 7_000].map(Value::Integer);
    assert_eq!(
        both(
            "UPDATE $t SET n = n + 1 WHERE num IN ($1, $2, $3, $4)",
            &numbers
        ),
        Ok(2)
    );
    let with_null = [Value::Integer(5), Value::Null];
    assert_eq!(
        both("UPDATE $t SET n = n + 1 WHERE num IN ($1, $2)", &with_null),
        Ok(1)
    );
    let list = [Value::Array(numbers.to_vec())];
    let _ = both("UPDATE $t SET n = n + 1 WHERE num IN ($1)", &list);
    assert_eq!(both("DELETE FROM $t WHERE num IN (-1, 7000)", &[]), Ok(0));
    let list = |len: i32| {
        let numbers: Vec<String> = (300..300 + len).map(|num| num.to_string()).collect();
        numbers.join(", ")
    };
    let long = list(4_000);
    assert_eq!(
        both(&format!("UPDATE $t SET n = 9 WHERE num IN ({long})"), &[]),
        Ok(300)
    );
    let read = |table: &str| {
        rows(
            &runtime,
            &format!("SELECT num, email, grp, name, n FROM {table} ORDER BY num"),
        )
    };
    let before = read("fast");
    assert_eq!(before.len(), 600);
    assert_eq!(read("walk"), before);

    // Each integer before the last costs two extra tokens including its comma.
    let delete = |len| both(&format!("DELETE FROM $t WHERE num IN ({})", list(len)), &[]);
    let error = delete(16_386).expect_err("16,385 pairs exceed the shared IN budget");
    assert!(error.contains("max_extra_in_tokens = 32768"), "{error}");
    for table in ["fast", "walk"] {
        assert_eq!(read(table), before, "{table} changed after rejection");
    }

    assert_eq!(delete(items), Ok(300));
    for table in ["fast", "walk"] {
        assert_eq!(read(table), before[..300], "{table} after {items} items");
    }
}

#[test]
fn clients_that_change_the_same_keys_lose_no_update() {
    let dir = tempfile::tempdir().expect("folder");
    let path = dir.path().join("in.rdb");
    two_tables(&path);
    let runtime = open(&path);
    let changed: u64 = std::thread::scope(|scope| {
        let clients: Vec<_> = (0..8u64)
            .map(|client| {
                let runtime = &runtime;
                scope.spawn(move || {
                    let mut random = Random(77 + client);
                    let mut changed = 0;
                    for _ in 0..40 {
                        let (a, b) = (random.below(40), random.below(40));
                        let keys: Vec<_> = (0..8).map(|_| random.below(40).to_string()).collect();
                        let sql = if random.below(2) == 0 {
                            format!("UPDATE fast SET grp = {a}, n = n + 1 WHERE grp IN ({a}, {b})")
                        } else {
                            let keys = keys.join(", ");
                            format!("UPDATE fast SET n = n + 1 WHERE num IN ({keys})")
                        };
                        changed += run(runtime, &sql).unwrap_or(0);
                    }
                    changed
                })
            })
            .collect();
        clients.into_iter().map(|c| c.join().expect("client")).sum()
    });
    assert!(changed > 0);
    let count = |sql: &str| rows(&runtime, sql);
    assert_eq!(count("SELECT num FROM fast").len(), 600);
    assert_eq!(
        count("SELECT SUM(n) AS total FROM fast"),
        [format!("{:?}", Some(Value::Integer(changed as i64)))]
    );
}

/// The user of a tenant, or with a row policy, changes only the rows that it may
/// change, also when the list names others.
#[test]
fn in_lists_keep_to_the_rows_of_the_user() {
    let dir = tempfile::tempdir().expect("folder");
    let path = dir.path().join("in.rdb");
    let runtime = open(&path);
    for sql in [
        "CREATE TABLE owned (num INTEGER PRIMARY KEY, org TEXT, n INTEGER) TENANT BY (org)",
        "CREATE TABLE ruled (num INTEGER PRIMARY KEY, org TEXT, n INTEGER)",
        "CREATE POLICY see ON ruled FOR SELECT USING (num < 1000)",
        "CREATE POLICY change ON ruled FOR UPDATE USING (num IN (1, 2, 3))",
        "CREATE POLICY remove ON ruled FOR DELETE USING (org = 'acme')",
        "ALTER TABLE ruled ENABLE ROW LEVEL SECURITY",
    ] {
        run(&runtime, sql).expect(sql);
    }
    for table in ["owned", "ruled"] {
        let values: Vec<String> = (0..200)
            .map(|num| format!("({num}, '{}', 0)", ["acme", "globex"][num % 2]))
            .collect();
        let sql = format!(
            "INSERT INTO {table} (num, org, n) VALUES {}",
            values.join(", ")
        );
        assert_eq!(run(&runtime, &sql), Ok(200));
    }
    runtime.flush().expect("checkpoint");
    let changed = |table: &str| {
        let found = runtime
            .scan_collection(table, None, 1_000)
            .expect(table)
            .items;
        let of = |entity: &reddb_server::storage::UnifiedEntity| {
            let row = entity.data.as_row()?;
            (row.get_field("n") == Some(&Value::Integer(1)))
                .then(|| format!("{:?}", row.get_field("num")))
        };
        found.iter().filter_map(of).count()
    };

    set_current_auth_identity("clerk".into(), Role::Write);
    set_current_tenant("acme".into());
    let update = run(
        &runtime,
        "UPDATE owned SET n = 1 WHERE num IN (0, 1, 2, 3, 4)",
    );
    let delete = run(&runtime, "DELETE FROM owned WHERE num IN (10, 11, 12, 13)");
    clear_current_tenant();
    let ruled = run(
        &runtime,
        "UPDATE ruled SET n = 1 WHERE num IN (2, 3, 4, 5) AND n = 0",
    );
    let removed = run(&runtime, "DELETE FROM ruled WHERE num IN (10, 11, 12, 13)");
    clear_current_auth_identity();
    assert_eq!((update, delete), (Ok(3), Ok(2)));
    assert_eq!((ruled, removed), (Ok(2), Ok(2)));
    assert_eq!((changed("owned"), changed("ruled")), (3, 2));
}
