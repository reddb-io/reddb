use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::{Arc, Barrier};
use std::time::Instant;

fn measure(name: &str, writers: usize, each: usize, unique: bool, conflict: &'static str) {
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("s.rdb")))
            .unwrap(),
    );
    runtime.execute_query("CREATE DOCUMENT profiles").unwrap();
    if unique {
        runtime
            .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
            .unwrap();
    }
    let barrier = Arc::new(Barrier::new(writers + 1));
    let threads: Vec<_> = (0..writers)
        .map(|writer| {
            let (runtime, barrier) = (runtime.clone(), barrier.clone());
            std::thread::spawn(move || {
                set_current_connection_id(500 + writer as u64);
                let insert = |i: usize| {
                    let sql = format!(
                        "INSERT INTO profiles DOCUMENT VALUES \
                         ({{\"email\":\"w{writer}-{i}@example.com\",\"visits\":1}}){conflict}"
                    );
                    assert_eq!(runtime.execute_query(&sql).unwrap().affected_rows, 1);
                };
                (0..20).for_each(|i| insert(1_000_000 + i));
                barrier.wait();
                (0..each).for_each(insert);
                barrier.wait();
            })
        })
        .collect();
    barrier.wait();
    let start = Instant::now();
    barrier.wait();
    let took = start.elapsed();
    for thread in threads {
        thread.join().unwrap();
    }
    println!(
        "SPEED {name} {:.1}",
        (writers * each) as f64 / took.as_secs_f64()
    );
}

/// Four clients insert new keys while four others update their own document.
fn mixed(name: &str) {
    use std::sync::atomic::{AtomicU64, Ordering};
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("s.rdb")))
            .unwrap(),
    );
    runtime.execute_query("CREATE DOCUMENT profiles").unwrap();
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
        .unwrap();
    for writer in 0..4 {
        runtime
            .execute_query(&format!(
                "INSERT INTO profiles DOCUMENT VALUES ({{\"email\":\"u{writer}\",\"visits\":1}})"
            ))
            .unwrap();
    }
    let counts: Arc<[AtomicU64; 2]> = Arc::default();
    let start = Instant::now();
    let limit = std::time::Duration::from_secs(3);
    let threads: Vec<_> = (0..8u64)
        .map(|writer| {
            let (runtime, counts) = (runtime.clone(), counts.clone());
            std::thread::spawn(move || {
                set_current_connection_id(500 + writer);
                let mut i = 0;
                while start.elapsed() < limit {
                    i += 1;
                    let updates = writer >= 4;
                    let sql = if updates {
                        let key = writer - 4;
                        format!("UPDATE profiles SET visits = {i} WHERE email = 'u{key}'")
                    } else {
                        format!(
                            "INSERT INTO profiles DOCUMENT VALUES                              ({{\"email\":\"w{writer}-{i}\",\"visits\":1}})                              ON CONFLICT (email) DO NOTHING"
                        )
                    };
                    assert_eq!(runtime.execute_query(&sql).unwrap().affected_rows, 1);
                    counts[usize::from(updates)].fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    for (kind, count) in ["inserts", "updates"].iter().zip(counts.iter()) {
        let rate = count.load(Ordering::Relaxed) as f64 / limit.as_secs_f64();
        println!("SPEED {name}-{kind} {rate:.1}");
    }
}

#[test]
fn speed() {
    const NOTHING: &str = " ON CONFLICT (email) DO NOTHING";
    measure("one-writer-on-conflict", 1, 1500, true, NOTHING);
    measure("one-writer-plain", 1, 1500, true, "");
    measure("eight-writers-on-conflict", 8, 300, true, NOTHING);
    measure("eight-writers-plain", 8, 300, true, "");
    measure("one-writer-no-unique-index", 1, 1500, false, "");
    measure("eight-writers-no-unique-index", 8, 300, false, "");
    mixed("mixed");
}
