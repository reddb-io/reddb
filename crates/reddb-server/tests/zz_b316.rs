use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::{Arc, Barrier};

/// What eight clients get for one upsert each on the same document.
#[test]
fn answers_of_concurrent_upserts() {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
    for sql in [
        "CREATE DOCUMENT profiles",
        "CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH",
    ] {
        runtime.execute_query(sql).unwrap();
    }
    let (mut stored, mut lost, mut conflict, mut other) = (0, 0, 0, 0);
    for round in 0..300 {
        let barrier = Arc::new(Barrier::new(8));
        let writers: Vec<_> = (0..8)
            .map(|_| {
                let (runtime, barrier) = (runtime.clone(), barrier.clone());
                std::thread::spawn(move || {
                    let sql = format!("INSERT INTO profiles DOCUMENT VALUES ({{\"email\":\"k{round}\",\"visits\":1}}) ON CONFLICT (email) DO UPDATE SET visits = visits + EXCLUDED.visits");
                    barrier.wait();
                    runtime.execute_query(&sql)
                })
            })
            .collect();
        for writer in writers {
            match writer.join().unwrap() {
                Ok(result) if result.affected_rows == 1 => stored += 1,
                Ok(_) => lost += 1,
                Err(error) if error.to_string().contains("serialization conflict") => conflict += 1,
                Err(error) => { other += 1; println!("B316 other {error}"); }
            }
        }
    }
    println!("B316 stored {stored} lost {lost} conflict {conflict} other {other}");
}
