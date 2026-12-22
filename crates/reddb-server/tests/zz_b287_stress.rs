use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::collections::BTreeMap;
use std::sync::{Arc, Barrier, Mutex};
use std::time::Instant;

fn stress(name: &str, versioned: bool, transactions: bool) {
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("s.rdb")))
            .unwrap(),
    );
    runtime.execute_query("CREATE DOCUMENT profiles").unwrap();
    runtime
        .execute_query("CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH")
        .unwrap();
    if versioned {
        runtime.vcs_set_versioned("profiles", true).unwrap();
    }
    let seen: Arc<Mutex<BTreeMap<String, usize>>> = Arc::default();
    static KINDS: [&str; 8] = [
        "nothing", "update", "nothing", "update", "plain", "set", "delete", "maintain",
    ];
    let barrier = Arc::new(Barrier::new(KINDS.len()));
    let start = Instant::now();
    let threads: Vec<_> = KINDS
        .iter()
        .enumerate()
        .map(|(thread, kind)| {
            let (runtime, barrier, seen) = (runtime.clone(), barrier.clone(), seen.clone());
            std::thread::spawn(move || {
                set_current_connection_id(500 + thread as u64);
                barrier.wait();
                for i in 0..300usize {
                    let key = i % 5;
                    let row = format!(
                        "INSERT INTO profiles DOCUMENT VALUES ({{\"email\":\"k{key}\",\"visits\":1}})"
                    );
                    let sql = match *kind {
                        "nothing" => format!("{row} ON CONFLICT (email) DO NOTHING"),
                        "update" => format!(
                            "{row} ON CONFLICT (email) DO UPDATE SET visits = visits + EXCLUDED.visits"
                        ),
                        "plain" => row,
                        "set" => format!("UPDATE profiles SET visits = 0 WHERE email = 'k{key}'"),
                        "delete" => format!("DELETE FROM profiles WHERE email = 'k{key}'"),
                        _ if i % 10 == 0 => {
                            let _ = runtime.checkpoint();
                            continue;
                        }
                        _ if i % 10 == 5 => {
                            "CREATE INDEX visits_idx ON profiles (visits) USING HASH".into()
                        }
                        _ if i % 10 == 9 => "DROP INDEX visits_idx ON profiles".into(),
                        _ => "SELECT email, visits FROM profiles".into(),
                    };
                    let explicit = transactions && thread % 2 == 0 && i % 3 == 0;
                    if explicit {
                        let _ = runtime.execute_query("BEGIN");
                    }
                    let outcome = match runtime.execute_query(&sql) {
                        Ok(_) => "ok".to_string(),
                        Err(error) => {
                            let text = error.to_string();
                            let text: String =
                                text.chars().filter(|c| !c.is_ascii_digit()).take(110).collect();
                            text
                        }
                    };
                    if explicit {
                        let end = if i % 2 == 0 { "COMMIT" } else { "ROLLBACK" };
                        let _ = runtime.execute_query(end);
                    }
                    *seen.lock().unwrap().entry(format!("{kind}: {outcome}")).or_default() += 1;
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    println!("STRESS {name} took {:?}", start.elapsed());
    for (outcome, count) in seen.lock().unwrap().iter() {
        println!("STRESS {name} {count:5} {outcome}");
    }
    let rows = runtime.execute_query("SELECT email FROM profiles").unwrap();
    let mut keys: Vec<String> = rows
        .result
        .records
        .iter()
        .map(|row| row.get("email").unwrap().display_string())
        .collect();
    keys.sort();
    let all = keys.len();
    keys.dedup();
    assert_eq!(keys.len(), all, "one row for each key");
}

#[test]
fn stress_plain() {
    stress("plain", false, false);
}

#[test]
fn stress_versioned() {
    stress("versioned", true, false);
}

#[test]
fn stress_plain_with_transactions() {
    stress("plain+tx", false, true);
}

#[test]
fn stress_versioned_with_transactions() {
    stress("versioned+tx", true, true);
}
