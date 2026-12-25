//! B-864: where an `UPDATE` or `DELETE` of one document by its key spends its time.
use crate::runtime::index_store::MutationTestPhase;
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

#[test]
#[ignore = "a measurement"]
fn document_by_key_probe() {
    let var = |name: &str| std::env::var(name).unwrap_or_default();
    let field = var("FIELD");
    let documents: usize = var("DOCUMENTS").parse().unwrap();
    let (index, statement, disk) = (var("INDEX"), var("STATEMENT"), var("DISK"));
    let directory = tempfile::tempdir().unwrap();
    let options = if disk == "no" {
        RedDBOptions::in_memory()
    } else {
        RedDBOptions::persistent(directory.path().join("probe.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
    };
    let rt = RedDBRuntime::with_options(options).unwrap();
    let run = |sql: &str| rt.execute_query(sql).unwrap();
    run("CREATE DOCUMENT docs");
    if !index.is_empty() {
        run(&format!("CREATE {index}"));
    }
    for first in (0..documents).step_by(1_000) {
        let values: Vec<_> = (first..first + 1_000)
            .map(|k| format!(r#"({{"{field}":{k},"v":"some text"}})"#))
            .collect();
        run(&format!("INSERT INTO docs DOCUMENT VALUES {}", values.join(", ")));
    }
    if disk == "saved" {
        rt.checkpoint().unwrap();
    }
    let probes = Arc::new(AtomicUsize::new(0));
    let visits = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(AtomicUsize::new(0));
    let (p, v, s) = (probes.clone(), visits.clone(), started.clone());
    std::thread::Builder::new()
        .name("writer".into())
        .spawn(move || {
            crate::runtime::mvcc::set_current_connection_id(1_000);
            // Counted first, then timed without the hook.
            rt.index_store_ref()
                .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
                    if table == "docs" {
                        match phase {
                            MutationTestPhase::DmlTargetSelectionStarted => s.fetch_add(1, Relaxed),
                            MutationTestPhase::DmlIndexLookupStarted => p.fetch_add(1, Relaxed),
                            MutationTestPhase::DmlTargetScanCandidate => v.fetch_add(1, Relaxed),
                            _ => 0,
                        };
                    }
                })));
            let sql = |k: usize| statement.replace("<k>", &k.to_string());
            for k in 0..10 {
                assert_eq!(rt.execute_query(&sql(k)).unwrap().affected_rows, 1);
            }
            rt.index_store_ref().set_mutation_test_hook(None);
            let start = std::time::Instant::now();
            let mut done = 0;
            while done < 5_000 && start.elapsed().as_secs() < 10 {
                assert_eq!(rt.execute_query(&sql(10 + done)).unwrap().affected_rows, 1);
                done += 1;
            }
            println!(
                "PROBE documents={documents} disk={disk:?} index={index:?} statement={statement:?} ms={:.3} selections={} index_lookups={} visited={}",
                start.elapsed().as_secs_f64() * 1e3 / done as f64,
                started.load(Relaxed),
                probes.load(Relaxed),
                visits.load(Relaxed),
            );
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
#[ignore = "a measurement"]
fn unique_index_probe() {
    for (field, name) in [("k", "k"), ("k", "\"k\""), ("code", "code"), ("level", "level")] {
        for kind in ["HASH", "BTREE"] {
            let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
            rt.execute_query("CREATE DOCUMENT docs").unwrap();
            rt.execute_query(&format!("CREATE UNIQUE INDEX docs_k ON docs ({name}) USING {kind}"))
                .unwrap();
            let insert = format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"{field}":1}})"#);
            rt.execute_query(&insert).unwrap();
            let second = match rt.execute_query(&insert) {
                Ok(_) => "stored".to_string(),
                Err(error) => format!("refused: {error}"),
            };
            println!("UNIQUE name={name} kind={kind} second={second}");
        }
    }
}
