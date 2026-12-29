#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::{RedDBOptions, RedDBRuntime};
use runtime_ext::RuntimeTestExt;

#[test]
fn cold_materialized_views_survive_replacement_and_drop_without_catalog_growth() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let directory = tempfile::tempdir().unwrap();
            let options = RedDBOptions::persistent(directory.path().join("views.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true);
            {
                let runtime = RedDBRuntime::with_options(options.clone()).unwrap();
                runtime.exec("CREATE TABLE orders (id INT, total INT)");
                runtime.exec("INSERT INTO orders (id, total) VALUES (1, 100)");
                runtime.exec("CREATE MATERIALIZED VIEW paid_orders AS SELECT * FROM orders");
                runtime.checkpoint().unwrap();
            }
            for cycle in 0..4 {
                let runtime = RedDBRuntime::with_options(options.clone()).unwrap();
                assert!(
                    runtime
                        .materialized_view_metadata()
                        .iter()
                        .any(|v| v.name == "paid_orders"),
                    "view missing after cold open {cycle}"
                );
                runtime.exec(
                    "CREATE OR REPLACE MATERIALIZED VIEW paid_orders AS SELECT * FROM orders",
                );
                let manager = runtime
                    .db()
                    .store()
                    .get_collection("red.materialized_view.definitions")
                    .unwrap();
                let mut count = 0;
                manager
                    .try_for_each_entity(usize::MAX, |_| {
                        count += 1;
                        true
                    })
                    .unwrap();
                assert_eq!(
                    count, 1,
                    "replacement accumulated catalog rows on cycle {cycle}"
                );
                runtime.exec("REFRESH MATERIALIZED VIEW paid_orders");
                assert_eq!(
                    runtime
                        .exec("SELECT * FROM paid_orders")
                        .result
                        .records
                        .len(),
                    1
                );
                runtime.checkpoint().unwrap();
            }
            {
                let runtime = RedDBRuntime::with_options(options.clone()).unwrap();
                runtime.exec("DROP MATERIALIZED VIEW paid_orders");
                runtime.checkpoint().unwrap();
            }
            let runtime = RedDBRuntime::with_options(options).unwrap();
            assert!(!runtime
                .materialized_view_metadata()
                .iter()
                .any(|v| v.name == "paid_orders"));
            let manager = runtime
                .db()
                .store()
                .get_collection("red.materialized_view.definitions")
                .unwrap();
            let mut count = 0;
            manager
                .try_for_each_entity(usize::MAX, |_| {
                    count += 1;
                    true
                })
                .unwrap();
            assert_eq!(count, 0, "drop must remove cold catalog records");
        })
        .unwrap()
        .join()
        .unwrap();
}
