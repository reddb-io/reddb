use reddb_server::{RedDBOptions, RedDBRuntime};
#[test]
fn verify_folder() {
    let Some(path) = std::env::var_os("REDDB_VERIFY_FOLDER") else { return };
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(std::path::PathBuf::from(path)).with_memory_budget(256 * 1024 * 1024).with_bounded_disk_residency(true),
    )
    .expect("open");
    // First the state as the server left it, then after one more checkpoint.
    for turn in 0..2 {
        let findings = runtime.verify_persisted_indexes("t").expect("comparison");
        assert!(findings.is_empty(), "turn {turn}: {findings:?}");
        runtime.checkpoint().expect("checkpoint");
    }
    println!("INDEXES RIGHT");
}
