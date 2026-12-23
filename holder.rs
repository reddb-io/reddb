
/// Throwaway: who keeps the file after the server is closed?
#[test]
fn throwaway_who_holds_the_file() {
    let _turn = captured();
    for round in 0..20 {
        let dir = tempfile::tempdir().expect("fixture directory");
        let path = dir.path().join("holder.rdb");
        let runtime = published_table(&path);
        let manager = runtime.db().store().get_collection("c").expect("c");
        let store = std::sync::Arc::downgrade(&runtime.db().store());
        assert!(runtime.graceful_shutdown(false).expect("shutdown").final_checkpoint);
        drop(runtime);
        let free = || std::fs::File::open(&path).expect("open").try_lock_shared().is_ok();
        let before = (store.strong_count(), std::sync::Arc::strong_count(&manager), free());
        drop(manager);
        println!("HOLDER round {round} store refs {} manager refs {} free before {} after {}", before.0, before.1, before.2, free());
    }
}
