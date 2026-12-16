use std::sync::{Mutex, MutexGuard};

use reddb::{RedDBOptions, RedDBRuntime};

static TIER_STATE_LOCK: Mutex<()> = Mutex::new(());

pub fn tier_state_lock() -> MutexGuard<'static, ()> {
    TIER_STATE_LOCK
        .lock()
        .unwrap_or_else(|err| err.into_inner())
}

pub fn open_in_memory(context: &str) -> RedDBRuntime {
    let _guard = tier_state_lock();
    RedDBRuntime::in_memory().unwrap_or_else(|err| panic!("{context}: {err:?}"))
}

pub fn open_runtime_with_options(options: RedDBOptions, context: &str) -> RedDBRuntime {
    let _guard = tier_state_lock();
    RedDBRuntime::with_options(options).unwrap_or_else(|err| panic!("{context}: {err:?}"))
}

// Every runtime open can change process-global layout defaults, even in
// unrelated tests in the same integration binary.
pub fn ran_in_clean_process() -> bool {
    const CHILD: &str = "REDDB_TIER_TEST_CHILD";
    let thread = std::thread::current();
    let name = thread.name().expect("named test thread");
    if std::env::var(CHILD).as_deref() == Ok(name) {
        return false;
    }
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", name])
        .env(CHILD, name)
        .env_remove("REDDB_META_JSON_SIDECAR")
        .env_remove("REDDB_SEQN_JOURNAL")
        .env_remove("REDDB_SEQN_JOURNAL_RETENTION")
        .env_remove("REDDB_SHM_PROVISION")
        .env_remove("REDDB_FOLD_DWB_INTO_WAL")
        .output()
        .expect("run isolated tier test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{name}: {stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    true
}
