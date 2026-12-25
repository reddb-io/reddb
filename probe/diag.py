"""diag.py ROOT [old]: a checkpoint waits 20 s at the gate instead of 250 ms and writes every thread's stack after one second. old: without the fix."""
import sys
r = sys.argv[1] + "/crates/reddb-server/src/runtime/"
def edit(name, a, b):
    t = open(r + name, encoding="utf-8").read(); assert t.count(a) == 1, (name, t.count(a), a); open(r + name, "w", encoding="utf-8").write(t.replace(a, b))
edit("index_store.rs", "const CHECKPOINT_ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_millis(250);", '''const CHECKPOINT_ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_secs(20);
fn write_stacks() {
    static N: AtomicUsize = AtomicUsize::new(0);
    let n = N.fetch_add(1, Ordering::SeqCst);
    let (Ok(dir), true) = (std::env::var("STACKS"), n < 12) else { return };
    let Ok(out) = std::fs::File::create(format!("{dir}/stacks-{n}.txt")) else { return };
    let _ = std::process::Command::new("sudo")
        .args(["-n", "gdb", "-p", &std::process::id().to_string(), "-batch", "-ex", "set pagination off", "-ex", "thread apply all bt 60"])
        .stdin(std::process::Stdio::null()).stdout(out).stderr(std::process::Stdio::null()).status();
}''')
edit("index_store.rs", '''        while state.mutations != 0 {
            if self.changed.wait_until(&mut state, deadline).timed_out() {
''', '''        let soon = std::time::Instant::now() + std::time::Duration::from_secs(1);
        let mut written = false;
        while state.mutations != 0 {
            if self.changed.wait_until(&mut state, if written { deadline } else { soon }).timed_out() {
                if !written {
                    written = true;
                    drop(state);
                    write_stacks();
                    state = self.state.lock();
                    continue;
                }
''')
if "old" in sys.argv[2:]: edit("impl_fast_path.rs", "        let _admission = idx_store.admit_mutation();\n        let rmw_lock = self.inner.rmw_locks.lock_row(&plan.table, logical_id);", "        let rmw_lock = self.inner.rmw_locks.lock_row(&plan.table, logical_id);")
