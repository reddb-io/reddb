"""diag3.py ROOT   Writes one line for each wait of 20 ms or more at the checkpoint gate: when it ended, how long, how it ended, whether the waiter held the fence.
With STACKS=<folder> a checkpoint waits up to 20 s instead of 250 ms and writes the stack of every thread after one second. Fits a tree with or without B-979."""
import sys
r = sys.argv[1] + "/crates/reddb-server/src/"
def read(name): return open(r + name, encoding="utf-8").read()
def write(name, t): open(r + name, "w", encoding="utf-8").write(t)
name = "storage/unified/store/publication_fence.rs"; t = read(name)
if "fn any_held_by_this_thread" not in t:
    write(name, t + "\npub(crate) fn any_held_by_this_thread() -> bool {\n    THREAD_FENCES.with(|cell| !cell.borrow().is_empty())\n}\n")
name = "runtime/index_store.rs"; t = read(name)
def edit(a, b):
    global t
    assert t.count(a) == 1, (t.count(a), a); t = t.replace(a, b)
edit("            .admit_checkpoint(CHECKPOINT_ADMISSION_WAIT)\n", "            .admit_checkpoint(checkpoint_wait())\n")
edit("struct CheckpointGate {\n", '''struct CheckpointGate {
''')
edit("impl CheckpointGate {\n", '''fn stacks_folder() -> Option<&'static str> {
    static F: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    F.get_or_init(|| std::env::var("STACKS").ok()).as_deref()
}
fn checkpoint_wait() -> std::time::Duration {
    if stacks_folder().is_some() { std::time::Duration::from_secs(20) } else { CHECKPOINT_ADMISSION_WAIT }
}
fn write_stacks() {
    static N: AtomicUsize = AtomicUsize::new(0);
    let n = N.fetch_add(1, Ordering::SeqCst);
    let (Some(dir), true) = (stacks_folder(), n < 12) else { return };
    let Ok(out) = std::fs::File::create(format!("{dir}/stacks-{n}.txt")) else { return };
    let _ = std::process::Command::new("sudo")
        .args(["-n", "gdb", "-p", &std::process::id().to_string(), "-batch", "-ex", "set pagination off", "-ex", "thread apply all bt 60"])
        .stdin(std::process::Stdio::null()).stdout(out).stderr(std::process::Stdio::null()).status();
}
fn note_wait(who: &str, since: std::time::Instant, got: bool) {
    let ms = since.elapsed().as_millis();
    if ms < 20 { return }
    let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis());
    let fence = crate::storage::unified::store::publication_fence::any_held_by_this_thread();
    eprintln!("GATE at={at} who={who} ms={ms} got={got} fence={fence}");
}

impl CheckpointGate {
''')
# a statement
edit('''            while state.checkpoint {
                if self.changed.wait_until(&mut state, deadline).timed_out() {
                    break;
                }
            }
''', '''            let since = std::time::Instant::now();
            let mut got = true;
            while state.checkpoint {
                if self.changed.wait_until(&mut state, deadline).timed_out() {
                    got = false;
                    break;
                }
            }
            note_wait("statement", since, got);
''')
# a checkpoint
edit('''        while state.mutations != 0 {
            if self.changed.wait_until(&mut state, deadline).timed_out() {
                state.checkpoint = false;
''', '''        let since = std::time::Instant::now();
        let soon = since + std::time::Duration::from_secs(1);
        let mut written = false;
        while state.mutations != 0 {
            if self.changed.wait_until(&mut state, if written { deadline } else { deadline.min(soon) }).timed_out() {
                if !written && soon < deadline {
                    written = true;
                    drop(state);
                    write_stacks();
                    state = self.state.lock();
                    continue;
                }
                note_wait("checkpoint", since, false);
                state.checkpoint = false;
''')
edit('''        drop(state);
        HOLDS_CHECKPOINT_GATE.with(|holds| holds.set(true));
''', '''        drop(state);
        note_wait("checkpoint", since, true);
        HOLDS_CHECKPOINT_GATE.with(|holds| holds.set(true));
''')
write(name, t)
