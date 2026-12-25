"""Makes the publication fence tell who holds it, or waits for it, longer than 0.3 s."""
import sys
path = "crates/reddb-server/src/storage/unified/store/publication_fence.rs"
s = open(path).read()


def edit(old, new, n=1):
    global s
    if s.count(old) != n:
        raise SystemExit(f"{s.count(old)} times: {old}")
    s = s.replace(old, new)


s += '''
fn tell_cpu_ms() -> u64 {
    let mut now = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) };
    now.tv_sec as u64 * 1000 + now.tv_nsec as u64 / 1_000_000
}

thread_local! {
    static TELL: RefCell<[Option<(Instant, u64)>; 2]> = const { RefCell::new([None, None]) };
}

fn tell_begin(shared: bool) {
    TELL.with(|tell| tell.borrow_mut()[usize::from(shared)] = Some((Instant::now(), tell_cpu_ms())));
}

fn tell_end(shared: bool) {
    let began = TELL.with(|tell| tell.borrow_mut()[usize::from(shared)].take());
    if let Some((began, cpu)) = began {
        tell_long(if shared { "HOLD shared" } else { "HOLD all" }, began, cpu);
    }
}

fn tell_long(what: &str, began: Instant, cpu: u64) {
    let took = began.elapsed().as_millis();
    if took < 300 {
        return;
    }
    let cpu = tell_cpu_ms() - cpu;
    let end = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |now| now.as_millis());
    let trace = std::backtrace::Backtrace::force_capture().to_string();
    let names: Vec<String> = (trace.lines())
        .filter_map(|line| line.trim().split_once(": ").map(|(_, name)| name))
        .filter(|name| name.contains("reddb") && !name.contains("publication_fence"))
        .map(|name| {
            let mut parts: Vec<&str> = name.rsplit("::").take(2).collect();
            parts.reverse();
            parts.join("::")
        })
        .take(16)
        .collect();
    eprintln!("{what} {} ms, cpu {cpu} ms, ends {end}: {}", took, names.join(" < "));
}
'''
# Taken: from the first level to the last.
edit("                fences.push(ThreadFenceState {\n                    fence_id,\n                    exclusive_depth: 1,",
     "                tell_begin(false);\n                fences.push(ThreadFenceState {\n                    fence_id,\n                    exclusive_depth: 1,")
edit("                fences.push(ThreadFenceState {\n                    fence_id,\n                    exclusive_depth: 0,",
     "                tell_begin(true);\n                fences.push(ThreadFenceState {\n                    fence_id,\n                    exclusive_depth: 0,")
edit("                entry.exclusive_depth -= 1;\n",
     "                entry.exclusive_depth -= 1;\n                if entry.exclusive_depth == 0 {\n                    tell_end(false);\n                }\n")
edit("                entry.shared_depth -= 1;\n",
     "                entry.shared_depth -= 1;\n                if entry.shared_depth == 0 {\n                    tell_end(true);\n                }\n")
# Waited for. `lock` is the first of the three with this loop.
edit("            guards[idx] = Some(slot.0.write());\n        }\n",
     "            guards[idx] = Some(slot.0.write());\n        }\n        tell_long(\"WAIT all\", waits, waits_cpu);\n")
at = s.index("        let mut guards: [Option<parking_lot::RwLockWriteGuard")
s = s[:at] + "        let (waits, waits_cpu) = (Instant::now(), tell_cpu_ms());\n" + s[at:]
edit("        let barrier_guard = self.barrier_slots[barrier_slot].0.read();\n        let stripe_guard = self.collection_stripes[stripe].0.lock();\n",
     "        let (waits, waits_cpu) = (Instant::now(), tell_cpu_ms());\n        let barrier_guard = self.barrier_slots[barrier_slot].0.read();\n        let stripe_guard = self.collection_stripes[stripe].0.lock();\n        tell_long(\"WAIT shared\", waits, waits_cpu);\n")
open(path, "w").write(s)
