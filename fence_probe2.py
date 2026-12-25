"""Counts the waits for the publication lock and who holds it. Only for a measuring build. usage: fence_probe.py SOURCE_ROOT"""
import re, sys

BASE = f"{sys.argv[1]}/crates/reddb-server/src/storage/unified/store/"

def edit(name, changes):
    text = open(BASE + name, encoding="utf-8", newline="").read()
    for old, new, times in changes:
        found = text.count(old)
        assert found == times, (name, old[:70], found, times)
        text = text.replace(old, new)
    open(BASE + name, "w", encoding="utf-8", newline="").write(text)

PROBE = '''
/// Measuring build only: who holds this lock and who waits for it.
mod probe {
    use std::collections::{HashMap, VecDeque};
    use std::panic::Location;
    use std::sync::{Mutex, OnceLock};
    use std::time::Instant;

    type At = &'static Location<'static>;
    #[derive(Default, Clone, Copy)]
    struct Sum { count: u64, nanos: u64, longest: u64 }
    impl Sum {
        fn add(&mut self, nanos: u64) {
            self.count += 1;
            self.nanos += nanos;
            self.longest = self.longest.max(nanos);
        }
    }
    #[derive(Default)]
    struct Seen {
        recent: VecDeque<(u64, u64, u64, At)>,
        holds: HashMap<At, Sum>,
        waits: HashMap<(&'static str, At, Option<At>), Sum>,
    }
    static START: OnceLock<Instant> = OnceLock::new();
    static SEEN: OnceLock<Option<Mutex<Seen>>> = OnceLock::new();

    fn name(at: At) -> String {
        format!("{}:{}", at.file().rsplit("src/").next().unwrap_or("?"), at.line())
    }

    fn seen() -> Option<&'static Mutex<Seen>> {
        SEEN.get_or_init(|| {
            let path = std::env::var("RED_FENCE_PROBE").ok()?;
            std::thread::spawn(move || loop {
                std::thread::sleep(std::time::Duration::from_millis(200));
                let Some(seen) = seen() else { continue };
                let mut lines = Vec::new();
                {
                    let seen = seen.lock().unwrap();
                    for (at, sum) in &seen.holds {
                        lines.push(format!("hold\\t-\\t{}\\t-\\t{}\\t{}\\t{}", name(*at), sum.count, sum.nanos, sum.longest));
                    }
                    for ((kind, at, by), sum) in &seen.waits {
                        let by = by.map_or("other".to_string(), name);
                        lines.push(format!("wait\\t{kind}\\t{}\\t{by}\\t{}\\t{}\\t{}", name(*at), sum.count, sum.nanos, sum.longest));
                    }
                }
                let new = format!("{path}.new");
                let _ = std::fs::write(&new, lines.join("\\n") + "\\n");
                let _ = std::fs::rename(&new, &path);
            });
            Some(Mutex::new(Seen::default()))
        })
        .as_ref()
    }

    pub(super) fn now() -> u64 {
        if seen().is_none() {
            return 0;
        }
        START.get_or_init(Instant::now).elapsed().as_nanos() as u64 + 1
    }

    /// Called before the lock is free again, so whoever waited finds it.
    pub(super) fn held(fence: u64, since: u64, at: At) {
        let (Some(seen), true) = (seen(), since > 0) else { return };
        let end = now();
        let mut seen = seen.lock().unwrap();
        seen.holds.entry(at).or_default().add(end - since);
        if end - since > 5_000_000 {
            use std::io::Write;
            let path = std::env::var("RED_FENCE_PROBE").unwrap_or_default() + ".holds";
            let clock = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |t| t.as_micros());
            if let Ok(mut file) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
                let _ = writeln!(file, "{clock}\\t{}\\t{}", (end - since) / 1000, name(at));
            }
        }
        if end - since > 20_000 {
            seen.recent.push_back((fence, since, end, at));
            if seen.recent.len() > 20_000 {
                seen.recent.pop_front();
            }
        }
    }

    /// Splits one wait among the places that held the whole store meanwhile.
    pub(super) fn waited(kind: &'static str, fence: u64, since: u64, at: At) {
        let (Some(seen), true) = (seen(), since > 0) else { return };
        let end = now();
        if end - since < 20_000 {
            return;
        }
        let mut seen = seen.lock().unwrap();
        let mut parts: HashMap<At, u64> = HashMap::new();
        for (of, from, to, by) in seen.recent.iter().rev() {
            if *to < since {
                break;
            }
            if *of == fence {
                let common = end.min(*to).saturating_sub(since.max(*from));
                if common > 0 {
                    *parts.entry(*by).or_default() += common;
                }
            }
        }
        let known: u64 = parts.values().sum();
        for (by, nanos) in parts {
            seen.waits.entry((kind, at, Some(by))).or_default().add(nanos);
        }
        let rest = (end - since).saturating_sub(known);
        if rest > 20_000 {
            seen.waits.entry((kind, at, None)).or_default().add(rest);
        }
        seen.waits.entry(("all", at, None)).or_default().add(end - since);
    }
}
'''

FENCE = "publication_fence.rs"
CALLER = "#[track_caller]\n    pub(crate) fn "
edit(FENCE, [
    ("static NEXT_FENCE_ID: AtomicU64", PROBE + "\nstatic NEXT_FENCE_ID: AtomicU64", 1),
    ("    released: bool,\n", "    released: bool,\n    probe: (u64, &'static std::panic::Location<'static>),\n", 1),
    ("released: false,", "released: false,\n            probe: (0, std::panic::Location::caller()),", 9),
    ("pub(crate) fn lock(&self)", "#[track_caller]\n    pub(crate) fn lock(&self)", 1),
    ("pub(crate) fn try_lock(&self)", "#[track_caller]\n    pub(crate) fn try_lock(&self)", 1),
    ("pub(crate) fn try_lock_for(&self", "#[track_caller]\n    pub(crate) fn try_lock_for(&self", 1),
    ("pub(crate) fn lock_collection(&self", "#[track_caller]\n    pub(crate) fn lock_collection(&self", 1),
])
text = open(BASE + FENCE, encoding="utf-8", newline="").read()

def body(start, end, change):
    global text
    a = text.index(start); b = text.index(end, a)
    text = text[:a] + change(text[a:b]) + text[b:]

def once(part, old, new):
    assert part.count(old) == 1, (old, part.count(old)); return part.replace(old, new)

def exclusive(kind):
    def change(part):
        if kind:
            part = once(part, "        let mut guards: [", "        let probe_start = probe::now();\n        let mut guards: [")
            part = once(part, "            guards[idx] = Some(slot.0.write());\n        }\n", "            guards[idx] = Some(slot.0.write());\n        }\n        probe::waited(\"store\", self.fence_id, probe_start, std::panic::Location::caller());\n")
        # The last constructor in each function is the one that really took the lock.
        at = part.rindex("probe: (0,")
        return part[:at] + "probe: (probe::now()," + part[at + len("probe: (0,"):]
    return change

body("pub(crate) fn lock(&self)", "pub(crate) fn try_lock(&self)", exclusive(True))
body("pub(crate) fn try_lock(&self)", "pub(crate) fn try_lock_for(&self", exclusive(False))
body("pub(crate) fn try_lock_for(&self", "pub(crate) fn lock_collection(&self", exclusive(False))

def shared(part):
    part = once(part, "        let barrier_guard = self.barrier_slots[barrier_slot].0.read();\n        let stripe_guard = self.collection_stripes[stripe].0.lock();\n",
        "        let probe_at = std::panic::Location::caller();\n        let probe_start = probe::now();\n        let barrier_guard = self.barrier_slots[barrier_slot].0.read();\n        probe::waited(\"store\", self.fence_id, probe_start, probe_at);\n        let probe_start = probe::now();\n        let stripe_guard = self.collection_stripes[stripe].0.lock();\n        probe::waited(\"table\", 0, probe_start, probe_at);\n")
    return part
body("pub(crate) fn lock_collection(&self", "pub(crate) fn is_owned_by_current_thread", shared)

# Both ways to let go: written down before the lock is free.
old = "            GuardKind::ExclusiveOuter(guards) => {\n"
assert text.count(old) == 2, text.count(old)
text = text.replace(old, old + "                probe::held(self.fence_id, self.probe.0, self.probe.1);\n")
open(BASE + FENCE, "w", encoding="utf-8", newline="").write(text)

edit("commit.rs", [
    ("    pub(crate) fn lock_publication_for_collection(", "    #[track_caller]\n    pub(crate) fn lock_publication_for_collection(", 1),
    ("    fn lock_publication_for_actions(", "    #[track_caller]\n    fn lock_publication_for_actions(", 1),
])
print("PROBE in place")
