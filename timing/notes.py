"""save_notes.py ROOT [old|hand]: only for a throwaway run.

No word: adds the small test, and notes each save and each first base in $SAVE_NOTES.
hand: only adds the small test. old: statements of the scenario may take checkpoints again."""
from pathlib import Path
import re, sys

src = Path(sys.argv[1]) / "crates/reddb-server/src"
TEST = "storage/unified/store/checkpoint_reader_deferral_test.rs"
IGNORED = "LOG_LIMIT_IGNORED.with(|ignored| ignored.set(true));\n"


def edit(name, pairs):
    p = src / name
    t = p.read_text(encoding="utf-8")
    for a, b in pairs:
        assert t.count(a) == 1, (name, t.count(a), a[:80])
        t = t.replace(a, b)
    p.write_text(t, encoding="utf-8", newline="\n")


if "old" in sys.argv[2:]:
    edit(TEST, [
        ("    " + IGNORED + "    let runtime = open_profile(", "    let runtime = open_profile("),
        ("                " + IGNORED + "                let mut log", "                let mut log"),
    ])
    sys.exit()

HAND = """
/// By hand: the log is over its bound while a read of another table lasts 20 s.
#[test]
fn by_hand_a_statement_beside_a_long_read_and_a_long_log() {
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = open(&directory.path().join("store.rdb"));
    prepare(&runtime);
    let scan = HeldScan::start(&runtime, Some(Duration::from_secs(20)));
    let other = {
        let runtime = runtime.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(2));
            let began = Instant::now();
            runtime
                .execute_query("INSERT INTO side (id, score, payload) VALUES (2, 1, 'other')")
                .expect("other insert");
            began.elapsed()
        })
    };
    std::thread::sleep(Duration::from_millis(20));
    set_reader_deferral_wal_bytes_max_for_test(1);
    let began = Instant::now();
    runtime
        .execute_query("INSERT INTO side (id, score, payload) VALUES (1, 1, 'own')")
        .expect("insert");
    let own = began.elapsed();
    set_reader_deferral_wal_bytes_max_for_test(0);
    let other = other.join().expect("other writer");
    scan.release();
    println!("BY HAND the read lasts 20 s: this INSERT took {own:?}, the one of another connection {other:?}");
    assert!(
        own < Duration::from_secs(10) && other < Duration::from_secs(10),
        "a read holds the writers: {own:?}, {other:?}"
    );
}
"""
p = src / TEST
p.write_text(p.read_text(encoding="utf-8").rstrip("\n") + "\n" + HAND, encoding="utf-8", newline="\n")
if "hand" in sys.argv[2:]:
    sys.exit()

edit("runtime/impl_catalog_accessors.rs", [(
    """        on_cut_complete: impl FnOnce(),
    ) -> RedDBResult<()> {
        let started = std::time::Instant::now();
""", """        on_cut_complete: impl FnOnce(),
    ) -> RedDBResult<()> {
        let started = std::time::Instant::now();
        let _noted = {
            let store = self.inner.db.snapshot().store();
            crate::save_notes::begin(
                is_volume_delta,
                format!(
                    "{deferral:?}, holds the store lock {}, log {} of {}, rows in memory {} of {:?}",
                    store.vault_publication_lock.is_owned_by_current_thread(),
                    store.wal_bytes(),
                    store.reader_deferral_wal_bytes_max(),
                    store.segment_memory_bytes(),
                    store.config().resident_memory_bytes_max
                ),
            )
        };
""")])
edit("runtime/memory_admission.rs", [(
    """        let collections_count = handoffs.len();
        for handoff in &handoffs {
""", """        let collections_count = handoffs.len();
        for handoff in &handoffs {
            crate::save_notes::asked_by(&handoff.collection);
"""), (
    """        if let Some(trigger) = outgrowing.as_mut() {
            trigger.mark_started();
        }
""", """        if let Some(trigger) = outgrowing.as_mut() {
            crate::save_notes::asked_by(&trigger.collection);
            trigger.mark_started();
        }
""")])
edit("storage/unified/store/impl_pages.rs", [(
    """                        let _timing = CheckpointPhase::start("install_backing", name);
""", """                        let _timing = CheckpointPhase::start("install_backing", name);
                        if !reservations.contains_key(name) && !manager.has_backing() {
                            crate::save_notes::first_base(name);
                        }
""")])
lib = src / "lib.rs"
t = lib.read_text(encoding="utf-8")
t = t.rstrip("\n") + r"""

pub(crate) mod save_notes {
    use std::cell::{Cell, RefCell};
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};
    static SAVES: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        static SAVE: Cell<u64> = const { Cell::new(0) };
        static ASKED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
        static CAUSE: RefCell<String> = const { RefCell::new(String::new()) };
    }
    fn note(line: String) {
        let Some(path) = std::env::var_os("SAVE_NOTES") else {
            return;
        };
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path);
        let test = std::env::args()
            .skip(1)
            .find(|a| a.contains("::"))
            .unwrap_or_default();
        let test = test.rsplit("::").next().unwrap_or_default().to_owned();
        let at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |at| at.as_secs_f64());
        if let Ok(mut file) = file {
            let line = format!("{at:.3} process {} {test}: {line}\n", std::process::id());
            let _ = file.write_all(line.as_bytes());
        }
    }
    pub(crate) fn asked_by(table: &str) {
        ASKED.with(|asked| asked.borrow_mut().push(table.to_owned()));
    }
    /// Notes the end of a save.
    pub(crate) struct Noted(u64, std::time::Instant);
    impl Drop for Noted {
        fn drop(&mut self) {
            note(format!("save {} ends after {:?}", self.0, self.1.elapsed()));
        }
    }
    pub(crate) fn begin(by_volume: bool, state: String) -> Noted {
        let save = SAVES.fetch_add(1, Ordering::Relaxed) + 1;
        SAVE.with(|current| current.set(save));
        let asked = ASKED.with(|asked| std::mem::take(&mut *asked.borrow_mut()));
        let cause = if by_volume {
            format!("by volume, for {asked:?}")
        } else {
            format!("not by volume, for {asked:?}")
        };
        let thread = std::thread::current().id();
        note(format!("save {save} begins, {cause}, {thread:?}, {state}"));
        CAUSE.with(|kept| *kept.borrow_mut() = cause);
        Noted(save, std::time::Instant::now())
    }
    pub(crate) fn first_base(table: &str) {
        let save = SAVE.with(Cell::get);
        CAUSE.with(|cause| {
            note(format!(
                "table {table} gets its first base from save {save}, {}",
                cause.borrow()
            ))
        });
    }
}
"""
lib.write_text(t, encoding="utf-8", newline="\n")
