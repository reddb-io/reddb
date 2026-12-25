"""memory_hand.py ROOT: adds the small test with short memory; for a throwaway run, on old and new code."""
from pathlib import Path
import sys

p = Path(sys.argv[1]) / "crates/reddb-server/src/storage/unified/store/checkpoint_reader_deferral_test.rs"
t = p.read_text(encoding="utf-8")
# Only the exchange branches take a checkpoint because of a long log. Not here.
own = "    LOG_LIMIT_IGNORED.with(|ignored| ignored.set(true));\n" if "use super::LOG_LIMIT_IGNORED;" in t else ""
other = own.replace("    ", "            ", 1)
t = t.rstrip("\n") + """

/// By hand: rows are loaded until memory is short, while a read of another
/// table lasts 20 s.
#[test]
fn by_hand_a_load_with_short_memory_beside_a_long_read() {
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = open(&directory.path().join("store.rdb"));
""" + own + """    prepare(&runtime);
    let began = Instant::now();
    let scan = HeldScan::start(&runtime, Some(Duration::from_secs(20)));
    let stop = Arc::new(AtomicBool::new(false));
    let other = {
        let (runtime, stop) = (runtime.clone(), Arc::clone(&stop));
        std::thread::spawn(move || {
""" + other + """            let mut longest = (Duration::ZERO, Duration::ZERO);
            let mut id = 1_000_000;
            while !stop.load(Ordering::Acquire) {
                let at = began.elapsed();
                let started = Instant::now();
                if let Err(error) = runtime.execute_query(&format!(
                    "INSERT INTO side (id, score, payload) VALUES ({id}, 1, 'other')"
                )) {
                    println!("BY HAND, other after {:?}: {error}", started.elapsed());
                }
                longest = longest.max((started.elapsed(), at));
                id += 1;
                std::thread::sleep(Duration::from_millis(50));
            }
            longest
        })
    };
    let store = runtime.db().store();
    let payload = "x".repeat(4_000);
    let mut longest = (Duration::ZERO, Duration::ZERO, 0, 0);
    for batch in 0..60_i64 {
        if began.elapsed() > Duration::from_secs(40) {
            break;
        }
        let values = (batch * 128..(batch + 1) * 128)
            .map(|id| format!("({id}, 1, '{payload}')"))
            .collect::<Vec<_>>()
            .join(",");
        let at = began.elapsed();
        let resident = store.segment_memory_bytes();
        let started = Instant::now();
        if let Err(error) = runtime.execute_query(&format!(
            "INSERT INTO side (id, score, payload) VALUES {values}"
        )) {
            println!("BY HAND, batch {batch} after {:?}: {error}", started.elapsed());
        }
        longest = longest.max((started.elapsed(), at, batch, resident));
    }
    stop.store(true, Ordering::Release);
    let other = other.join().expect("other writer");
    scan.release();
    println!(
        "BY HAND, short memory: the read lasts 20 s. Longest INSERT of the load {:?}, begun at {:?}, batch {}, {} bytes of rows in memory of {:?}. Longest of another connection {:?}, begun at {:?}",
        longest.0, longest.1, longest.2, longest.3, store.config().resident_memory_bytes_max, other.0, other.1
    );
    assert!(
        longest.0 < Duration::from_secs(10) && other.0 < Duration::from_secs(10),
        "a read holds the writers: {longest:?}, {other:?}"
    );
}
"""
t = t.rstrip("\n") + """

/// By hand: a checkpoint that may leave tables for later finds the log over
/// its bound, while a read of a changed table lasts 20 s.
#[test]
fn by_hand_a_periodic_checkpoint_with_a_long_log_beside_a_long_read() {
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = open(&directory.path().join("store.rdb"));
    prepare(&runtime);
    let scan = HeldScan::start(&runtime, Some(Duration::from_secs(20)));
    let other = {
        let runtime = runtime.clone();
        std::thread::spawn(move || {
""" + other + """            std::thread::sleep(Duration::from_secs(2));
            let started = Instant::now();
            let answer = runtime
                .execute_query("INSERT INTO side (id, score, payload) VALUES (2, 1, 'other')")
                .map(|_| ());
            (started.elapsed(), answer)
        })
    };
    set_reader_deferral_wal_bytes_max_for_test(1);
    let started = Instant::now();
    let deferred = runtime.checkpoint_deferring_read_collections();
    let own = started.elapsed();
    set_reader_deferral_wal_bytes_max_for_test(0);
    let (other, answer) = other.join().expect("other writer");
    scan.release();
    println!(
        "BY HAND, periodic: the read lasts 20 s. The checkpoint took {own:?} and left {deferred:?}. The INSERT of another connection took {other:?}: {answer:?}"
    );
    assert!(
        other < Duration::from_secs(10),
        "a read holds the writers: {other:?}"
    );
}
"""
p.write_text(t, encoding="utf-8", newline="\n")
