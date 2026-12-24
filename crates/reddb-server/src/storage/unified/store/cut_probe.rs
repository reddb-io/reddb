use super::super::checkpoint_wal::{CheckpointWalBatch, WalRowReferences};
use super::*;
use crate::api::GroupCommitOptions;
use crate::storage::wal::writer::CUT_SYNCS;
use std::cell::{Cell, RefCell};
use std::sync::mpsc;
use std::time::Instant;

const CLIENT_ROW: u64 = 2_000_001;
const TIMEOUT: Duration = Duration::from_secs(30);
const REOPEN: &str = "REDDB_TEST_CUT_REPLAY_ROOT";
const HEADER: u64 = reddb_file::WAL_FILE_HEADER_BYTES as u64;
const ROWS: &str = "rows";

type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);
std::thread_local! {
    static RELEASE: RefCell<Option<Gate>> = const { RefCell::new(None) };
    static READY: RefCell<Option<mpsc::Sender<()>>> = const { RefCell::new(None) };
    static TIMERS: Cell<[u64; 10]> = const { Cell::new([0; 10]) };
}

pub(super) fn record(slot: usize, start: Instant) {
    let ns = start.elapsed().as_nanos() as u64;
    TIMERS.with(|times| {
        let mut t = times.get();
        t[slot] += ns;
        times.set(t);
    });
}

// Run exactly once on the checkpoint thread, after taking every epoch.
pub(super) fn locked() -> Instant {
    let t = Instant::now();
    if let Some((start, ready)) = RELEASE.with(|s| s.take()) {
        start.send(()).unwrap();
        ready.recv_timeout(TIMEOUT).unwrap();
        record(0, t);
    }
    Instant::now()
}

// Confirm contention on the real append path before permitting the cut to proceed.
pub(super) fn about_to_read(c: &StoreCommitCoordinator) -> Option<Instant> {
    READY.with(|s| s.take()).map(|tx| {
        assert!(c.primary().queue.epoch.try_read().is_none());
        let at = Instant::now();
        tx.send(()).unwrap();
        at
    })
}

fn wall(t: Instant) -> u64 {
    t.elapsed().as_nanos() as u64
}

fn proc_io() -> [u64; 3] {
    let data = std::fs::read_to_string("/proc/thread-self/io").unwrap();
    ["rchar: ", "wchar: ", "write_bytes: "].map(|key| {
        data.lines()
            .find_map(|l| l.strip_prefix(key))
            .unwrap()
            .parse()
            .unwrap()
    })
}

fn delta(before: [u64; 3]) -> [u64; 3] {
    let after = proc_io();
    std::array::from_fn(|i| after[i].checked_sub(before[i]).unwrap())
}

fn action(id: u64, value: i64, format: u32) -> StoreWalAction {
    let mut entity = UnifiedEntity::table_row(EntityId::new(id), ROWS, id, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![Value::Integer(value)],
        vec!["n".into()],
    ));
    StoreWalAction::UpsertEntityRecord {
        collection: ROWS.into(),
        record: UnifiedStore::serialize_entity_record(&entity, None, format),
    }
}

fn proof_set(batch: CheckpointWalBatch) -> WalRowReferences {
    let mut refs = WalRowReferences::default();
    assert!(refs.remember(batch, 4 << 20));
    refs
}

fn check_proofs(
    c: &StoreCommitCoordinator,
    refs: &WalRowReferences,
    actions: &[StoreWalAction],
    first: u64,
    generation: u64,
    valid: bool,
) {
    assert_eq!(refs.row_count(), actions.len());
    for (idx, a) in actions.iter().enumerate() {
        let StoreWalAction::UpsertEntityRecord { record, .. } = a else {
            panic!("expected row")
        };
        let r = refs.get(ROWS, EntityId::new(first + idx as u64)).unwrap();
        assert_eq!(r.generation, generation);
        assert_eq!(c.checkpoint_row_matches(r, record).unwrap(), valid);
        if valid {
            assert_eq!(&c.checkpoint_row_bytes(r).unwrap(), record);
        } else {
            assert_eq!(
                c.checkpoint_row_bytes(r).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }
}

fn replay(root: &Path, n: u64, tail: u64) {
    let store = UnifiedStore::new();
    StoreCommitCoordinator::replay_read_only(&store, &root.join("prefix.wal")).unwrap();
    assert_eq!(store.get_collection(ROWS).unwrap().count(), n as usize);
    let verify = |id: u64, value: i64| {
        let e = store
            .try_get(ROWS, EntityId::new(id), usize::MAX)
            .unwrap()
            .unwrap();
        assert_eq!(e.id.raw(), id);
        assert_eq!(
            e.data.as_row().unwrap().get_field("n"),
            Some(&Value::Integer(value)),
            "row {}",
            id
        );
    };
    for id in 1..=n {
        verify(id, id as i64);
    }
    StoreCommitCoordinator::replay_read_only(&store, &root.join("active.wal")).unwrap();
    assert_eq!(store.get_collection(ROWS).unwrap().count(), n as usize + 1);
    for id in 1..=n {
        verify(id, if id <= tail { -(id as i64) } else { id as i64 });
    }
    verify(CLIENT_ROW, 7_777);
    println!("COLD_VERIFIED {n} {tail}");
}

fn run_case(n: u64, tail: u64, pass: usize) -> (u64, u64, u64) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("active.wal");
    let format = UnifiedStore::new().format_version();
    let c =
        StoreCommitCoordinator::open(&path, DurabilityMode::Strict, GroupCommitOptions::default())
            .unwrap();
    assert_eq!(c.lanes.len(), 1);
    let version = c.wal_format_version().unwrap();
    assert_eq!(version, reddb_file::WAL_FILE_VERSION_V4);
    let (volatile, dir_sync, direct) = {
        let wal = c.primary().wal.lock();
        (
            wal.fs_profile().is_volatile,
            wal.fs_profile().supports_dir_sync,
            wal.cut_write_through(),
        )
    };
    assert!(!volatile, "the comparison needs persistent storage");
    c.append_actions(&[StoreWalAction::CreateCollection { name: ROWS.into() }])
        .unwrap();
    let rows = |lo| {
        (lo..lo + 1000u64)
            .map(|id| action(id, id as i64, format))
            .collect::<Vec<_>>()
    };
    let first = rows(1);
    let original = proof_set(c.append_checkpoint_actions(&first).unwrap());
    for offset in (1000..n).step_by(1000) {
        c.append_actions(&rows(offset + 1)).unwrap();
    }
    c.force_sync().unwrap();
    let t = Instant::now();
    let cut = c.checkpoint_boundary();
    let boundary_ns = wall(t);
    let prefix_bytes = cut.primary_end();
    let generation = cut.generation;
    assert_eq!(c.primary().wal.lock().durable_lsn(), prefix_bytes);
    check_proofs(&c, &original, &first, 1, generation, true);
    // Independent recovery base for this WAL-only test. No writer runs during the copy.
    let copied = std::fs::copy(&path, dir.path().join("prefix.wal")).unwrap();
    assert!(copied >= prefix_bytes);
    let changed: Vec<_> = (1..=tail)
        .map(|id| action(id, -(id as i64), format))
        .collect();
    let old_tail = if tail == 0 {
        None
    } else {
        let old = proof_set(c.append_checkpoint_actions(&changed).unwrap());
        check_proofs(&c, &old, &changed, 1, generation, true);
        Some(old)
    };
    let before_end = c.checkpoint_boundary().primary_end();
    let tail_bytes = before_end - prefix_bytes;
    assert_eq!(tail_bytes == 0, tail == 0);
    assert_eq!(c.primary().wal.lock().durable_lsn(), before_end);
    let frame_bytes = |pos| {
        use std::os::unix::fs::FileExt;
        let mut raw = vec![0; usize::try_from(tail_bytes).unwrap()];
        std::fs::File::open(&path)
            .unwrap()
            .read_exact_at(&mut raw, pos)
            .unwrap();
        raw
    };
    let retained_before = frame_bytes(prefix_bytes);
    let foreground = [action(CLIENT_ROW, 7_777, format)];
    let (start, go) = mpsc::channel::<()>();
    let (ready, ack) = mpsc::channel::<()>();
    let (prepared, prepared_rx) = mpsc::channel::<()>();
    let (observed, total_ns, checkpoint_io, checkpoint_sync, times) = std::thread::scope(|scope| {
        let coord = &c;
        let request = &foreground;
        let handle = scope.spawn(move || {
            READY.with(|slot| *slot.borrow_mut() = Some(ready));
            CUT_SYNCS.set([0; 4]);
            TIMERS.set([0; 10]);
            let baseline = proc_io();
            prepared.send(()).unwrap();
            go.recv_timeout(TIMEOUT).unwrap();
            let t = Instant::now();
            let result = coord.append_checkpoint_actions(request).unwrap();
            let latency = wall(t);
            (
                result,
                latency,
                TIMERS.get()[8],
                TIMERS.get()[9],
                delta(baseline),
                CUT_SYNCS.get(),
            )
        });
        prepared_rx.recv_timeout(TIMEOUT).unwrap();
        RELEASE.with(|slot| *slot.borrow_mut() = Some((start, ack)));
        CUT_SYNCS.set([0; 4]);
        TIMERS.set([0; 10]);
        let baseline = proc_io();
        let t = Instant::now();
        c.truncate_through(cut, true).unwrap();
        let total = wall(t);
        let bytes = delta(baseline);
        let sync = CUT_SYNCS.get();
        let times = TIMERS.get();
        (handle.join().unwrap(), total, bytes, sync, times)
    });
    let (batch, client_ns, gate_ns, fg_flush_ns, client_io, client_sync) = observed;
    let [handshake_ns, held_ns, reset_ns, open_ns, walk_ns, flush_ns, rename_ns, dir_ns, _, _] =
        times;
    assert_eq!(retained_before, frame_bytes(HEADER));
    assert!(fg_flush_ns > 0);
    assert!(gate_ns > 0 && client_ns >= gate_ns && total_ns >= held_ns + handshake_ns);
    assert_eq!(walk_ns > 0, tail != 0);
    assert_eq!(rename_ns > 0, tail != 0);
    assert_eq!(reset_ns > 0, tail == 0);
    let current = c.checkpoint_boundary();
    let end = current.primary_end();
    assert_eq!(current.generation, generation + 1);
    assert_eq!(c.primary().wal.lock().durable_lsn(), end);
    check_proofs(&c, &original, &first, 1, generation, false);
    if let Some(old) = old_tail {
        check_proofs(&c, &old, &changed, 1, generation, false);
    }
    let fresh = proof_set(batch);
    check_proofs(
        &c,
        &fresh,
        &foreground,
        CLIENT_ROW,
        current.generation,
        true,
    );

    let frames = WalReader::open(&path)
        .unwrap()
        .iter()
        .collect::<io::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(frames.len(), if tail == 0 { 1 } else { 2 });
    assert_eq!(frames[0].0, HEADER);
    for (i, (offset, frame)) in frames.iter().enumerate() {
        let WalRecord::TxCommitBatch { actions, .. } = frame else {
            panic!("unexpected frame")
        };
        let next = frames.get(i + 1).map_or(end, |(lsn, _)| *lsn);
        let (expected, id): (&[StoreWalAction], u64) = if i == 0 && tail > 0 {
            assert_eq!(next - *offset, tail_bytes);
            (&changed, 1)
        } else {
            (&foreground, CLIENT_ROW)
        };
        assert_eq!(
            actions,
            &expected.iter().map(|a| a.encode()).collect::<Vec<_>>()
        );
        let rebuilt = proof_set(CheckpointWalBatch::replayed(
            *offset..next,
            actions,
            current.generation,
        ));
        check_proofs(&c, &rebuilt, expected, id, current.generation, true);
    }
    let client_bytes = end - HEADER - tail_bytes;
    assert!(client_bytes > 0);
    drop(c);
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "storage::unified::store::commit::cut_probe::measure_boundary_and_replay",
            "--nocapture",
        ])
        .env(REOPEN, dir.path())
        .env("REDDB_TEST_CUT_N", n.to_string())
        .env("REDDB_TEST_CUT_TAIL", tail.to_string())
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && out.contains(&format!("COLD_VERIFIED {n} {tail}")),
        "{out} {}",
        String::from_utf8_lossy(&child.stderr)
    );
    let [rchar, wchar, written] = checkpoint_io;
    let [fg_rchar, fg_wchar, fg_written] = client_io;
    let [fsyncs, fsync_ns, fdatasyncs, fdatasync_ns] = checkpoint_sync;
    let [fg_fsyncs, fg_fsync_ns, fg_fdatasyncs, fg_fdatasync_ns] = client_sync;
    println!("CUT pass={pass} n={n} tail={tail} version={version} dir_supported={} write_through={} prefix_bytes={prefix_bytes} physical_before={copied} tail_bytes={tail_bytes} client_bytes={client_bytes} boundary_ns={boundary_ns} total_ns={total_ns} handshake_ns={handshake_ns} held_ns={held_ns} reset_ns={reset_ns} open_ns={open_ns} walk_ns={walk_ns} flush_ns={flush_ns} rename_ns={rename_ns} dir_ns={dir_ns} fsyncs={fsyncs} fsync_ns={fsync_ns} fdatasyncs={fdatasyncs} fdatasync_ns={fdatasync_ns} rchar={rchar} wchar={wchar} written={written} client_ns={client_ns} gate_ns={gate_ns} fg_flush_ns={fg_flush_ns} fg_rchar={fg_rchar} fg_wchar={fg_wchar} fg_written={fg_written} fg_fsyncs={fg_fsyncs} fg_fsync_ns={fg_fsync_ns} fg_fdatasyncs={fg_fdatasyncs} fg_fdatasync_ns={fg_fdatasync_ns} stale={} rebuilt={} replay={}", u8::from(dir_sync), u8::from(direct), 1000 + tail, tail + 1, n + 1);
    (prefix_bytes, tail_bytes, client_bytes)
}

#[test]
fn measure_boundary_and_replay() {
    if let Some(root) = std::env::var_os(REOPEN) {
        let value = |key| std::env::var(key).unwrap().parse::<u64>().unwrap();
        return replay(
            Path::new(&root),
            value("REDDB_TEST_CUT_N"),
            value("REDDB_TEST_CUT_TAIL"),
        );
    }
    let mut tail_len = None;
    let mut client_len = None;
    for (j, n) in [20_000, 200_000, 1_000_000].into_iter().enumerate() {
        let mut prefix = None;
        let order = if j == 1 {
            [32, 0, 0, 32]
        } else {
            [0, 32, 32, 0]
        };
        for (pass, tail) in order.into_iter().enumerate() {
            let (cut, bytes, appended) = run_case(n, tail, pass);
            assert_eq!(*prefix.get_or_insert(cut), cut);
            assert_eq!(*client_len.get_or_insert(appended), appended);
            if tail > 0 {
                assert_eq!(*tail_len.get_or_insert(bytes), bytes);
            }
        }
    }
    println!("ALL_CUT_CASES_VERIFIED 12");
}
