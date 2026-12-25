"""Test only: a copy of lock_api that notes who waited for a lock, where and how long. Run after `cargo fetch`."""
import glob, os, re, shutil, sys
home = os.environ.get("CARGO_HOME", os.path.expanduser("~/.cargo")); src = glob.glob(home + "/registry/src/*/lock_api-0.4.14")
assert src, "no source"; to = os.path.abspath("../lock_api"); shutil.rmtree(to, True); shutil.copytree(src[0], to); n = 0
def edit(name, pairs):
    global n
    p = f"{to}/src/{name}"; t = open(p, newline="").read()
    for call, attempt in pairs: t, k = re.subn(rf"self\.raw\.{call}\(\);", f"crate::waits::taken(self.raw.{attempt}(), || self.raw.{call}());", t); assert k, (name, call); n += k
    open(p, "w", newline="").write(t)
edit("mutex.rs", [("lock", "try_lock")]); edit("remutex.rs", [("lock", "try_lock")])
edit("rwlock.rs", [("lock_shared", "try_lock_shared"), ("lock_exclusive", "try_lock_exclusive"), ("lock_shared_recursive", "try_lock_shared_recursive")])
open(to + "/src/lib.rs", "a").write("\n/// Test only.\npub mod waits;\n")
open(to + "/src/waits.rs", "w").write('''//! Test only: the waits for every lock, by the place that waits.
#![allow(missing_docs)]
extern crate std;
use std::cell::Cell;
use std::panic::Location;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::{format, string::String, time::Instant, vec::Vec};
const N: usize = 2048;
struct Slot { at: AtomicUsize, n: [AtomicU64; 4], ns: [AtomicU64; 4] }
static SLOTS: [Slot; N] = [const { Slot { at: AtomicUsize::new(0), n: [const { AtomicU64::new(0) }; 4], ns: [const { AtomicU64::new(0) }; 4] } }; N];
std::thread_local! { static KIND: Cell<usize> = const { Cell::new(0) }; }
/// 1 = a read on a worker, 2 = a write, 3 = a read on a blocking thread, 0 = everything else.
pub fn kind(k: usize) { let _ = KIND.try_with(|c| c.set(k)); }
#[inline]
#[track_caller]
pub(crate) fn taken(got: bool, lock: impl FnOnce()) { if !got { wait(Location::caller(), lock) } }
#[cold]
fn wait(at: &'static Location<'static>, lock: impl FnOnce()) {
    let t = Instant::now();
    lock();
    let ns = t.elapsed().as_nanos() as u64;
    let k = KIND.try_with(Cell::get).unwrap_or(0) & 3;
    let p = at as *const _ as usize;
    for i in 0..N {
        let s = &SLOTS[(p / 8 + i) % N];
        let have = s.at.load(Relaxed);
        if have == p || (have == 0 && match s.at.compare_exchange(0, p, Relaxed, Relaxed) { Ok(_) => true, Err(x) => x == p }) {
            s.n[k].fetch_add(1, Relaxed);
            s.ns[k].fetch_add(ns, Relaxed);
            return;
        }
    }
}
/// (place, waits of each kind, nanoseconds of each kind)
pub fn all() -> Vec<(String, [u64; 4], [u64; 4])> {
    SLOTS.iter().filter(|s| s.at.load(Relaxed) != 0).map(|s| {
        // SAFETY: only addresses of `&'static Location` are stored.
        let at = unsafe { &*(s.at.load(Relaxed) as *const Location<'static>) };
        (format!("{}:{}", at.file(), at.line()), core::array::from_fn(|k| s.n[k].load(Relaxed)), core::array::from_fn(|k| s.ns[k].load(Relaxed)))
    }).collect()
}
''')
open("Cargo.toml", "a").write(f'\n[patch.crates-io]\nlock_api = {{ path = "{to}" }}\n'); print("changed", n, "calls,", to)
