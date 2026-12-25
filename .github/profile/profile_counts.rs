//! Throwaway counters for `.github/profile`.
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

const NAMES: [&str; 10] = [
    "rows_offered",
    "rebuild_reads",
    "rebuild_writes",
    "splits",
    "page_writes",
    "old_images",
    "descents",
    "grown_or_new_single",
    "log_checks",
    "log_window_reads",
];
static COUNTS: [[AtomicU64; 10]; 2] = [const { [const { AtomicU64::new(0) }; 10] }; 2];
thread_local!(static ROWS: Cell<bool> = const { Cell::new(false) });
thread_local!(static LABEL: Cell<usize> = const { Cell::new(0) });

#[derive(Default)]
struct Tree {
    writes: u64,
    images: u64,
    added: u64,
    removed: u64,
    same_key: u64,
    rebuilds: u64,
    nanos: u64,
    distinct: u64,
    pages: HashSet<u32>,
}
#[derive(Default)]
struct Trees {
    names: Vec<String>,
    by_name: BTreeMap<String, usize>,
    by_address: HashMap<usize, usize>,
    trees: Vec<Tree>,
}
static TREES: Mutex<Option<Trees>> = Mutex::new(None);

impl Trees {
    fn label(&mut self, name: &str) -> usize {
        if let Some(label) = self.by_name.get(name) {
            return *label;
        }
        self.names.push(name.to_owned());
        self.trees.push(Tree::default());
        self.by_name.insert(name.to_owned(), self.names.len() - 1);
        self.names.len() - 1
    }
}
fn with<R>(f: impl FnOnce(&mut Trees) -> R) -> R {
    let mut trees = TREES.lock().unwrap();
    let trees = trees.get_or_insert_with(|| {
        let mut trees = Trees::default();
        trees.label("everything else");
        trees
    });
    f(trees)
}

/// Page writes of this thread belong to one label until the guard is dropped.
pub struct Label(usize, Option<std::time::Instant>);
impl Drop for Label {
    fn drop(&mut self) {
        if let Some(started) = self.1 {
            let nanos = started.elapsed().as_nanos() as u64;
            with(|trees| trees.trees[LABEL.get()].nanos += nanos);
        }
        LABEL.set(self.0);
    }
}
pub fn label(name: &str) -> Label {
    Label(LABEL.replace(with(|trees| trees.label(name))), None)
}
pub fn name_tree(address: usize, name: &str) {
    with(|trees| {
        let label = trees.label(&format!("index {}", name.replace('\0', "")));
        trees.by_address.insert(address, label);
    });
}
pub fn tree(address: usize) -> Label {
    let label = with(|trees| {
        trees
            .by_address
            .get(&address)
            .copied()
            .unwrap_or_else(|| trees.label("index without a name"))
    });
    Label(LABEL.replace(label), Some(std::time::Instant::now()))
}
/// `added` and `removed` are sorted. An entry ends with the 8 bytes of the
/// row version; the same key with another version is an unchanged key.
pub fn entries(added: &[(Vec<u8>, Vec<u8>)], removed: &[Vec<u8>]) {
    let key = |entry: &[u8]| entry[..entry.len().saturating_sub(8)].to_vec();
    let gone: HashSet<Vec<u8>> = removed.iter().map(|entry| key(entry)).collect();
    let same = added
        .iter()
        .filter(|(entry, _)| gone.contains(&key(entry)))
        .count();
    with(|trees| {
        let tree = &mut trees.trees[LABEL.get()];
        tree.added += added.len() as u64;
        tree.removed += removed.len() as u64;
        tree.same_key += same as u64;
    });
}
pub fn page(id: u32) {
    add(4, 1);
    with(|trees| {
        let tree = &mut trees.trees[LABEL.get()];
        tree.writes += 1;
        tree.pages.insert(id);
    });
}
pub fn image() {
    add(5, 1);
    with(|trees| trees.trees[LABEL.get()].images += 1);
}
/// Ends one checkpoint: a page is counted once per tree and checkpoint.
pub fn end_checkpoint() {
    with(|trees| {
        for tree in &mut trees.trees {
            tree.distinct += tree.pages.len() as u64;
            tree.pages.clear();
        }
    });
}
pub fn reset_trees() {
    with(|trees| {
        trees
            .trees
            .iter_mut()
            .for_each(|tree| *tree = Tree::default())
    });
}
pub fn report(updates: u64) -> String {
    with(|trees| {
        let mut text = String::new();
        for (name, tree) in trees.names.iter().zip(&trees.trees) {
            text += &format!(
                "TREE name={:?} distinct_pages={} page_writes={} old_images={} added={} removed={} same_key={} rebuilds={} ms={} distinct_per_update={:.3} images_per_update={:.3}\n",
                name, tree.distinct, tree.writes, tree.images, tree.added, tree.removed, tree.same_key, tree.rebuilds, tree.nanos / 1_000_000,
                tree.distinct as f64 / updates.max(1) as f64,
                tree.images as f64 / updates.max(1) as f64,
            );
        }
        text
    })
}

pub struct RowPhase(#[allow(dead_code)] Label);
pub fn row_phase() -> RowPhase {
    ROWS.with(|on| on.set(true));
    RowPhase(label("rows, new versions"))
}
impl Drop for RowPhase {
    fn drop(&mut self) {
        ROWS.with(|on| on.set(false));
    }
}
#[inline]
pub fn add(which: usize, n: usize) {
    let phase = usize::from(!ROWS.with(Cell::get));
    COUNTS[phase][which].fetch_add(n as u64, Ordering::Relaxed);
    if which == 2 {
        with(|trees| trees.trees[LABEL.get()].rebuilds += n as u64);
    }
}
pub fn take() -> String {
    let mut text = String::new();
    for (phase, counts) in ["rows", "other"].iter().zip(&COUNTS) {
        for (name, count) in NAMES.iter().zip(counts) {
            text += &format!("{phase}.{name}={} ", count.swap(0, Ordering::Relaxed));
        }
    }
    text
}
