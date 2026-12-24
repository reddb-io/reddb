//! B-692 prototype, third version: COUNT(*) as the distance between two
//! places in an index, with writers running and up to a million changes since
//! the last checkpoint. Standard library only.
//!
//! count(range) = rank(end) - rank(start)        in the saved index
//!              + settled changes in the range    one net number per key
//!              + open changes in the range       each checked for the reader
//!
//! A change of a row is two signed entries: -1 at the old key, +1 at the new
//! one. They add up for every reader: a rolled-back writer is never seen, a
//! later version cancels the one before, and an UPDATE that leaves this column
//! alone needs no entry at all.
//!
//! Both lists of changes are kept in blocks with ready totals, so that a count
//! reads the two ends of its range and adds up whole blocks in between.
//!
//! Tests: rustc --edition 2021 -O --test count_by_rank_v3.rs
//! Costs: rustc --edition 2021 -O count_by_rank_v3.rs
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

type Xid = u64;
type RowId = u64;
/// Order-preserving bytes, as the index stores them; a tenant comes first.
type Key = Vec<u8>;
/// `None`: the row is deleted, or its column is NULL. Neither is in a range.
type Version = (Xid, Option<Key>);

/// A last resort. The server would start a checkpoint by memory before this.
const OPEN_MAX: usize = 4_194_304;
/// Small in the tests, so that they cross many block borders.
const OPEN_BLOCK: usize = if cfg!(test) { 6 } else { 4_096 };
const NET_BLOCK: usize = if cfg!(test) { 4 } else { 512 };

// ---------------------------------------------------------------- keys

fn int(n: i64) -> Key {
    ((n as u64) ^ (1 << 63)).to_be_bytes().to_vec()
}

fn text(s: &str) -> Key {
    let mut key = s.as_bytes().to_vec();
    key.push(0);
    key
}

/// The first key after every key that starts with `prefix`.
fn after(prefix: &[u8]) -> Option<Key> {
    let mut key = prefix.to_vec();
    while let Some(last) = key.pop() {
        if last < u8::MAX {
            key.push(last + 1);
            return Some(key);
        }
    }
    None
}

/// `start <= key < end`.
#[derive(Clone)]
struct Range {
    start: Key,
    end: Option<Key>,
}

impl Range {
    fn equal(key: Key) -> Self {
        Self { end: after(&key), start: key }
    }
    fn from_until(low: Key, high: Key) -> Self {
        Self { start: low, end: Some(high) }
    }
    fn empty(&self) -> bool {
        self.end.as_ref().is_some_and(|end| *end <= self.start)
    }
    fn has(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && self.end.as_ref().map_or(true, |end| key < end.as_slice())
    }
    fn of_tenant(self, tenant: &[u8]) -> Self {
        let end = match self.end {
            Some(end) => Some([tenant, end.as_slice()].concat()),
            None => after(tenant),
        };
        Self { start: [tenant, self.start.as_slice()].concat(), end }
    }
}

// ---------------------------------------------------------------- readers

#[derive(Clone)]
struct Snapshot {
    xid: Xid,
    in_progress: BTreeSet<Xid>,
    own: BTreeSet<Xid>,
}

impl Snapshot {
    fn sees(&self, writer: Xid, aborted: &BTreeSet<Xid>) -> bool {
        (self.own.contains(&writer)
            || (writer <= self.xid && !self.in_progress.contains(&writer)))
            && !aborted.contains(&writer)
    }
    /// Every writer below this one was finished when the snapshot was taken.
    fn horizon(&self) -> Xid {
        self.in_progress.iter().copied().fold(self.xid + 1, Xid::min)
    }
}

#[derive(Clone)]
enum Policy {
    None,
    /// The whole policy is `tenant = <this value>`.
    Tenant(Key),
    /// Any other policy, a mask, expiry, moderation, history, a branch.
    Other,
}

#[derive(Debug, PartialEq, Clone, Copy)]
enum Refused {
    NothingSaved,
    OlderReader,
    TooManyChanges,
    Policy,
}

// ---------------------------------------------------------------- the index

/// One saved generation. It never changes.
struct Saved {
    leaves: Vec<Vec<(Key, RowId)>>,
    /// Postings before each leaf, then the total.
    before: Vec<i64>,
    /// The newest transaction in it, DELETEs included.
    newest: Xid,
    /// Transactions from `cut` on are not in it, nor are those in `left_out`.
    cut: Xid,
    left_out: BTreeSet<Xid>,
}

impl Saved {
    fn new(
        mut postings: Vec<(Key, RowId)>,
        leaf_postings: usize,
        newest: Xid,
        cut: Xid,
        left_out: BTreeSet<Xid>,
    ) -> Self {
        postings.sort();
        let leaves: Vec<Vec<_>> = postings.chunks(leaf_postings).map(|c| c.to_vec()).collect();
        let mut before = vec![0];
        for leaf in &leaves {
            before.push(before[before.len() - 1] + leaf.len() as i64);
        }
        Self { leaves, before, newest, cut, left_out }
    }

    fn holds(&self, writer: Xid) -> bool {
        writer < self.cut && !self.left_out.contains(&writer)
    }

    /// Postings below `key`: one descent and one search in a leaf.
    fn rank(&self, key: &[u8]) -> i64 {
        let leaf = self.leaves.partition_point(|l| l[0].0.as_slice() < key);
        if leaf == 0 {
            return 0;
        }
        let slot = self.leaves[leaf - 1].partition_point(|(k, _)| k.as_slice() < key);
        self.before[leaf - 1] + slot as i64
    }

    fn count(&self, range: &Range) -> i64 {
        let end = match &range.end {
            Some(end) => self.rank(end),
            None => self.before[self.before.len() - 1],
        };
        end - self.rank(&range.start)
    }

    fn seen_by(&self, reader: &Snapshot) -> bool {
        self.newest <= reader.xid
            && reader
                .in_progress
                .iter()
                .all(|x| *x > self.newest || !self.holds(*x))
    }
}

struct Change {
    writer: Xid,
    sign: i64,
    key: Key,
}

/// Sorted by key.
#[derive(Default)]
struct NetBlock {
    sum: i64,
    keys: Vec<(Key, i64)>,
}

/// Net change per key, in blocks. A key whose changes cancel is not kept.
#[derive(Default)]
struct Net {
    /// By a lower border of the keys in the block. The first border is empty.
    blocks: BTreeMap<Key, NetBlock>,
}

impl Net {
    fn add(&mut self, key: Key, sign: i64) {
        if self.blocks.is_empty() {
            self.blocks.insert(Key::new(), NetBlock::default());
        }
        let (border, block) = self
            .blocks
            .range_mut::<[u8], _>((Bound::Unbounded, Bound::Included(key.as_slice())))
            .next_back()
            .expect("the first border is empty");
        block.sum += sign;
        match block.keys.binary_search_by(|(k, _)| k.cmp(&key)) {
            Ok(slot) => {
                block.keys[slot].1 += sign;
                if block.keys[slot].1 == 0 {
                    block.keys.remove(slot);
                }
            }
            Err(slot) => block.keys.insert(slot, (key, sign)),
        }
        if block.keys.len() > NET_BLOCK {
            let keys = block.keys.split_off(NET_BLOCK / 2);
            let sum = keys.iter().map(|(_, n)| n).sum();
            block.sum -= sum;
            self.blocks.insert(keys[0].0.clone(), NetBlock { sum, keys });
        } else if block.keys.is_empty() && !border.is_empty() {
            let border = border.clone();
            self.blocks.remove(&border);
        }
    }

    /// Only the first and the last block can lie partly outside the range.
    fn count(&self, range: &Range) -> i64 {
        let start = range.start.as_slice();
        let Some((first, _)) = self
            .blocks
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(start)))
            .next_back()
        else {
            return 0;
        };
        let end = match &range.end {
            Some(end) => Bound::Excluded(end.as_slice()),
            None => Bound::Unbounded,
        };
        let part = |block: &NetBlock| -> i64 {
            let from = block.keys.partition_point(|(k, _)| k.as_slice() < start);
            block.keys[from..].iter().take_while(|(k, _)| range.has(k)).map(|(_, n)| n).sum()
        };
        let mut blocks = self.blocks.range::<[u8], _>((Bound::Included(first.as_slice()), end));
        let mut n = blocks.next().map_or(0, |(_, block)| part(block));
        if let Some((_, last)) = blocks.next_back() {
            n += part(last) + blocks.map(|(_, block)| block.sum).sum::<i64>();
        }
        n
    }

    fn len(&self) -> usize {
        self.blocks.values().map(|block| block.keys.len()).sum()
    }
}

/// Changes that somebody may not see yet. It never changes; settling and
/// checkpoints replace it.
struct OpenBlock {
    /// Every writer in it, sorted.
    writers: Vec<Xid>,
    /// Sorted by key.
    changes: Vec<Change>,
    /// Sum of the signs before each change, then the total.
    before: Vec<i64>,
}

impl OpenBlock {
    fn new(mut changes: Vec<Change>) -> Option<Self> {
        changes.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let mut writers: Vec<Xid> = changes.iter().map(|change| change.writer).collect();
        writers.sort_unstable();
        writers.dedup();
        let mut before = Vec::with_capacity(changes.len() + 1);
        before.push(0);
        for change in &changes {
            before.push(before[before.len() - 1] + change.sign);
        }
        (!changes.is_empty()).then_some(Self { writers, changes, before })
    }

    fn low(&self) -> Xid {
        self.writers[0]
    }
    fn high(&self) -> Xid {
        self.writers[self.writers.len() - 1]
    }
    fn has_any(&self, xids: &BTreeSet<Xid>) -> bool {
        xids.range(self.low()..=self.high()).any(|x| self.writers.binary_search(x).is_ok())
    }

    fn count(&self, range: &Range, reader: &Snapshot, aborted: &BTreeSet<Xid>) -> i64 {
        let own = self.has_any(&reader.own);
        if self.low() > reader.xid && !own {
            return 0;
        }
        let start = range.start.as_slice();
        let from = self.changes.partition_point(|c| c.key.as_slice() < start);
        let to = match &range.end {
            Some(end) => self.changes.partition_point(|c| c.key < *end),
            None => self.changes.len(),
        };
        if self.high() <= reader.xid
            && !own
            && !self.has_any(&reader.in_progress)
            && !self.has_any(aborted)
        {
            return self.before[to] - self.before[from];
        }
        self.changes[from..to]
            .iter()
            .filter(|change| reader.sees(change.writer, aborted))
            .map(|change| change.sign)
            .sum()
    }
}

/// What nobody reads any more. Freeing it takes longer than installing the
/// new generation, so the caller drops it without the lock.
type Garbage = (Option<Saved>, Net, Vec<OpenBlock>);
#[derive(Default)]
struct Index {
    saved: Option<Saved>,
    /// Changes that every reader sees, against `saved`.
    settled: Net,
    /// The horizon of the last settling.
    settled_to: Xid,
    /// Changes somebody may not see yet, in the order they were made. The
    /// writer adds them before it commits.
    tail: Vec<Change>,
    /// Older ones, moved out of the tail by the settling.
    open: Vec<OpenBlock>,
    /// A checkpoint at work: its new generation, and the settled changes that
    /// this generation does not hold.
    building: Option<(Saved, Net)>,
}

impl Index {
    fn change(&mut self, writer: Xid, old: Option<&Key>, new: Option<&Key>) {
        if old == new {
            return;
        }
        for (key, sign) in [(old, -1), (new, 1)] {
            if let Some(key) = key {
                self.tail.push(Change { writer, sign, key: key.clone() });
            }
        }
    }

    fn open_changes(&self) -> usize {
        self.tail.len() + self.open.iter().map(|block| block.changes.len()).sum::<usize>()
    }

    /// Settles what lies below `horizon`, drops rolled-back changes, and
    /// returns the rest.
    fn fold(
        &mut self,
        changes: Vec<Change>,
        horizon: Xid,
        aborted: &BTreeSet<Xid>,
    ) -> Vec<Change> {
        let mut kept = Vec::new();
        for change in changes {
            if aborted.contains(&change.writer) {
                continue; // no reader ever sees it
            }
            if change.writer >= horizon {
                kept.push(change);
                continue;
            }
            match &mut self.building {
                Some((next, later)) if !next.holds(change.writer) => {
                    later.add(change.key, change.sign)
                }
                _ => self.settled.add(change.key, change.sign),
            }
        }
        kept
    }

    /// Every writer below `horizon` is finished and seen by every reader that
    /// registered. Works through at most `blocks_max` blocks, so that nobody
    /// waits long, and returns whether everything is done. It must be done
    /// before a rolled-back writer is forgotten.
    fn settle(&mut self, horizon: Xid, aborted: &BTreeSet<Xid>, blocks_max: usize) -> bool {
        self.settled_to = self.settled_to.max(horizon);
        let mut left = blocks_max;
        let mut at = 0;
        while at < self.open.len() {
            if self.open[at].low() >= horizon && !self.open[at].has_any(aborted) {
                at += 1;
                continue;
            }
            if left == 0 {
                return false;
            }
            left -= 1;
            let block = self.open.swap_remove(at);
            let kept = self.fold(block.changes, horizon, aborted);
            if let Some(block) = OpenBlock::new(kept) {
                self.open.push(block);
                let last = self.open.len() - 1;
                self.open.swap(at, last);
                at += 1;
            }
        }
        if left == 0 {
            return self.tail.is_empty();
        }
        let tail = std::mem::take(&mut self.tail);
        self.tail = self.fold(tail, horizon, aborted);
        if self.tail.len() >= OPEN_BLOCK {
            self.open.extend(OpenBlock::new(std::mem::take(&mut self.tail)));
        }
        true
    }

    fn install(&mut self) -> Garbage {
        let Some((next, later)) = self.building.take() else {
            return Garbage::default();
        };
        // Whatever the new generation holds is no longer a change. That
        // includes the entries of writers that rolled back before the cut.
        self.tail.retain(|change| !next.holds(change.writer));
        let mut gone = Vec::new();
        for block in std::mem::take(&mut self.open) {
            if block.low() >= next.cut {
                self.open.push(block);
            } else if block.high() < next.cut && !block.has_any(&next.left_out) {
                gone.push(block);
            } else {
                let mut changes = block.changes;
                changes.retain(|change| !next.holds(change.writer));
                self.open.extend(OpenBlock::new(changes));
            }
        }
        let settled = std::mem::replace(&mut self.settled, later);
        (self.saved.replace(next), settled, gone)
    }
    fn abandon(&mut self) {
        if let Some((_, later)) = self.building.take() {
            for (key, sign) in later.blocks.into_values().flat_map(|block| block.keys) {
                self.settled.add(key, sign);
            }
        }
    }

    fn count(
        &self,
        range: &Range,
        reader: &Snapshot,
        aborted: &BTreeSet<Xid>,
    ) -> Result<u64, Refused> {
        let saved = self.saved.as_ref().ok_or(Refused::NothingSaved)?;
        // The second half protects a reader that never registered.
        if !saved.seen_by(reader) || reader.horizon() < self.settled_to {
            return Err(Refused::OlderReader);
        }
        if self.open_changes() > OPEN_MAX {
            return Err(Refused::TooManyChanges);
        }
        if range.empty() {
            return Ok(0);
        }
        let mut n = saved.count(range) + self.settled.count(range);
        if let Some((_, later)) = &self.building {
            n += later.count(range);
        }
        for block in &self.open {
            n += block.count(range, reader, aborted);
        }
        for change in &self.tail {
            if range.has(&change.key) && reader.sees(change.writer, aborted) {
                n += change.sign;
            }
        }
        Ok(u64::try_from(n).expect("a count is never negative"))
    }
}

// ---------------------------------------------------------------- table around it

struct Table {
    tenant_first: bool,
    index: Index,
    next: Xid,
    active: BTreeSet<Xid>,
    /// Commit record written, commit not visible yet. A checkpoint saves it.
    logged: BTreeSet<Xid>,
    aborted: BTreeSet<Xid>,
    newest_saved: Xid,
    /// Only the checkpoint, the writer and the oracle read the rows.
    rows: BTreeMap<RowId, Vec<Version>>,
}

impl Table {
    fn new(tenant_first: bool) -> Self {
        Self {
            tenant_first,
            index: Index::default(),
            next: 1,
            active: BTreeSet::new(),
            logged: BTreeSet::new(),
            aborted: BTreeSet::new(),
            newest_saved: 0,
            rows: BTreeMap::new(),
        }
    }

    fn begin(&mut self) -> Xid {
        self.next += 1;
        self.active.insert(self.next - 1);
        self.next - 1
    }

    fn commit(&mut self, xid: Xid) {
        self.active.remove(&xid);
        self.logged.remove(&xid);
    }

    fn rollback(&mut self, xid: Xid) {
        self.aborted.insert(xid);
        self.active.remove(&xid);
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot { xid: self.next - 1, in_progress: self.active.clone(), own: BTreeSet::new() }
    }

    fn snapshot_in(&self, own: Xid) -> Snapshot {
        Snapshot { own: BTreeSet::from([own]), ..self.snapshot() }
    }

    /// `false`: another open transaction holds the row.
    fn write(&mut self, xid: Xid, id: RowId, key: Option<Key>) -> bool {
        let history = self.rows.entry(id).or_default();
        if history.iter().any(|(w, _)| *w != xid && self.active.contains(w)) {
            return false;
        }
        let old = history
            .iter()
            .rev()
            .find(|(w, _)| !self.aborted.contains(w))
            .and_then(|(_, k)| k.clone());
        self.index.change(xid, old.as_ref(), key.as_ref());
        history.push((xid, key));
        true
    }

    /// The registered readers and the active writers.
    fn horizon(&self, readers: &[Snapshot]) -> Xid {
        readers
            .iter()
            .map(Snapshot::horizon)
            .chain(self.active.iter().copied())
            .fold(self.next, Xid::min)
    }

    fn settle(&mut self, readers: &[Snapshot]) {
        while !self.settle_some(readers, 8) {}
    }

    fn settle_some(&mut self, readers: &[Snapshot], blocks_max: usize) -> bool {
        let horizon = self.horizon(readers);
        self.index.settle(horizon, &self.aborted, blocks_max)
    }

    fn forget_rolled_back(&mut self, readers: &[Snapshot]) {
        self.settle(readers);
        let below = self.horizon(readers);
        let gone: BTreeSet<Xid> = self.aborted.range(..below).copied().collect();
        for history in self.rows.values_mut() {
            history.retain(|(w, _)| !gone.contains(w));
        }
        self.aborted.retain(|x| !gone.contains(x));
    }

    /// Reads the rows. Writers go on until `install`.
    fn cut(&mut self) {
        let left_out: BTreeSet<Xid> = self.active.difference(&self.logged).copied().collect();
        let mut postings = Vec::new();
        for (id, history) in &self.rows {
            let mut saved = None;
            for (writer, key) in history {
                if !self.aborted.contains(writer) && !left_out.contains(writer) {
                    saved = key.clone();
                    self.newest_saved = self.newest_saved.max(*writer);
                }
            }
            postings.extend(saved.map(|key| (key, *id)));
        }
        let next = Saved::new(postings, 4, self.newest_saved, self.next, left_out);
        // What is settled so far came from finished writers: all of it is in
        // the new generation.
        self.index.building = Some((next, Net::default()));
    }

    fn checkpoint(&mut self) {
        self.cut();
        drop(self.index.install());
    }

    fn count(&self, range: Range, policy: &Policy, reader: &Snapshot) -> Result<u64, Refused> {
        let range = match (policy, self.tenant_first) {
            (Policy::None, false) => range,
            (Policy::Tenant(tenant), true) => range.of_tenant(tenant),
            _ => return Err(Refused::Policy),
        };
        self.index.count(&range, reader, &self.aborted)
    }

    /// Oracle: reads every version of every row.
    fn slow_count(&self, range: &Range, reader: &Snapshot) -> u64 {
        let mut n = 0;
        for history in self.rows.values() {
            let version = history.iter().rev().find(|(w, _)| reader.sees(*w, &self.aborted));
            if let Some((_, Some(key))) = version {
                n += u64::from(range.has(key));
            }
        }
        n
    }
}

// ---------------------------------------------------------------- costs

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Counts the bytes in use.
struct Counting;

static IN_USE: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

unsafe impl std::alloc::GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        IN_USE.fetch_add(layout.size() as i64, std::sync::atomic::Ordering::Relaxed);
        unsafe { std::alloc::System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: std::alloc::Layout) {
        IN_USE.fetch_sub(layout.size() as i64, std::sync::atomic::Ordering::Relaxed);
        unsafe { std::alloc::System.dealloc(at, layout) }
    }
}

#[global_allocator]
static MEMORY: Counting = Counting;

fn in_use() -> i64 {
    IN_USE.load(std::sync::atomic::Ordering::Relaxed)
}

fn micros(start: std::time::Instant) -> f64 {
    start.elapsed().as_nanos() as f64 / 1e3
}

/// Median and slowest of 101 counts, each at another place of the index.
fn cost(index: &Index, reader: &Snapshot, state: &mut u64, domain: i64, width: i64) -> (f64, f64) {
    let none = BTreeSet::new();
    let mut samples: Vec<f64> = (0..101)
        .map(|_| {
            let low = random(state) as i64 & i64::MAX;
            let low = low % (domain - width).max(1);
            let range = Range::from_until(int(low), int(low + width));
            let start = std::time::Instant::now();
            std::hint::black_box(index.count(&range, reader, &none)).unwrap();
            micros(start)
        })
        .collect();
    samples.sort_by(f64::total_cmp);
    (samples[50], samples[100])
}

fn main() {
    const ROWS: usize = 1_000_000;
    let none = BTreeSet::new();
    println!("keys,changes,reader,range,median_us,slowest_us");
    // `few`: 100,000 different values. `unique`: every update makes a new one.
    for (shape, domain) in [("few", 100_000i64), ("unique", 1 << 40)] {
        for updates in [16_384usize, 65_536, 500_000, 1_000_000] {
            for old_reader in [false, true] {
                let mut state = 0x9E37_79B9_7F4A_7C15;
                let mut keys: Vec<i64> =
                    (0..ROWS).map(|_| (random(&mut state) >> 1) as i64 % domain).collect();
                let postings = keys.iter().zip(0..).map(|(k, id)| (int(*k), id)).collect();
                let mut index = Index {
                    // 16 KiB leaves hold about this many entries.
                    saved: Some(Saved::new(postings, 400, 1, 2, BTreeSet::new())),
                    ..Index::default()
                };
                let before = in_use();
                let end = 2 + updates as u64;
                let (mut written, mut settled, mut longest) = (0u128, 0f64, 0f64);
                for i in 0..updates {
                    let id = random(&mut state) as usize % ROWS;
                    let new = (random(&mut state) >> 1) as i64 % domain;
                    let (old, key) = (int(keys[id]), int(new));
                    keys[id] = new;
                    let start = std::time::Instant::now();
                    index.change(2 + i as u64, Some(&old), Some(&key));
                    written += start.elapsed().as_nanos();
                    if i % 1_024 == 1_023 || i + 1 == updates {
                        let start = std::time::Instant::now();
                        index.settle(if old_reader { 2 } else { 3 + i as u64 }, &none, 1);
                        let took = micros(start);
                        settled += took;
                        longest = longest.max(took);
                    }
                }
                println!(
                    "# {shape}, {updates} updates, old reader {old_reader}: writer {:.0} ns and settling {:.0} ns per update, longest settling {longest:.0} us, {:.1} MB, {} open, {} net keys",
                    written as f64 / updates as f64,
                    settled * 1e3 / updates as f64,
                    (in_use() - before) as f64 / 1e6,
                    index.open_changes(),
                    index.settled.len()
                );
                let now =
                    Snapshot { xid: end - 1, in_progress: BTreeSet::new(), own: BTreeSet::new() };
                let old = Snapshot { xid: 1, ..now.clone() };
                let mut readers = vec![("new", &now)];
                if old_reader {
                    readers.push(("old", &old));
                }
                for width in [domain / 100_000, domain / 100 * 14, domain] {
                    for low in [0, domain / 3, domain - width] {
                        let range = Range::from_until(int(low), int(low + width));
                        let answer = index.count(&range, &now, &none).unwrap();
                        let right =
                            keys.iter().filter(|k| (low..low + width).contains(*k)).count();
                        assert_eq!(answer, right as u64);
                    }
                    for (name, reader) in &readers {
                        let (median, slowest) = cost(&index, reader, &mut state, domain, width);
                        println!(
                            "{shape},{updates},{name}{},{},{median:.1},{slowest:.1}",
                            if old_reader { " (old one open)" } else { "" },
                            if width == domain {
                                "all"
                            } else if width == domain / 100_000 {
                                "1/100,000"
                            } else {
                                "14%"
                            }
                        );
                    }
                }
                if old_reader {
                    // The old reader ends: everything settles, block by block.
                    let (mut slices, mut total, mut longest) = (0, 0f64, 0f64);
                    loop {
                        let start = std::time::Instant::now();
                        let done = index.settle(end, &none, 1);
                        let took = micros(start);
                        slices += 1;
                        total += took;
                        longest = longest.max(took);
                        if done {
                            break;
                        }
                    }
                    println!(
                        "# the old reader ended: {slices} steps, {:.1} ms in all, longest {:.2} ms",
                        total / 1e3,
                        longest / 1e3
                    );
                }
                // A checkpoint with every change in it.
                let postings = keys.iter().zip(0..).map(|(k, id)| (int(*k), id)).collect();
                let next = Saved::new(postings, 400, end - 1, end, BTreeSet::new());
                index.building = Some((next, Net::default()));
                let start = std::time::Instant::now();
                let garbage = index.install();
                let installed = micros(start);
                let start = std::time::Instant::now();
                drop(garbage);
                println!("# install {installed:.1} us, freeing without the lock {:.1} ms", micros(start) / 1e3);
                assert_eq!(index.count(&Range::from_until(int(0), int(domain)), &now, &none), Ok(ROWS as u64));
            }
        }
    }
}
// ---------------------------------------------------------------- the cases that break it

#[cfg(test)]
mod tests {
    use super::*;

    const STATUS: [&str; 7] = ["paid", "open", "sent", "done", "late", "held", "void"];

    fn loaded() -> Table {
        let mut t = Table::new(false);
        let w = t.begin();
        for id in 0..700u64 {
            t.write(w, id, Some(text(STATUS[id as usize % 7])));
        }
        t.commit(w);
        t.checkpoint();
        t
    }

    fn open(t: &Table, reader: &Snapshot) -> Result<u64, Refused> {
        let range = Range::equal(text("open"));
        let answer = t.count(range.clone(), &Policy::None, reader);
        if let Ok(n) = answer {
            assert_eq!(n, t.slow_count(&range, reader));
        }
        answer
    }

    #[test]
    fn one_key_over_many_leaves() {
        let t = loaded();
        assert_eq!(open(&t, &t.snapshot()), Ok(100));
        let absent = Range::equal(text("nope"));
        assert_eq!(t.count(absent, &Policy::None, &t.snapshot()), Ok(0));
    }

    #[test]
    fn range_borders() {
        let mut t = Table::new(false);
        let w = t.begin();
        for id in 0..100u64 {
            t.write(w, id, Some(int(id as i64 - 50)));
        }
        t.write(w, 100, None); // NULL
        t.commit(w);
        t.checkpoint();
        let count = |low, high| {
            t.count(Range::from_until(int(low), int(high)), &Policy::None, &t.snapshot())
        };
        assert_eq!(count(-10, 4), Ok(14));
        assert_eq!(count(-500, 500), Ok(100));
        assert_eq!(count(4, -10), Ok(0));
    }

    #[test]
    fn update_delete_and_the_writer_itself() {
        let mut t = loaded();
        let w = t.begin();
        t.write(w, 1, Some(text("paid"))); // open -> paid
        t.write(w, 0, Some(text("open"))); // paid -> open
        t.write(w, 8, None); // an open row is deleted
        assert_eq!(open(&t, &t.snapshot()), Ok(100));
        assert_eq!(open(&t, &t.snapshot_in(w)), Ok(99));
        t.commit(w);
        assert_eq!(open(&t, &t.snapshot()), Ok(99));
        t.settle(&[]);
        assert_eq!(open(&t, &t.snapshot()), Ok(99));
    }

    #[test]
    fn an_update_of_another_column_costs_nothing() {
        let mut t = loaded();
        for id in 0..700u64 {
            let w = t.begin();
            t.write(w, id, Some(text(STATUS[id as usize % 7])));
            t.commit(w);
        }
        assert!(t.index.open_changes() == 0 && t.index.settled.len() == 0);
        assert_eq!(open(&t, &t.snapshot()), Ok(100));
    }

    #[test]
    fn rollback_is_never_counted_not_even_when_forgotten() {
        let mut t = loaded();
        let w = t.begin();
        t.write(w, 1, Some(text("paid")));
        t.write(w, 900, Some(text("open")));
        t.rollback(w);
        assert_eq!(open(&t, &t.snapshot()), Ok(100));
        t.forget_rolled_back(&[]);
        assert!(t.aborted.is_empty());
        assert_eq!(open(&t, &t.snapshot()), Ok(100));
    }

    #[test]
    fn many_more_changes_than_the_old_limit() {
        let mut t = loaded();
        let old = t.snapshot();
        for i in 0..20_000u64 {
            let w = t.begin();
            t.write(w, i % 700, Some(text(STATUS[(i as usize * 5 + i as usize / 700) % 7])));
            t.commit(w);
        }
        // One reader keeps every change open, and both get their answer.
        t.settle(std::slice::from_ref(&old));
        assert!(t.index.open_changes() > 10_000);
        assert_eq!(open(&t, &old), Ok(100));
        assert!(open(&t, &t.snapshot()).is_ok());
        t.settle(&[]);
        assert!(t.index.open_changes() == 0 && t.index.settled.len() <= 7);
        assert!(open(&t, &t.snapshot()).is_ok());
        // It is gone from the registered ones: refused, never wrong.
        assert_eq!(open(&t, &old), Err(Refused::OlderReader));
    }

    #[test]
    fn an_older_reader_is_refused_after_a_checkpoint() {
        let mut t = loaded();
        let old = t.snapshot();
        let w = t.begin();
        t.write(w, 1, None);
        t.commit(w);
        assert_eq!(open(&t, &old), Ok(100));
        t.checkpoint();
        assert_eq!(open(&t, &old), Err(Refused::OlderReader));
        assert_eq!(open(&t, &t.snapshot()), Ok(99));
    }

    #[test]
    fn an_idle_transaction_stops_nobody() {
        let mut t = loaded();
        let _idle = t.begin();
        let w = t.begin();
        t.write(w, 1, None);
        t.commit(w);
        assert_eq!(open(&t, &t.snapshot()), Ok(99));
        t.checkpoint(); // `newest` is now above the idle transaction
        assert_eq!(open(&t, &t.snapshot()), Ok(99));
    }

    #[test]
    fn a_checkpoint_during_a_commit() {
        let mut t = loaded();
        let w = t.begin();
        t.write(w, 1, None);
        t.logged.insert(w);
        t.checkpoint(); // saves `w`, but readers do not see it yet
        assert_eq!(open(&t, &t.snapshot()), Err(Refused::OlderReader));
        t.commit(w);
        assert_eq!(open(&t, &t.snapshot()), Ok(99));
    }

    #[test]
    fn writes_while_a_checkpoint_works() {
        for abandoned in [false, true] {
            let mut t = loaded();
            let early = t.begin();
            t.write(early, 1, None);
            t.cut();
            t.commit(early); // left out of the new generation
            let late = t.begin();
            t.write(late, 8, None);
            t.commit(late);
            t.settle(&[]);
            assert_eq!(open(&t, &t.snapshot()), Ok(98));
            if abandoned {
                t.index.abandon();
            } else {
                drop(t.index.install());
            }
            assert_eq!(open(&t, &t.snapshot()), Ok(98));
            t.checkpoint();
            assert_eq!(open(&t, &t.snapshot()), Ok(98));
        }
    }

    #[test]
    fn tenant_policy() {
        let mut t = Table::new(true);
        let w = t.begin();
        for id in 0..90u64 {
            let tenant = ["a", "ab", "b"][id as usize % 3];
            let status = if id < 30 { "open" } else { "paid" };
            t.write(w, id, Some([text(tenant), text(status)].concat()));
        }
        t.commit(w);
        t.checkpoint();
        let w = t.begin();
        t.write(w, 0, None); // a row of tenant "a"
        t.commit(w);
        let status = || Range::equal(text("open"));
        let reader = t.snapshot();
        assert_eq!(t.count(status(), &Policy::Tenant(text("a")), &reader), Ok(9));
        assert_eq!(t.count(status(), &Policy::Tenant(text("ab")), &reader), Ok(10));
        assert_eq!(t.count(status(), &Policy::None, &reader), Err(Refused::Policy));
        assert_eq!(t.count(status(), &Policy::Other, &reader), Err(Refused::Policy));
        let plain = loaded();
        let asked = plain.count(status(), &Policy::Tenant(text("a")), &plain.snapshot());
        assert_eq!(asked, Err(Refused::Policy));
    }

    /// Random writers, rollbacks, checkpoints in two steps, settling, and
    /// readers that did and did not register, against the oracle.
    #[test]
    fn never_wrong_when_it_answers() {
        let (mut answered, mut refused, mut registered_answers) = (0u64, 0u64, 0u64);
        for seed in 1..=2_000u64 {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut pick = |n: u64| random(&mut state) % n;
            let mut t = Table::new(false);
            let mut writers: Vec<Xid> = Vec::new();
            let mut registered: Vec<Snapshot> = Vec::new();
            let mut others: Vec<Snapshot> = Vec::new();
            for _ in 0..300 {
                match pick(16) {
                    0 | 1 => writers.push(t.begin()),
                    2..=6 if !writers.is_empty() => {
                        let w = writers[pick(writers.len() as u64) as usize];
                        let key = (pick(5) != 0).then(|| int(pick(9) as i64));
                        if !t.logged.contains(&w) {
                            t.write(w, pick(40), key);
                        }
                    }
                    7 | 8 if !writers.is_empty() => {
                        let w = writers.swap_remove(pick(writers.len() as u64) as usize);
                        if pick(3) == 0 && !t.logged.contains(&w) {
                            t.rollback(w);
                        } else {
                            t.commit(w);
                        }
                    }
                    9 if !writers.is_empty() => {
                        t.logged.insert(writers[pick(writers.len() as u64) as usize]);
                    }
                    10 | 11 => match (t.index.building.is_some(), pick(4)) {
                        (false, _) => t.cut(),
                        (true, 0) => t.index.abandon(),
                        (true, _) => drop(t.index.install()),
                    },
                    12 if pick(2) == 0 => {
                        t.settle_some(&registered, 1);
                    }
                    12 => t.settle(&registered),
                    13 => t.forget_rolled_back(&registered),
                    14 if pick(2) == 0 => registered.push(t.snapshot()),
                    14 => others.push(t.snapshot()),
                    15 if registered.len() > 2 => {
                        registered.swap_remove(0);
                    }
                    15 if others.len() > 2 => {
                        others.swap_remove(0);
                    }
                    _ => {}
                }
                let low = pick(9) as i64;
                let range = Range::from_until(int(low), int(low + 1 + pick(4) as i64));
                let now = t.snapshot();
                let readers = registered.iter().map(|r| (r, true));
                for (reader, known) in
                    readers.chain(others.iter().chain([&now]).map(|r| (r, false)))
                {
                    match t.count(range.clone(), &Policy::None, reader) {
                        Ok(n) => {
                            assert_eq!(n, t.slow_count(&range, reader), "seed {seed}");
                            answered += 1;
                            registered_answers += u64::from(known);
                        }
                        Err(_) => refused += 1,
                    }
                }
            }
        }
        println!("answered {answered}, of older registered readers {registered_answers}, refused {refused}");
        assert!(answered > 100_000 && registered_answers > 1_000 && refused > 1_000);
    }
}
