//! Incremental page-image proofs, shared by point reads, cursors and overflow.
//! A host publishes the sealed root with its data root after syncing both.
use super::*;
use reddb_file::page_proof::{self, PageProofRoot, PageReference, PROOF_LEVEL_MAX};
use std::cell::UnsafeCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::OnceLock;

/// Number of 128-byte-padded reader lock slots protecting `TreePageStore::proof`.
/// Eliminates cross-core MESI cache-line bouncing across concurrent point readers
/// on 64-bit servers while keeping 32-bit / embedded builds single-slot (`M-14`).
#[cfg(target_pointer_width = "64")]
const PROOF_LOCK_SLOTS: usize = 16;
#[cfg(not(target_pointer_width = "64"))]
const PROOF_LOCK_SLOTS: usize = 1;

static NEXT_PROOF_LOCK_THREAD_SLOT: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn proof_lock_thread_slot() -> usize {
    if PROOF_LOCK_SLOTS == 1 {
        0
    } else {
        thread_local! {
            static SLOT: usize = NEXT_PROOF_LOCK_THREAD_SLOT
                .fetch_add(1, AtomicOrdering::Relaxed)
                & (PROOF_LOCK_SLOTS - 1);
        }
        SLOT.with(|&slot| slot)
    }
}

#[repr(align(128))]
struct PaddedProofLockSlot(parking_lot::RwLock<()>);

/// Reader-sharded `RwLock` for `ProofState`. Readers only touch their own
/// thread-assigned 128-byte cache line via fair `read()` (zero cross-core
/// bouncing and no writer starvation); writers acquire all slots in strict
/// ascending order `0..PROOF_LOCK_SLOTS` (deadlock-free, mutually exclusive).
struct ProofRwLock<T> {
    slots: [PaddedProofLockSlot; PROOF_LOCK_SLOTS],
    data: UnsafeCell<T>,
}

// SAFETY: Shared `&T` access is guarded by any per-slot read guard; exclusive
// `&mut T` access holds every slot's write guard simultaneously.
unsafe impl<T: Send> Send for ProofRwLock<T> {}
unsafe impl<T: Send + Sync> Sync for ProofRwLock<T> {}

struct ProofRwLockReadGuard<'a, T> {
    _guard: parking_lot::RwLockReadGuard<'a, ()>,
    data: &'a T,
}

impl<T> std::ops::Deref for ProofRwLockReadGuard<'_, T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &Self::Target {
        self.data
    }
}

struct ProofRwLockWriteGuard<'a, T> {
    _guards: [parking_lot::RwLockWriteGuard<'a, ()>; PROOF_LOCK_SLOTS],
    data: &'a mut T,
}

impl<T> std::ops::Deref for ProofRwLockWriteGuard<'_, T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &Self::Target {
        self.data
    }
}

impl<T> std::ops::DerefMut for ProofRwLockWriteGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.data
    }
}

impl<T> ProofRwLock<T> {
    fn new(value: T) -> Self {
        Self {
            slots: std::array::from_fn(|_| PaddedProofLockSlot(parking_lot::RwLock::new(()))),
            data: UnsafeCell::new(value),
        }
    }

    #[inline]
    fn read(&self) -> ProofRwLockReadGuard<'_, T> {
        let guard = self.slots[proof_lock_thread_slot()].0.read();
        // SAFETY: Holding any slot's read guard excludes all writers.
        ProofRwLockReadGuard {
            _guard: guard,
            data: unsafe { &*self.data.get() },
        }
    }

    #[inline]
    fn write(&self) -> ProofRwLockWriteGuard<'_, T> {
        let guards = std::array::from_fn(|i| self.slots[i].0.write());
        // SAFETY: Holding all slot write guards in ascending order guarantees
        // exclusive access against all readers and all other writers.
        ProofRwLockWriteGuard {
            _guards: guards,
            data: unsafe { &mut *self.data.get() },
        }
    }
}

pub(super) struct TreePageStore<P: PageStore> {
    inner: Arc<P>,
    proof: Option<ProofRwLock<ProofState>>,
    failed: AtomicBool,
    /// Successful writes, for [`TreeChange`].
    writes: AtomicUsize,
}

thread_local! {
    /// Reads of this thread that the disk did not answer, for [`TreeChange`].
    static FAILED_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// One change of a tree, under its writer lock.
///
/// A read that the disk does not answer fails its caller and nothing else. But
/// when a change has already written a page, the tree is left half changed: then
/// nobody may read it before a reopen.
pub(super) struct TreeChange<'a, P: PageStore> {
    store: &'a TreePageStore<P>,
    writes: usize,
    failed_reads: usize,
    // Dropped after `drop` below has run.
    _writer: parking_lot::ReentrantMutexGuard<'a, ()>,
}

impl<'a, P: PageStore> TreeChange<'a, P> {
    pub(super) fn begin(
        store: &'a TreePageStore<P>,
        writer: &'a parking_lot::ReentrantMutex<()>,
    ) -> Self {
        let _writer = writer.lock();
        Self {
            store,
            writes: store.writes.load(AtomicOrdering::Relaxed),
            failed_reads: FAILED_READS.with(std::cell::Cell::get),
            _writer,
        }
    }
}

impl<P: PageStore> Drop for TreeChange<'_, P> {
    fn drop(&mut self) {
        if self.failed_reads != FAILED_READS.with(std::cell::Cell::get)
            && self.writes != self.store.writes.load(AtomicOrdering::Relaxed)
        {
            self.store.failed.store(true, AtomicOrdering::Release);
        }
    }
}

struct KnownDigests {
    current: HashMap<u32, [u8; 32]>,
    prev: HashMap<u32, [u8; 32]>,
    gen_max: usize,
}

impl KnownDigests {
    #[cfg(test)]
    fn new() -> Self {
        Self::with_gen_max(KNOWN_DIGESTS_GEN_MAX)
    }

    fn with_gen_max(gen_max: usize) -> Self {
        Self {
            current: HashMap::new(),
            prev: HashMap::new(),
            gen_max: gen_max.max(1),
        }
    }

    /// Look up a cached digest, promoting hits from the previous generation
    /// into `current` so hot root/interior pages survive generation rotations.
    fn get(&mut self, page_id: u32) -> Option<[u8; 32]> {
        if let Some(&digest) = self.current.get(&page_id) {
            return Some(digest);
        }
        let digest = self.prev.remove(&page_id)?;
        self.insert(page_id, digest);
        Some(digest)
    }

    fn insert(&mut self, page_id: u32, digest: [u8; 32]) {
        if self.current.len() >= self.gen_max && !self.current.contains_key(&page_id) {
            // O(1) 2-generation rotation: no O(N) retain scan and no cliff-wipe.
            self.prev = std::mem::take(&mut self.current);
        }
        self.current.insert(page_id, digest);
    }

    fn remove(&mut self, page_id: u32) {
        self.current.remove(&page_id);
        self.prev.remove(&page_id);
    }
}

/// Number of cache-line-isolated `KnownDigests` shards per B-tree (`32` on
/// 64-bit servers so leaf-digest lookups scale linearly across cores with
/// read-lock-first hits; `1` on 32-bit embedded builds).
#[cfg(target_pointer_width = "64")]
const KNOWN_DIGEST_SHARDS: usize = 32;
#[cfg(not(target_pointer_width = "64"))]
const KNOWN_DIGEST_SHARDS: usize = 1;

/// Per-shard generation cap (`current` + `prev` <= `2 * SHARD_GEN_MAX`).
/// On 64-bit servers this scales lazily up to 65,536 known leaf digests per
/// tree (~2.6 MiB worst case at 1 GiB table size, 0 heap bytes when unused),
/// preventing 4-level proof-tree walks on large published tables.
#[cfg(target_pointer_width = "64")]
const SHARD_KNOWN_DIGESTS_GEN_MAX: usize = 1024;
#[cfg(not(target_pointer_width = "64"))]
const SHARD_KNOWN_DIGESTS_GEN_MAX: usize = KNOWN_DIGESTS_GEN_MAX;

/// Number of lock-free direct-mapped `OnceLock` hot digest slots per sealed
/// `ProofState` (`16` on 64-bit servers so the B-tree root and top interior
/// pages resolve with ZERO locks and ZERO atomic RMWs across all cores).
#[cfg(target_pointer_width = "64")]
const HOT_DIGEST_SLOTS: usize = 16;
#[cfg(not(target_pointer_width = "64"))]
const HOT_DIGEST_SLOTS: usize = 1;

#[inline]
fn known_digest_shard_index(page_id: u32) -> usize {
    if KNOWN_DIGEST_SHARDS == 1 {
        0
    } else {
        ((page_id as usize).wrapping_mul(0x9E37_79B9) >> 27) & (KNOWN_DIGEST_SHARDS - 1)
    }
}

#[inline]
fn hot_digest_slot_index(page_id: u32) -> usize {
    if HOT_DIGEST_SLOTS == 1 {
        0
    } else {
        ((page_id as usize).wrapping_mul(0x9E37_79B9) >> 28) & (HOT_DIGEST_SLOTS - 1)
    }
}

#[repr(align(128))]
struct KnownDigestsShard(parking_lot::RwLock<KnownDigests>);

struct ShardedKnownDigests {
    shards: [KnownDigestsShard; KNOWN_DIGEST_SHARDS],
}

impl ShardedKnownDigests {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| {
                KnownDigestsShard(parking_lot::RwLock::new(KnownDigests::with_gen_max(
                    SHARD_KNOWN_DIGESTS_GEN_MAX,
                )))
            }),
        }
    }

    #[inline]
    fn shard(&self, page_id: u32) -> &parking_lot::RwLock<KnownDigests> {
        &self.shards[known_digest_shard_index(page_id)].0
    }

    #[inline]
    fn shard_mut(&mut self, page_id: u32) -> &mut KnownDigests {
        self.shards[known_digest_shard_index(page_id)].0.get_mut()
    }

    /// Read-lock-first lookup: hot hits in `current` take ONLY a shared read
    /// lock with zero writes. Falls back to a write lock solely to promote a
    /// hit from `prev` into `current`.
    #[inline]
    fn get(&self, page_id: u32) -> Option<[u8; 32]> {
        let shard = self.shard(page_id);
        {
            let guard = shard.read();
            if let Some(&digest) = guard.current.get(&page_id) {
                return Some(digest);
            }
            if !guard.prev.contains_key(&page_id) {
                return None;
            }
        }
        shard.write().get(page_id)
    }

    #[inline]
    fn insert(&self, page_id: u32, digest: [u8; 32]) {
        self.shard(page_id).write().insert(page_id, digest);
    }

    #[inline]
    fn insert_mut(&mut self, page_id: u32, digest: [u8; 32]) {
        self.shard_mut(page_id).insert(page_id, digest);
    }

    #[inline]
    fn remove_mut(&mut self, page_id: u32) {
        self.shard_mut(page_id).remove(page_id);
    }
}

struct ProofState {
    root: PageProofRoot,
    sealed: bool,
    /// Lock-free direct-mapped cache of proven digests for sealed trees
    /// (typically populated first by the B-tree root and top interior pages).
    /// Cleared unconditionally under `&mut self` on `begin_mutation` / `set`
    /// so mutable trees never serve stale digests.
    hot_slots: [OnceLock<(u32, [u8; 32])>; HOT_DIGEST_SLOTS],
    /// Digests this state has already proven or set, sharded across 32
    /// cache-line-isolated `RwLock<KnownDigests>` lanes. Without it every page
    /// access walked the four proof levels again.
    known: ShardedKnownDigests,
    /// Entries set since the proof nodes were last written. A page rewritten
    /// many times in one generation reaches its node once, and entries that
    /// share a node rewrite it together. Empty whenever the state is sealed.
    pending: BTreeMap<u32, [u8; 32]>,
}

/// Digests remembered per tree on 32-bit/embedded builds and unit tests.
#[cfg(any(test, not(target_pointer_width = "64")))]
const KNOWN_DIGESTS_MAX: usize = 2048;
/// Per-generation cap (`current` + `prev` stays strictly `<= KNOWN_DIGESTS_MAX`).
#[cfg(any(test, not(target_pointer_width = "64")))]
const KNOWN_DIGESTS_GEN_MAX: usize = KNOWN_DIGESTS_MAX / 2;
/// Entries held back from the proof nodes before they are written anyway.
const PENDING_ENTRIES_MAX: usize = 4096;

fn invalid(page_id: u32, detail: &str) -> PagerError {
    PagerError::InvalidDatabase(format!("page {page_id} generation proof: {detail}"))
}

fn read_node<P: PageStore>(
    pager: &P,
    reference: PageReference,
    level: u8,
    prefix: u32,
    generation: u64,
) -> Result<Page, PagerError> {
    if reference.page_id == 0 {
        return Err(invalid(0, "missing proof node"));
    }
    let page = pager.read_page(reference.page_id)?;
    let node_generation = page_proof::node_generation(page.content(), level, prefix);
    if page.page_id() != reference.page_id
        || page.page_type()? != PageType::NativeMeta
        || page.image_digest() != reference.digest
        || node_generation.is_none_or(|value| value > generation)
    {
        return Err(invalid(reference.page_id, "unexpected proof node image"));
    }
    Ok(page)
}

fn child_reference(page: &Page, level: u8, index: usize) -> Result<PageReference, PagerError> {
    page_proof::decode_reference(&page.content()[page_proof::entry_range(level, index)])
        .ok_or_else(|| invalid(page.page_id(), "invalid child reference"))
}

fn read_entry<P: PageStore>(
    pager: &P,
    reference: PageReference,
    level: u8,
    prefix: u32,
    generation: u64,
    index: usize,
) -> Result<[u8; page_proof::PROOF_REFERENCE_BYTES], PagerError> {
    if reference.page_id == 0 {
        return Err(invalid(0, "missing proof node"));
    }
    pager.with_read_page(reference.page_id, |page| {
        let node_generation = page_proof::node_generation(page.content(), level, prefix);
        if page.page_id() != reference.page_id
            || page.page_type()? != PageType::NativeMeta
            || page.image_digest() != reference.digest
            || node_generation.is_none_or(|value| value > generation)
        {
            return Err(invalid(reference.page_id, "unexpected proof node image"));
        }
        let entry = &page.content()[page_proof::entry_range(level, index)];
        let mut result = [0; page_proof::PROOF_REFERENCE_BYTES];
        result[..entry.len()].copy_from_slice(entry);
        Ok(result)
    })?
}

fn expected_digest<P: PageStore>(
    pager: &P,
    root: PageProofRoot,
    page_id: u32,
) -> Result<[u8; 32], PagerError> {
    let mut reference = root.reference;
    let mut prefix = 0;
    for level in (0..=PROOF_LEVEL_MAX).rev() {
        let index = usize::from(((page_id >> (u32::from(level) * 8)) & 255) as u8);
        let entry = read_entry(pager, reference, level, prefix, root.generation, index)?;
        if level == 0 {
            let digest: [u8; 32] = entry[..32].try_into().expect("leaf digest field");
            if digest == [0; 32] {
                return Err(invalid(page_id, "page is outside this tree's ownership"));
            }
            return Ok(digest);
        }
        reference = page_proof::decode_reference(&entry)
            .ok_or_else(|| invalid(reference.page_id, "invalid child reference"))?;
        if reference.page_id == 0 {
            return Err(invalid(page_id, "page is outside this tree's ownership"));
        }
        prefix = page_proof::child_prefix(prefix, level, index);
    }
    unreachable!("the bounded proof descent reaches its leaf")
}

fn verified_page<P: PageStore>(
    pager: &P,
    expected: [u8; 32],
    page_id: u32,
) -> Result<Page, PagerError> {
    let page = pager.read_page(page_id)?;
    if page.page_id() != page_id || page.image_digest() != expected {
        return Err(invalid(
            page_id,
            "page image differs from its published generation",
        ));
    }
    Ok(page)
}

fn verified_page_with_strategy<P: PageStore>(
    pager: &P,
    expected: [u8; 32],
    page_id: u32,
    strategy: &mut RingBufferContext,
) -> Result<Page, PagerError> {
    let page = pager.read_page_with_strategy(page_id, strategy)?;
    if page.page_id() != page_id || page.image_digest() != expected {
        return Err(invalid(
            page_id,
            "page image differs from its published generation",
        ));
    }
    Ok(page)
}

/// Copy a path on its first mutation after sealing. Later edits reuse private
/// nodes of this generation; the pager's existing cache bounds dirty images.
fn replace_entries<'a, P: PageStore>(
    pager: &P,
    root: PageProofRoot,
    level: u8,
    prefix: u32,
    entries: impl Iterator<Item = (usize, &'a [u8])>,
) -> Result<PageReference, PagerError> {
    let PageProofRoot {
        reference,
        generation,
    } = root;
    let mut page = if reference.page_id == 0 {
        let mut page = pager.allocate_page(PageType::NativeMeta)?;
        page_proof::initialize_node(page.content_mut(), level, prefix, generation);
        page
    } else {
        read_node(pager, reference, level, prefix, generation)?
    };
    let copied = page_proof::node_generation(page.content(), level, prefix) != Some(generation);
    if copied {
        let mut replacement = pager.allocate_page(PageType::NativeMeta)?;
        replacement.content_mut().copy_from_slice(page.content());
        replacement.content_mut()[16..24].copy_from_slice(&generation.to_le_bytes());
        page = replacement;
    }
    for (index, value) in entries {
        let range = page_proof::entry_range(level, index);
        page.content_mut()[range].copy_from_slice(value);
    }
    page.update_checksum();
    let next = PageReference {
        page_id: page.page_id(),
        digest: page.image_digest(),
    };
    pager.write_page(next.page_id, page)?;
    if copied {
        // The constructor requires the host's deferred publication fence.
        pager.free_page(reference.page_id)?;
    }
    Ok(next)
}

/// Apply a sorted batch of `(page_id, digest)` updates bottom-up level by
/// level (`0 -> 1 -> 2 -> 3`) so each touched interior proof node is read,
/// hashed, and written at most once per batch instead of once per leaf
/// (`B-114b`). Produces the exact bit-for-bit root digest of per-leaf updates.
fn update_paths_batched<P: PageStore>(
    pager: &P,
    root: PageProofRoot,
    entries: &[(u32, [u8; 32])],
) -> Result<PageReference, PagerError> {
    if entries.is_empty() {
        return Ok(root.reference);
    }
    let mut existing: HashMap<(u8, u32), PageReference> = HashMap::new();
    existing.insert((PROOF_LEVEL_MAX, 0), root.reference);
    for leaf_group in entries.chunk_by(|left, right| (left.0 >> 8) == (right.0 >> 8)) {
        let sample_id = leaf_group[0].0;
        let mut parent_prefix = 0_u32;
        for level in (1..=PROOF_LEVEL_MAX).rev() {
            let index = usize::from(((sample_id >> (u32::from(level) * 8)) & 255) as u8);
            let child_prefix = page_proof::child_prefix(parent_prefix, level, index);
            if !existing.contains_key(&(level - 1, child_prefix)) {
                let parent_ref = existing[&(level, parent_prefix)];
                let child_ref = if parent_ref.page_id == 0 {
                    PageReference::default()
                } else {
                    let entry = read_entry(
                        pager,
                        parent_ref,
                        level,
                        parent_prefix,
                        root.generation,
                        index,
                    )?;
                    page_proof::decode_reference(&entry)
                        .ok_or_else(|| invalid(parent_ref.page_id, "invalid child reference"))?
                };
                existing.insert((level - 1, child_prefix), child_ref);
            }
            parent_prefix = child_prefix;
        }
    }

    // Level 0 (leaves): update each touched 256-entry leaf once.
    let mut child_updates: Vec<(u32, [u8; page_proof::PROOF_REFERENCE_BYTES])> = Vec::new();
    for leaf_group in entries.chunk_by(|left, right| (left.0 >> 8) == (right.0 >> 8)) {
        let prefix = leaf_group[0].0 & 0xFFFF_FF00;
        let node = PageProofRoot {
            reference: existing[&(0, prefix)],
            generation: root.generation,
        };
        let leaves = leaf_group
            .iter()
            .map(|(id, digest)| (usize::from(*id as u8), digest.as_slice()));
        let new_ref = replace_entries(pager, node, 0, prefix, leaves)?;
        let mut encoded = [0_u8; page_proof::PROOF_REFERENCE_BYTES];
        page_proof::encode_reference(&mut encoded, new_ref);
        child_updates.push((prefix, encoded));
    }

    // Levels 1..=PROOF_LEVEL_MAX: batch sibling updates per parent node once.
    for level in 1..=PROOF_LEVEL_MAX {
        let shift = u32::from(level) * 8;
        let parent_mask = if level == PROOF_LEVEL_MAX {
            0_u32
        } else {
            !0_u32 << ((u32::from(level) + 1) * 8)
        };
        let mut next_updates: Vec<(u32, [u8; page_proof::PROOF_REFERENCE_BYTES])> = Vec::new();
        for group in child_updates.chunk_by(|a, b| (a.0 & parent_mask) == (b.0 & parent_mask)) {
            let parent_prefix = group[0].0 & parent_mask;
            let node = PageProofRoot {
                reference: existing[&(level, parent_prefix)],
                generation: root.generation,
            };
            let links = group.iter().map(|(child_prefix, encoded)| {
                (
                    usize::from(((*child_prefix) >> shift) as u8),
                    encoded.as_slice(),
                )
            });
            let new_ref = replace_entries(pager, node, level, parent_prefix, links)?;
            if level == PROOF_LEVEL_MAX {
                return Ok(new_ref);
            }
            let mut encoded = [0_u8; page_proof::PROOF_REFERENCE_BYTES];
            page_proof::encode_reference(&mut encoded, new_ref);
            next_updates.push((parent_prefix, encoded));
        }
        child_updates = next_updates;
    }

    unreachable!("PROOF_LEVEL_MAX loop always returns at root level")
}

impl ProofState {
    fn clear_hot_slots(&mut self) {
        for slot in &mut self.hot_slots {
            let _ = slot.take();
        }
    }

    fn begin_mutation(&mut self) -> Result<(), PagerError> {
        if self.sealed {
            self.root.generation = self
                .root
                .generation
                .checked_add(1)
                .ok_or_else(|| invalid(self.root.reference.page_id, "generation exhausted"))?;
            self.sealed = false;
            self.clear_hot_slots();
        }
        Ok(())
    }

    fn new(root: PageProofRoot) -> Self {
        Self {
            root,
            sealed: true,
            hot_slots: std::array::from_fn(|_| OnceLock::new()),
            known: ShardedKnownDigests::new(),
            pending: BTreeMap::new(),
        }
    }

    /// The digest the proof holds for a page: lock-free hot slot (root/interior
    /// pages on sealed trees), sharded read-lock-first known cache, pending
    /// uncommitted writes, or verified 4-level proof-tree lookup.
    fn expected<P: PageStore>(&self, pager: &P, page_id: u32) -> Result<[u8; 32], PagerError> {
        let hot_idx = hot_digest_slot_index(page_id);
        if self.sealed {
            if let Some(&(cached_id, digest)) = self.hot_slots[hot_idx].get() {
                if cached_id == page_id {
                    return Ok(digest);
                }
            }
        }
        if let Some(digest) = self.known.get(page_id) {
            if self.sealed && self.hot_slots[hot_idx].get().is_none() {
                let _ = self.hot_slots[hot_idx].set((page_id, digest));
            }
            return Ok(digest);
        }
        let digest = match self.pending.get(&page_id) {
            Some(digest) if *digest == [0; 32] => {
                return Err(invalid(page_id, "page is outside this tree's ownership"))
            }
            Some(digest) => *digest,
            None => expected_digest(pager, self.root, page_id)?,
        };
        self.known.insert(page_id, digest);
        if self.sealed && self.hot_slots[hot_idx].get().is_none() {
            let _ = self.hot_slots[hot_idx].set((page_id, digest));
        }
        Ok(digest)
    }

    fn verified_page<P: PageStore>(&self, pager: &P, page_id: u32) -> Result<Page, PagerError> {
        verified_page(pager, self.expected(pager, page_id)?, page_id)
    }

    /// Prove the stored image of a page about to be replaced, without a copy.
    fn verify_page<P: PageStore>(&self, pager: &P, page_id: u32) -> Result<(), PagerError> {
        self.with_verified_page(pager, page_id, &mut Some(|_: &Page| ()))
    }

    fn verified_page_with_strategy<P: PageStore>(
        &self,
        pager: &P,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Page, PagerError> {
        // Keep proof interior nodes on stock SIEVE while routing the scanned
        // data leaf itself through `strategy` (`BulkRead` ring).
        let expected = self.expected(pager, page_id)?;
        verified_page_with_strategy(pager, expected, page_id, strategy)
    }

    fn with_verified_page<P: PageStore, R, F>(
        &self,
        pager: &P,
        page_id: u32,
        read: &mut Option<F>,
    ) -> Result<R, PagerError>
    where
        F: for<'p> FnOnce(&'p Page) -> R,
    {
        let expected = self.expected(pager, page_id)?;
        pager.with_read_page(page_id, |page| {
            if page.page_id() != page_id || page.image_digest() != expected {
                return Err(invalid(
                    page_id,
                    "page image differs from its published generation",
                ));
            }
            Ok((read
                .take()
                .expect("verified borrowed page callback runs once"))(
                page
            ))
        })?
    }

    fn set<P: PageStore>(
        &mut self,
        pager: &P,
        page_id: u32,
        digest: [u8; 32],
    ) -> Result<(), PagerError> {
        self.begin_mutation()?;
        if digest == [0; 32] {
            self.known.remove_mut(page_id);
        } else {
            self.known.insert_mut(page_id, digest);
        }
        self.pending.insert(page_id, digest);
        if self.pending.len() >= PENDING_ENTRIES_MAX {
            self.write_pending(pager)?;
        }
        Ok(())
    }

    /// Write the entries held back by `set` into the proof nodes bottom-up.
    /// An error leaves the nodes partly written: the store fences.
    fn write_pending<P: PageStore>(&mut self, pager: &P) -> Result<(), PagerError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let pending: Vec<_> = std::mem::take(&mut self.pending).into_iter().collect();
        self.root.reference = update_paths_batched(pager, self.root, &pending)?;
        Ok(())
    }
}

impl<P: PageStore> TreePageStore<P> {
    pub(super) fn sealed_digest(&self) -> Option<[u8; 32]> {
        let proof = self.proof.as_ref()?.read();
        (proof.sealed && !self.failed.load(AtomicOrdering::Acquire))
            .then_some(proof.root.reference.digest)
    }

    pub(super) fn inner(&self) -> &P {
        &self.inner
    }

    /// The digest that proves the present image of a page of this tree.
    pub(super) fn digest_of(&self, page_id: u32) -> Result<[u8; 32], PagerError> {
        let Some(proof) = &self.proof else {
            return Err(invalid(page_id, "the tree has no page proofs"));
        };
        loop {
            {
                let state = proof.read();
                self.available()?;
                let cached = WithoutWaiting {
                    inner: self.inner.as_ref(),
                    would_wait: std::cell::Cell::new(false),
                };
                let result = state.expected(&cached, page_id);
                if !cached.would_wait.get() {
                    return result;
                }
            }
            self.inner.wait_to_retry_read();
        }
    }

    /// Replace many pages and their proofs at once. Answers `false`, with
    /// nothing changed, if one of them is not the page it was prepared from.
    ///
    /// The proof lock is held for all of them, so no reader finds a part of
    /// the change; `publish` sets the root inside it.
    pub(super) fn exchange(
        &self,
        changed: Vec<super::staged::ExchangedPage>,
        added: &[(u32, [u8; 32])],
        freed: &[(u32, [u8; 32])],
        publish: impl FnOnce(),
    ) -> Result<bool, PagerError> {
        let Some(proof) = &self.proof else {
            return Err(invalid(0, "the tree has no page proofs"));
        };
        let _ownership = self.inner.ownership_guard();
        let mut state = proof.write();
        self.available()?;
        let before = changed.iter().map(|page| (page.page_id, page.before));
        for (page_id, digest) in before.chain(freed.iter().copied()) {
            if state.expected(self.inner.as_ref(), page_id)? != digest {
                return Ok(false);
            }
        }
        let result = (|| {
            state.begin_mutation()?;
            for page in changed {
                self.inner.write_prepared_page(page.page_id, page.page)?;
                state.known.insert_mut(page.page_id, page.after);
                state.pending.insert(page.page_id, page.after);
            }
            for &(page_id, digest) in added {
                state.known.insert_mut(page_id, digest);
                state.pending.insert(page_id, digest);
            }
            for &(page_id, _) in freed {
                state.known.remove_mut(page_id);
                state.pending.insert(page_id, [0; 32]);
                self.inner.free_page(page_id)?;
            }
            publish();
            if state.pending.len() >= PENDING_ENTRIES_MAX {
                state.write_pending(self.inner.as_ref())?;
            }
            Ok(true)
        })();
        self.finish(result)
    }

    pub(super) fn has_page_proofs(&self) -> bool {
        self.proof.is_some()
    }

    pub(super) fn legacy(inner: Arc<P>) -> Self {
        Self {
            inner,
            proof: None,
            failed: AtomicBool::new(false),
            writes: AtomicUsize::new(0),
        }
    }

    pub(super) fn verified(inner: Arc<P>, root: PageProofRoot) -> Result<Self, PagerError> {
        if (root.reference.page_id == 0) != (root.reference.digest == [0; 32])
            || (root.reference.page_id != 0 && root.generation == 0)
        {
            return Err(invalid(root.reference.page_id, "invalid sealed root"));
        }
        inner.enable_deferred_reclamation()?;
        Ok(Self {
            inner,
            proof: Some(ProofRwLock::new(ProofState::new(root))),
            failed: AtomicBool::new(false),
            writes: AtomicUsize::new(0),
        })
    }

    pub(super) fn prepare_legacy(&self, pages: &[u32]) -> Result<Self, PagerError> {
        if self.proof.is_some() {
            return Err(invalid(0, "legacy preparation requires an unverified tree"));
        }
        let prepared = Self::verified(Arc::clone(&self.inner), PageProofRoot::default())?;
        {
            let mut state = prepared.proof.as_ref().expect("verified state").write();
            for &id in pages {
                let page = self.inner.read_page(id)?;
                if page.page_id() != id {
                    return Err(invalid(id, "legacy preparation found a misdirected page"));
                }
                page.verify_checksum()?;
                state.set(self.inner.as_ref(), id, page.image_digest())?;
            }
            state.write_pending(self.inner.as_ref())?;
            state.sealed = true;
        }
        Ok(prepared)
    }

    fn available(&self) -> Result<(), PagerError> {
        if self.failed.load(AtomicOrdering::Acquire) {
            return Err(invalid(
                0,
                "proof mutation failed; reopen before further access",
            ));
        }
        Ok(())
    }

    /// The end of a write. One that fails may have written a part.
    fn finish<T>(&self, result: Result<T, PagerError>) -> Result<T, PagerError> {
        match &result {
            Ok(_) => {
                self.writes.fetch_add(1, AtomicOrdering::Relaxed);
            }
            Err(_) => self.failed.store(true, AtomicOrdering::Release),
        }
        result
    }

    /// The end of a read, which changes nothing. When the disk gives no bytes,
    /// the next read may get them. Wrong bytes mark the tree.
    fn finish_read<T>(&self, result: Result<T, PagerError>) -> Result<T, PagerError> {
        match &result {
            Ok(_) => {}
            Err(PagerError::Io(_)) => FAILED_READS.with(|reads| {
                reads.set(reads.get().wrapping_add(1));
            }),
            Err(_) => self.failed.store(true, AtomicOrdering::Release),
        }
        result
    }

    pub(super) fn seal(&self) -> Result<Option<PageProofRoot>, PagerError> {
        let Some(proof) = &self.proof else {
            return Ok(None);
        };
        let _ownership = self.inner.ownership_guard();
        let mut state = proof.write();
        self.available()?;
        let written = state.write_pending(self.inner.as_ref());
        self.finish(written)?;
        state.sealed = true;
        Ok(Some(state.root))
    }

    /// Register digests for pages already allocated and written directly to
    /// `self.inner` (e.g. off-lock pre-written overflow chains, `B-114b`) in
    /// one batched proof-lock acquisition without re-reading or re-hashing.
    pub(super) fn attach_prewritten_page_proofs(
        &self,
        proofs: &[(u32, [u8; 32])],
    ) -> Result<(), PagerError> {
        let Some(proof) = &self.proof else {
            return Ok(());
        };
        if proofs.is_empty() {
            return Ok(());
        }
        let _ownership = self.inner.ownership_guard();
        let mut state = proof.write();
        self.available()?;
        let res = (|| {
            state.begin_mutation()?;
            for &(page_id, digest) in proofs {
                if digest == [0; 32] {
                    return Err(invalid(page_id, "prewritten page missing image digest"));
                }
                state.known.insert_mut(page_id, digest);
                state.pending.insert(page_id, digest);
            }
            if state.pending.len() >= PENDING_ENTRIES_MAX {
                state.write_pending(self.inner.as_ref())?;
            }
            Ok(())
        })();
        self.finish(res)
    }

    pub(super) fn reset_empty(&self) -> Result<(), PagerError> {
        let Some(proof) = &self.proof else {
            return Ok(());
        };
        let _ownership = self.inner.ownership_guard();
        let result = (|| {
            let pages = self.proof_pages()?;
            let mut state = proof.write();
            self.available()?;
            for id in pages {
                // The host's deferred fence retains all previously published paths.
                self.inner.free_page(id)?;
            }
            *state = ProofState::new(PageProofRoot::default());
            Ok(())
        })();
        self.finish(result)
    }

    pub(super) fn proof_pages(&self) -> Result<Vec<u32>, PagerError> {
        Ok(self.page_inventory(false)?.unwrap_or_default())
    }

    /// A sealed map proves ownership independently of damaged data images.
    /// Reading it cannot clear the mutation fence or authorize a new seal.
    pub(super) fn published_owned_pages(&self) -> Result<Option<Vec<u32>>, PagerError> {
        self.page_inventory(true)
    }

    fn page_inventory(&self, include_data: bool) -> Result<Option<Vec<u32>>, PagerError> {
        let Some(proof) = &self.proof else {
            return Ok(None);
        };
        // Walks proof pages, any of which may have to be loaded.
        let _ownership = self.inner.ownership_guard();
        let state = proof.read();
        if include_data {
            if !state.sealed {
                return Err(invalid(
                    0,
                    "ownership inventory requires a sealed generation",
                ));
            }
        } else {
            self.available()?;
        }
        let mut pages = Vec::new();
        if state.root.reference.page_id == 0 {
            return Ok(Some(pages));
        }
        let count = self.inner.page_count()?;
        let mut seen = std::collections::HashSet::new();
        let mut pending = vec![(state.root.reference, PROOF_LEVEL_MAX, 0)];
        while let Some((reference, level, prefix)) = pending.pop() {
            if reference.page_id == 0
                || reference.page_id >= count
                || !seen.insert(reference.page_id)
            {
                return Err(invalid(reference.page_id, "invalid proof node ownership"));
            }
            let page = read_node(
                self.inner.as_ref(),
                reference,
                level,
                prefix,
                state.root.generation,
            )?;
            pages.push(reference.page_id);
            if level != 0 {
                for index in 0..page_proof::PROOF_FANOUT {
                    let child = child_reference(&page, level, index)?;
                    if child.page_id != 0 {
                        pending.push((
                            child,
                            level - 1,
                            page_proof::child_prefix(prefix, level, index),
                        ));
                    }
                }
            } else if include_data {
                for index in 0..page_proof::PROOF_FANOUT {
                    if page.content()[page_proof::entry_range(level, index)] != [0; 32] {
                        let id = page_proof::child_prefix(prefix, level, index);
                        if id == 0 || id >= count || !seen.insert(id) {
                            return Err(invalid(id, "invalid proven data ownership"));
                        }
                        pages.push(id);
                    }
                }
            }
        }
        Ok(Some(pages))
    }
}

/// Reads through a store without ever waiting, and records whether a read
/// would have had to.
struct WithoutWaiting<'a, P> {
    inner: &'a P,
    would_wait: std::cell::Cell<bool>,
}

impl<P: PageStore> PageStore for WithoutWaiting<'_, P> {
    fn read_page(&self, page_id: u32) -> Result<Page, PagerError> {
        match self.inner.try_read_page(page_id)? {
            Some(page) => Ok(page),
            None => {
                self.would_wait.set(true);
                Err(invalid(page_id, "page read would wait for a publication"))
            }
        }
    }
    fn with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError> {
        match self.inner.try_with_read_page(page_id, read)? {
            Some(value) => Ok(value),
            None => {
                self.would_wait.set(true);
                Err(invalid(page_id, "page read would wait for a publication"))
            }
        }
    }
    fn read_page_with_strategy(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Page, PagerError> {
        match self.inner.try_read_page_with_strategy(page_id, strategy)? {
            Some(page) => Ok(page),
            None => {
                self.would_wait.set(true);
                Err(invalid(page_id, "page read would wait for a publication"))
            }
        }
    }
    fn write_page(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        self.inner.write_page(page_id, page)
    }
    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        self.inner.allocate_page(kind)
    }
    fn free_page(&self, page_id: u32) -> Result<(), PagerError> {
        self.inner.free_page(page_id)
    }
    fn page_count(&self) -> Result<u32, PagerError> {
        self.inner.page_count()
    }
}

// Lock order: the store's ownership epoch, then this tree's proof lock.
//
// A publication holds the epoch for its whole duration and takes the proof
// lock inside it (to seal, or to write pages). So nobody may wait for the
// epoch while holding the proof lock. A reader does not wait for the epoch at
// all: the store answers a read outside it, except while the epoch's owner is
// writing an evicted page. The reader lets go of the proof lock for that
// write, because the owner may be writing it from inside this tree.
impl<P: PageStore> PageStore for TreePageStore<P> {
    fn read_page(&self, page_id: u32) -> Result<Page, PagerError> {
        let Some(proof) = &self.proof else {
            return self.inner.read_page(page_id);
        };
        loop {
            {
                let state = proof.read();
                self.available()?;
                let cached = WithoutWaiting {
                    inner: self.inner.as_ref(),
                    would_wait: std::cell::Cell::new(false),
                };
                let result = state.verified_page(&cached, page_id);
                if !cached.would_wait.get() {
                    return self.finish_read(result);
                }
            }
            self.inner.wait_to_retry_read();
        }
    }

    fn with_read_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Result<R, PagerError> {
        let Some(proof) = &self.proof else {
            return self.inner.with_read_page(page_id, read);
        };
        let mut read = Some(read);
        loop {
            {
                let state = proof.read();
                self.available()?;
                let cached = WithoutWaiting {
                    inner: self.inner.as_ref(),
                    would_wait: std::cell::Cell::new(false),
                };
                let result = state.with_verified_page(&cached, page_id, &mut read);
                if !cached.would_wait.get() {
                    return self.finish_read(result);
                }
            }
            self.inner.wait_to_retry_read();
        }
    }

    fn read_page_with_strategy(
        &self,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Page, PagerError> {
        let Some(proof) = &self.proof else {
            return self.inner.read_page_with_strategy(page_id, strategy);
        };
        loop {
            {
                let state = proof.read();
                self.available()?;
                let cached = WithoutWaiting {
                    inner: self.inner.as_ref(),
                    would_wait: std::cell::Cell::new(false),
                };
                let result = state.verified_page_with_strategy(&cached, page_id, strategy);
                if !cached.would_wait.get() {
                    return self.finish_read(result);
                }
            }
            self.inner.wait_to_retry_read();
        }
    }

    fn write_page(&self, page_id: u32, mut page: Page) -> Result<(), PagerError> {
        let Some(proof) = &self.proof else {
            return self.inner.write_page(page_id, page);
        };
        let _ownership = self.inner.ownership_guard();
        let mut state = proof.write();
        self.available()?;
        self.finish_read(state.verify_page(self.inner.as_ref(), page_id))?;
        let result = (|| {
            if page.page_id() != page_id {
                return Err(invalid(page_id, "write address mismatch"));
            }
            page.update_checksum();
            let digest = page.image_digest();
            self.inner.write_page(page_id, page)?;
            state.set(self.inner.as_ref(), page_id, digest)
        })();
        self.finish(result)
    }

    fn write_page_with_strategy(
        &self,
        page_id: u32,
        mut page: Page,
        strategy: &mut RingBufferContext,
    ) -> Result<(), PagerError> {
        let Some(proof) = &self.proof else {
            return self.inner.write_page_with_strategy(page_id, page, strategy);
        };
        let _ownership = self.inner.ownership_guard();
        let mut state = proof.write();
        self.available()?;
        self.finish_read(state.verify_page(self.inner.as_ref(), page_id))?;
        let result = (|| {
            if page.page_id() != page_id {
                return Err(invalid(page_id, "write address mismatch"));
            }
            page.update_checksum();
            let digest = page.image_digest();
            self.inner
                .write_page_with_strategy(page_id, page, strategy)?;
            state.set(self.inner.as_ref(), page_id, digest)
        })();
        self.finish(result)
    }

    fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
        let Some(proof) = &self.proof else {
            return self.inner.allocate_page(kind);
        };
        let _ownership = self.inner.ownership_guard();
        let mut state = proof.write();
        self.available()?;
        let result = (|| {
            let mut page = self.inner.allocate_page(kind)?;
            page.update_checksum();
            let digest = page.image_digest();
            self.inner.write_page(page.page_id(), page.clone())?;
            state.set(self.inner.as_ref(), page.page_id(), digest)?;
            Ok(page)
        })();
        self.finish(result)
    }

    fn allocate_initialized_pages(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<u32>, PagerError> {
        let Some(_) = &self.proof else {
            return self
                .inner
                .allocate_initialized_pages(page_type, count, bypass_cache, fill);
        };
        let pairs =
            self.allocate_initialized_pages_with_digests(page_type, count, bypass_cache, fill)?;
        Ok(pairs.into_iter().map(|(id, _)| id).collect())
    }

    fn allocate_initialized_pages_with_digests(
        &self,
        page_type: PageType,
        count: usize,
        bypass_cache: bool,
        fill: impl FnMut(&[u32], &mut [Page]),
    ) -> Result<Vec<(u32, [u8; 32])>, PagerError> {
        let Some(proof) = &self.proof else {
            return self.inner.allocate_initialized_pages_with_digests(
                page_type,
                count,
                bypass_cache,
                fill,
            );
        };
        if count == 0 {
            return Ok(Vec::new());
        }
        let _ownership = self.inner.ownership_guard();
        let pairs = self.finish(self.inner.allocate_initialized_pages_with_digests(
            page_type,
            count,
            bypass_cache,
            fill,
        ))?;
        let mut state = proof.write();
        self.available()?;
        let res = (|| {
            state.begin_mutation()?;
            for &(page_id, digest) in &pairs {
                state.known.insert_mut(page_id, digest);
                state.pending.insert(page_id, digest);
            }
            if state.pending.len() >= PENDING_ENTRIES_MAX {
                state.write_pending(self.inner.as_ref())?;
            }
            Ok(())
        })();
        self.finish(res)?;
        Ok(pairs)
    }

    fn free_page(&self, page_id: u32) -> Result<(), PagerError> {
        let Some(proof) = &self.proof else {
            return self.inner.free_page(page_id);
        };
        let _ownership = self.inner.ownership_guard();
        let mut state = proof.write();
        self.available()?;
        self.finish_read(state.verify_page(self.inner.as_ref(), page_id))?;
        let result = (|| {
            state.set(self.inner.as_ref(), page_id, [0; 32])?;
            self.inner.free_page(page_id)
        })();
        self.finish(result)
    }

    fn page_count(&self) -> Result<u32, PagerError> {
        self.inner.page_count()
    }
    fn prefetch_hint(&self, page_id: u32) {
        self.inner.prefetch_hint(page_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, AtomicUsize};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Pages {
        next: AtomicU32,
        pages: Mutex<HashMap<u32, Page>>,
        node_writes: AtomicUsize,
        /// The read that fails, counted from now on. 0 = none.
        fail_read: AtomicUsize,
    }

    impl PageStore for Pages {
        fn read_page(&self, id: u32) -> Result<Page, PagerError> {
            let left = self.fail_read.load(AtomicOrdering::Relaxed);
            if left > 0 {
                self.fail_read.store(left - 1, AtomicOrdering::Relaxed);
                if left == 1 {
                    return Err(PagerError::Io(std::io::Error::other("no answer")));
                }
            }
            self.pages
                .lock()
                .expect("pages")
                .get(&id)
                .cloned()
                .ok_or_else(|| invalid(id, "missing page"))
        }
        fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
            if page.page_type()? == PageType::NativeMeta {
                self.node_writes.fetch_add(1, AtomicOrdering::Relaxed);
            }
            self.pages.lock().expect("pages").insert(id, page);
            Ok(())
        }
        fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
            let id = self.next.fetch_add(1, AtomicOrdering::Relaxed) + 1;
            Ok(Page::new(kind, id))
        }
        fn free_page(&self, id: u32) -> Result<(), PagerError> {
            self.pages.lock().expect("pages").remove(&id);
            Ok(())
        }
        fn page_count(&self) -> Result<u32, PagerError> {
            Ok(self.next.load(AtomicOrdering::Relaxed) + 1)
        }
        fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
            Ok(())
        }
    }

    fn store(pages: &Arc<Pages>, root: PageProofRoot) -> TreePageStore<Pages> {
        TreePageStore::verified(Arc::clone(pages), root).expect("proof store")
    }

    fn node_writes(pages: &Pages) -> usize {
        pages.node_writes.load(AtomicOrdering::Relaxed)
    }

    fn leaf(store: &TreePageStore<Pages>) -> u32 {
        store
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate")
            .page_id()
    }

    fn rewrite(store: &TreePageStore<Pages>, id: u32, byte: u8) {
        let mut page = store.read_page(id).expect("proven page");
        page.content_mut()[..8].fill(byte);
        store.write_page(id, page).expect("rewrite");
    }

    fn key(id: u32) -> [u8; 4] {
        id.to_be_bytes()
    }

    /// The even numbers below 4,000, in a sealed tree of several leaves.
    fn sealed_tree() -> (Arc<Pages>, u32, PageProofRoot) {
        let pages = Arc::new(Pages::default());
        let tree = BTree::new_verified(Arc::clone(&pages)).expect("tree");
        for id in (0..4_000).step_by(2) {
            tree.insert(&key(id), &[7; 40]).expect("insert");
        }
        let (root, proof) = tree.seal_page_proofs().expect("seal").expect("proof");
        (pages, root, proof)
    }

    fn keys(tree: &BTree<Pages>) -> BTreeResult<Vec<Vec<u8>>> {
        let mut cursor = tree.cursor_first()?;
        let mut keys = Vec::new();
        while let Some((key, _)) = cursor.next()? {
            keys.push(key);
        }
        Ok(keys)
    }

    #[test]
    fn a_read_that_the_disk_does_not_answer_fails_alone() {
        let (pages, root, proof) = sealed_tree();
        let mut failed = 0;
        for read in 1.. {
            // This tree remembers nothing, so it reads its proof as well.
            let tree = BTree::with_verified_root(Arc::clone(&pages), root, proof).expect("tree");
            pages.fail_read.store(read, AtomicOrdering::Relaxed);
            let first = tree.get(&key(2_000));
            let answered = pages.fail_read.swap(0, AtomicOrdering::Relaxed) > 0;
            assert_eq!(first.is_ok(), answered, "read {read}: {first:?}");
            let value = tree.get(&key(2_000)).expect("the next read");
            assert_eq!(value.as_deref(), Some(&[7; 40][..]));
            assert_eq!(tree.get(&key(2_001)).expect("a missing key"), None);
            assert_eq!(keys(&tree).expect("a scan").len(), 2_000);
            if answered {
                break;
            }
            failed += 1;
        }
        assert!(failed > 4, "{failed} reads failed");
    }

    /// A change that fails before its first write leaves the tree as it was. One
    /// that fails later leaves a tree that nobody can read.
    #[test]
    fn a_change_that_the_disk_interrupts_is_never_seen_half() {
        type Change = fn(&BTree<Pages>) -> BTreeResult<()>;
        let changes: [(&str, Change); 3] = [
            ("one by one", |tree| {
                // Enough for a split in the middle of the tree.
                (1..400)
                    .step_by(2)
                    .try_for_each(|id| tree.upsert(&key(id), &[8; 40]))
            }),
            ("batch", |tree| {
                let items: Vec<_> = (1..400)
                    .step_by(2)
                    .map(|id| (key(id).to_vec(), vec![8; 40]))
                    .collect();
                tree.upsert_batch_sorted(&items)
            }),
            ("delete", |tree| {
                (0..800)
                    .step_by(2)
                    .try_for_each(|id| tree.delete(&key(id)).map(drop))
            }),
        ];
        let (sealed, root, proof) = sealed_tree();
        for (name, change) in changes {
            let (mut whole, mut marked) = (0, 0);
            for read in (1..40).chain((40..).step_by(37)) {
                let pages = Arc::new(Pages {
                    next: AtomicU32::new(sealed.next.load(AtomicOrdering::Relaxed)),
                    pages: Mutex::new(sealed.pages.lock().expect("pages").clone()),
                    ..Default::default()
                });
                let tree =
                    BTree::with_verified_root(Arc::clone(&pages), root, proof).expect("tree");
                pages.fail_read.store(read, AtomicOrdering::Relaxed);
                let result = change(&tree);
                if pages.fail_read.swap(0, AtomicOrdering::Relaxed) > 0 {
                    result.expect("no read failed");
                    break;
                }
                result.expect_err("a read failed");
                match keys(&tree) {
                    Err(error) => {
                        assert!(error.to_string().contains("reopen"), "{name}: {error}");
                        marked += 1;
                    }
                    Ok(before) => {
                        assert!(before.is_sorted(), "{name}, read {read}");
                        if name == "batch" {
                            assert_eq!(before.len(), 2_000, "a part of a batch");
                        }
                        change(&tree).expect("again");
                        whole += 1;
                    }
                }
                if let Ok(after) = keys(&tree) {
                    let expected: Vec<Vec<u8>> = (0..4_000)
                        .filter(|id| match name {
                            "delete" => id % 2 == 0 && *id >= 800,
                            _ => id % 2 == 0 || *id < 400,
                        })
                        .map(|id| key(id).to_vec())
                        .collect();
                    assert!(after == expected, "{name}, read {read}: {}", after.len());
                }
            }
            println!("{name}: {whole} whole, {marked} marked");
            assert!(whole > 0, "{name}: every failed read marked the tree");
        }
    }

    #[test]
    fn a_page_rewritten_in_one_generation_reaches_its_proof_node_once() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let id = leaf(&live);
        for byte in 1..=50 {
            rewrite(&live, id, byte);
        }
        assert_eq!(node_writes(&pages), 0, "an entry reached a node early");
        let root = live.seal().expect("seal").expect("proof");
        assert_eq!(node_writes(&pages), 4, "one node per proof level");

        // A store that remembers nothing proves the page from the nodes.
        let cold = store(&pages, root);
        assert_eq!(cold.read_page(id).expect("cold proof").content()[0], 50);

        // The next generation copies each node once, however many rewrites.
        for byte in 51..=60 {
            rewrite(&live, id, byte);
        }
        let next = live.seal().expect("seal").expect("proof");
        assert_eq!(node_writes(&pages), 8);
        assert_eq!(
            store(&pages, next).read_page(id).expect("next").content()[0],
            60
        );
    }

    #[test]
    fn entries_that_share_a_proof_node_rewrite_it_together() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let ids: Vec<u32> = (0..300).map(|_| leaf(&live)).collect();
        let root = live.seal().expect("seal").expect("proof");
        // Pages 1..=255 share one leaf node and 256..=300 another; bottom-up
        // batching writes the 2 leaf nodes plus the 3 shared interior levels
        // once each (2 + 3 = 5) instead of rewriting all 3 ancestors per leaf.
        assert_eq!(node_writes(&pages), 5);
        let cold = store(&pages, root);
        for &id in &ids {
            cold.read_page(id).expect("cold proof");
        }
    }

    #[test]
    fn a_stale_image_fails_a_remembered_digest() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let id = leaf(&live);
        rewrite(&live, id, 1);
        let old = pages.read_page(id).expect("first image");
        rewrite(&live, id, 2);
        live.read_page(id).expect("remembered and current");
        // The file gives back the image it held before the last write.
        pages.pages.lock().expect("pages").insert(id, old);
        assert!(live.read_page(id).is_err(), "stale image was accepted");
    }

    #[test]
    fn a_freed_page_leaves_the_tree_before_its_entry_reaches_a_node() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let (kept, freed) = (leaf(&live), leaf(&live));
        live.free_page(freed).expect("free");
        let root = live.seal().expect("seal").expect("proof");
        let cold = store(&pages, root);
        cold.read_page(kept).expect("kept page");
        pages
            .write_page(freed, Page::new(PageType::BTreeLeaf, freed))
            .expect("reuse the address");
        assert!(cold.read_page(freed).is_err(), "freed page was proven");
    }

    #[test]
    fn forgetting_remembered_digests_loses_no_entry() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        // More pages than the store remembers and than it holds back, so both
        // limits are crossed with entries on every side of them.
        let ids: Vec<u32> = (0..PENDING_ENTRIES_MAX + KNOWN_DIGESTS_MAX / 2)
            .map(|_| leaf(&live))
            .collect();
        for &id in ids.iter().step_by(7) {
            rewrite(&live, id, 9);
        }
        for &id in &ids {
            live.read_page(id).expect("live proof");
        }
        let root = live.seal().expect("seal").expect("proof");
        let cold = store(&pages, root);
        for (index, &id) in ids.iter().enumerate() {
            let page = cold.read_page(id).expect("cold proof");
            assert_eq!(page.content()[0], if index % 7 == 0 { 9 } else { 0 });
        }
    }

    #[test]
    fn two_generation_known_digests_promotes_hot_entries_and_bounds_size() {
        let mut cache = KnownDigests::new();
        let hot_digest = [0xAA; 32];
        cache.insert(1, hot_digest);
        for page_id in 2..=(KNOWN_DIGESTS_GEN_MAX as u32 + 10) {
            cache.insert(page_id, [page_id as u8; 32]);
        }
        // Page 1 rolled into `prev`; reading it promotes it back into `current`.
        assert_eq!(cache.get(1), Some(hot_digest));
        // Push another full generation so `prev` is discarded.
        for page_id in (KNOWN_DIGESTS_GEN_MAX as u32 + 11)..=(KNOWN_DIGESTS_MAX as u32 + 20) {
            cache.insert(page_id, [page_id as u8; 32]);
        }
        // Hot page 1 survived because it was promoted; cold page 2 was evicted.
        assert_eq!(cache.get(1), Some(hot_digest));
        assert_eq!(cache.get(2), None);
        assert!(cache.current.len() + cache.prev.len() <= KNOWN_DIGESTS_MAX);
        cache.remove(1);
        assert_eq!(cache.get(1), None);
    }

    #[test]
    fn tampered_page_image_rejected_even_after_hot_digest_and_slot_cache() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let id = leaf(&live);
        rewrite(&live, id, 0x33);
        let root = live.seal().expect("seal").expect("proof");

        // Warm both `Page::image_digest()` and `ProofState::hot_slots` + `ShardedKnownDigests`.
        let sealed = store(&pages, root);
        for _ in 0..4 {
            let b = sealed
                .with_read_page(id, |p| p.content()[0])
                .expect("warm verified borrowed read");
            assert_eq!(b, 0x33);
        }

        // 1. Mutate the cached page in place via `as_bytes_mut` (1-bit flip)
        //    without updating the proof: `invalidate_digest` must catch it.
        {
            let mut map = pages.pages.lock().expect("pages");
            map.get_mut(&id).expect("stored page").as_bytes_mut()[256] ^= 0x01;
        }
        assert!(
            sealed.with_read_page(id, |p| p.content()[0]).is_err(),
            "single-bit tampered page must fail borrowed proof verification"
        );

        // 2. Freshly deserialized tampered on-disk bytes (`Page::from_bytes`)
        //    on a clean sealed store must also fail immediately.
        let sealed_disk = store(&pages, root);
        {
            let mut map = pages.pages.lock().expect("pages");
            let mut raw = *map.get(&id).expect("stored page").as_bytes();
            raw[256] ^= 0x01; // restore
            raw[512] ^= 0x04; // flip a different bit in a fresh byte array
            map.insert(id, Page::from_bytes(raw));
        }
        assert!(
            sealed_disk.read_page(id).is_err(),
            "tampered disk bytes must fail proof verification"
        );

        // 3. Mutating a sealed tree clears `hot_slots` (`begin_mutation`) so
        //    stale pre-mutation images are rejected and the new image verifies.
        {
            let mut map = pages.pages.lock().expect("pages");
            map.get_mut(&id).expect("stored page").as_bytes_mut()[512] ^= 0x04;
        }
        let live2 = store(&pages, root);
        assert_eq!(
            live2
                .with_read_page(id, |p| p.content()[0])
                .expect("populate hot_slot"),
            0x33
        );
        let pre_mutation = pages.read_page(id).expect("pre-mutation image");
        rewrite(&live2, id, 0x77);
        assert_eq!(
            live2
                .with_read_page(id, |p| p.content()[0])
                .expect("post-mutation image"),
            0x77
        );
        pages.pages.lock().expect("pages").insert(id, pre_mutation);
        assert!(
            live2.with_read_page(id, |p| p.content()[0]).is_err(),
            "stale pre-mutation image must be rejected after hot_slots invalidation"
        );
    }

    #[test]
    fn sharded_known_digests_promotes_hot_entries_and_bounds_per_shard() {
        let cache = ShardedKnownDigests::new();
        let target_id = 42u32;
        let target_shard = known_digest_shard_index(target_id);
        let hot_digest = [0xCC; 32];
        cache.insert(target_id, hot_digest);

        // Find other page IDs that hash to the exact same shard and roll two
        // generations through that shard.
        let mut same_shard_ids = Vec::new();
        let mut candidate = 100u32;
        while same_shard_ids.len() < SHARD_KNOWN_DIGESTS_GEN_MAX * 2 + 20 {
            if known_digest_shard_index(candidate) == target_shard {
                same_shard_ids.push(candidate);
            }
            candidate += 1;
        }

        for &id in &same_shard_ids[..SHARD_KNOWN_DIGESTS_GEN_MAX + 5] {
            cache.insert(id, [id as u8; 32]);
        }
        // `target_id` rolled into `prev`; read-first -> write-promote brings it back.
        assert_eq!(cache.get(target_id), Some(hot_digest));

        for &id in &same_shard_ids[SHARD_KNOWN_DIGESTS_GEN_MAX + 5..] {
            cache.insert(id, [id as u8; 32]);
        }
        assert_eq!(cache.get(target_id), Some(hot_digest));
        assert_eq!(cache.get(same_shard_ids[0]), None);
        let shard_guard = cache.shards[target_shard].0.read();
        assert!(
            shard_guard.current.len() + shard_guard.prev.len() <= SHARD_KNOWN_DIGESTS_GEN_MAX * 2
        );
    }

    #[test]
    fn concurrent_readers_and_writers_on_sharded_proof_store() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let ids: Vec<u32> = (0..128)
            .map(|i| {
                let id = leaf(&live);
                rewrite(&live, id, (i as u8).wrapping_add(1));
                id
            })
            .collect();
        let root = live.seal().expect("seal").expect("proof");
        let sealed = Arc::new(store(&pages, root));

        // Phase 1: 8 concurrent readers hammering `with_read_page` on the same
        // sealed store (exercising `ProofRwLock`, `hot_slots`, `ShardedKnownDigests`,
        // and `Page::image_digest` under contention).
        let handles: Vec<_> = (0..8)
            .map(|tid| {
                let s = Arc::clone(&sealed);
                let ids = ids.clone();
                std::thread::Builder::new()
                    .stack_size(4 * 1024 * 1024)
                    .spawn(move || {
                        for iter in 0..2_000usize {
                            let idx = (iter.wrapping_mul(31) + tid * 17) % ids.len();
                            let expected_byte = (idx as u8).wrapping_add(1);
                            let got = s
                                .with_read_page(ids[idx], |p| p.content()[0])
                                .expect("sealed concurrent read");
                            assert_eq!(got, expected_byte);
                        }
                    })
                    .expect("spawn reader")
            })
            .collect();
        for h in handles {
            h.join().expect("reader thread");
        }

        // Phase 2: Concurrent readers + active writer mutating and re-sealing
        // the same `TreePageStore` (verifies `ProofRwLock` writer exclusion and
        // `hot_slots` invalidation never race or deadlock).
        let mutable = Arc::new(live);
        let stop = Arc::new(AtomicBool::new(false));
        let reader_handles: Vec<_> = (0..4)
            .map(|tid| {
                let s = Arc::clone(&mutable);
                let ids = ids.clone();
                let stop = Arc::clone(&stop);
                std::thread::Builder::new()
                    .stack_size(4 * 1024 * 1024)
                    .spawn(move || {
                        let mut iter = 0usize;
                        while !stop.load(AtomicOrdering::Relaxed) {
                            let idx = (iter + tid * 13) % ids.len();
                            let got = s
                                .with_read_page(ids[idx], |p| p.content()[0])
                                .expect("concurrent live read");
                            assert_ne!(got, 0);
                            iter += 1;
                        }
                    })
                    .expect("spawn live reader")
            })
            .collect();
        for round in 0..32u8 {
            let idx = usize::from(round) % ids.len();
            rewrite(&mutable, ids[idx], round.wrapping_add(100));
            if round % 8 == 7 {
                mutable.seal().expect("concurrent seal");
            }
        }
        stop.store(true, AtomicOrdering::Relaxed);
        for h in reader_handles {
            h.join().expect("live reader");
        }
    }

    #[test]
    fn b114b_batched_proof_write_pending_matches_single_leaf_updates() {
        // Build two identical page stores and write 700 pages spanning 3 level-0
        // proof leaves (indices 0, 1, 2) and a sparse high page id (crossing
        // level-1 and level-2 boundaries) — one sealed incrementally after each
        // single leaf, one sealed in a single bottom-up `update_paths_batched` pass.
        let backing_batched = Arc::new(Pages::default());
        let backing_serial = Arc::new(Pages::default());

        let tree_batched =
            TreePageStore::verified(Arc::clone(&backing_batched), PageProofRoot::default())
                .expect("batched verified store");
        let tree_serial =
            TreePageStore::verified(Arc::clone(&backing_serial), PageProofRoot::default())
                .expect("serial verified store");

        let ids_batched = tree_batched
            .allocate_initialized_pages(PageType::Overflow, 600, true, |_ids, pages| {
                for (i, page) in pages.iter_mut().enumerate() {
                    page.content_mut()[0..4].copy_from_slice(&(i as u32).to_le_bytes());
                    page.content_mut()[16..20]
                        .copy_from_slice(&((i as u32).wrapping_mul(2654435761)).to_le_bytes());
                }
            })
            .expect("batched allocate_initialized_pages");
        assert_eq!(ids_batched.len(), 600);

        let mut ids_serial = Vec::with_capacity(600);
        for i in 0..600usize {
            let mut page = tree_serial
                .allocate_page(PageType::Overflow)
                .expect("serial allocate");
            page.content_mut()[0..4].copy_from_slice(&(i as u32).to_le_bytes());
            page.content_mut()[16..20]
                .copy_from_slice(&((i as u32).wrapping_mul(2654435761)).to_le_bytes());
            let pid = page.page_id();
            tree_serial.write_page(pid, page).expect("serial write");
            ids_serial.push(pid);
        }
        assert_eq!(ids_batched, ids_serial);

        let root_batched = tree_batched.seal().expect("seal batched").expect("root");
        let root_serial = tree_serial.seal().expect("seal serial").expect("root");
        assert_eq!(
            root_batched.reference.digest, root_serial.reference.digest,
            "batched allocate_initialized_pages + bottom-up proof seal must match serial root digest bit-for-bit"
        );
        assert_eq!(root_batched.generation, root_serial.generation);

        // Reopen verified reader from sealed root and verify every page + proof.
        let reopened = TreePageStore::verified(Arc::clone(&backing_batched), root_batched)
            .expect("reopen sealed batched store");
        for (i, &pid) in ids_batched.iter().enumerate() {
            let got = reopened
                .with_read_page(pid, |p| {
                    u32::from_le_bytes(p.content()[0..4].try_into().unwrap())
                })
                .expect("verified read");
            assert_eq!(got, i as u32);
        }

        // Second generation mutation across multiple leaves + attach_prewritten_page_proofs.
        let prewritten = backing_batched
            .allocate_initialized_pages_with_digests(
                PageType::Overflow,
                300,
                true,
                |_ids, pages| {
                    for (i, page) in pages.iter_mut().enumerate() {
                        page.content_mut()[0..4]
                            .copy_from_slice(&((1000 + i) as u32).to_le_bytes());
                    }
                },
            )
            .expect("prewrite on inner store");
        tree_batched
            .attach_prewritten_page_proofs(&prewritten)
            .expect("attach prewritten proofs");
        let root_gen2 = tree_batched.seal().expect("seal gen2").expect("root gen2");
        assert_eq!(root_gen2.generation, root_batched.generation + 1);
        let reopened_gen2 =
            TreePageStore::verified(backing_batched, root_gen2).expect("reopen gen2 store");
        for (i, &(pid, _)) in prewritten.iter().enumerate() {
            let got = reopened_gen2
                .with_read_page(pid, |p| {
                    u32::from_le_bytes(p.content()[0..4].try_into().unwrap())
                })
                .expect("verified prewritten read");
            assert_eq!(got, (1000 + i) as u32);
        }
    }
}
