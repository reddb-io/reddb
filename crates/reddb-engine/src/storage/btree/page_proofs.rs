use super::*;
use reddb_file::page_proof::{self, PageProofRoot, PageReference, PROOF_LEVEL_MAX};
use std::cell::UnsafeCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::OnceLock;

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

struct ProofRwLock<T> {
    slots: [PaddedProofLockSlot; PROOF_LOCK_SLOTS],
    data: UnsafeCell<T>,
}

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
        ProofRwLockReadGuard {
            _guard: guard,
            data: unsafe { &*self.data.get() },
        }
    }
    #[inline]
    fn write(&self) -> ProofRwLockWriteGuard<'_, T> {
        let guards = std::array::from_fn(|i| self.slots[i].0.write());
        ProofRwLockWriteGuard {
            _guards: guards,
            data: unsafe { &mut *self.data.get() },
        }
    }
}

struct LazyProof {
    initial_root: PageProofRoot,
    state: OnceLock<Box<ProofRwLock<ProofState>>>,
}

impl LazyProof {
    fn new(root: PageProofRoot) -> Self {
        Self {
            initial_root: root,
            state: OnceLock::new(),
        }
    }
    #[inline]
    fn get_or_init(&self) -> &ProofRwLock<ProofState> {
        self.state
            .get_or_init(|| Box::new(ProofRwLock::new(ProofState::new(self.initial_root))))
    }
    #[inline]
    fn is_materialized(&self) -> bool {
        self.state.get().is_some()
    }
    #[inline]
    fn read(&self) -> ProofRwLockReadGuard<'_, ProofState> {
        self.get_or_init().read()
    }
    #[inline]
    fn write(&self) -> ProofRwLockWriteGuard<'_, ProofState> {
        self.get_or_init().write()
    }
}

pub(super) struct TreePageStore<P: PageStore> {
    inner: Arc<P>,
    proof: Option<LazyProof>,
    failed: AtomicBool,
    writes: AtomicUsize,
}

thread_local! {
    static FAILED_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) struct TreeChange<'a, P: PageStore> {
    store: &'a TreePageStore<P>,
    writes: usize,
    failed_reads: usize,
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
            self.prev = std::mem::take(&mut self.current);
        }
        self.current.insert(page_id, digest);
    }
    fn remove(&mut self, page_id: u32) {
        self.current.remove(&page_id);
        self.prev.remove(&page_id);
    }
}

#[cfg(target_pointer_width = "64")]
const KNOWN_DIGEST_SHARDS: usize = 32;
#[cfg(not(target_pointer_width = "64"))]
const KNOWN_DIGEST_SHARDS: usize = 1;

#[cfg(target_pointer_width = "64")]
const SHARD_KNOWN_DIGESTS_GEN_MAX: usize = 1024;
#[cfg(not(target_pointer_width = "64"))]
const SHARD_KNOWN_DIGESTS_GEN_MAX: usize = KNOWN_DIGESTS_GEN_MAX;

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
    hot_slots: [OnceLock<(u32, [u8; 32])>; HOT_DIGEST_SLOTS],
    known: ShardedKnownDigests,
    pending: BTreeMap<u32, [u8; 32]>,
}

#[cfg(any(test, not(target_pointer_width = "64")))]
const KNOWN_DIGESTS_MAX: usize = 2048;
#[cfg(any(test, not(target_pointer_width = "64")))]
const KNOWN_DIGESTS_GEN_MAX: usize = KNOWN_DIGESTS_MAX / 2;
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
    crate::bail_if!(reference.page_id == 0, invalid(0, "missing proof node"));
    let page = pager.read_page(reference.page_id)?;
    let node_generation = page_proof::node_generation(page.content(), level, prefix);
    crate::bail_if!(
        page.page_id() != reference.page_id
            || page.page_type()? != PageType::NativeMeta
            || page.image_digest() != reference.digest
            || node_generation.is_none_or(|value| value > generation),
        invalid(reference.page_id, "unexpected proof node image")
    );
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
    crate::bail_if!(reference.page_id == 0, invalid(0, "missing proof node"));
    pager.with_read_page(reference.page_id, |page| {
        let node_generation = page_proof::node_generation(page.content(), level, prefix);
        crate::bail_if!(
            page.page_id() != reference.page_id
                || page.page_type()? != PageType::NativeMeta
                || page.image_digest() != reference.digest
                || node_generation.is_none_or(|value| value > generation),
            invalid(reference.page_id, "unexpected proof node image")
        );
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
            crate::bail_if!(
                digest == [0; 32],
                invalid(page_id, "page is outside this tree's ownership")
            );
            return Ok(digest);
        }
        reference = page_proof::decode_reference(&entry)
            .ok_or_else(|| invalid(reference.page_id, "invalid child reference"))?;
        crate::bail_if!(
            reference.page_id == 0,
            invalid(page_id, "page is outside this tree's ownership")
        );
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
    crate::bail_if!(
        page.page_id() != page_id || page.image_digest() != expected,
        invalid(page_id, "page image differs from its published generation",)
    );
    Ok(page)
}

fn verified_page_with_strategy<P: PageStore>(
    pager: &P,
    expected: [u8; 32],
    page_id: u32,
    strategy: &mut RingBufferContext,
) -> Result<Page, PagerError> {
    let page = pager.read_page_with_strategy(page_id, strategy)?;
    crate::bail_if!(
        page.page_id() != page_id || page.image_digest() != expected,
        invalid(page_id, "page image differs from its published generation",)
    );
    Ok(page)
}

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
        pager.free_page(reference.page_id)?;
    }
    Ok(next)
}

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
    fn verify_page<P: PageStore>(&self, pager: &P, page_id: u32) -> Result<(), PagerError> {
        self.with_verified_page(pager, page_id, &mut Some(|_: &Page| ()))
    }
    fn verified_page_with_strategy<P: PageStore>(
        &self,
        pager: &P,
        page_id: u32,
        strategy: &mut RingBufferContext,
    ) -> Result<Page, PagerError> {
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
            crate::bail_if!(
                page.page_id() != page_id || page.image_digest() != expected,
                invalid(page_id, "page image differs from its published generation",)
            );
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
        let proof = self.proof.as_ref()?;
        if self.failed.load(AtomicOrdering::Acquire) {
            return None;
        }
        match proof.state.get() {
            Some(state) => {
                let state = state.read();
                (state.sealed && !self.failed.load(AtomicOrdering::Acquire))
                    .then_some(state.root.reference.digest)
            }
            None => Some(proof.initial_root.reference.digest),
        }
    }
    pub(super) fn has_page_proofs(&self) -> bool {
        self.proof.is_some()
    }
    #[doc(hidden)]
    pub(super) fn proof_state_materialized(&self) -> bool {
        self.proof.as_ref().is_some_and(LazyProof::is_materialized)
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
        crate::bail_if!(
            (root.reference.page_id == 0) != (root.reference.digest == [0; 32])
                || (root.reference.page_id != 0 && root.generation == 0),
            invalid(root.reference.page_id, "invalid sealed root")
        );
        inner.enable_deferred_reclamation()?;
        Ok(Self {
            inner,
            proof: Some(LazyProof::new(root)),
            failed: AtomicBool::new(false),
            writes: AtomicUsize::new(0),
        })
    }
    pub(super) fn prepare_legacy(&self, pages: &[u32]) -> Result<Self, PagerError> {
        crate::bail_if!(
            self.proof.is_some(),
            invalid(0, "legacy preparation requires an unverified tree")
        );
        let prepared = Self::verified(Arc::clone(&self.inner), PageProofRoot::default())?;
        {
            let mut state = prepared.proof.as_ref().expect("verified state").write();
            for &id in pages {
                let page = self.inner.read_page(id)?;
                crate::bail_if!(
                    page.page_id() != id,
                    invalid(id, "legacy preparation found a misdirected page")
                );
                page.verify_checksum()?;
                state.set(self.inner.as_ref(), id, page.image_digest())?;
            }
            state.write_pending(self.inner.as_ref())?;
            state.sealed = true;
        }
        Ok(prepared)
    }
    fn available(&self) -> Result<(), PagerError> {
        crate::bail_if!(
            self.failed.load(AtomicOrdering::Acquire),
            invalid(0, "proof mutation failed; reopen before further access",)
        );
        Ok(())
    }
    fn finish<T>(&self, result: Result<T, PagerError>) -> Result<T, PagerError> {
        match &result {
            Ok(_) => {
                self.writes.fetch_add(1, AtomicOrdering::Relaxed);
            }
            Err(_) => self.failed.store(true, AtomicOrdering::Release),
        }
        result
    }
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
        if proof.state.get().is_none() {
            self.available()?;
            return Ok(Some(proof.initial_root));
        }
        let mut state = proof.write();
        self.available()?;
        let written = state.write_pending(self.inner.as_ref());
        self.finish(written)?;
        state.sealed = true;
        Ok(Some(state.root))
    }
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
                crate::bail_if!(
                    digest == [0; 32],
                    invalid(page_id, "prewritten page missing image digest")
                );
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
    pub(super) fn published_owned_pages(&self) -> Result<Option<Vec<u32>>, PagerError> {
        self.page_inventory(true)
    }
    fn page_inventory(&self, include_data: bool) -> Result<Option<Vec<u32>>, PagerError> {
        let Some(proof) = &self.proof else {
            return Ok(None);
        };
        let _ownership = self.inner.ownership_guard();
        if proof.state.get().is_none() && proof.initial_root.reference.page_id == 0 {
            if !include_data {
                self.available()?;
            }
            return Ok(Some(Vec::new()));
        }
        let state = proof.read();
        if include_data {
            crate::bail_if!(
                !state.sealed,
                invalid(0, "ownership inventory requires a sealed generation",)
            );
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
            crate::bail_if!(
                reference.page_id == 0
                    || reference.page_id >= count
                    || !seen.insert(reference.page_id),
                invalid(reference.page_id, "invalid proof node ownership")
            );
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
                        crate::bail_if!(
                            id == 0 || id >= count || !seen.insert(id),
                            invalid(id, "invalid proven data ownership")
                        );
                        pages.push(id);
                    }
                }
            }
        }
        Ok(Some(pages))
    }
}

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
            crate::bail_if!(
                page.page_id() != page_id,
                invalid(page_id, "write address mismatch")
            );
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
            crate::bail_if!(
                page.page_id() != page_id,
                invalid(page_id, "write address mismatch")
            );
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
        fail_read: AtomicUsize,
    }
    impl PageStore for Pages {
        fn read_page(&self, id: u32) -> Result<Page, PagerError> {
            let left = self.fail_read.load(AtomicOrdering::Relaxed);
            if left > 0 {
                self.fail_read.store(left - 1, AtomicOrdering::Relaxed);
                crate::bail_if!(
                    left == 1,
                    PagerError::Io(std::io::Error::other("no answer"))
                );
            }
            self.pages
                .lock()
                .expect("")
                .get(&id)
                .cloned()
                .ok_or_else(|| invalid(id, "missing page"))
        }
        fn write_page(&self, id: u32, page: Page) -> Result<(), PagerError> {
            if page.page_type()? == PageType::NativeMeta {
                self.node_writes.fetch_add(1, AtomicOrdering::Relaxed);
            }
            self.pages.lock().expect("").insert(id, page);
            Ok(())
        }
        fn allocate_page(&self, kind: PageType) -> Result<Page, PagerError> {
            let id = self.next.fetch_add(1, AtomicOrdering::Relaxed) + 1;
            Ok(Page::new(kind, id))
        }
        fn free_page(&self, id: u32) -> Result<(), PagerError> {
            self.pages.lock().expect("").remove(&id);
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
        TreePageStore::verified(Arc::clone(pages), root).expect("")
    }
    fn node_writes(pages: &Pages) -> usize {
        pages.node_writes.load(AtomicOrdering::Relaxed)
    }
    fn leaf(store: &TreePageStore<Pages>) -> u32 {
        store
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id()
    }
    fn rewrite(store: &TreePageStore<Pages>, id: u32, byte: u8) {
        let mut page = store.read_page(id).expect("");
        page.content_mut()[..8].fill(byte);
        store.write_page(id, page).expect("");
    }
    fn key(id: u32) -> [u8; 4] {
        id.to_be_bytes()
    }
    fn sealed_tree() -> (Arc<Pages>, u32, PageProofRoot) {
        let pages = Arc::new(Pages::default());
        let tree = BTree::new_verified(Arc::clone(&pages)).expect("");
        for id in (0..4_000).step_by(2) {
            tree.insert(&key(id), &[7; 40]).expect("");
        }
        let (root, proof) = tree.seal_page_proofs().expect("").expect("");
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
            let tree = BTree::with_verified_root(Arc::clone(&pages), root, proof).expect("");
            pages.fail_read.store(read, AtomicOrdering::Relaxed);
            let first = tree.get(&key(2_000));
            let answered = pages.fail_read.swap(0, AtomicOrdering::Relaxed) > 0;
            assert_eq!(first.is_ok(), answered);
            let value = tree.get(&key(2_000)).expect("");
            assert_eq!(value.as_deref(), Some(&[7; 40][..]));
            assert_eq!(tree.get(&key(2_001)).expect(""), None);
            assert_eq!(keys(&tree).expect("").len(), 2_000);
            if answered {
                break;
            }
            failed += 1;
        }
        assert!(failed > 4);
    }
    #[test]
    fn a_change_that_the_disk_interrupts_is_never_seen_half() {
        type Change = fn(&BTree<Pages>) -> BTreeResult<()>;
        let changes: [(&str, Change); 3] = [
            ("one by one", |tree| {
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
                    pages: Mutex::new(sealed.pages.lock().expect("").clone()),
                    ..Default::default()
                });
                let tree = BTree::with_verified_root(Arc::clone(&pages), root, proof).expect("");
                pages.fail_read.store(read, AtomicOrdering::Relaxed);
                let result = change(&tree);
                if pages.fail_read.swap(0, AtomicOrdering::Relaxed) > 0 {
                    result.expect("");
                    break;
                }
                result.expect_err("a read failed");
                match keys(&tree) {
                    Err(error) => {
                        assert!(error.to_string().contains("reopen"));
                        marked += 1;
                    }
                    Ok(before) => {
                        assert!(before.is_sorted());
                        if name == "batch" {
                            assert_eq!(before.len(), 2_000);
                        }
                        change(&tree).expect("");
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
                    assert!(after == expected);
                }
            }
            println!("{name}: {whole} whole, {marked} marked");
            assert!(whole > 0);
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
        assert_eq!(node_writes(&pages), 0);
        let root = live.seal().expect("").expect("");
        assert_eq!(node_writes(&pages), 4);
        let cold = store(&pages, root);
        assert_eq!(cold.read_page(id).expect("").content()[0], 50);
        for byte in 51..=60 {
            rewrite(&live, id, byte);
        }
        let next = live.seal().expect("").expect("");
        assert_eq!(node_writes(&pages), 8);
        assert_eq!(
            store(&pages, next).read_page(id).expect("").content()[0],
            60
        );
    }
    #[test]
    fn entries_that_share_a_proof_node_rewrite_it_together() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let ids: Vec<u32> = (0..300).map(|_| leaf(&live)).collect();
        let root = live.seal().expect("").expect("");
        assert_eq!(node_writes(&pages), 5);
        let cold = store(&pages, root);
        for &id in &ids {
            cold.read_page(id).expect("");
        }
    }
    #[test]
    fn a_stale_image_fails_a_remembered_digest() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let id = leaf(&live);
        rewrite(&live, id, 1);
        let old = pages.read_page(id).expect("");
        rewrite(&live, id, 2);
        live.read_page(id).expect("");
        pages.pages.lock().expect("").insert(id, old);
        assert!(live.read_page(id).is_err());
    }
    #[test]
    fn a_freed_page_leaves_the_tree_before_its_entry_reaches_a_node() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let (kept, freed) = (leaf(&live), leaf(&live));
        live.free_page(freed).expect("");
        let root = live.seal().expect("").expect("");
        let cold = store(&pages, root);
        cold.read_page(kept).expect("");
        pages
            .write_page(freed, Page::new(PageType::BTreeLeaf, freed))
            .expect("");
        assert!(cold.read_page(freed).is_err());
    }
    #[test]
    fn forgetting_remembered_digests_loses_no_entry() {
        let pages = Arc::new(Pages::default());
        let live = store(&pages, PageProofRoot::default());
        let ids: Vec<u32> = (0..PENDING_ENTRIES_MAX + KNOWN_DIGESTS_MAX / 2)
            .map(|_| leaf(&live))
            .collect();
        for &id in ids.iter().step_by(7) {
            rewrite(&live, id, 9);
        }
        for &id in &ids {
            live.read_page(id).expect("");
        }
        let root = live.seal().expect("").expect("");
        let cold = store(&pages, root);
        for (index, &id) in ids.iter().enumerate() {
            let page = cold.read_page(id).expect("");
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
        assert_eq!(cache.get(1), Some(hot_digest));
        for page_id in (KNOWN_DIGESTS_GEN_MAX as u32 + 11)..=(KNOWN_DIGESTS_MAX as u32 + 20) {
            cache.insert(page_id, [page_id as u8; 32]);
        }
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
        let root = live.seal().expect("").expect("");
        let sealed = store(&pages, root);
        for _ in 0..4 {
            let b = sealed.with_read_page(id, |p| p.content()[0]).expect("");
            assert_eq!(b, 0x33);
        }
        {
            let mut map = pages.pages.lock().expect("");
            map.get_mut(&id).expect("").as_bytes_mut()[256] ^= 0x01;
        }
        assert!(sealed.with_read_page(id, |p| p.content()[0]).is_err());
        let sealed_disk = store(&pages, root);
        {
            let mut map = pages.pages.lock().expect("");
            let mut raw = *map.get(&id).expect("").as_bytes();
            raw[256] ^= 0x01;
            raw[512] ^= 0x04;
            map.insert(id, Page::from_bytes(raw));
        }
        assert!(sealed_disk.read_page(id).is_err());
        {
            let mut map = pages.pages.lock().expect("");
            map.get_mut(&id).expect("").as_bytes_mut()[512] ^= 0x04;
        }
        let live2 = store(&pages, root);
        assert_eq!(
            live2.with_read_page(id, |p| p.content()[0]).expect(""),
            0x33
        );
        let pre_mutation = pages.read_page(id).expect("");
        rewrite(&live2, id, 0x77);
        assert_eq!(
            live2.with_read_page(id, |p| p.content()[0]).expect(""),
            0x77
        );
        pages.pages.lock().expect("").insert(id, pre_mutation);
        assert!(live2.with_read_page(id, |p| p.content()[0]).is_err());
    }
    #[test]
    fn sharded_known_digests_promotes_hot_entries_and_bounds_per_shard() {
        let cache = ShardedKnownDigests::new();
        let target_id = 42u32;
        let target_shard = known_digest_shard_index(target_id);
        let hot_digest = [0xCC; 32];
        cache.insert(target_id, hot_digest);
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
        let root = live.seal().expect("").expect("");
        let sealed = Arc::new(store(&pages, root));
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
                            let got = s.with_read_page(ids[idx], |p| p.content()[0]).expect("");
                            assert_eq!(got, expected_byte);
                        }
                    })
                    .expect("")
            })
            .collect();
        for h in handles {
            h.join().expect("");
        }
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
                            let got = s.with_read_page(ids[idx], |p| p.content()[0]).expect("");
                            assert_ne!(got, 0);
                            iter += 1;
                        }
                    })
                    .expect("")
            })
            .collect();
        for round in 0..32u8 {
            let idx = usize::from(round) % ids.len();
            rewrite(&mutable, ids[idx], round.wrapping_add(100));
            if round % 8 == 7 {
                mutable.seal().expect("");
            }
        }
        stop.store(true, AtomicOrdering::Relaxed);
        for h in reader_handles {
            h.join().expect("");
        }
    }
    #[test]
    fn b114b_batched_proof_write_pending_matches_single_leaf_updates() {
        let backing_batched = Arc::new(Pages::default());
        let backing_serial = Arc::new(Pages::default());
        let tree_batched =
            TreePageStore::verified(Arc::clone(&backing_batched), PageProofRoot::default())
                .expect("");
        let tree_serial =
            TreePageStore::verified(Arc::clone(&backing_serial), PageProofRoot::default())
                .expect("");
        let ids_batched = tree_batched
            .allocate_initialized_pages(PageType::Overflow, 600, true, |_ids, pages| {
                for (i, page) in pages.iter_mut().enumerate() {
                    page.content_mut()[0..4].copy_from_slice(&(i as u32).to_le_bytes());
                    page.content_mut()[16..20]
                        .copy_from_slice(&((i as u32).wrapping_mul(2654435761)).to_le_bytes());
                }
            })
            .expect("");
        assert_eq!(ids_batched.len(), 600);
        let mut ids_serial = Vec::with_capacity(600);
        for i in 0..600usize {
            let mut page = tree_serial.allocate_page(PageType::Overflow).expect("");
            page.content_mut()[0..4].copy_from_slice(&(i as u32).to_le_bytes());
            page.content_mut()[16..20]
                .copy_from_slice(&((i as u32).wrapping_mul(2654435761)).to_le_bytes());
            let pid = page.page_id();
            tree_serial.write_page(pid, page).expect("");
            ids_serial.push(pid);
        }
        assert_eq!(ids_batched, ids_serial);
        let root_batched = tree_batched.seal().expect("").expect("");
        let root_serial = tree_serial.seal().expect("").expect("");
        assert_eq!(root_batched.reference.digest, root_serial.reference.digest);
        assert_eq!(root_batched.generation, root_serial.generation);
        let reopened =
            TreePageStore::verified(Arc::clone(&backing_batched), root_batched).expect("");
        for (i, &pid) in ids_batched.iter().enumerate() {
            let got = reopened
                .with_read_page(pid, |p| {
                    u32::from_le_bytes(p.content()[0..4].try_into().unwrap())
                })
                .expect("");
            assert_eq!(got, i as u32);
        }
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
            .expect("");
        tree_batched
            .attach_prewritten_page_proofs(&prewritten)
            .expect("");
        let root_gen2 = tree_batched.seal().expect("").expect("");
        assert_eq!(root_gen2.generation, root_batched.generation + 1);
        let reopened_gen2 = TreePageStore::verified(backing_batched, root_gen2).expect("");
        for (i, &(pid, _)) in prewritten.iter().enumerate() {
            let got = reopened_gen2
                .with_read_page(pid, |p| {
                    u32::from_le_bytes(p.content()[0..4].try_into().unwrap())
                })
                .expect("");
            assert_eq!(got, (1000 + i) as u32);
        }
    }
    #[test]
    fn lazy_proof_state_stays_unmaterialized_across_sealed_passthrough_and_verifies_on_read() {
        let (pages, root, proof) = sealed_tree();
        let reopened = BTree::with_verified_root(Arc::clone(&pages), root, proof)
            .expect("invariant: valid verified root opens lazily");
        assert!(
            !reopened.proof_state_materialized(),
            "cold verified tree must not allocate ProofRwLock/ShardedKnownDigests on open"
        );
        assert_eq!(
            reopened.sealed_primary_image(),
            Some((root, proof.reference.digest))
        );
        assert!(
            !reopened.proof_state_materialized(),
            "sealed_primary_image must not materialize lazy proof state"
        );
        let passthrough = reopened
            .seal_page_proofs()
            .expect("invariant: untouched tree seals cleanly")
            .expect("invariant: verified tree returns proof root");
        assert_eq!(passthrough, (root, proof));
        assert!(
            !reopened.proof_state_materialized(),
            "untouched checkpoint seal must pass proof root through without materializing"
        );
        let value = reopened
            .get(&key(42))
            .expect("invariant: verified read succeeds")
            .expect("invariant: seeded key exists");
        assert_eq!(value, vec![7; 40]);
        assert!(
            reopened.proof_state_materialized(),
            "first page read must materialize lazy proof state"
        );
        // Verify corruption detection still fires on first read of a lazily opened tree.
        let tampered = Arc::new(Pages {
            next: AtomicU32::new(pages.next.load(AtomicOrdering::Relaxed)),
            pages: Mutex::new(pages.pages.lock().expect("invariant: lock pages").clone()),
            ..Default::default()
        });
        {
            let mut map = tampered.pages.lock().expect("invariant: lock pages");
            let root_page = map.get_mut(&root).expect("invariant: root page exists");
            root_page.content_mut()[0] ^= 0xFF;
            root_page.update_checksum();
        }
        let corrupt_tree = BTree::with_verified_root(tampered, root, proof)
            .expect("invariant: lazy open defers data page read");
        assert!(!corrupt_tree.proof_state_materialized());
        let err = corrupt_tree
            .get(&key(42))
            .expect_err("tampered page must still be rejected on first read");
        assert!(
            err.to_string().contains("published generation"),
            "unexpected corruption error: {err}"
        );
    }
}
