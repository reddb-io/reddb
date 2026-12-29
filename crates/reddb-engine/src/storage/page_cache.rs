use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::cell::UnsafeCell;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use super::page::{Page, PAGE_SIZE};
use super::AtomicU64;

pub const DISABLE_SCAN_RING_STRATEGY_ENV: &str = "REDDB_DISABLE_SCAN_RING_STRATEGY";

pub const DISABLE_BORROWED_PAGE_HITS_ENV: &str = "REDDB_DISABLE_BORROWED_PAGE_HITS";

static SCAN_RING_DISABLED_OVERRIDE: AtomicU8 = AtomicU8::new(0);
static BORROWED_PAGE_HITS_DISABLED_OVERRIDE: AtomicU8 = AtomicU8::new(0);

#[cfg(test)]
thread_local! {
    static TEST_SCAN_RING_DISABLED: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
    static TEST_BORROWED_PAGE_HITS_DISABLED: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

static SCAN_RING_BULK_READ_READS_TOTAL: AtomicU64 = AtomicU64::new(0);
static SCAN_RING_BULK_WRITE_PAGES_TOTAL: AtomicU64 = AtomicU64::new(0);
static SCAN_RING_RECYCLED_PAGES_TOTAL: AtomicU64 = AtomicU64::new(0);
static SCAN_RING_PROTECTED_HOT_PAGES_TOTAL: AtomicU64 = AtomicU64::new(0);

#[cfg(target_pointer_width = "64")]
const GLOBAL_PAGE_HIT_STRIPES_COUNT: usize = 64;
#[cfg(not(target_pointer_width = "64"))]
const GLOBAL_PAGE_HIT_STRIPES_COUNT: usize = 1;

static NEXT_GLOBAL_PAGE_HIT_STRIPE: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn current_global_page_hit_stripe() -> usize {
    if GLOBAL_PAGE_HIT_STRIPES_COUNT == 1 {
        0
    } else {
        thread_local! {
            static STRIPE: usize = NEXT_GLOBAL_PAGE_HIT_STRIPE
                .fetch_add(1, Ordering::Relaxed)
                & (GLOBAL_PAGE_HIT_STRIPES_COUNT - 1);
        }
        STRIPE.with(|&idx| idx)
    }
}

#[repr(align(128))]
struct GlobalPageHitStripe {
    borrowed_hits: AtomicU64,
    borrowed_bytes_saved: AtomicU64,
    borrowed_miss_fallbacks: AtomicU64,
    owned_clone_hits: AtomicU64,
}

impl GlobalPageHitStripe {
    const fn new() -> Self {
        Self {
            borrowed_hits: AtomicU64::new(0),
            borrowed_bytes_saved: AtomicU64::new(0),
            borrowed_miss_fallbacks: AtomicU64::new(0),
            owned_clone_hits: AtomicU64::new(0),
        }
    }
}

static GLOBAL_PAGE_HIT_STRIPES: [GlobalPageHitStripe; GLOBAL_PAGE_HIT_STRIPES_COUNT] =
    [const { GlobalPageHitStripe::new() }; GLOBAL_PAGE_HIT_STRIPES_COUNT];

#[inline]
fn parse_scan_ring_disabled_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

pub fn borrowed_page_hits_disabled_by_env() -> bool {
    std::env::var(DISABLE_BORROWED_PAGE_HITS_ENV)
        .map(|raw| parse_scan_ring_disabled_flag(&raw))
        .unwrap_or(false)
}

#[inline]
pub fn borrowed_page_hits_enabled() -> bool {
    #[cfg(test)]
    if let Some(disabled) = TEST_BORROWED_PAGE_HITS_DISABLED.with(|cell| cell.get()) {
        return !disabled;
    }
    match BORROWED_PAGE_HITS_DISABLED_OVERRIDE.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            static ENV_DISABLED: OnceLock<bool> = OnceLock::new();
            !*ENV_DISABLED.get_or_init(borrowed_page_hits_disabled_by_env)
        }
    }
}

pub fn set_borrowed_page_hits_disabled_override(disabled: Option<bool>) {
    let code = match disabled {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    };
    BORROWED_PAGE_HITS_DISABLED_OVERRIDE.store(code, Ordering::Relaxed);
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BorrowedPageStatsSnapshot {
    pub enabled: bool,
    pub borrowed_hits_total: u64,
    pub bytes_clone_avoided_total: u64,
    pub miss_fallbacks_total: u64,
}

pub fn borrowed_page_stats_snapshot() -> BorrowedPageStatsSnapshot {
    let mut borrowed_hits_total = 0u64;
    let mut bytes_clone_avoided_total = 0u64;
    let mut miss_fallbacks_total = 0u64;
    for stripe in &GLOBAL_PAGE_HIT_STRIPES {
        borrowed_hits_total =
            borrowed_hits_total.saturating_add(stripe.borrowed_hits.load(Ordering::Relaxed));
        bytes_clone_avoided_total = bytes_clone_avoided_total
            .saturating_add(stripe.borrowed_bytes_saved.load(Ordering::Relaxed));
        miss_fallbacks_total = miss_fallbacks_total
            .saturating_add(stripe.borrowed_miss_fallbacks.load(Ordering::Relaxed));
    }
    BorrowedPageStatsSnapshot {
        enabled: borrowed_page_hits_enabled(),
        borrowed_hits_total,
        bytes_clone_avoided_total,
        miss_fallbacks_total,
    }
}

#[inline]
pub(crate) fn record_borrowed_page_hit(page_bytes: u64) {
    let stripe = &GLOBAL_PAGE_HIT_STRIPES[current_global_page_hit_stripe()];
    stripe.borrowed_hits.fetch_add(1, Ordering::Relaxed);
    stripe
        .borrowed_bytes_saved
        .fetch_add(page_bytes, Ordering::Relaxed);
}

#[inline]
pub(crate) fn record_borrowed_page_miss_fallback() {
    GLOBAL_PAGE_HIT_STRIPES[current_global_page_hit_stripe()]
        .borrowed_miss_fallbacks
        .fetch_add(1, Ordering::Relaxed);
}

#[inline]
pub(crate) fn record_owned_page_clone_hit() {
    GLOBAL_PAGE_HIT_STRIPES[current_global_page_hit_stripe()]
        .owned_clone_hits
        .fetch_add(1, Ordering::Relaxed);
}

#[inline]
pub fn owned_page_clone_hits_total() -> u64 {
    let mut total = 0u64;
    for stripe in &GLOBAL_PAGE_HIT_STRIPES {
        total = total.saturating_add(stripe.owned_clone_hits.load(Ordering::Relaxed));
    }
    total
}

pub fn scan_ring_strategy_disabled_by_env() -> bool {
    std::env::var(DISABLE_SCAN_RING_STRATEGY_ENV)
        .map(|raw| parse_scan_ring_disabled_flag(&raw))
        .unwrap_or(false)
}

#[inline]
pub fn scan_ring_strategy_enabled() -> bool {
    #[cfg(test)]
    if let Some(disabled) = TEST_SCAN_RING_DISABLED.with(|cell| cell.get()) {
        return !disabled;
    }
    match SCAN_RING_DISABLED_OVERRIDE.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            static ENV_DISABLED: OnceLock<bool> = OnceLock::new();
            !*ENV_DISABLED.get_or_init(scan_ring_strategy_disabled_by_env)
        }
    }
}

pub fn set_scan_ring_strategy_disabled_override(disabled: Option<bool>) {
    let code = match disabled {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    };
    SCAN_RING_DISABLED_OVERRIDE.store(code, Ordering::Relaxed);
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScanRingStatsSnapshot {
    pub enabled: bool,
    pub bulk_read_reads_total: u64,
    pub bulk_write_pages_total: u64,
    pub recycled_pages_total: u64,
    pub protected_hot_pages_total: u64,
}

pub fn scan_ring_stats_snapshot() -> ScanRingStatsSnapshot {
    ScanRingStatsSnapshot {
        enabled: scan_ring_strategy_enabled(),
        bulk_read_reads_total: SCAN_RING_BULK_READ_READS_TOTAL.load(Ordering::Relaxed),
        bulk_write_pages_total: SCAN_RING_BULK_WRITE_PAGES_TOTAL.load(Ordering::Relaxed),
        recycled_pages_total: SCAN_RING_RECYCLED_PAGES_TOTAL.load(Ordering::Relaxed),
        protected_hot_pages_total: SCAN_RING_PROTECTED_HOT_PAGES_TOTAL.load(Ordering::Relaxed),
    }
}

#[inline]
pub(crate) fn record_scan_ring_bulk_read() {
    SCAN_RING_BULK_READ_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
}

pub const BULK_READ_RING_BYTES: usize = 256 * 1024;

pub const BULK_WRITE_RING_BYTES: usize = 16 * 1024 * 1024;

pub const BULK_READ_RING_PAGES: usize = BULK_READ_RING_BYTES / PAGE_SIZE;

pub const BULK_WRITE_RING_PAGES: usize = BULK_WRITE_RING_BYTES / PAGE_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BufferAccessStrategy {
    #[default]
    Normal,
    BulkRead,
    BulkWrite,
    CustomRing(usize),
}

impl BufferAccessStrategy {
    #[inline]
    pub const fn ring_pages(self) -> Option<usize> {
        match self {
            Self::Normal => None,
            Self::BulkRead => Some(if BULK_READ_RING_PAGES == 0 {
                1
            } else {
                BULK_READ_RING_PAGES
            }),
            Self::BulkWrite => Some(if BULK_WRITE_RING_PAGES == 0 {
                1
            } else {
                BULK_WRITE_RING_PAGES
            }),
            Self::CustomRing(n) => Some(if n == 0 { 1 } else { n }),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RingBufferContext {
    strategy: BufferAccessStrategy,
    max_pages: usize,
    ring: VecDeque<u32>,
    recycled_pages: u64,
    protected_hot_pages: u64,
}

impl RingBufferContext {
    pub fn new(strategy: BufferAccessStrategy) -> Self {
        let max_pages = strategy.ring_pages().unwrap_or(0);
        Self {
            strategy,
            max_pages,
            ring: VecDeque::with_capacity(max_pages.min(1024)),
            recycled_pages: 0,
            protected_hot_pages: 0,
        }
    }

    pub fn bulk_read() -> Self {
        Self::new(BufferAccessStrategy::BulkRead)
    }

    pub fn bulk_write() -> Self {
        Self::new(BufferAccessStrategy::BulkWrite)
    }

    #[inline]
    pub const fn strategy(&self) -> BufferAccessStrategy {
        self.strategy
    }

    #[inline]
    pub const fn max_pages(&self) -> usize {
        self.max_pages
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    #[inline]
    pub const fn recycled_pages(&self) -> u64 {
        self.recycled_pages
    }

    #[inline]
    pub const fn protected_hot_pages(&self) -> u64 {
        self.protected_hot_pages
    }

    fn pop_victim_for_shard(&mut self, target_shard: usize, shard_mask: usize) -> Option<u32> {
        if let Some(pos) = self
            .ring
            .iter()
            .position(|&pid| (pid as usize & shard_mask) == target_shard)
        {
            self.ring.remove(pos)
        } else {
            self.ring.pop_front()
        }
    }
}

enum RingEvictOutcome {
    Absent,
    PromotedToHot,
    Evicted(Option<Page>),
}

#[cfg(target_pointer_width = "64")]
const READER_LOCK_SLOTS: usize = 16;
#[cfg(not(target_pointer_width = "64"))]
const READER_LOCK_SLOTS: usize = 1;

static NEXT_READER_LOCK_SLOT: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn current_reader_lock_slot() -> usize {
    if READER_LOCK_SLOTS == 1 {
        0
    } else {
        thread_local! {
            static SLOT: usize =
                NEXT_READER_LOCK_SLOT.fetch_add(1, Ordering::Relaxed) & (READER_LOCK_SLOTS - 1);
        }
        SLOT.with(|&idx| idx)
    }
}

#[repr(align(128))]
struct PaddedReadSlot(RwLock<()>);

#[repr(align(128))]
struct PaddedRwLock<T> {
    slots: [PaddedReadSlot; READER_LOCK_SLOTS],
    data: UnsafeCell<T>,
}

unsafe impl<T: Send> Send for PaddedRwLock<T> {}
unsafe impl<T: Send + Sync> Sync for PaddedRwLock<T> {}

struct PaddedRwLockReadGuard<'a, T> {
    _guard: RwLockReadGuard<'a, ()>,
    data: &'a T,
}

impl<T> std::ops::Deref for PaddedRwLockReadGuard<'_, T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &Self::Target {
        self.data
    }
}

struct PaddedRwLockWriteGuard<'a, T> {
    _guards: [RwLockWriteGuard<'a, ()>; READER_LOCK_SLOTS],
    data: &'a mut T,
}

impl<T> std::ops::Deref for PaddedRwLockWriteGuard<'_, T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &Self::Target {
        self.data
    }
}

impl<T> std::ops::DerefMut for PaddedRwLockWriteGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.data
    }
}

impl<T> PaddedRwLock<T> {
    #[inline]
    fn new(value: T) -> Self {
        Self {
            slots: std::array::from_fn(|_| PaddedReadSlot(RwLock::new(()))),
            data: UnsafeCell::new(value),
        }
    }
}

#[inline]
fn cache_read<'a, T>(lock: &'a PaddedRwLock<T>) -> PaddedRwLockReadGuard<'a, T> {
    let guard = lock.slots[current_reader_lock_slot()].0.read();
    PaddedRwLockReadGuard {
        _guard: guard,
        data: unsafe { &*lock.data.get() },
    }
}

#[inline]
fn try_cache_read<'a, T>(lock: &'a PaddedRwLock<T>) -> Option<PaddedRwLockReadGuard<'a, T>> {
    let guard = lock.slots[current_reader_lock_slot()].0.try_read()?;
    Some(PaddedRwLockReadGuard {
        _guard: guard,
        data: unsafe { &*lock.data.get() },
    })
}

#[inline]
fn cache_write<'a, T>(lock: &'a PaddedRwLock<T>) -> PaddedRwLockWriteGuard<'a, T> {
    let guards = std::array::from_fn(|i| lock.slots[i].0.write());
    PaddedRwLockWriteGuard {
        _guards: guards,
        data: unsafe { &mut *lock.data.get() },
    }
}

#[inline]
fn cache_lock<'a, T>(lock: &'a Mutex<T>) -> MutexGuard<'a, T> {
    lock.lock()
}

pub const DEFAULT_CACHE_CAPACITY: usize = 100_000;

pub const MIN_CACHE_CAPACITY: usize = 1;

pub const DISABLE_SIEVE_REFAULT_REWIND_ENV: &str = "REDDB_DISABLE_SIEVE_REFAULT_REWIND";

#[inline]
fn parse_refault_rewind_disabled_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

pub fn sieve_refault_rewind_disabled() -> bool {
    std::env::var(DISABLE_SIEVE_REFAULT_REWIND_ENV)
        .map(|raw| parse_refault_rewind_disabled_flag(&raw))
        .unwrap_or(false)
}

#[derive(Debug, Default, Clone, Copy)]
struct EvictionHand {
    pos: usize,
    sample_a: u32,
    sample_b: u32,
    countdown: usize,
}

impl EvictionHand {
    #[inline]
    fn clear_samples(&mut self) {
        self.countdown = 0;
    }

    #[inline]
    fn invalidate_page(&mut self, page_id: u32) {
        if self.countdown > 0 && (self.sample_a == page_id || self.sample_b == page_id) {
            self.countdown = 0;
        }
    }

    #[inline]
    fn reset_all(&mut self) {
        *self = Self::default();
    }
}

struct CacheEntry {
    page_id: u32,
    page: Page,
    pin_count: usize,
    dirty: bool,
}

impl CacheEntry {
    fn new(page_id: u32, page: Page, dirty: bool) -> Self {
        Self {
            page_id,
            page,
            pin_count: 0,
            dirty,
        }
    }
}

const CACHE_LINE: usize = 64;

const TAG_EMPTY: u32 = u32::MAX;

#[repr(align(64))]
struct VisitedLine([AtomicBool; CACHE_LINE]);

const TAGS_PER_LINE: usize = CACHE_LINE / 4;

#[repr(align(64))]
struct TagLine([AtomicU32; TAGS_PER_LINE]);

const SLOT_STATES_PER_LINE: usize = 16;
const STATE_VISITED_BIT: u64 = 1u64 << 32;
const STATE_GEN_SHIFT: u32 = 33;
const STATE_GEN_MASK: u64 = (1u64 << 31) - 1;

#[inline]
const fn pack_slot_state(tag: u32, visited: bool, generation: u64) -> u64 {
    (tag as u64)
        | if visited { STATE_VISITED_BIT } else { 0 }
        | ((generation & STATE_GEN_MASK) << STATE_GEN_SHIFT)
}

#[repr(align(128))]
struct SlotStateLine([AtomicU64; SLOT_STATES_PER_LINE]);

struct ShardMeta {
    visited: Box<[VisitedLine]>,
    tag: Box<[TagLine]>,
    slot_state: Box<[SlotStateLine]>,
    capacity: usize,
}

impl ShardMeta {
    fn new(capacity: usize) -> Self {
        let visited = (0..capacity.div_ceil(CACHE_LINE))
            .map(|_| VisitedLine(std::array::from_fn(|_| AtomicBool::new(false))))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let tag = (0..capacity.div_ceil(TAGS_PER_LINE))
            .map(|_| TagLine(std::array::from_fn(|_| AtomicU32::new(TAG_EMPTY))))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let slot_state = (0..capacity.div_ceil(SLOT_STATES_PER_LINE))
            .map(|_| {
                SlotStateLine(std::array::from_fn(|_| {
                    AtomicU64::new(pack_slot_state(TAG_EMPTY, false, 0))
                }))
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            visited,
            tag,
            slot_state,
            capacity,
        }
    }

    #[inline]
    fn mark_visited(&self, slot: usize) {
        if let Some(b) = self.visited_bit(slot) {
            if !b.load(Ordering::Relaxed) {
                b.store(true, Ordering::Relaxed);
            }
        }
        if let Some(cell) = self.slot_state_cell(slot) {
            let cur = cell.load(Ordering::Relaxed);
            if (cur & STATE_VISITED_BIT) == 0 && (cur as u32) != TAG_EMPTY {
                let _ = cell.compare_exchange(
                    cur,
                    cur | STATE_VISITED_BIT,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            }
        }
    }

    #[inline]
    fn mark_visited_if_tagged(&self, slot: usize, page_id: u32) -> bool {
        let Some(cell) = self.slot_state_cell(slot) else {
            return false;
        };
        let cur = cell.load(Ordering::Relaxed);
        if (cur as u32) != page_id {
            return false;
        }
        if (cur & STATE_VISITED_BIT) != 0 {
            return false;
        }
        if cell
            .compare_exchange(
                cur,
                cur | STATE_VISITED_BIT,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            if let Some(b) = self.visited_bit(slot) {
                if !b.load(Ordering::Relaxed) {
                    b.store(true, Ordering::Relaxed);
                }
            }
            true
        } else {
            false
        }
    }

    #[inline]
    fn is_visited(&self, slot: usize) -> bool {
        if let Some(cell) = self.slot_state_cell(slot) {
            if (cell.load(Ordering::Relaxed) & STATE_VISITED_BIT) != 0 {
                return true;
            }
        }
        self.visited_bit(slot)
            .map(|b| b.load(Ordering::Relaxed))
            .unwrap_or(false)
    }

    #[inline]
    fn clear_visited(&self, slot: usize) {
        if let Some(b) = self.visited_bit(slot) {
            if b.load(Ordering::Relaxed) {
                b.store(false, Ordering::Relaxed);
            }
        }
        if let Some(cell) = self.slot_state_cell(slot) {
            let cur = cell.load(Ordering::Relaxed);
            if (cur & STATE_VISITED_BIT) != 0 {
                let _ = cell.compare_exchange(
                    cur,
                    cur & !STATE_VISITED_BIT,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            }
        }
    }

    #[cfg(test)]
    #[inline]
    fn tag(&self, slot: usize) -> u32 {
        self.tag_slot(slot)
            .map(|t| t.load(Ordering::Relaxed))
            .unwrap_or(TAG_EMPTY)
    }

    #[inline]
    fn occupy(&self, slot: usize, page_id: u32) {
        if let Some(t) = self.tag_slot(slot) {
            t.store(page_id, Ordering::Relaxed);
        }
        if let Some(b) = self.visited_bit(slot) {
            b.store(false, Ordering::Relaxed);
        }
        if let Some(cell) = self.slot_state_cell(slot) {
            let prev_gen = (cell.load(Ordering::Relaxed) >> STATE_GEN_SHIFT) & STATE_GEN_MASK;
            let next_gen = prev_gen.wrapping_add(1) & STATE_GEN_MASK;
            cell.store(pack_slot_state(page_id, false, next_gen), Ordering::Relaxed);
        }
    }

    #[inline]
    fn vacate(&self, slot: usize) {
        if let Some(t) = self.tag_slot(slot) {
            t.store(TAG_EMPTY, Ordering::Relaxed);
        }
        if let Some(b) = self.visited_bit(slot) {
            b.store(false, Ordering::Relaxed);
        }
        if let Some(cell) = self.slot_state_cell(slot) {
            let prev_gen = (cell.load(Ordering::Relaxed) >> STATE_GEN_SHIFT) & STATE_GEN_MASK;
            let next_gen = prev_gen.wrapping_add(1) & STATE_GEN_MASK;
            cell.store(
                pack_slot_state(TAG_EMPTY, false, next_gen),
                Ordering::Relaxed,
            );
        }
    }

    fn reset(&self) {
        for line in self.visited.iter() {
            for b in line.0.iter() {
                b.store(false, Ordering::Relaxed);
            }
        }
        for line in self.tag.iter() {
            for t in line.0.iter() {
                t.store(TAG_EMPTY, Ordering::Relaxed);
            }
        }
        for line in self.slot_state.iter() {
            for cell in line.0.iter() {
                let prev_gen = (cell.load(Ordering::Relaxed) >> STATE_GEN_SHIFT) & STATE_GEN_MASK;
                let next_gen = prev_gen.wrapping_add(1) & STATE_GEN_MASK;
                cell.store(
                    pack_slot_state(TAG_EMPTY, false, next_gen),
                    Ordering::Relaxed,
                );
            }
        }
    }

    #[inline]
    fn visited_bit(&self, slot: usize) -> Option<&AtomicBool> {
        if slot >= self.capacity {
            return None;
        }
        self.visited
            .get(slot / CACHE_LINE)
            .map(|line| &line.0[slot % CACHE_LINE])
    }

    #[inline]
    fn tag_slot(&self, slot: usize) -> Option<&AtomicU32> {
        if slot >= self.capacity {
            return None;
        }
        self.tag
            .get(slot / TAGS_PER_LINE)
            .map(|line| &line.0[slot % TAGS_PER_LINE])
    }

    #[inline]
    fn slot_state_cell(&self, slot: usize) -> Option<&AtomicU64> {
        if slot >= self.capacity {
            return None;
        }
        self.slot_state
            .get(slot / SLOT_STATES_PER_LINE)
            .map(|line| &line.0[slot % SLOT_STATES_PER_LINE])
    }
}

#[derive(Debug, Default, Clone)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub writebacks: u64,
    pub hand_rewinds: u64,
    pub refault_rewind_hits: u64,
    pub owned_clone_hits: u64,
}

impl CacheStats {
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 {
            0.0
        } else {
            self.hits as f64 / total as f64
        }
    }
}

const STAT_STRIPES: usize = READER_LOCK_SLOTS;

#[inline]
fn current_stat_stripe() -> usize {
    current_reader_lock_slot()
}

#[repr(align(128))]
#[derive(Debug, Default)]
struct StatStripe {
    hits: AtomicU64,
    misses: AtomicU64,
    owned_clone_hits: AtomicU64,
}

#[derive(Debug)]
struct AtomicCacheStats {
    stripes: [StatStripe; STAT_STRIPES],
    evictions: AtomicU64,
    writebacks: AtomicU64,
    hand_rewinds: AtomicU64,
    refault_rewind_hits: AtomicU64,
}

impl Default for AtomicCacheStats {
    fn default() -> Self {
        Self {
            stripes: std::array::from_fn(|_| StatStripe::default()),
            evictions: AtomicU64::new(0),
            writebacks: AtomicU64::new(0),
            hand_rewinds: AtomicU64::new(0),
            refault_rewind_hits: AtomicU64::new(0),
        }
    }
}

impl AtomicCacheStats {
    #[inline]
    fn record_hit(&self) {
        self.stripes[current_stat_stripe()]
            .hits
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn record_miss(&self) {
        self.stripes[current_stat_stripe()]
            .misses
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn record_owned_clone_hit(&self) {
        self.stripes[current_stat_stripe()]
            .owned_clone_hits
            .fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> CacheStats {
        let mut hits = 0u64;
        let mut misses = 0u64;
        let mut owned_clone_hits = 0u64;
        for stripe in &self.stripes {
            hits = hits.saturating_add(stripe.hits.load(Ordering::Relaxed));
            misses = misses.saturating_add(stripe.misses.load(Ordering::Relaxed));
            owned_clone_hits =
                owned_clone_hits.saturating_add(stripe.owned_clone_hits.load(Ordering::Relaxed));
        }
        CacheStats {
            hits,
            misses,
            evictions: self.evictions.load(Ordering::Relaxed),
            writebacks: self.writebacks.load(Ordering::Relaxed),
            hand_rewinds: self.hand_rewinds.load(Ordering::Relaxed),
            refault_rewind_hits: self.refault_rewind_hits.load(Ordering::Relaxed),
            owned_clone_hits,
        }
    }

    fn reset(&self) {
        for stripe in &self.stripes {
            stripe.hits.store(0, Ordering::Relaxed);
            stripe.misses.store(0, Ordering::Relaxed);
            stripe.owned_clone_hits.store(0, Ordering::Relaxed);
        }
        self.evictions.store(0, Ordering::Relaxed);
        self.writebacks.store(0, Ordering::Relaxed);
        self.hand_rewinds.store(0, Ordering::Relaxed);
        self.refault_rewind_hits.store(0, Ordering::Relaxed);
    }
}

#[repr(align(128))]
struct CachePaddedLen(AtomicUsize);

impl CachePaddedLen {
    fn new() -> Self {
        Self(AtomicUsize::new(0))
    }
}

#[repr(align(128))]
pub struct PageCacheShard {
    capacity: usize,
    target: AtomicUsize,
    len: AtomicUsize,
    parent_total: Option<Arc<CachePaddedLen>>,
    structure: Mutex<()>,
    index: PaddedRwLock<HashMap<u32, usize>>,
    fifo: Mutex<VecDeque<u32>>,
    entries: PaddedRwLock<Vec<Option<CacheEntry>>>,
    meta: ShardMeta,
    free_slots: Mutex<Vec<usize>>,
    hand: Mutex<EvictionHand>,
    refault_rewind_enabled: AtomicBool,
    stats: AtomicCacheStats,
    dirty_evictions: AtomicU64,
}

impl PageCacheShard {
    pub fn new(capacity: usize) -> Self {
        Self::new_with_parent(capacity, None)
    }

    fn new_with_parent(capacity: usize, parent_total: Option<Arc<CachePaddedLen>>) -> Self {
        let capacity = capacity.max(MIN_CACHE_CAPACITY);

        Self {
            capacity,
            len: AtomicUsize::new(0),
            parent_total,
            structure: Mutex::new(()),
            index: PaddedRwLock::new(HashMap::new()),
            fifo: Mutex::new(VecDeque::new()),
            entries: PaddedRwLock::new(Vec::new()),
            meta: ShardMeta::new(capacity),
            target: AtomicUsize::new(capacity),
            free_slots: Mutex::new(Vec::new()),
            hand: Mutex::new(EvictionHand::default()),
            refault_rewind_enabled: AtomicBool::new(!sieve_refault_rewind_disabled()),
            stats: AtomicCacheStats::default(),
            dirty_evictions: AtomicU64::new(0),
        }
    }

    #[inline]
    fn inc_len(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        self.len.fetch_add(delta, Ordering::Relaxed);
        if let Some(total) = &self.parent_total {
            total.0.fetch_add(delta, Ordering::Relaxed);
        }
    }

    #[inline]
    fn dec_len(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        self.len.fetch_sub(delta, Ordering::Relaxed);
        if let Some(total) = &self.parent_total {
            total.0.fetch_sub(delta, Ordering::Relaxed);
        }
    }

    pub fn with_refault_rewind(self, enabled: bool) -> Self {
        self.set_refault_rewind_enabled(enabled);
        self
    }

    #[inline]
    pub fn refault_rewind_enabled(&self) -> bool {
        self.refault_rewind_enabled.load(Ordering::Relaxed)
    }

    pub fn set_refault_rewind_enabled(&self, enabled: bool) {
        self.refault_rewind_enabled
            .store(enabled, Ordering::Relaxed);
        cache_lock(&self.hand).clear_samples();
    }

    pub fn with_default_capacity() -> Self {
        Self::new(DEFAULT_CACHE_CAPACITY)
    }

    pub fn dirty_evictions(&self) -> u64 {
        self.dirty_evictions.load(Ordering::SeqCst)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn stats(&self) -> CacheStats {
        self.stats.snapshot()
    }

    pub fn reset_stats(&self) {
        self.stats.reset();
    }

    pub fn get(&self, page_id: u32) -> Option<Page> {
        self.get_with_touch(page_id, true)
    }

    pub fn get_with_touch(&self, page_id: u32, touch_visited: bool) -> Option<Page> {
        let page = self.with_page_touch(page_id, touch_visited, Page::clone);
        if page.is_some() {
            self.stats.record_owned_clone_hit();
            record_owned_page_clone_hit();
        }
        page
    }

    #[inline]
    pub fn with_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Option<R> {
        self.with_page_touch(page_id, true, read)
    }

    pub fn with_page_touch<R>(
        &self,
        page_id: u32,
        touch_visited: bool,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Option<R> {
        let index = cache_read(&self.index);
        let slot = match index.get(&page_id) {
            Some(&s) => s,
            None => {
                drop(index);
                self.stats.record_miss();
                return None;
            }
        };
        drop(index);

        #[cfg(test)]
        tests::after_slot_lookup();

        let entries = cache_read(&self.entries);
        if let Some(entry) = entries
            .get(slot)
            .and_then(|e| e.as_ref())
            .filter(|entry| entry.page_id == page_id)
        {
            let result = read(&entry.page);
            drop(entries);

            if touch_visited {
                let _ = self.meta.mark_visited_if_tagged(slot, page_id);
            }

            self.stats.record_hit();

            Some(result)
        } else {
            drop(entries);
            self.stats.record_miss();
            None
        }
    }

    fn evict_ring_victim(&self, page_id: u32, allow_dirty: bool) -> RingEvictOutcome {
        let _structure = cache_lock(&self.structure);
        let slot = {
            let index = cache_read(&self.index);
            match index.get(&page_id) {
                Some(&s) => s,
                None => return RingEvictOutcome::Absent,
            }
        };
        if self.meta.is_visited(slot) {
            return RingEvictOutcome::PromotedToHot;
        }
        let (evicted_page, dirty) = {
            let mut entries = cache_write(&self.entries);
            let Some(entry) = entries.get(slot).and_then(|e| e.as_ref()) else {
                return RingEvictOutcome::Absent;
            };
            if entry.page_id != page_id {
                return RingEvictOutcome::Absent;
            }
            if entry.pin_count > 0 || (!allow_dirty && entry.dirty) {
                return RingEvictOutcome::PromotedToHot;
            }
            let entry = entries[slot].take().expect("validated ring victim");
            if entry.dirty {
                self.dirty_evictions.fetch_add(1, Ordering::SeqCst);
            }
            (entry.page, entry.dirty)
        };
        self.meta.vacate(slot);
        {
            let mut index = cache_write(&self.index);
            if index.remove(&page_id).is_some() {
                self.dec_len(1);
            }
        }
        {
            let mut fifo = cache_lock(&self.fifo);
            if let Some(pos) = fifo.iter().position(|&id| id == page_id) {
                fifo.remove(pos);
                let mut hand = cache_lock(&self.hand);
                if pos < hand.pos && hand.pos > 0 {
                    hand.pos -= 1;
                }
                hand.invalidate_page(page_id);
            }
        }
        {
            let mut free_slots = cache_lock(&self.free_slots);
            free_slots.push(slot);
        }
        self.stats.evictions.fetch_add(1, Ordering::Relaxed);
        if dirty {
            self.stats.writebacks.fetch_add(1, Ordering::Relaxed);
            RingEvictOutcome::Evicted(Some(evicted_page))
        } else {
            RingEvictOutcome::Evicted(None)
        }
    }

    pub fn insert(&self, page_id: u32, page: Page) -> Option<Page> {
        self.insert_inner(page_id, page, false, true, true)
    }

    fn insert_inner(
        &self,
        page_id: u32,
        page: Page,
        dirty: bool,
        replace_existing: bool,
        train_refault: bool,
    ) -> Option<Page> {
        let _structure = cache_lock(&self.structure);
        {
            let index = cache_read(&self.index);
            if let Some(&slot) = index.get(&page_id) {
                drop(index);

                let mut entries = cache_write(&self.entries);
                if let Some(Some(entry)) = entries.get_mut(slot) {
                    if replace_existing {
                        entry.page = page;
                        entry.dirty |= dirty;
                    }
                }
                drop(entries);
                self.meta.mark_visited(slot);
                return None;
            }
        }

        let mut evicted = None;

        let current_len = self.len();
        if current_len >= self.target.load(Ordering::Relaxed) {
            evicted = self.evict(None, train_refault.then_some(page_id));
        }

        let slot = {
            let mut free_slots = cache_lock(&self.free_slots);
            if let Some(slot) = free_slots.pop() {
                slot
            } else {
                drop(free_slots);
                let mut entries = cache_write(&self.entries);
                let slot = entries.len();
                entries.push(None);
                slot
            }
        };

        {
            let mut entries = cache_write(&self.entries);

            while entries.len() <= slot {
                entries.push(None);
            }

            entries[slot] = Some(CacheEntry::new(page_id, page, dirty));
        }

        {
            let mut index = cache_write(&self.index);
            if index.insert(page_id, slot).is_none() {
                self.inc_len(1);
            }
        }

        self.meta.occupy(slot, page_id);

        {
            let mut fifo = cache_lock(&self.fifo);
            fifo.push_back(page_id);
        }

        evicted
    }

    pub fn insert_dirty(&self, page_id: u32, page: Page) -> Option<Page> {
        let evicted = self.insert_inner(page_id, page, true, true, true);
        #[cfg(test)]
        tests::after_insert_publish();
        evicted
    }

    pub fn insert_if_absent(&self, page_id: u32, page: Page) -> Option<Page> {
        self.insert_inner(page_id, page, false, false, true)
    }

    fn insert_if_absent_bulk(&self, page_id: u32, page: Page) -> Option<Page> {
        self.insert_inner(page_id, page, false, false, false)
    }

    fn insert_dirty_bulk(&self, page_id: u32, page: Page) -> Option<Page> {
        let evicted = self.insert_inner(page_id, page, true, true, false);
        #[cfg(test)]
        tests::after_insert_publish();
        evicted
    }

    fn evict(&self, mut clean_probes: Option<&mut usize>, incoming: Option<u32>) -> Option<Page> {
        let mut fifo = cache_lock(&self.fifo);
        let mut hand = cache_lock(&self.hand);

        if fifo.is_empty() {
            return None;
        }

        let fifo_len = fifo.len();
        let refault_enabled = self.refault_rewind_enabled.load(Ordering::Relaxed);
        if refault_enabled {
            if let Some(incoming_id) = incoming {
                if hand.countdown > 0
                    && (hand.sample_a == incoming_id || hand.sample_b == incoming_id)
                {
                    self.stats
                        .refault_rewind_hits
                        .fetch_add(1, Ordering::Relaxed);
                    if hand.pos > 0 && hand.pos < fifo_len {
                        hand.pos = 0;
                        self.stats.hand_rewinds.fetch_add(1, Ordering::Relaxed);
                    }
                    hand.countdown = 0;
                }
            }
        }
        let mut attempts = 0;

        loop {
            if attempts >= fifo_len * 2 {
                return None;
            }

            if hand.pos >= fifo_len {
                hand.pos = 0;
            }

            if let Some(left) = clean_probes.as_deref_mut() {
                if *left == 0 {
                    return None;
                }
                *left -= 1;
            }
            let page_id = fifo[hand.pos];
            attempts += 1;

            let slot = {
                let index = cache_read(&self.index);
                match index.get(&page_id) {
                    Some(&s) => s,
                    None => {
                        hand.pos += 1;
                        continue;
                    }
                }
            };

            let should_evict = {
                let entries = cache_read(&self.entries);
                match entries.get(slot).and_then(|e| e.as_ref()) {
                    Some(entry) => {
                        if entry.pin_count > 0 || (clean_probes.is_some() && entry.dirty) {
                            false
                        } else if self.meta.is_visited(slot) {
                            false
                        } else {
                            true
                        }
                    }
                    None => {
                        hand.pos += 1;
                        continue;
                    }
                }
            };

            if !should_evict {
                self.meta.clear_visited(slot);
                hand.pos += 1;
                continue;
            }

            #[cfg(test)]
            tests::before_evict_take();
            let (evicted_page, dirty) = {
                let mut entries = cache_write(&self.entries);
                let Some(entry) = entries.get(slot).and_then(|e| e.as_ref()) else {
                    hand.pos += 1;
                    continue;
                };
                if entry.pin_count > 0 || (clean_probes.is_some() && entry.dirty) {
                    hand.pos += 1;
                    continue;
                }
                assert_eq!(
                    entry.page_id, page_id,
                    "invariant: eviction owns the indexed slot"
                );
                let entry = entries[slot].take().expect("validated cache candidate");
                if entry.dirty {
                    self.dirty_evictions.fetch_add(1, Ordering::SeqCst);
                }
                (entry.page, entry.dirty)
            };

            self.meta.vacate(slot);

            {
                let mut index = cache_write(&self.index);
                if index.remove(&page_id).is_some() {
                    self.dec_len(1);
                }
            }

            fifo.remove(hand.pos);
            if refault_enabled {
                if let Some(incoming_id) = incoming {
                    let effective_cap = self.target.load(Ordering::Relaxed).max(1);
                    if hand.countdown == 0 {
                        let jitter_span = (effective_cap / 8).min(4096);
                        let jitter = if jitter_span > 0 {
                            (((incoming_id.wrapping_mul(0x9e37_79b1) >> 24) as usize) * jitter_span)
                                >> 8
                        } else {
                            0
                        };
                        hand.sample_a = incoming_id;
                        hand.sample_b = incoming_id;
                        hand.countdown = effective_cap.saturating_add(jitter).max(2);
                    } else {
                        if hand.countdown == effective_cap / 2 {
                            hand.sample_b = incoming_id;
                        }
                        hand.countdown -= 1;
                    }
                }
            }

            {
                let mut free_slots = cache_lock(&self.free_slots);
                free_slots.push(slot);
            }

            self.stats.evictions.fetch_add(1, Ordering::Relaxed);
            if dirty {
                self.stats.writebacks.fetch_add(1, Ordering::Relaxed);
            }

            if dirty {
                return Some(evicted_page);
            } else {
                return None;
            }
        }
    }

    pub fn mark_dirty(&self, page_id: u32) {
        let index = cache_read(&self.index);
        if let Some(&slot) = index.get(&page_id) {
            drop(index);

            #[cfg(test)]
            tests::after_slot_lookup();

            let mut entries = cache_write(&self.entries);
            if let Some(Some(entry)) = entries.get_mut(slot) {
                if entry.page_id == page_id {
                    entry.dirty = true;
                }
            }
        }
    }

    pub fn mark_clean(&self, page_id: u32) {
        let index = cache_read(&self.index);
        if let Some(&slot) = index.get(&page_id) {
            drop(index);

            #[cfg(test)]
            tests::after_slot_lookup();

            let mut entries = cache_write(&self.entries);
            if let Some(Some(entry)) = entries.get_mut(slot) {
                if entry.page_id == page_id {
                    entry.dirty = false;
                }
            }
        }
    }

    pub fn pin(&self, page_id: u32) -> bool {
        let index = cache_read(&self.index);
        if let Some(&slot) = index.get(&page_id) {
            drop(index);

            #[cfg(test)]
            tests::after_slot_lookup();

            let mut entries = cache_write(&self.entries);
            if let Some(Some(entry)) = entries.get_mut(slot) {
                if entry.page_id == page_id {
                    entry.pin_count += 1;
                    return true;
                }
            }
        }
        false
    }

    pub fn unpin(&self, page_id: u32) -> bool {
        let index = cache_read(&self.index);
        if let Some(&slot) = index.get(&page_id) {
            drop(index);

            #[cfg(test)]
            tests::after_slot_lookup();

            let mut entries = cache_write(&self.entries);
            if let Some(Some(entry)) = entries.get_mut(slot) {
                if entry.page_id == page_id && entry.pin_count > 0 {
                    entry.pin_count -= 1;
                    return true;
                }
            }
        }
        false
    }

    pub fn remove(&self, page_id: u32) -> Option<Page> {
        let _structure = cache_lock(&self.structure);
        let slot = {
            let mut index = cache_write(&self.index);
            let slot = index.remove(&page_id)?;
            self.dec_len(1);
            slot
        };

        let entry = {
            let mut entries = cache_write(&self.entries);
            entries.get_mut(slot).and_then(|e| e.take())
        };

        self.meta.vacate(slot);

        {
            let mut fifo = cache_lock(&self.fifo);
            let mut hand = cache_lock(&self.hand);
            if let Some(pos) = fifo.iter().position(|&id| id == page_id) {
                fifo.remove(pos);
                if pos < hand.pos && hand.pos > 0 {
                    hand.pos -= 1;
                }
            }
            hand.invalidate_page(page_id);
        }

        {
            let mut free_slots = cache_lock(&self.free_slots);
            free_slots.push(slot);
        }

        entry.map(|e| e.page)
    }

    pub fn flush_dirty(&self) -> Vec<(u32, Page)> {
        let mut dirty_pages = Vec::new();

        let index = cache_read(&self.index);
        let entries = cache_read(&self.entries);

        for (&page_id, &slot) in index.iter() {
            if let Some(Some(entry)) = entries.get(slot) {
                if entry.dirty {
                    dirty_pages.push((page_id, entry.page.clone()));
                }
            }
        }

        drop(entries);
        drop(index);

        for (page_id, _) in &dirty_pages {
            self.mark_clean(*page_id);
        }

        let count = dirty_pages.len();
        self.stats
            .writebacks
            .fetch_add(count as u64, Ordering::Relaxed);

        dirty_pages
    }

    fn take_dirty_page(&self, page_id: u32) -> Option<Page> {
        let index = cache_read(&self.index);
        let slot = *index.get(&page_id)?;
        let mut entries = cache_write(&self.entries);
        let entry = entries.get_mut(slot)?.as_mut()?;
        if !entry.dirty {
            return None;
        }
        let page = entry.page.clone();
        entry.dirty = false;
        drop(entries);
        drop(index);
        self.stats.writebacks.fetch_add(1, Ordering::Relaxed);
        Some(page)
    }

    pub fn flush_some_dirty(&self, max: usize) -> Vec<(u32, Page)> {
        if max == 0 {
            return Vec::new();
        }
        let mut dirty_pages = Vec::with_capacity(max);

        let index = cache_read(&self.index);
        let entries = cache_read(&self.entries);

        for (&page_id, &slot) in index.iter() {
            if dirty_pages.len() >= max {
                break;
            }
            if let Some(Some(entry)) = entries.get(slot) {
                if entry.dirty {
                    dirty_pages.push((page_id, entry.page.clone()));
                }
            }
        }

        drop(entries);
        drop(index);

        for (page_id, _) in &dirty_pages {
            self.mark_clean(*page_id);
        }

        let count = dirty_pages.len();
        self.stats
            .writebacks
            .fetch_add(count as u64, Ordering::Relaxed);

        dirty_pages
    }

    pub fn dirty_count(&self) -> usize {
        let index = cache_read(&self.index);
        let entries = cache_read(&self.entries);
        let mut count = 0;
        for (_, &slot) in index.iter() {
            if let Some(Some(entry)) = entries.get(slot) {
                if entry.dirty {
                    count += 1;
                }
            }
        }
        count
    }

    pub fn clear(&self) {
        let _structure = cache_lock(&self.structure);
        let mut index = cache_write(&self.index);
        let mut entries = cache_write(&self.entries);
        let mut fifo = cache_lock(&self.fifo);
        let mut free_slots = cache_lock(&self.free_slots);

        let removed = index.len();
        index.clear();
        self.dec_len(removed);
        entries.clear();
        entries.shrink_to_fit();
        fifo.clear();
        free_slots.clear();
        self.meta.reset();
        cache_lock(&self.hand).reset_all();
    }

    pub fn contains(&self, page_id: u32) -> bool {
        cache_read(&self.index).contains_key(&page_id)
    }

    fn contains_now(&self, page_id: u32) -> bool {
        try_cache_read(&self.index).is_some_and(|index| index.contains_key(&page_id))
    }

    pub fn page_ids(&self) -> Vec<u32> {
        cache_read(&self.index).keys().copied().collect()
    }

    fn dirty_page_ids(&self, max: usize) -> Vec<u32> {
        let index = cache_read(&self.index);
        let entries = cache_read(&self.entries);
        index
            .iter()
            .filter_map(|(&page_id, &slot)| {
                let entry = entries.get(slot)?.as_ref()?;
                entry.dirty.then_some(page_id)
            })
            .take(max)
            .collect()
    }

    fn collect_hot_and_warm_page_ids(&self, hot: &mut Vec<u32>, warm: &mut Vec<u32>) {
        let index = cache_read(&self.index);
        for (&page_id, &slot) in index.iter() {
            if self.meta.is_visited(slot) {
                hot.push(page_id);
            } else {
                warm.push(page_id);
            }
        }
    }

    fn insert_prewarmed(&self, page_id: u32, page: Page) -> bool {
        let _structure = cache_lock(&self.structure);
        if cache_read(&self.index).contains_key(&page_id) {
            return false;
        }
        if self.len() >= self.target.load(Ordering::Relaxed) {
            return false;
        }
        let slot = {
            let mut free_slots = cache_lock(&self.free_slots);
            if let Some(slot) = free_slots.pop() {
                slot
            } else {
                drop(free_slots);
                let mut entries = cache_write(&self.entries);
                let slot = entries.len();
                entries.push(None);
                slot
            }
        };
        {
            let mut entries = cache_write(&self.entries);
            while entries.len() <= slot {
                entries.push(None);
            }
            entries[slot] = Some(CacheEntry::new(page_id, page, false));
        }
        {
            let mut index = cache_write(&self.index);
            if index.insert(page_id, slot).is_none() {
                self.inc_len(1);
            }
        }
        self.meta.occupy(slot, page_id);
        {
            let mut fifo = cache_lock(&self.fifo);
            fifo.push_back(page_id);
        }
        true
    }
}

impl Default for PageCacheShard {
    fn default() -> Self {
        Self::with_default_capacity()
    }
}

const MAX_SHARDS: usize = 128;

fn choose_shard_count(capacity: usize) -> usize {
    let cap = capacity.max(MIN_CACHE_CAPACITY);
    let target_shards = if cap < 8 {
        1usize << cap.trailing_zeros()
    } else if cap <= 64 {
        8
    } else if cap < 512 {
        16
    } else if cap < 8_192 {
        64
    } else {
        MAX_SHARDS
    };
    target_shards.min(MAX_SHARDS)
}

pub struct PageCache {
    shards: Box<[PageCacheShard]>,
    capacity: usize,
    total_len: Arc<CachePaddedLen>,
}

impl PageCache {
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(MIN_CACHE_CAPACITY);
        let shard_count = choose_shard_count(capacity);
        debug_assert!(shard_count.is_power_of_two() && shard_count <= capacity);
        let base = capacity / shard_count;
        let extra = capacity % shard_count;
        let total_len = Arc::new(CachePaddedLen::new());
        let shards: Vec<PageCacheShard> = (0..shard_count)
            .map(|i| {
                PageCacheShard::new_with_parent(
                    base + usize::from(i < extra),
                    Some(Arc::clone(&total_len)),
                )
            })
            .collect();
        let total: usize = shards.iter().map(PageCacheShard::capacity).sum();
        Self {
            shards: shards.into_boxed_slice(),
            capacity: total,
            total_len,
        }
    }

    pub fn with_default_capacity() -> Self {
        Self::new(DEFAULT_CACHE_CAPACITY)
    }

    pub fn with_refault_rewind(self, enabled: bool) -> Self {
        self.set_refault_rewind_enabled(enabled);
        self
    }

    #[inline]
    pub fn refault_rewind_enabled(&self) -> bool {
        self.shards
            .first()
            .is_some_and(PageCacheShard::refault_rewind_enabled)
    }

    pub fn set_refault_rewind_enabled(&self, enabled: bool) {
        for shard in self.shards.iter() {
            shard.set_refault_rewind_enabled(enabled);
        }
    }

    #[inline]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    #[inline]
    fn shard_for(&self, page_id: u32) -> &PageCacheShard {
        &self.shards[(page_id as usize) & (self.shards.len() - 1)]
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.total_len.0.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub(super) fn retarget(&self, pages: usize) {
        let n = self.shards.len();
        let base = pages / n;
        let extra = pages % n;
        for (i, shard) in self.shards.iter().enumerate() {
            let wanted = (base + usize::from(i < extra)).max(MIN_CACHE_CAPACITY);
            let target = wanted.min(shard.capacity);
            shard.target.store(target, Ordering::Relaxed);
            let _structure = cache_lock(&shard.structure);
            cache_lock(&shard.hand).clear_samples();
            let mut probes = 128;
            while probes > 0 && shard.len() > target {
                shard.evict(Some(&mut probes), None);
            }
        }
    }

    pub(super) fn target(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.target.load(Ordering::Relaxed))
            .sum()
    }

    pub fn stats(&self) -> CacheStats {
        let mut agg = CacheStats::default();
        for s in self.shards.iter() {
            let cs = s.stats();
            agg.hits += cs.hits;
            agg.misses += cs.misses;
            agg.evictions += cs.evictions;
            agg.writebacks += cs.writebacks;
            agg.hand_rewinds += cs.hand_rewinds;
            agg.refault_rewind_hits += cs.refault_rewind_hits;
            agg.owned_clone_hits += cs.owned_clone_hits;
        }
        agg
    }

    pub fn reset_stats(&self) {
        for s in self.shards.iter() {
            s.reset_stats();
        }
    }

    pub fn get(&self, page_id: u32) -> Option<Page> {
        self.shard_for(page_id).get(page_id)
    }

    #[inline]
    pub fn with_page<R>(
        &self,
        page_id: u32,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Option<R> {
        self.shard_for(page_id).with_page(page_id, read)
    }

    pub fn with_page_with_strategy<R>(
        &self,
        page_id: u32,
        ctx: &mut RingBufferContext,
        read: impl for<'p> FnOnce(&'p Page) -> R,
    ) -> Option<R> {
        if !scan_ring_strategy_enabled() || matches!(ctx.strategy, BufferAccessStrategy::Normal) {
            return self.with_page(page_id, read);
        }
        let hit = self
            .shard_for(page_id)
            .with_page_touch(page_id, false, read);
        if hit.is_some() {
            ctx.protected_hot_pages = ctx.protected_hot_pages.saturating_add(1);
            SCAN_RING_PROTECTED_HOT_PAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }

    pub fn get_with_strategy(&self, page_id: u32, ctx: &mut RingBufferContext) -> Option<Page> {
        let hit = self.with_page_with_strategy(page_id, ctx, Page::clone);
        if hit.is_some() {
            self.shard_for(page_id).stats.record_owned_clone_hit();
            record_owned_page_clone_hit();
        }
        hit
    }

    pub fn insert_if_absent_with_strategy(
        &self,
        page_id: u32,
        page: Page,
        ctx: &mut RingBufferContext,
    ) -> Option<Page> {
        if !scan_ring_strategy_enabled() || matches!(ctx.strategy, BufferAccessStrategy::Normal) {
            return self.insert_if_absent(page_id, page);
        }
        if self.contains(page_id) {
            ctx.protected_hot_pages = ctx.protected_hot_pages.saturating_add(1);
            SCAN_RING_PROTECTED_HOT_PAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let shard_mask = self.shards.len() - 1;
        let target_shard = (page_id as usize) & shard_mask;
        while ctx.ring.len() >= ctx.max_pages {
            let Some(victim) = ctx.pop_victim_for_shard(target_shard, shard_mask) else {
                break;
            };
            match self.shard_for(victim).evict_ring_victim(victim, false) {
                RingEvictOutcome::Evicted(_) => {
                    ctx.recycled_pages = ctx.recycled_pages.saturating_add(1);
                    SCAN_RING_RECYCLED_PAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                RingEvictOutcome::PromotedToHot => {
                    ctx.protected_hot_pages = ctx.protected_hot_pages.saturating_add(1);
                    SCAN_RING_PROTECTED_HOT_PAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
                }
                RingEvictOutcome::Absent => {}
            }
        }
        let evicted = self.shard_for(page_id).insert_if_absent_bulk(page_id, page);
        if ctx.max_pages > 0 {
            ctx.ring.push_back(page_id);
        }
        evicted
    }

    pub fn insert_dirty_with_strategy(
        &self,
        page_id: u32,
        page: Page,
        ctx: &mut RingBufferContext,
    ) -> Vec<Page> {
        if !scan_ring_strategy_enabled() || matches!(ctx.strategy, BufferAccessStrategy::Normal) {
            return self.insert_dirty(page_id, page).into_iter().collect();
        }
        SCAN_RING_BULK_WRITE_PAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
        if self.contains(page_id) {
            ctx.protected_hot_pages = ctx.protected_hot_pages.saturating_add(1);
            SCAN_RING_PROTECTED_HOT_PAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
            return self.insert_dirty(page_id, page).into_iter().collect();
        }
        let mut dirty_victims = Vec::new();
        let shard_mask = self.shards.len() - 1;
        let target_shard = (page_id as usize) & shard_mask;
        while ctx.ring.len() >= ctx.max_pages {
            let Some(victim) = ctx.pop_victim_for_shard(target_shard, shard_mask) else {
                break;
            };
            match self.shard_for(victim).evict_ring_victim(victim, true) {
                RingEvictOutcome::Evicted(dirty_opt) => {
                    ctx.recycled_pages = ctx.recycled_pages.saturating_add(1);
                    SCAN_RING_RECYCLED_PAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
                    if let Some(dirty_page) = dirty_opt {
                        dirty_victims.push(dirty_page);
                    }
                    break;
                }
                RingEvictOutcome::PromotedToHot => {
                    ctx.protected_hot_pages = ctx.protected_hot_pages.saturating_add(1);
                    SCAN_RING_PROTECTED_HOT_PAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
                }
                RingEvictOutcome::Absent => {}
            }
        }
        if let Some(dirty_page) = self.shard_for(page_id).insert_dirty_bulk(page_id, page) {
            dirty_victims.push(dirty_page);
        }
        if ctx.max_pages > 0 {
            ctx.ring.push_back(page_id);
        }
        dirty_victims
    }

    pub fn dirty_evictions(&self) -> u64 {
        self.shards
            .iter()
            .map(PageCacheShard::dirty_evictions)
            .sum()
    }

    pub fn insert(&self, page_id: u32, page: Page) -> Option<Page> {
        self.shard_for(page_id).insert(page_id, page)
    }

    pub fn insert_dirty(&self, page_id: u32, page: Page) -> Option<Page> {
        self.shard_for(page_id).insert_dirty(page_id, page)
    }

    pub fn insert_if_absent(&self, page_id: u32, page: Page) -> Option<Page> {
        self.shard_for(page_id).insert_if_absent(page_id, page)
    }

    pub fn mark_dirty(&self, page_id: u32) {
        self.shard_for(page_id).mark_dirty(page_id)
    }

    pub fn mark_clean(&self, page_id: u32) {
        self.shard_for(page_id).mark_clean(page_id)
    }

    pub fn pin(&self, page_id: u32) -> bool {
        self.shard_for(page_id).pin(page_id)
    }

    pub fn unpin(&self, page_id: u32) -> bool {
        self.shard_for(page_id).unpin(page_id)
    }

    pub fn remove(&self, page_id: u32) -> Option<Page> {
        self.shard_for(page_id).remove(page_id)
    }

    pub fn contains(&self, page_id: u32) -> bool {
        self.shard_for(page_id).contains(page_id)
    }

    pub fn contains_now(&self, page_id: u32) -> bool {
        self.shard_for(page_id).contains_now(page_id)
    }

    pub fn flush_dirty(&self) -> Vec<(u32, Page)> {
        let mut out = Vec::new();
        for s in self.shards.iter() {
            out.extend(s.flush_dirty());
        }
        out
    }

    pub fn flush_dirty_pages(&self, page_ids: &[u32]) -> Vec<(u32, Page)> {
        let mut pages = Vec::with_capacity(page_ids.len());
        for &page_id in page_ids {
            if let Some(page) = self.shard_for(page_id).take_dirty_page(page_id) {
                pages.push((page_id, page));
            }
        }
        pages
    }

    pub(crate) fn flush_dirty_page(&self, page_id: u32) -> Option<Page> {
        self.shard_for(page_id).take_dirty_page(page_id)
    }

    pub fn flush_some_dirty(&self, max: usize) -> Vec<(u32, Page)> {
        if max == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(max);
        for s in self.shards.iter() {
            if out.len() >= max {
                break;
            }
            let budget = max - out.len();
            out.extend(s.flush_some_dirty(budget));
        }
        out
    }

    pub fn dirty_count(&self) -> usize {
        self.shards.iter().map(|s| s.dirty_count()).sum()
    }

    pub fn clear(&self) {
        for s in self.shards.iter() {
            s.clear();
        }
    }

    pub fn page_ids(&self) -> Vec<u32> {
        let mut out = Vec::with_capacity(self.len());
        for s in self.shards.iter() {
            out.extend(s.page_ids());
        }
        out
    }

    pub fn dirty_page_ids(&self, max: usize) -> Vec<u32> {
        let mut ids = Vec::new();
        for shard in self.shards.iter() {
            if ids.len() == max {
                break;
            }
            ids.extend(shard.dirty_page_ids(max - ids.len()));
        }
        ids
    }

    pub fn hot_page_ids(&self, max_pages: usize) -> Vec<u32> {
        if max_pages == 0 {
            return Vec::new();
        }
        let mut hot = Vec::new();
        let mut warm = Vec::new();
        for shard in self.shards.iter() {
            shard.collect_hot_and_warm_page_ids(&mut hot, &mut warm);
        }
        hot.sort_unstable();
        hot.dedup();
        if hot.len() > max_pages {
            hot.truncate(max_pages);
            return hot;
        }
        let remaining = max_pages - hot.len();
        if remaining > 0 && !warm.is_empty() {
            warm.sort_unstable();
            warm.dedup();
            hot.extend(warm.into_iter().take(remaining));
            hot.sort_unstable();
            hot.dedup();
        }
        hot
    }

    pub fn insert_prewarmed(&self, page_id: u32, page: Page) -> bool {
        self.shard_for(page_id).insert_prewarmed(page_id, page)
    }
}

impl Default for PageCache {
    fn default() -> Self {
        Self::with_default_capacity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::page::PageType;

    thread_local! {
        static SLOT_LOOKUP_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        static EVICT_TAKE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        static INSERT_PUBLISH_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn after_slot_lookup() {
        let hook = SLOT_LOOKUP_HOOK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn before_evict_take() {
        let hook = EVICT_TAKE_HOOK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn after_insert_publish() {
        let hook = INSERT_PUBLISH_HOOK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }

    #[test]
    fn cache_publish_read_miss_does_not_replace_a_newer_dirty_image() {
        let cache = PageCacheShard::new(2);
        let mut delayed_read = make_page(0);
        delayed_read.as_bytes_mut()[100] = 0x11;
        let mut current = make_page(0);
        current.as_bytes_mut()[100] = 0x22;
        cache.insert_dirty(0, current);
        cache.insert_if_absent(0, delayed_read);
        assert_eq!(cache.get(0).expect("current image").as_bytes()[100], 0x22);
        assert_eq!(cache.dirty_count(), 1, "read cleared the current writer");
    }

    #[test]
    fn cache_publish_dirty_image_before_eviction_is_possible() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;
        let cache = Arc::new(PageCacheShard::new(2));
        cache.insert(0, make_page(0));
        cache.insert(1, make_page(1));
        let (published, publication_done) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        let writer_cache = Arc::clone(&cache);
        let writer = std::thread::spawn(move || {
            INSERT_PUBLISH_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    published.send(()).expect("notify image publication");
                    resumed
                        .recv_timeout(Duration::from_secs(5))
                        .expect("resume writer");
                }));
            });
            let mut page = make_page(2);
            page.as_bytes_mut()[100] = 0x42;
            writer_cache.insert_dirty(2, page)
        });
        publication_done
            .recv_timeout(Duration::from_secs(5))
            .expect("writer published page 2");
        let evicted = [
            cache.insert_if_absent(3, make_page(3)),
            cache.insert_if_absent(4, make_page(4)),
        ];
        resume.send(()).expect("resume after read pressure");
        assert!(writer.join().expect("writer finishes").is_none());
        let image = evicted
            .into_iter()
            .flatten()
            .find(|page| page.page_id() == 2)
            .expect("concurrent disk reads must preserve the new dirty image for writeback");
        assert_eq!(image.as_bytes()[100], 0x42);
    }

    fn make_page(id: u32) -> Page {
        Page::new(PageType::BTreeLeaf, id)
    }

    #[test]
    fn requested_small_cache_does_not_allocate_all_shards() {
        for capacity in [1, 2, 4, 8, 10_000] {
            assert_eq!(PageCache::new(capacity).capacity(), capacity);
        }
    }

    #[test]
    fn cache_hit_cannot_return_a_replacement_page_after_slot_reuse() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let cache = Arc::new(PageCacheShard::new(2));
        cache.insert(0, make_page(0));
        cache.insert(1, make_page(1));
        let (looked_up, lookup_done) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        let reader_cache = Arc::clone(&cache);
        let reader = std::thread::spawn(move || {
            SLOT_LOOKUP_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    looked_up.send(()).expect("notify slot lookup");
                    resumed
                        .recv_timeout(Duration::from_secs(5))
                        .expect("resume reader after eviction");
                }));
            });
            reader_cache.get(0)
        });
        lookup_done
            .recv_timeout(Duration::from_secs(5))
            .expect("reader resolved original page slot");
        cache.insert(2, make_page(2));
        assert!(!cache.contains(0), "fixture must evict the original page");
        resume.send(()).expect("resume original page reader");
        let observed = reader.join().expect("reader must finish");
        assert!(
            observed.is_none(),
            "evicted page 0 became a hit for replacement page {:?}",
            observed.map(|page| page.page_id())
        );
        assert_eq!(cache.get(2).expect("replacement retained").page_id(), 2);
        assert_eq!(cache.stats().misses, 1);
    }

    #[test]
    fn cache_slot_reuse_preserves_replacement_pins_and_dirty_state() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;
        #[derive(Clone, Copy, Debug)]
        enum Action {
            Pin,
            Unpin,
            MarkDirty,
            MarkClean,
        }
        for action in [
            Action::Pin,
            Action::Unpin,
            Action::MarkDirty,
            Action::MarkClean,
        ] {
            let cache = Arc::new(PageCacheShard::new(2));
            cache.insert(0, make_page(0));
            cache.insert(1, make_page(1));
            let (looked_up, lookup_done) = mpsc::channel();
            let (resume, resumed) = mpsc::channel();
            let worker_cache = Arc::clone(&cache);
            let worker = std::thread::spawn(move || {
                SLOT_LOOKUP_HOOK.with(|slot| {
                    *slot.borrow_mut() = Some(Box::new(move || {
                        looked_up.send(()).expect("notify lookup");
                        resumed
                            .recv_timeout(Duration::from_secs(5))
                            .expect("resume stale lookup");
                    }));
                });
                match action {
                    Action::Pin => worker_cache.pin(0),
                    Action::Unpin => worker_cache.unpin(0),
                    Action::MarkDirty => {
                        worker_cache.mark_dirty(0);
                        false
                    }
                    Action::MarkClean => {
                        worker_cache.mark_clean(0);
                        false
                    }
                }
            });
            lookup_done
                .recv_timeout(Duration::from_secs(5))
                .expect("lookup original slot");
            cache.insert(2, make_page(2));
            if matches!(action, Action::Unpin) {
                assert!(cache.pin(2));
            }
            if matches!(action, Action::MarkClean) {
                cache.mark_dirty(2);
            }
            resume.send(()).expect("resume worker");
            let changed = worker.join().expect("worker finishes");
            assert!(!changed, "{action:?} targeted a replacement page");
            let index = cache_read(&cache.index);
            let entries = cache_read(&cache.entries);
            let entry = entries[index[&2]].as_ref().expect("replacement");
            assert_eq!(
                entry.pin_count,
                usize::from(matches!(action, Action::Unpin)),
                "{action:?}"
            );
            assert_eq!(
                entry.dirty,
                matches!(action, Action::MarkClean),
                "{action:?}"
            );
        }
    }

    #[test]
    fn cache_eviction_rechecks_pins_and_dirty_writes_before_removing_a_candidate() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;
        for pin in [false, true] {
            let cache = Arc::new(PageCacheShard::new(2));
            cache.insert(0, make_page(0));
            cache.insert(1, make_page(1));
            let (selected, selection_done) = mpsc::channel();
            let (resume, resumed) = mpsc::channel();
            let writer_cache = Arc::clone(&cache);
            let writer = std::thread::spawn(move || {
                EVICT_TAKE_HOOK.with(|slot| {
                    *slot.borrow_mut() = Some(Box::new(move || {
                        selected.send(()).expect("notify candidate");
                        resumed
                            .recv_timeout(Duration::from_secs(5))
                            .expect("resume eviction");
                    }));
                });
                writer_cache.insert(2, make_page(2))
            });
            selection_done
                .recv_timeout(Duration::from_secs(5))
                .expect("selected page 0");
            if pin {
                assert!(cache.pin(0));
            } else {
                cache.mark_dirty(0);
            }
            resume.send(()).expect("resume selected eviction");
            let writeback = writer
                .join()
                .expect("eviction must respect a concurrent pin");
            if pin {
                assert!(cache.contains(0), "pinned candidate was evicted");
                assert!(writeback.is_none());
            } else {
                assert_eq!(
                    writeback
                        .expect("new dirty image must be written back")
                        .page_id(),
                    0
                );
                assert_eq!(cache.stats().writebacks, 1);
            }
        }
    }

    #[test]
    fn cache_concurrent_same_page_insertions_do_not_retain_unindexed_slots() {
        use std::sync::{Arc, Barrier};
        let cache = Arc::new(PageCacheShard::new(4));
        for cycle in 0..100 {
            let start = Arc::new(Barrier::new(4));
            let workers: Vec<_> = (0..4)
                .map(|_| {
                    let cache = Arc::clone(&cache);
                    let start = Arc::clone(&start);
                    std::thread::spawn(move || {
                        start.wait();
                        for round in 0..2000 {
                            let id = round % 8;
                            cache.insert(id, make_page(id));
                        }
                    })
                })
                .collect();
            for worker in workers {
                worker.join().expect("concurrent insertion");
            }
            let index = cache_read(&cache.index);
            let entries = cache_read(&cache.entries);
            assert!(index.len() <= cache.capacity());
            assert!(
                entries.len() <= cache.capacity(),
                "retained slot metadata grew past capacity"
            );
            assert_eq!(
                entries.iter().filter(|entry| entry.is_some()).count(),
                index.len(),
                "unindexed pages retained"
            );
            assert_eq!(
                cache_lock(&cache.fifo).len(),
                index.len(),
                "duplicate FIFO identities retained"
            );
            assert_eq!(
                cache_lock(&cache.free_slots).len(),
                entries.len() - index.len(),
                "unused slots lost at cycle {cycle}"
            );
        }
    }

    #[test]
    fn cache_key_identity_remains_independent_of_the_payload_header() {
        let cache = PageCacheShard::new(2);
        cache.insert(42, make_page(0));
        assert_eq!(cache.get(42).expect("requested cache key").page_id(), 0);
        assert!(cache.pin(42));
        assert!(cache.unpin(42));
        cache.mark_dirty(42);
        assert_eq!(cache.dirty_count(), 1);
        cache.mark_clean(42);
        assert_eq!(cache.dirty_count(), 0);
    }

    #[test]
    fn retarget_evicts_only_clean_unpinned_pages_and_restores_capacity() {
        let cache = PageCache::new(64);
        for id in 0..64 {
            cache.insert(id, make_page(id));
        }
        assert!(cache.pin(0));
        cache.mark_dirty(8);
        cache.retarget(8);
        assert_eq!(cache.target(), 8);
        assert_eq!(cache.len(), 9);
        assert!(cache.contains(0) && cache.contains(8));
        assert_eq!(cache.dirty_count(), 1);
        assert_eq!(cache.dirty_evictions(), 0);
        cache.unpin(0);
        cache.retarget(8);
        assert_eq!(cache.len(), 8);
        cache.retarget(100);
        assert_eq!(cache.target(), cache.capacity());
        cache.insert(64, make_page(64));
        assert_eq!(cache.len(), 9);
    }

    #[test]
    fn test_cache_basic() {
        let cache = PageCacheShard::new(100);

        assert!(cache.is_empty());
        assert_eq!(cache.capacity(), 100);

        cache.insert(1, make_page(1));
        assert_eq!(cache.len(), 1);
        assert!(cache.contains(1));

        let page = cache.get(1);
        assert!(page.is_some());

        let page = cache.get(999);
        assert!(page.is_none());
    }

    #[test]
    fn test_cache_eviction() {
        let cache = PageCacheShard::new(4);

        for i in 0..4 {
            cache.insert(i, make_page(i));
        }

        assert_eq!(cache.len(), 4);

        cache.insert(100, make_page(100));

        assert_eq!(cache.len(), 4);
        assert!(cache.contains(100));
    }

    #[test]
    fn test_cache_sieve_visited() {
        let cache = PageCacheShard::new(4);

        for i in 0..4 {
            cache.insert(i, make_page(i));
        }

        cache.get(0);

        cache.insert(100, make_page(100));

        assert!(cache.contains(0));
        assert!(cache.contains(100));
    }

    #[test]
    fn test_cache_dirty() {
        let cache = PageCacheShard::new(100);

        cache.insert(1, make_page(1));
        cache.mark_dirty(1);

        let dirty = cache.flush_dirty();
        assert_eq!(dirty.len(), 1);
        assert_eq!(dirty[0].0, 1);

        let dirty = cache.flush_dirty();
        assert_eq!(dirty.len(), 0);
    }

    #[test]
    fn test_cache_pin() {
        let cache = PageCacheShard::new(2);

        cache.insert(1, make_page(1));
        cache.insert(2, make_page(2));

        assert!(cache.pin(1));

        cache.insert(3, make_page(3));

        assert!(cache.contains(1));

        assert!(cache.unpin(1));
    }

    #[test]
    fn test_cache_remove() {
        let cache = PageCacheShard::new(100);

        cache.insert(1, make_page(1));
        assert!(cache.contains(1));

        let removed = cache.remove(1);
        assert!(removed.is_some());
        assert!(!cache.contains(1));
    }

    #[test]
    fn test_cache_stats() {
        let cache = PageCacheShard::new(100);

        cache.insert(1, make_page(1));

        cache.get(1);
        cache.get(1);

        cache.get(999);

        let stats = cache.stats();
        assert_eq!(stats.hits, 2);
        assert_eq!(stats.misses, 1);
        assert!((stats.hit_rate() - 0.666).abs() < 0.01);
    }

    #[test]
    fn test_cache_clear() {
        let cache = PageCacheShard::new(100);

        for i in 0..50 {
            cache.insert(i, make_page(i));
        }

        assert_eq!(cache.len(), 50);

        cache.clear();
        assert!(cache.is_empty());
    }

    #[test]
    fn test_cache_update_existing() {
        let cache = PageCacheShard::new(100);

        let mut page1 = make_page(1);
        page1.as_bytes_mut()[100] = 0xAA;
        cache.insert(1, page1);

        let mut page1_updated = make_page(1);
        page1_updated.as_bytes_mut()[100] = 0xBB;
        cache.insert(1, page1_updated);

        assert_eq!(cache.len(), 1);

        let retrieved = cache.get(1).unwrap();
        assert_eq!(retrieved.as_bytes()[100], 0xBB);
    }

    #[test]
    fn test_cache_recovers_after_index_lock_poisoning() {
        let cache = std::sync::Arc::new(PageCacheShard::new(8));
        let poison_target = std::sync::Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = cache_write(&poison_target.index);
            panic!("poison index lock");
        })
        .join();

        cache.insert(1, make_page(1));
        assert!(cache.contains(1));
        assert!(cache.get(1).is_some());
    }

    #[test]
    fn test_cache_recovers_after_stats_lock_poisoning() {
        let cache = std::sync::Arc::new(PageCacheShard::new(8));
        let poison_target = std::sync::Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = cache_lock(&poison_target.fifo);
            panic!("poison fifo lock");
        })
        .join();

        assert!(cache.get(999).is_none());
        assert_eq!(cache.stats().misses, 1);
        cache.reset_stats();
        assert_eq!(cache.stats().misses, 0);
    }

    #[test]
    fn test_metadata_layout_is_cache_line_packed() {
        assert_eq!(std::mem::align_of::<VisitedLine>(), CACHE_LINE);
        assert_eq!(std::mem::size_of::<VisitedLine>(), CACHE_LINE);
        assert_eq!(std::mem::align_of::<TagLine>(), CACHE_LINE);
        assert_eq!(std::mem::size_of::<TagLine>(), CACHE_LINE);

        let meta = ShardMeta::new(200);
        assert_eq!(meta.visited.len(), 200usize.div_ceil(64));
        assert_eq!(meta.tag.len(), 200usize.div_ceil(16));

        meta.occupy(5, 42);
        assert_eq!(meta.tag(5), 42);
        assert!(!meta.is_visited(5));
        meta.mark_visited(5);
        assert!(meta.is_visited(5));
        meta.vacate(5);
        assert_eq!(meta.tag(5), TAG_EMPTY);
        assert!(!meta.is_visited(5));
    }

    #[test]
    fn test_hit_sets_visited_and_preserves_sieve_policy() {
        let cache = PageCacheShard::new(4);
        for i in 0..4 {
            cache.insert(i, make_page(i));
        }

        assert!(cache.get(0).is_some());
        assert!(cache.get(1).is_some());

        cache.insert(10, make_page(10));
        cache.insert(11, make_page(11));

        assert!(cache.contains(0), "hit page 0 must survive");
        assert!(cache.contains(1), "hit page 1 must survive");
        assert!(cache.contains(10));
        assert!(cache.contains(11));
        assert!(!cache.contains(2));
        assert!(!cache.contains(3));
    }

    #[test]
    fn test_concurrent_hits_never_evict_pinned_or_lose_dirty() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;

        const CAP: u32 = 64;
        const PINNED: u32 = 8;
        const DIRTY: u32 = 8;
        const HITTERS: usize = 6;
        const INSERTERS: usize = 4;
        const ROUNDS: usize = 4_000;

        let cache = Arc::new(PageCacheShard::new(CAP as usize));
        for i in 0..CAP {
            cache.insert(i, make_page(i));
        }
        for p in 0..PINNED {
            assert!(cache.pin(p), "pin {p}");
        }
        for p in PINNED..PINNED + DIRTY {
            cache.mark_dirty(p);
        }

        let dirty_written_back = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));

        let mut hitters = Vec::with_capacity(HITTERS);
        for h in 0..HITTERS {
            let cache = Arc::clone(&cache);
            let stop = Arc::clone(&stop);
            hitters.push(std::thread::spawn(move || {
                let mut id = (h as u32) % CAP;
                while !stop.load(Ordering::Relaxed) {
                    let _ = cache.get(id);
                    id = (id + 1) % CAP;
                }
            }));
        }

        let mut inserters = Vec::with_capacity(INSERTERS);
        for w in 0..INSERTERS {
            let cache = Arc::clone(&cache);
            let dirty_written_back = Arc::clone(&dirty_written_back);
            inserters.push(std::thread::spawn(move || {
                let base = 1_000 + (w as u32) * 1_000_000;
                for i in 0..ROUNDS {
                    let id = base + i as u32;
                    if cache.insert(id, make_page(id)).is_some() {
                        dirty_written_back.fetch_add(1, Ordering::Relaxed);
                    }
                    for p in 0..PINNED {
                        assert!(
                            cache.contains(p),
                            "pinned page {p} was evicted under concurrency"
                        );
                    }
                }
            }));
        }

        for h in inserters {
            h.join()
                .expect("inserter thread panicked (invariant broke)");
        }
        stop.store(true, Ordering::Relaxed);
        for h in hitters {
            h.join().expect("hitter thread panicked (invariant broke)");
        }

        for p in 0..PINNED {
            assert!(cache.contains(p), "pinned page {p} missing after storm");
        }

        let dirty_resident = (PINNED..PINNED + DIRTY)
            .filter(|&p| cache.contains(p))
            .count();
        assert!(
            dirty_resident + dirty_written_back.load(Ordering::Relaxed) >= DIRTY as usize,
            "dirty pages lost: resident={dirty_resident} written_back={}",
            dirty_written_back.load(Ordering::Relaxed)
        );
    }

    mod legacy_baseline {
        use super::Page;
        use std::collections::HashMap;
        use std::sync::RwLock;

        pub struct LegacyPageCache {
            entries: RwLock<HashMap<u32, Page>>,
        }

        impl LegacyPageCache {
            pub fn new(_capacity: usize) -> Self {
                Self {
                    entries: RwLock::new(HashMap::new()),
                }
            }

            pub fn insert(&self, page_id: u32, page: Page) {
                let mut entries = self.entries.write().unwrap();
                entries.insert(page_id, page);
            }

            pub fn get(&self, page_id: u32) -> Option<Page> {
                let entries = self.entries.read().unwrap();
                entries.get(&page_id).cloned()
            }
        }
    }

    fn run_workload<F>(workers: usize, ops_per_worker: usize, run: F) -> std::time::Duration
    where
        F: Fn(u32, &Page) + Send + Sync + 'static + Clone,
    {
        use std::sync::Arc;
        use std::time::Instant;

        let run = Arc::new(run);
        let start = Instant::now();
        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let run = Arc::clone(&run);
            handles.push(std::thread::spawn(move || {
                let base = (w as u32) * 1_000_000;
                let page = make_page(0);
                for i in 0..ops_per_worker {
                    let id = base + (i as u32);
                    run(id, &page);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        start.elapsed()
    }

    #[test]
    fn test_sharded_cache_scales_concurrently() {
        use std::sync::Arc;

        const WORKERS: usize = 10;
        const OPS: usize = 5_000;
        const CAPACITY: usize = 200_000;

        let mut fastest = [std::time::Duration::MAX; 3];
        for _ in 0..3 {
            for (case, workers) in [(0, 1), (1, WORKERS)] {
                let sharded = Arc::new(PageCache::new(CAPACITY));
                let took = run_workload(workers, OPS * WORKERS / workers, move |id, page| {
                    sharded.insert(id, page.clone());
                    let _ = sharded.get(id);
                });
                fastest[case] = fastest[case].min(took);
            }

            let legacy = Arc::new(legacy_baseline::LegacyPageCache::new(CAPACITY));
            let took = run_workload(WORKERS, OPS, move |id, page| {
                legacy.insert(id, page.clone());
                let _ = legacy.get(id);
            });
            fastest[2] = fastest[2].min(took);
        }
        let [sharded_serial, sharded_parallel, legacy_parallel] = fastest;

        eprintln!(
            "page_cache concurrency: sharded 1w={:?} sharded {}w={:?} legacy {}w={:?}",
            sharded_serial, WORKERS, sharded_parallel, WORKERS, legacy_parallel
        );

        assert!(
            sharded_parallel.as_nanos() < sharded_serial.as_nanos() * 7,
            "sharded cache did not scale: 1w={:?} {}w={:?}",
            sharded_serial,
            WORKERS,
            sharded_parallel
        );

        assert!(
            sharded_parallel.as_nanos() * 12 < legacy_parallel.as_nanos() * 10,
            "sharded cache did not beat legacy baseline: sharded {}w={:?} legacy {}w={:?}",
            WORKERS,
            sharded_parallel,
            WORKERS,
            legacy_parallel
        );
    }

    #[test]
    fn bulk_read_ring_protects_hot_oltp_working_set_from_scan_eviction() {
        assert_eq!(BULK_READ_RING_PAGES, 16);
        assert_eq!(BULK_WRITE_RING_PAGES, 1024);
        assert!(std::mem::align_of::<PageCacheShard>() >= 128);

        let cache = PageCache::new(64);
        for hot_id in 0..48_u32 {
            cache.insert(hot_id, make_page(hot_id));
            assert!(cache.get(hot_id).is_some());
        }

        let mut ring = RingBufferContext::bulk_read();
        assert_eq!(ring.max_pages(), 16);
        for cold_id in 1000..1256_u32 {
            assert!(cache.get_with_strategy(cold_id, &mut ring).is_none());
            assert!(cache
                .insert_if_absent_with_strategy(cold_id, make_page(cold_id), &mut ring)
                .is_none());
        }

        let surviving_hot = (0..48_u32).filter(|&id| cache.contains(id)).count();
        assert_eq!(
            surviving_hot, 48,
            "BulkRead ring must preserve 100% of the hot OLTP working set across a 4x-cache sequential scan"
        );
        assert!(
            ring.recycled_pages() >= 240,
            "BulkRead ring should recycle its own cold pages (got {})",
            ring.recycled_pages()
        );
    }

    #[test]
    fn bulk_read_ring_spares_page_promoted_by_concurrent_oltp_hit() {
        let cache = PageCache::new(64);
        let mut ring = RingBufferContext::new(BufferAccessStrategy::CustomRing(8));
        for cold_id in 500..508_u32 {
            cache.insert_if_absent_with_strategy(cold_id, make_page(cold_id), &mut ring);
        }
        assert!(cache.get(500).is_some());

        for cold_id in 508..572_u32 {
            cache.insert_if_absent_with_strategy(cold_id, make_page(cold_id), &mut ring);
        }
        assert!(
            cache.contains(500),
            "page promoted by an OLTP hit while in the scan ring must be spared"
        );
        assert!(ring.protected_hot_pages() >= 1);
    }

    #[test]
    fn bulk_write_ring_returns_all_dirty_victims_losslessly() {
        let cache = PageCache::new(64);
        let mut ring = RingBufferContext::new(BufferAccessStrategy::CustomRing(8));
        let mut evicted_dirty = 0usize;
        for id in 100..140_u32 {
            let victims = cache.insert_dirty_with_strategy(id, make_page(id), &mut ring);
            evicted_dirty += victims.len();
        }
        let still_resident = (100..140_u32).filter(|&id| cache.contains(id)).count();
        assert_eq!(
            still_resident + evicted_dirty,
            40,
            "every dirty page from BulkWrite must either remain cached or be returned for writeback"
        );
    }

    #[test]
    fn packed_slot_state_zero_rmw_and_generation_safety() {
        assert_eq!(std::mem::align_of::<SlotStateLine>(), 128);
        let meta = ShardMeta::new(64);
        meta.occupy(7, 42);
        assert!(meta.mark_visited_if_tagged(7, 42));
        assert!(meta.is_visited(7));
        assert!(!meta.mark_visited_if_tagged(7, 42));
        assert!(!meta.mark_visited_if_tagged(7, 99));
        meta.vacate(7);
        assert!(!meta.is_visited(7));
        assert!(!meta.mark_visited_if_tagged(7, 42));
        meta.occupy(7, 42);
        assert!(!meta.is_visited(7));
        assert!(meta.mark_visited_if_tagged(7, 42));
    }

    #[test]
    fn high_concurrency_16_and_32_thread_hot_hit_scaling_and_zero_lock_inversion() {
        use std::sync::{Arc, Barrier};

        let cache = Arc::new(PageCache::new(8_192));
        assert_eq!(cache.capacity(), 8_192);
        assert_eq!(cache.shard_count(), 128);
        assert!(std::mem::align_of::<PageCacheShard>() >= 128);

        for id in 1..=1_024_u32 {
            cache.insert(id, make_page(id));
            assert!(cache.get(id).is_some());
        }
        cache.reset_stats();

        for threads in [16usize, 32usize] {
            let ops_per_thread = 1_500usize;
            let barrier = Arc::new(Barrier::new(threads));
            let mut handles = Vec::with_capacity(threads);
            let before_hits = cache.stats().hits;

            for tid in 0..threads {
                let c = Arc::clone(&cache);
                let b = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    b.wait();
                    for step in 0..ops_per_thread {
                        let pid = if step & 3 == 0 {
                            1
                        } else {
                            ((tid * 131 + step * 17) % 1_024) as u32 + 1
                        };
                        let page = c.get(pid).expect("hot page must remain resident");
                        assert_eq!(page.page_id(), pid);
                    }
                }));
            }

            for h in handles {
                h.join()
                    .expect("worker thread must complete without deadlock");
            }
            let after_hits = cache.stats().hits;
            assert_eq!(
                after_hits - before_hits,
                (threads * ops_per_thread) as u64,
                "thread-striped stats must account for every concurrent hit across {threads} threads"
            );
        }
    }

    #[test]
    fn small_capacity_contiguous_windows_achieve_full_occupancy() {
        let zero_cache = PageCache::new(0);
        assert_eq!(zero_cache.capacity(), 1);
        assert_eq!(zero_cache.shard_count(), 1);
        assert!(zero_cache.insert(1, make_page(1)).is_none());
        assert_eq!(zero_cache.len(), 1);
        assert!(zero_cache.get(1).is_some());

        for cap in 1..=7_usize {
            for start in 0..=128_u32 {
                let cache = PageCache::new(cap);
                assert_eq!(cache.capacity(), cap);
                for offset in 0..cap as u32 {
                    let pid = start + offset;
                    let evicted = cache.insert(pid, make_page(pid));
                    assert!(
                        evicted.is_none(),
                        "cap={cap} start={start} pid={pid} unexpectedly evicted a dirty page"
                    );
                }
                assert_eq!(
                    cache.len(),
                    cap,
                    "cap={cap} start={start} must retain 100% of contiguous window"
                );
                assert_eq!(
                    cache.stats().evictions,
                    0,
                    "cap={cap} start={start} must incur zero spurious evictions"
                );
                for offset in 0..cap as u32 {
                    let pid = start + offset;
                    let page = cache
                        .get(pid)
                        .unwrap_or_else(|| panic!("cap={cap} start={start} missing pid={pid}"));
                    assert_eq!(page.page_id(), pid);
                }
            }
        }
    }

    #[test]
    fn shard_reachability_and_exact_capacity_sum_across_1_to_128() {
        let expected_small = [
            (1usize, 1usize),
            (2, 2),
            (3, 1),
            (4, 4),
            (5, 1),
            (6, 2),
            (7, 1),
        ];
        for (cap, want_shards) in expected_small {
            let cache = PageCache::new(cap);
            assert_eq!(
                cache.shard_count(),
                want_shards,
                "cap={cap} should pick largest power-of-two divisor"
            );
        }

        for cap in 1..=128_usize {
            let cache = PageCache::new(cap);
            let sc = cache.shard_count();
            assert!(
                sc.is_power_of_two(),
                "cap={cap} shard_count={sc} must be a power of two"
            );
            assert!(
                sc <= cap,
                "cap={cap} shard_count={sc} must not exceed capacity"
            );
            if cap >= 8 {
                let expected = if cap <= 64 { 8 } else { 16 };
                assert_eq!(
                    sc, expected,
                    "cap={cap} >= 8 shard count must stay unchanged"
                );
            }
            let sum_cap: usize = cache.shards.iter().map(PageCacheShard::capacity).sum();
            assert_eq!(sum_cap, cap, "cap={cap} shard capacity sum mismatch");
            assert_eq!(cache.capacity(), cap);

            for pid in 0..sc as u32 {
                assert!(cache.insert(pid, make_page(pid)).is_none());
            }
            for (idx, shard) in cache.shards.iter().enumerate() {
                assert_eq!(
                    shard.len(),
                    1,
                    "cap={cap} shard {idx}/{sc} must be reachable and hold pid={idx}"
                );
                assert!(shard.contains(idx as u32));
            }
        }
    }

    #[test]
    fn small_capacity_dirty_pinned_and_ring_eviction_consistency() {
        for cap in [3usize, 5, 6, 7] {
            let cache = PageCache::new(cap);
            for pid in 1..=cap as u32 {
                assert!(cache.insert_dirty(pid, make_page(pid)).is_none());
            }
            assert_eq!(cache.len(), cap);
            assert_eq!(cache.dirty_count(), cap);
            assert!(cache.pin(1));

            let extra = (cap as u32) + 1;
            let evicted = cache.insert_dirty(extra, make_page(extra));
            assert!(
                evicted.is_some(),
                "cap={cap} inserting over full dirty cache must return dirty victim"
            );
            assert!(
                cache.contains(1),
                "cap={cap} pinned page 1 must survive eviction"
            );
            assert!(
                cache.contains(extra),
                "cap={cap} newly inserted page must reside"
            );
            assert!(cache.unpin(1));

            let flushed = cache.flush_dirty_pages(&[1, extra]);
            assert_eq!(
                flushed.len(),
                2,
                "cap={cap} flush_dirty_pages must find both"
            );
            assert_eq!(cache.dirty_count(), cap - 2);

            let ring_cache = PageCache::new(cap);
            let hot_count = cap - 2;
            for hot_id in 0..hot_count as u32 {
                assert!(ring_cache.insert(hot_id, make_page(hot_id)).is_none());
                assert!(ring_cache.get(hot_id).is_some());
            }
            let mut read_ring = RingBufferContext::new(BufferAccessStrategy::CustomRing(2));
            for cold_id in 100..124_u32 {
                assert!(ring_cache
                    .get_with_strategy(cold_id, &mut read_ring)
                    .is_none());
                assert!(ring_cache
                    .insert_if_absent_with_strategy(cold_id, make_page(cold_id), &mut read_ring)
                    .is_none());
            }
            assert!(
                read_ring.recycled_pages() >= 18,
                "cap={cap} CustomRing(2) should recycle cold scan pages (got {})",
                read_ring.recycled_pages()
            );
            for hot_id in 0..hot_count as u32 {
                assert!(
                    ring_cache.contains(hot_id),
                    "cap={cap} hot page {hot_id} must remain protected from CustomRing(2) scan"
                );
            }

            let dirty_ring_cache = PageCache::new(cap);
            let mut write_ring = RingBufferContext::new(BufferAccessStrategy::CustomRing(2));
            let mut evicted_dirty = 0usize;
            for pid in 200..220_u32 {
                evicted_dirty += dirty_ring_cache
                    .insert_dirty_with_strategy(pid, make_page(pid), &mut write_ring)
                    .len();
            }
            let resident = (200..220_u32)
                .filter(|&pid| dirty_ring_cache.contains(pid))
                .count();
            assert_eq!(
                resident + evicted_dirty,
                20,
                "cap={cap} BulkWrite ring must never drop dirty pages"
            );
        }
    }

    fn run_shard_trace(enabled: bool, touch_prefix: u32, keys: &[u32]) -> (usize, CacheStats) {
        let shard = PageCacheShard::new(64).with_refault_rewind(enabled);
        for k in 1..=64 {
            assert!(shard.insert(k, make_page(k)).is_none());
        }
        for k in 1..=touch_prefix {
            assert!(shard.get(k).is_some());
        }
        shard.reset_stats();
        let mut hits = 0usize;
        for &k in keys {
            if shard.get(k).is_some() {
                hits += 1;
            } else {
                assert!(shard.insert(k, make_page(k)).is_none());
            }
        }
        (hits, shard.stats())
    }

    #[test]
    fn sieve_staggered_refault_rewind_recovers_working_set_shift_on_shard_and_public_cache() {
        let shift_keys: Vec<u32> = (65..=96).cycle().take(3_200).collect();

        let (stock_hits, stock_stats) = run_shard_trace(false, 48, &shift_keys);
        assert_eq!(
            stock_hits, 0,
            "stock SIEVE (refault rewind disabled) must reproduce the 0/3,200 stall"
        );
        assert_eq!(stock_stats.hand_rewinds, 0);
        assert_eq!(stock_stats.refault_rewind_hits, 0);

        let (stagger_hits, stagger_stats) = run_shard_trace(true, 48, &shift_keys);
        assert!(
            stagger_hits >= 3_000,
            "staggered 2-admission refault rewind must recover >= 3,000/3,200 hits (got {stagger_hits})"
        );
        assert!(
            stagger_stats.hand_rewinds > 0,
            "working-set shift recovery must record nonzero hand_rewinds"
        );
        assert!(
            stagger_stats.refault_rewind_hits >= stagger_stats.hand_rewinds,
            "refault_rewind_hits ({}) must be >= hand_rewinds ({})",
            stagger_stats.refault_rewind_hits,
            stagger_stats.hand_rewinds
        );

        let run_public_shift = |enabled: bool| -> (usize, CacheStats) {
            let cache = PageCache::new(8_192).with_refault_rewind(enabled);
            assert_eq!(cache.shard_count(), 128);
            assert_eq!(cache.refault_rewind_enabled(), enabled);
            for i in 1..=64_u32 {
                let k = i * 128 + 1;
                assert!(cache.insert(k, make_page(k)).is_none());
            }
            for i in 1..=48_u32 {
                assert!(cache.get(i * 128 + 1).is_some());
            }
            cache.reset_stats();
            let mut hits = 0usize;
            for _ in 0..100 {
                for i in 65..=96_u32 {
                    let k = i * 128 + 1;
                    if cache.get(k).is_some() {
                        hits += 1;
                    } else {
                        assert!(cache.insert(k, make_page(k)).is_none());
                    }
                }
            }
            (hits, cache.stats())
        };

        let (pub_stock_hits, pub_stock_stats) = run_public_shift(false);
        assert_eq!(pub_stock_hits, 0);
        assert_eq!(pub_stock_stats.hand_rewinds, 0);

        let (pub_stagger_hits, pub_stagger_stats) = run_public_shift(true);
        assert!(
            pub_stagger_hits >= 3_000,
            "public PageCache staggered rewind must recover >= 3,000/3,200 hits (got {pub_stagger_hits})"
        );
        assert!(pub_stagger_stats.hand_rewinds > 0);
        assert!(pub_stagger_stats.refault_rewind_hits > 0);

        let short_shift: Vec<u32> = (65..=96).cycle().take(320).collect();
        for touch in [0, 16, 32, 33, 48, 56, 63, 64] {
            let (hits, _) = run_shard_trace(true, touch, &short_shift);
            assert!(
                hits >= 250,
                "prefix touch={touch} must not stall under staggered rewind (got {hits}/320)"
            );
        }
    }

    #[test]
    fn sieve_staggered_refault_preserves_scan_resistance_and_bulk_ring_isolation() {
        let mut keys = Vec::with_capacity(64 * (48 + 128));
        for round in 0..64_u32 {
            keys.extend(1..=48);
            keys.extend((65 + 128 * round)..(65 + 128 * (round + 1)));
        }
        let (stagger_hits, stagger_stats) = run_shard_trace(true, 48, &keys);
        assert_eq!(
            stagger_hits, 3_072,
            "all 3,072/3,072 hot hits must survive cold scans (no CLOCK scan-resistance loss)"
        );
        assert_eq!(
            stagger_stats.hand_rewinds, 0,
            "one-pass cold scans must never trigger false refault hand rewinds"
        );
        assert_eq!(stagger_stats.refault_rewind_hits, 0);

        let cache = PageCache::new(64).with_refault_rewind(true);
        for hot in 0..48_u32 {
            assert!(cache.insert(hot, make_page(hot)).is_none());
            assert!(cache.get(hot).is_some());
        }
        cache.reset_stats();
        let mut ring = RingBufferContext::new(BufferAccessStrategy::BulkRead);
        for _ in 0..4 {
            for cold in 1_000..1_096_u32 {
                if cache.get_with_strategy(cold, &mut ring).is_none() {
                    let _ = cache.insert_if_absent_with_strategy(cold, make_page(cold), &mut ring);
                }
            }
        }
        let bulk_stats = cache.stats();
        assert_eq!(
            bulk_stats.hand_rewinds, 0,
            "BulkRead ring traffic must never train or trigger refault hand rewinds"
        );
        assert_eq!(bulk_stats.refault_rewind_hits, 0);
    }

    #[test]
    fn sieve_staggered_refault_defeats_period_65_noise_alias_and_invalidation_rules() {
        for period in [63_u32, 64, 65, 66, 67] {
            let keys: Vec<u32> = (0..2_048_u32)
                .map(|i| {
                    if i % period == 0 || i % period == period - 1 {
                        10_000 + i
                    } else {
                        65 + (i % 32)
                    }
                })
                .collect();
            let (stock_hits, _) = run_shard_trace(false, 63, &keys);
            assert_eq!(
                stock_hits, 0,
                "stock SIEVE stalls on period={period} noise trace"
            );
            let (stagger_hits, stagger_stats) = run_shard_trace(true, 63, &keys);
            assert!(
                stagger_hits >= 1_700,
                "staggered jittered rewind must defeat period={period} noise alias (got {stagger_hits}/2048)"
            );
            assert!(stagger_stats.hand_rewinds > 0);
        }

        for truthy in ["1", "true", "TRUE", "yes", "On", " 1 "] {
            assert!(parse_refault_rewind_disabled_flag(truthy));
        }
        for falsy in ["", "0", "false", "no", "off"] {
            assert!(!parse_refault_rewind_disabled_flag(falsy));
        }

        let shard = PageCacheShard::new(8).with_refault_rewind(true);
        for k in 1..=8_u32 {
            assert!(shard.insert(k, make_page(k)).is_none());
        }
        assert!(shard.insert(100, make_page(100)).is_none());
        assert!(cache_lock(&shard.hand).countdown > 0);
        assert!(shard.remove(100).is_some());
        assert_eq!(cache_lock(&shard.hand).countdown, 0);

        let cache = PageCache::new(16).with_refault_rewind(true);
        for k in 0..24_u32 {
            let _ = cache.insert(k, make_page(k));
        }
        cache.retarget(8);
        for s in cache.shards.iter() {
            assert_eq!(cache_lock(&s.hand).countdown, 0);
        }
        cache.clear();
        for s in cache.shards.iter() {
            let h = *cache_lock(&s.hand);
            assert_eq!((h.pos, h.countdown), (0, 0));
        }
    }

    #[test]
    fn sieve_staggered_refault_conserves_dirty_pages_and_pins_over_6000_ops() {
        use std::collections::HashSet;

        fn next_rng(state: &mut u64) -> u32 {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            (*state >> 10) as u32
        }

        let shard = PageCacheShard::new(64).with_refault_rewind(true);
        let mut pending_dirty = HashSet::new();
        let mut seed = 0x422_177_u64;

        for k in 1..=64_u32 {
            let mut p = make_page(k);
            p.set_lsn(k as u64 + 731);
            assert!(shard.insert_dirty(k, p).is_none());
            pending_dirty.insert(k);
            if k <= 8 {
                assert!(shard.pin(k));
            }
        }

        for step in 0..6_000_u32 {
            let k = 9 + (next_rng(&mut seed) % 190);
            if let Some(p) = shard.get(k) {
                assert_eq!(p.page_id(), k);
                assert_eq!(p.lsn(), k as u64 + 731);
            } else {
                let dirty = next_rng(&mut seed).is_multiple_of(3);
                let mut p = make_page(k);
                p.set_lsn(k as u64 + 731);
                let evicted = if dirty {
                    shard.insert_dirty(k, p)
                } else {
                    shard.insert(k, p)
                };
                if let Some(ev) = evicted {
                    assert_eq!(ev.lsn(), ev.page_id() as u64 + 731);
                    assert!(
                        ev.page_id() > 8,
                        "pinned page {} must never be evicted under refault rewind",
                        ev.page_id()
                    );
                    assert!(
                        pending_dirty.remove(&ev.page_id()),
                        "evicted dirty page {} must be tracked",
                        ev.page_id()
                    );
                }
                if dirty {
                    assert!(pending_dirty.insert(k));
                }
            }
            if step % 71 == 0 {
                for pinned_id in 1..=8_u32 {
                    assert!(shard.contains(pinned_id));
                }
            }
        }

        for pinned_id in 1..=8_u32 {
            assert!(shard.unpin(pinned_id));
            let p = shard.get(pinned_id).expect("pinned page remains resident");
            assert_eq!(p.lsn(), pinned_id as u64 + 731);
        }

        let flushed = shard.flush_dirty();
        assert_eq!(flushed.len(), pending_dirty.len());
        for (id, p) in flushed {
            assert_eq!(p.page_id(), id);
            assert_eq!(p.lsn(), id as u64 + 731);
            assert!(pending_dirty.remove(&id));
        }
        assert!(pending_dirty.is_empty());
    }

    #[test]
    fn scan_ring_telemetry_and_rollback_switch() {
        assert!(parse_scan_ring_disabled_flag("1"));
        assert!(parse_scan_ring_disabled_flag("true"));
        assert!(parse_scan_ring_disabled_flag("YES"));
        assert!(parse_scan_ring_disabled_flag("on"));
        assert!(!parse_scan_ring_disabled_flag("0"));
        assert!(!parse_scan_ring_disabled_flag("false"));
        assert!(!parse_scan_ring_disabled_flag(""));

        struct ResetGuard;
        impl Drop for ResetGuard {
            fn drop(&mut self) {
                TEST_SCAN_RING_DISABLED.with(|cell| cell.set(None));
            }
        }
        let _guard = ResetGuard;

        TEST_SCAN_RING_DISABLED.with(|cell| cell.set(Some(false)));
        let before = scan_ring_stats_snapshot();
        assert!(before.enabled);

        let cache = PageCache::new(64);
        for id in 1..=16_u32 {
            cache.insert(id, make_page(id));
            assert!(cache.get(id).is_some());
        }
        let mut read_ring = RingBufferContext::bulk_read();
        for id in 1..=8_u32 {
            assert!(cache.get_with_strategy(id, &mut read_ring).is_some());
        }
        for id in 100..=160_u32 {
            let _ = cache.insert_if_absent_with_strategy(id, make_page(id), &mut read_ring);
        }
        let mut write_ring = RingBufferContext::new(BufferAccessStrategy::CustomRing(4));
        for id in 200..=212_u32 {
            let _ = cache.insert_dirty_with_strategy(id, make_page(id), &mut write_ring);
        }

        let after = scan_ring_stats_snapshot();
        assert!(after.recycled_pages_total > before.recycled_pages_total);
        assert!(after.protected_hot_pages_total > before.protected_hot_pages_total);
        assert!(after.bulk_write_pages_total >= before.bulk_write_pages_total + 13);

        TEST_SCAN_RING_DISABLED.with(|cell| cell.set(Some(true)));
        assert!(!scan_ring_strategy_enabled());
        assert!(!scan_ring_stats_snapshot().enabled);

        let cache2 = PageCache::new(16);
        cache2.insert(1, make_page(1));
        let mut disabled_ring = RingBufferContext::bulk_read();
        assert!(cache2.get_with_strategy(1, &mut disabled_ring).is_some());
        for id in 50..=90_u32 {
            let _ = cache2.insert_if_absent_with_strategy(id, make_page(id), &mut disabled_ring);
        }
        assert_eq!(disabled_ring.protected_hot_pages(), 0);
        assert_eq!(disabled_ring.recycled_pages(), 0);
        assert_eq!(disabled_ring.len(), 0);
    }

    #[test]
    fn asking_for_a_page_never_waits_for_a_writer() {
        let cache = PageCache::new(64);
        cache.insert(7, make_page(7));
        assert!(cache.contains_now(7));
        assert!(!cache.contains_now(8));
        let changing = cache_write(&cache.shard_for(7).index);
        assert!(!cache.contains_now(7));
        drop(changing);
        assert!(cache.contains_now(7));
    }

    #[test]
    fn with_page_cannot_return_a_replacement_page_after_slot_reuse() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let cache = Arc::new(PageCacheShard::new(2));
        cache.insert(0, make_page(0));
        cache.insert(1, make_page(1));
        let (looked_up, lookup_done) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        let calls = Arc::new(AtomicUsize::new(0));
        let reader_calls = Arc::clone(&calls);
        let reader_cache = Arc::clone(&cache);
        let reader = std::thread::spawn(move || {
            SLOT_LOOKUP_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    looked_up.send(()).expect("notify slot lookup");
                    resumed
                        .recv_timeout(Duration::from_secs(5))
                        .expect("resume reader after eviction");
                }));
            });
            reader_cache.with_page(0, |page| {
                reader_calls.fetch_add(1, Ordering::SeqCst);
                page.page_id()
            })
        });
        lookup_done
            .recv_timeout(Duration::from_secs(5))
            .expect("reader resolved original page slot");
        cache.insert(2, make_page(2));
        assert!(!cache.contains(0), "fixture must evict the original page");
        resume.send(()).expect("resume original page reader");
        let observed = reader.join().expect("reader must finish");
        assert_eq!(
            observed, None,
            "evicted page 0 became a borrowed hit for replacement page {:?}",
            observed
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "borrowed callback must never run on a reused slot"
        );
        assert_eq!(
            cache.with_page(2, Page::page_id),
            Some(2),
            "replacement retained"
        );
        assert_eq!(cache.stats().misses, 1);
    }

    #[test]
    fn with_page_callback_count_and_bulk_touch_parity() {
        let shard = PageCacheShard::new(4);
        for id in 0..4_u32 {
            let mut p = make_page(id);
            p.as_bytes_mut()[64] = (id as u8) + 10;
            shard.insert(id, p);
        }

        let mut miss_calls = 0usize;
        assert_eq!(
            shard.with_page(99, |p| {
                miss_calls += 1;
                p.page_id()
            }),
            None
        );
        assert_eq!(miss_calls, 0);
        assert_eq!(shard.stats().misses, 1);

        let mut hit_calls = 0usize;
        let byte = shard.with_page(0, |p| {
            hit_calls += 1;
            p.as_bytes()[64]
        });
        assert_eq!(byte, Some(10));
        assert_eq!(hit_calls, 1);
        assert_eq!(shard.stats().hits, 1);

        shard.insert(4, make_page(4));
        assert!(shard.contains(0));
        assert!(!shard.contains(1));

        let cache = PageCache::new(4);
        for id in 0..4_u32 {
            cache.insert(id, make_page(id));
        }
        let mut ring = RingBufferContext::bulk_read();
        let mut bulk_calls = 0usize;
        assert_eq!(
            cache.with_page_with_strategy(0, &mut ring, |p| {
                bulk_calls += 1;
                p.page_id()
            }),
            Some(0)
        );
        assert_eq!(bulk_calls, 1);
        assert_eq!(ring.protected_hot_pages(), 1);
        let _ = cache.insert(4, make_page(4));
        assert!(!cache.contains(0));
    }

    #[test]
    fn with_page_concurrent_readers_pinned_dirty_and_writer_progress() {
        use std::sync::Arc;

        let cache = Arc::new(PageCache::new(32));
        for id in 1..=32_u32 {
            let mut p = make_page(id);
            p.set_lsn(u64::from(id) * 100);
            cache.insert(id, p);
        }
        for id in 1..=4_u32 {
            assert!(cache.pin(id));
        }

        let stop = Arc::new(AtomicBool::new(false));
        let writes_completed = Arc::new(AtomicUsize::new(0));
        let reads_completed = Arc::new(AtomicUsize::new(0));

        let readers: Vec<_> = (0..4)
            .map(|tid| {
                let cache = Arc::clone(&cache);
                let stop = Arc::clone(&stop);
                let reads = Arc::clone(&reads_completed);
                std::thread::spawn(move || {
                    let mut x = (tid as u32 + 1) * 7;
                    while !stop.load(Ordering::Acquire) {
                        x = x.wrapping_mul(1664525).wrapping_add(1013904223);
                        let id = 1 + (x % 48);
                        if let Some((seen_id, seen_lsn)) =
                            cache.with_page(id, |p| (p.page_id(), p.lsn()))
                        {
                            assert_eq!(seen_id, id, "borrowed hit observed mismatched page_id");
                            assert_eq!(
                                seen_lsn,
                                u64::from(id) * 100,
                                "borrowed hit observed torn or mismatched lsn"
                            );
                        }
                        reads.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();

        let writers: Vec<_> = (0..2)
            .map(|wid| {
                let cache = Arc::clone(&cache);
                let writes = Arc::clone(&writes_completed);
                std::thread::spawn(move || {
                    for step in 0..400_u32 {
                        let id = 5 + ((step + wid * 17) % 44);
                        let mut p = make_page(id);
                        p.set_lsn(u64::from(id) * 100);
                        let evicted = cache.insert_dirty(id, p);
                        if let Some(ev) = evicted {
                            assert!(ev.page_id() > 4, "pinned page {} was evicted", ev.page_id());
                            assert_eq!(ev.lsn(), u64::from(ev.page_id()) * 100);
                        }
                        if step % 5 == 0 {
                            cache.mark_clean(id);
                        }
                        writes.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();

        for w in writers {
            w.join()
                .expect("writer must make progress without deadlock");
        }
        stop.store(true, Ordering::Release);
        for r in readers {
            r.join().expect("reader must observe consistent pages");
        }

        assert_eq!(writes_completed.load(Ordering::Relaxed), 800);
        assert!(reads_completed.load(Ordering::Relaxed) > 0);
        for id in 1..=4_u32 {
            assert_eq!(cache.with_page(id, Page::page_id), Some(id));
            assert!(cache.unpin(id));
        }
    }

    #[test]
    fn borrowed_page_rollback_flag_parsing_and_override() {
        assert!(parse_scan_ring_disabled_flag("1"));
        assert!(parse_scan_ring_disabled_flag("true"));
        assert!(!parse_scan_ring_disabled_flag("0"));

        struct ResetGuard;
        impl Drop for ResetGuard {
            fn drop(&mut self) {
                TEST_BORROWED_PAGE_HITS_DISABLED.with(|cell| cell.set(None));
            }
        }
        let _guard = ResetGuard;

        TEST_BORROWED_PAGE_HITS_DISABLED.with(|cell| cell.set(Some(true)));
        assert!(!borrowed_page_hits_enabled());
        assert!(!borrowed_page_stats_snapshot().enabled);

        TEST_BORROWED_PAGE_HITS_DISABLED.with(|cell| cell.set(Some(false)));
        assert!(borrowed_page_hits_enabled());
        assert!(borrowed_page_stats_snapshot().enabled);
    }

    #[test]
    fn hot_page_ids_prioritizes_visited_and_insert_prewarmed_never_evicts_or_overwrites() {
        let cache = PageCache::new(16);
        for id in 10..26u32 {
            assert!(cache.insert(id, make_page(id)).is_none());
        }
        let hot_set = [23u32, 11, 19, 14];
        for &id in &hot_set {
            assert!(cache.get(id).is_some());
        }
        assert_eq!(cache.hot_page_ids(4), vec![11, 14, 19, 23]);
        let top_eight = cache.hot_page_ids(8);
        assert_eq!(top_eight.len(), 8);
        assert!(top_eight.windows(2).all(|w| w[0] < w[1]));
        for &id in &hot_set {
            assert!(top_eight.contains(&id));
        }

        let cold = PageCache::new(4);
        assert!(cold.insert_prewarmed(10, make_page(10)));
        assert!(cold.insert_prewarmed(11, make_page(11)));
        let mut modified = make_page(10);
        modified.set_lsn(999);
        assert!(!cold.insert_prewarmed(10, modified));
        assert_eq!(cold.with_page(10, Page::lsn), Some(0));
        let mut inserted = 2usize;
        for id in 12..32u32 {
            if cold.insert_prewarmed(id, make_page(id)) {
                inserted += 1;
            }
        }
        assert!(inserted <= 4);
        assert_eq!(cold.len(), inserted);
        assert!(cold.contains(10));
        assert!(cold.contains(11));
        assert_eq!(cold.stats().evictions, 0);
    }

    #[test]
    fn m14_reader_sharded_page_cache_and_striped_global_counters() {
        let cache = std::sync::Arc::new(PageCache::new(64));
        let mut root = make_page(42);
        root.set_lsn(777);
        cache.insert(42, root);

        let before = borrowed_page_stats_snapshot();
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let c = std::sync::Arc::clone(&cache);
                std::thread::Builder::new()
                    .stack_size(4 * 1024 * 1024)
                    .spawn(move || {
                        for _ in 0..2_000 {
                            let lsn = c.with_page(42, Page::lsn).expect("hot root hit");
                            assert_eq!(lsn, 777);
                            record_borrowed_page_hit(PAGE_SIZE as u64);
                        }
                    })
                    .expect("spawn cache reader")
            })
            .collect();
        for h in handles {
            h.join().expect("cache reader");
        }
        let after = borrowed_page_stats_snapshot();
        assert_eq!(cache.stats().hits, 16_000);
        assert!(after.borrowed_hits_total >= before.borrowed_hits_total + 16_000);
        assert!(
            after.bytes_clone_avoided_total
                >= before.bytes_clone_avoided_total + 16_000 * (PAGE_SIZE as u64)
        );
    }

    #[test]
    fn m14_atomic_page_cache_len_matches_exact_index_across_all_transitions() {
        let cache = PageCache::new(64);
        let assert_exact = |c: &PageCache| {
            let mut index_sum = 0usize;
            let mut shard_sum = 0usize;
            for shard in c.shards.iter() {
                let exact = cache_read(&shard.index).len();
                assert_eq!(
                    shard.len(),
                    exact,
                    "shard atomic len must match index.len()"
                );
                index_sum += exact;
                shard_sum += shard.len();
            }
            assert_eq!(c.len(), index_sum, "cache total_len must match exact sum");
            assert_eq!(c.len(), shard_sum);
            assert_eq!(c.is_empty(), index_sum == 0);
        };

        assert_exact(&cache);
        for id in 0..40u32 {
            cache.insert(id, make_page(id));
        }
        assert_exact(&cache);
        for id in 0..20u32 {
            cache.insert_dirty(id, make_page(id));
        }
        assert_exact(&cache);

        for id in 35..55u32 {
            let _ = cache.insert_prewarmed(id, make_page(id));
        }
        assert_exact(&cache);

        for id in 55..140u32 {
            let _ = cache.insert(id, make_page(id));
        }
        assert_exact(&cache);

        let mut ring = RingBufferContext::new(BufferAccessStrategy::CustomRing(4));
        for id in 200..220u32 {
            let _ = cache.insert_if_absent_with_strategy(id, make_page(id), &mut ring);
        }
        assert_exact(&cache);

        for id in 100..230u32 {
            let _ = cache.remove(id);
        }
        assert_exact(&cache);

        for id in 300..364u32 {
            let _ = cache.insert(id, make_page(id));
        }
        assert_exact(&cache);
        cache.retarget(16);
        assert_exact(&cache);

        cache.clear();
        assert_exact(&cache);
        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());
    }
}
