//! Zero-drop-glue per-query / per-batch bump arena (`keeper_base`).
//!
//! Inspired by PostgreSQL's `AllocSetContext` (`keeper` block) and `pgRust`'s
//! `!needs_drop` `BumpArena`:
//! - Enforces `const { assert!(!std::mem::needs_drop::<T>()) }` at compile time
//!   so `reset(&mut self)` reclaims the entire arena in **O(1)** without walking
//!   a destructor list.
//! - Retains a single reusable `keeper_base` slab across `reset()` calls so
//!   steady-state queries perform **zero** heap allocations.
//! - Spills oversized bursts into overflow slabs on a `#[cold] #[inline(never)]`
//!   slow path and frees every overflow slab on `reset()`, keeping retained
//!   memory strictly bounded at `MAX_RETAINED_BYTES` (`64 KiB`) even after a
//!   multi-megabyte outlier query.

use std::alloc::{self, Layout};
use std::cell::{Cell, UnsafeCell};
use std::marker::PhantomData;
use std::mem::{self, MaybeUninit};
use std::ptr::{self, NonNull};

/// Initial `keeper_base` slab size (8 KiB — fits typical single-query scratch).
pub const INITIAL_KEEPER_BYTES: usize = 8 * 1024;

/// Maximum retained `keeper_base` slab size after [`BumpArena::reset`] (64 KiB).
pub const MAX_RETAINED_BYTES: usize = 64 * 1024;

/// Base alignment for every backing slab (covers up to 16-byte SIMD / `u128`).
const SLAB_ALIGN: usize = 16;

/// Owned raw memory slab with explicit `Layout` so taking sub-pointers never
/// creates an aliasing `&mut [u8]` over previously handed-out allocations.
struct RawSlab {
    ptr: NonNull<u8>,
    len: usize,
    align: usize,
}

impl RawSlab {
    fn new(len: usize, align: usize) -> Self {
        let align = align.max(SLAB_ALIGN).next_power_of_two();
        let len = len.max(align);
        let layout = Layout::from_size_align(len, align).expect("valid bump arena slab layout");
        // SAFETY: `layout.size() > 0` because `len >= align >= SLAB_ALIGN`.
        let raw = unsafe { alloc::alloc(layout) };
        let Some(ptr) = NonNull::new(raw) else {
            alloc::handle_alloc_error(layout);
        };
        Self { ptr, len, align }
    }

    #[inline]
    fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }
}

impl Drop for RawSlab {
    fn drop(&mut self) {
        let layout =
            Layout::from_size_align(self.len, self.align).expect("valid bump arena slab layout");
        // SAFETY: `self.ptr` was allocated with this exact `layout` in `RawSlab::new`.
        unsafe {
            alloc::dealloc(self.ptr.as_ptr(), layout);
        }
    }
}

/// Fast single-threaded bump allocator for `!needs_drop` scratch allocations.
///
/// Safe to move across threads (`Send`) when unborrowed; intentionally `!Sync`
/// so allocations need zero atomics or locks.
pub struct BumpArena {
    keeper_base: RawSlab,
    overflow_slabs: UnsafeCell<Vec<RawSlab>>,
    active_ptr: Cell<*mut u8>,
    active_len: Cell<usize>,
    cursor: Cell<usize>,
    total_allocated_bytes: Cell<usize>,
    _not_sync: PhantomData<*mut ()>,
}

// SAFETY: `BumpArena` owns all of its backing slabs exclusively and is `!Sync`,
// so moving it to another thread requires unique ownership (`&mut` / by-value)
// where no borrows into its slabs can exist.
unsafe impl Send for BumpArena {}

impl Default for BumpArena {
    fn default() -> Self {
        Self::new()
    }
}

impl BumpArena {
    /// Create a bump arena with the default `8 KiB` `keeper_base` slab.
    pub fn new() -> Self {
        Self::with_capacity(INITIAL_KEEPER_BYTES)
    }

    /// Create a bump arena whose `keeper_base` holds at least `initial_bytes`.
    pub fn with_capacity(initial_bytes: usize) -> Self {
        let cap = initial_bytes.max(INITIAL_KEEPER_BYTES);
        let keeper_base = RawSlab::new(cap, SLAB_ALIGN);
        let active_ptr = keeper_base.as_ptr();
        let active_len = keeper_base.len;
        Self {
            keeper_base,
            overflow_slabs: UnsafeCell::new(Vec::new()),
            active_ptr: Cell::new(active_ptr),
            active_len: Cell::new(active_len),
            cursor: Cell::new(0),
            total_allocated_bytes: Cell::new(0),
            _not_sync: PhantomData,
        }
    }

    /// Allocate a single `!needs_drop` value in the arena.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    pub fn alloc<T>(&self, value: T) -> &mut T {
        const {
            assert!(
                !mem::needs_drop::<T>(),
                "BumpArena only supports !needs_drop types for O(1) reset"
            );
        }
        let size = mem::size_of::<T>();
        let align = mem::align_of::<T>();
        if size == 0 {
            let dangling = NonNull::<T>::dangling().as_ptr();
            // SAFETY: Zero-sized write to a properly aligned dangling pointer is sound.
            unsafe {
                ptr::write(dangling, value);
                return &mut *dangling;
            }
        }
        let ptr = self.alloc_raw(size, align).cast::<T>();
        // SAFETY: `alloc_raw` returns a unique, non-null, properly aligned region of
        // `size` bytes owned by `self` and valid until `reset(&mut self)` or `drop`.
        unsafe {
            ptr::write(ptr, value);
            &mut *ptr
        }
    }

    /// Copy a slice of `Copy` elements into the arena.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    pub fn alloc_slice_copy<T: Copy>(&self, src: &[T]) -> &mut [T] {
        const {
            assert!(
                !mem::needs_drop::<T>(),
                "BumpArena only supports !needs_drop types for O(1) reset"
            );
        }
        let len = src.len();
        if len == 0 || mem::size_of::<T>() == 0 {
            // SAFETY: Empty slice or ZST slice with aligned dangling pointer.
            return unsafe {
                std::slice::from_raw_parts_mut(NonNull::<T>::dangling().as_ptr(), len)
            };
        }
        let bytes = len
            .checked_mul(mem::size_of::<T>())
            .expect("BumpArena slice byte length overflow");
        let dst = self.alloc_raw(bytes, mem::align_of::<T>()).cast::<T>();
        // SAFETY: `dst` points to `len` unaliased, aligned slots of `T`.
        unsafe {
            ptr::copy_nonoverlapping(src.as_ptr(), dst, len);
            std::slice::from_raw_parts_mut(dst, len)
        }
    }

    /// Allocate an uninitialized slice of `!needs_drop` elements in the arena.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    pub fn alloc_uninit_slice<T>(&self, len: usize) -> &mut [MaybeUninit<T>] {
        const {
            assert!(
                !mem::needs_drop::<T>(),
                "BumpArena only supports !needs_drop types for O(1) reset"
            );
        }
        if len == 0 || mem::size_of::<T>() == 0 {
            return unsafe {
                std::slice::from_raw_parts_mut(NonNull::<MaybeUninit<T>>::dangling().as_ptr(), len)
            };
        }
        let bytes = len
            .checked_mul(mem::size_of::<T>())
            .expect("BumpArena slice byte length overflow");
        let dst = self
            .alloc_raw(bytes, mem::align_of::<T>())
            .cast::<MaybeUninit<T>>();
        // SAFETY: `MaybeUninit<T>` imposes no validity invariant on its bytes.
        unsafe { std::slice::from_raw_parts_mut(dst, len) }
    }

    /// Copy a UTF-8 string slice into the arena.
    #[inline]
    pub fn alloc_str(&self, s: &str) -> &str {
        let bytes = self.alloc_slice_copy(s.as_bytes());
        // SAFETY: `bytes` is an exact copy of valid UTF-8 string `s`.
        unsafe { std::str::from_utf8_unchecked(bytes) }
    }

    /// Reset the arena in O(1), reusing `keeper_base` and freeing any overflow
    /// slabs. If `keeper_base` was initialized above [`MAX_RETAINED_BYTES`], it
    /// is trimmed back down to [`MAX_RETAINED_BYTES`] so outlier requests never
    /// pin unbounded memory across pooled sessions.
    pub fn reset(&mut self) {
        let overflow = self.overflow_slabs.get_mut();
        if !overflow.is_empty() {
            overflow.clear();
            overflow.shrink_to_fit();
        }
        if self.keeper_base.len > MAX_RETAINED_BYTES {
            self.keeper_base = RawSlab::new(MAX_RETAINED_BYTES, SLAB_ALIGN);
        }
        self.active_ptr.set(self.keeper_base.as_ptr());
        self.active_len.set(self.keeper_base.len);
        self.cursor.set(0);
        self.total_allocated_bytes.set(0);
    }

    /// Total bytes handed out since creation or the last [`BumpArena::reset`].
    #[inline]
    pub fn allocated_bytes(&self) -> usize {
        self.total_allocated_bytes.get()
    }

    /// Capacity in bytes of the retained `keeper_base` slab.
    #[inline]
    pub fn keeper_capacity(&self) -> usize {
        self.keeper_base.len
    }

    /// Number of active overflow slabs allocated beyond `keeper_base`.
    #[inline]
    pub fn overflow_slab_count(&self) -> usize {
        // SAFETY: `BumpArena` is `!Sync`; no concurrent mutation of `overflow_slabs`.
        unsafe { (*self.overflow_slabs.get()).len() }
    }

    /// Base address of `keeper_base` (useful for verifying zero-realloc reuse).
    #[inline]
    pub fn keeper_base_addr(&self) -> usize {
        self.keeper_base.as_ptr() as usize
    }

    #[inline]
    fn alloc_raw(&self, size: usize, align: usize) -> *mut u8 {
        let base = self.active_ptr.get() as usize;
        let cur = self.cursor.get();
        let cur_addr = base + cur;
        let aligned_addr = align_up(cur_addr, align);
        let offset = aligned_addr - base;
        if let Some(end) = offset.checked_add(size) {
            if end <= self.active_len.get() {
                self.cursor.set(end);
                self.total_allocated_bytes
                    .set(self.total_allocated_bytes.get().saturating_add(size));
                // SAFETY: `offset + size <= active_len`, inside the active slab.
                return unsafe { self.active_ptr.get().add(offset) };
            }
        }
        self.alloc_slow(size, align)
    }

    #[cold]
    #[inline(never)]
    fn alloc_slow(&self, size: usize, align: usize) -> *mut u8 {
        let next_cap = self
            .active_len
            .get()
            .saturating_mul(2)
            .max(size.saturating_add(align))
            .max(INITIAL_KEEPER_BYTES);
        let slab = RawSlab::new(next_cap, align);
        let slab_ptr = slab.as_ptr();
        let slab_len = slab.len;
        // SAFETY: `BumpArena` is `!Sync` and `alloc_slow` holds exclusive access
        // to `overflow_slabs` for the duration of this call; pushing a `RawSlab`
        // moves only the 24-byte header, never the heap allocations pointed to
        // by existing `RawSlab` entries.
        unsafe {
            (*self.overflow_slabs.get()).push(slab);
        }
        self.active_ptr.set(slab_ptr);
        self.active_len.set(slab_len);
        let aligned_addr = align_up(slab_ptr as usize, align);
        let offset = aligned_addr - (slab_ptr as usize);
        let end = offset + size;
        debug_assert!(end <= slab_len);
        self.cursor.set(end);
        self.total_allocated_bytes
            .set(self.total_allocated_bytes.get().saturating_add(size));
        // SAFETY: `offset + size <= slab_len`, inside the newly allocated slab.
        unsafe { slab_ptr.add(offset) }
    }
}

#[inline]
const fn align_up(addr: usize, align: usize) -> usize {
    let mask = align - 1;
    (addr + mask) & !mask
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bump_arena_allocates_aligned_values_and_reuses_keeper_base_on_reset() {
        let mut arena = BumpArena::new();
        let initial_addr = arena.keeper_base_addr();
        assert_eq!(arena.keeper_capacity(), INITIAL_KEEPER_BYTES);

        let a = arena.alloc(42_u64);
        let b = arena.alloc_str("reddb-wave5f");
        let c = arena.alloc_slice_copy(&[1_u32, 2, 3, 4]);
        let d = arena.alloc(0xdead_beef_u128);

        assert_eq!(*a, 42);
        assert_eq!(b, "reddb-wave5f");
        assert_eq!(c, &[1, 2, 3, 4]);
        assert_eq!(*d, 0xdead_beef_u128);
        assert_eq!((d as *const u128 as usize) % mem::align_of::<u128>(), 0);
        assert_eq!(arena.overflow_slab_count(), 0);
        assert!(arena.allocated_bytes() >= 8 + 12 + 16 + 16);

        arena.reset();
        assert_eq!(arena.allocated_bytes(), 0);
        assert_eq!(arena.overflow_slab_count(), 0);
        assert_eq!(
            arena.keeper_base_addr(),
            initial_addr,
            "reset() must reuse keeper_base in O(1) without reallocating"
        );
    }

    #[test]
    fn bump_arena_spills_overflow_slabs_and_reclaims_them_on_reset() {
        let mut arena = BumpArena::new();
        let initial_addr = arena.keeper_base_addr();

        // Force multiple overflow slabs (> 128 KiB total).
        let big1 = arena.alloc_slice_copy(&vec![0xAA_u8; 32 * 1024]);
        let big2 = arena.alloc_slice_copy(&vec![0xBB_u8; 96 * 1024]);
        assert_eq!(big1[0], 0xAA);
        assert_eq!(big1[big1.len() - 1], 0xAA);
        assert_eq!(big2[0], 0xBB);
        assert_eq!(big2[big2.len() - 1], 0xBB);
        assert!(arena.overflow_slab_count() >= 2);

        arena.reset();
        assert_eq!(arena.overflow_slab_count(), 0);
        assert_eq!(arena.allocated_bytes(), 0);
        assert_eq!(arena.keeper_base_addr(), initial_addr);
        assert!(arena.keeper_capacity() <= MAX_RETAINED_BYTES);
    }

    #[test]
    fn bump_arena_trims_oversized_initial_keeper_on_reset() {
        let mut arena = BumpArena::with_capacity(256 * 1024);
        assert_eq!(arena.keeper_capacity(), 256 * 1024);
        let _ = arena.alloc_slice_copy(&[7_u8; 1024]);
        arena.reset();
        assert_eq!(
            arena.keeper_capacity(),
            MAX_RETAINED_BYTES,
            "oversized keeper_base must trim back to MAX_RETAINED_BYTES on reset"
        );
    }

    #[test]
    fn bump_arena_handles_zst_and_empty_slices() {
        let arena = BumpArena::new();
        let z = arena.alloc(());
        let empty = arena.alloc_slice_copy::<u64>(&[]);
        let uninit = arena.alloc_uninit_slice::<u32>(4);
        for (i, slot) in uninit.iter_mut().enumerate() {
            slot.write(i as u32 * 10);
        }
        assert_eq!(*z, ());
        assert!(empty.is_empty());
        assert_eq!(unsafe { uninit[3].assume_init() }, 30);
    }
}
