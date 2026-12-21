//! Overflow chain storage
//!
//! Owns chains of dedicated overflow pages (PageType::Overflow), independent of
//! B-tree semantics and MVCC. Backs the large-value spill path from ADR 0023
//! (slice B of PRD #662).
//!
//! Each overflow page lays a small chain-local header at the start of its
//! content area:
//!
//! ```text
//! Offset  Size  Field
//! ------  ----  -----
//!   0      4    next_page_id (u32 LE, 0 = tail sentinel)
//!   4      4    payload_len  (u32 LE, payload bytes on this page)
//!   8     ..    payload bytes
//! ```
//!
//! `version` (per ADR 0025) is added in slice C (#700); this slice only owns
//! the chain mechanics — allocate, link, walk, free.
//!
//! Whole-value materialisation only — no streaming reads.

use super::page::{Page, PageType, CONTENT_SIZE, HEADER_SIZE, PAGE_SIZE};
use super::page_store::PageStore;
use super::pager::PagerError;
use std::collections::HashSet;

/// Bytes consumed by the per-page chain header (next + payload_len).
pub const OVERFLOW_PAGE_HEADER: usize = 8;

/// Payload bytes that fit on a single overflow page.
pub const OVERFLOW_PAYLOAD_PER_PAGE: usize = CONTENT_SIZE - OVERFLOW_PAGE_HEADER;

const _: () = assert!(OVERFLOW_PAYLOAD_PER_PAGE == PAGE_SIZE - HEADER_SIZE - OVERFLOW_PAGE_HEADER);

/// Errors returned by overflow-chain operations.
#[derive(Debug)]
pub enum OverflowError {
    /// Underlying pager call failed.
    Pager(PagerError),
    /// A page reached while walking the chain is not an Overflow page.
    NotOverflowPage { page_id: u32 },
    /// A page declared a payload longer than the per-page capacity.
    PayloadTooLarge { page_id: u32, len: u32 },
    /// The advertised `total_len` disagrees with what the chain actually holds.
    LengthMismatch { expected: u64, actual: u64 },
    /// Caller asked to free a non-overflow page as a chain head.
    InvalidHead { page_id: u32 },
    /// A page points back to an already visited member of the same chain.
    CycleDetected { page_id: u32 },
}

impl std::fmt::Display for OverflowError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pager(e) => write!(f, "pager error: {}", e),
            Self::NotOverflowPage { page_id } => {
                write!(f, "page {} is not an overflow page", page_id)
            }
            Self::PayloadTooLarge { page_id, len } => {
                write!(
                    f,
                    "overflow page {} declares payload_len {} (max {})",
                    page_id, len, OVERFLOW_PAYLOAD_PER_PAGE
                )
            }
            Self::LengthMismatch { expected, actual } => write!(
                f,
                "overflow chain length mismatch: expected {} bytes, chain holds {}",
                expected, actual
            ),
            Self::InvalidHead { page_id } => {
                write!(f, "free called with non-overflow head page {}", page_id)
            }
            Self::CycleDetected { page_id } => {
                write!(f, "cyclic overflow chain repeats page {}", page_id)
            }
        }
    }
}

impl std::error::Error for OverflowError {}

impl From<PagerError> for OverflowError {
    fn from(e: PagerError) -> Self {
        Self::Pager(e)
    }
}

/// Number of overflow pages required to hold `len` bytes.
pub fn pages_needed(len: usize) -> usize {
    if len == 0 {
        1
    } else {
        len.div_ceil(OVERFLOW_PAYLOAD_PER_PAGE)
    }
}

fn read_chain_header(page: &Page) -> Result<(u32, u32), OverflowError> {
    if page.page_type().map_err(PagerError::from)? != PageType::Overflow {
        return Err(OverflowError::NotOverflowPage {
            page_id: page.page_id(),
        });
    }
    let content = page.content();
    let next = u32::from_le_bytes([content[0], content[1], content[2], content[3]]);
    let len = u32::from_le_bytes([content[4], content[5], content[6], content[7]]);
    if len as usize > OVERFLOW_PAYLOAD_PER_PAGE {
        return Err(OverflowError::PayloadTooLarge {
            page_id: page.page_id(),
            len,
        });
    }
    Ok((next, len))
}

fn write_chain_header(page: &mut Page, next: u32, payload_len: u32) {
    let content = page.content_mut();
    content[0..4].copy_from_slice(&next.to_le_bytes());
    content[4..8].copy_from_slice(&payload_len.to_le_bytes());
}

/// Chain operations over a pager.
///
/// Held by value rather than as `impl Pager` methods to keep overflow concerns
/// out of `engine::pager`. Slice E will hold one of these from inside the
/// B-tree write path.
pub struct OverflowChain<'p, P: PageStore> {
    pager: &'p P,
}

/// Stack-inline cycle detector for overflow chains (`<= 8` pages = `~130 KiB`
/// with zero heap allocation, spilling to `HashSet<u32>` for huge chains).
struct VisitedOverflowPages {
    inline: [u32; 8],
    len: usize,
    spill: Option<HashSet<u32>>,
}

impl VisitedOverflowPages {
    #[inline]
    fn new() -> Self {
        Self {
            inline: [0; 8],
            len: 0,
            spill: None,
        }
    }

    #[inline]
    fn insert(&mut self, page_id: u32) -> bool {
        if let Some(set) = self.spill.as_mut() {
            return set.insert(page_id);
        }
        if self.inline[..self.len].contains(&page_id) {
            return false;
        }
        if self.len < self.inline.len() {
            self.inline[self.len] = page_id;
            self.len += 1;
            true
        } else {
            let mut set = HashSet::with_capacity(16);
            for &id in &self.inline {
                set.insert(id);
            }
            let inserted = set.insert(page_id);
            self.spill = Some(set);
            inserted
        }
    }
}

impl<'p, P: PageStore> OverflowChain<'p, P> {
    pub fn new(pager: &'p P) -> Self {
        Self { pager }
    }

    /// Allocate enough overflow pages to hold `bytes`, link them, and return
    /// the head page id together with the total length.
    ///
    /// Empty input still produces a single zero-length head page so that the
    /// leaf-side pointer is always valid.
    pub fn store(&self, bytes: &[u8]) -> Result<(u32, u64), OverflowError> {
        let total_len = bytes.len() as u64;
        let n_pages = pages_needed(bytes.len());
        let page_ids = self.pager.allocate_initialized_pages(
            PageType::Overflow,
            n_pages,
            true,
            |ids, pages| {
                let mut offset = 0usize;
                for (i, page) in pages.iter_mut().enumerate() {
                    let next = if i + 1 < ids.len() { ids[i + 1] } else { 0 };
                    let chunk_end = (offset + OVERFLOW_PAYLOAD_PER_PAGE).min(bytes.len());
                    let chunk = &bytes[offset..chunk_end];
                    offset = chunk_end;
                    write_chain_header(page, next, chunk.len() as u32);
                    page.content_mut()[OVERFLOW_PAGE_HEADER..OVERFLOW_PAGE_HEADER + chunk.len()]
                        .copy_from_slice(chunk);
                }
            },
        )?;
        Ok((page_ids[0], total_len))
    }

    /// Store multiple overflow payloads in bounded contiguous batches
    /// (`<= 256` pages = `4 MiB` per batch), returning `(head_page_id, total_len)`
    /// for each payload plus every written `(page_id, image_digest)` when
    /// `collect_digests` is requested (`B-114b`).
    pub fn store_batch_with_digests(
        &self,
        payloads: &[&[u8]],
        collect_digests: bool,
    ) -> Result<(Vec<(u32, u64)>, Vec<(u32, [u8; 32])>), OverflowError> {
        const MAX_BATCH_PAGES: usize = 256;
        let mut results = Vec::with_capacity(payloads.len());
        let mut all_digests = Vec::new();
        let mut start = 0usize;
        while start < payloads.len() {
            let mut end = start;
            let mut total_pages = 0usize;
            while end < payloads.len() {
                let needed = pages_needed(payloads[end].len());
                if end > start && total_pages + needed > MAX_BATCH_PAGES {
                    break;
                }
                total_pages += needed;
                end += 1;
            }
            let slice = &payloads[start..end];
            let mut chain_heads: Vec<(u32, u64)> = Vec::with_capacity(slice.len());
            let fill = |ids: &[u32], pages: &mut [Page]| {
                let mut cursor = 0usize;
                for &bytes in slice {
                    let n_pages = pages_needed(bytes.len());
                    chain_heads.push((ids[cursor], bytes.len() as u64));
                    let mut offset = 0usize;
                    for i in 0..n_pages {
                        let page = &mut pages[cursor + i];
                        let next = if i + 1 < n_pages {
                            ids[cursor + i + 1]
                        } else {
                            0
                        };
                        let chunk_end = (offset + OVERFLOW_PAYLOAD_PER_PAGE).min(bytes.len());
                        let chunk = &bytes[offset..chunk_end];
                        offset = chunk_end;
                        write_chain_header(page, next, chunk.len() as u32);
                        page.content_mut()
                            [OVERFLOW_PAGE_HEADER..OVERFLOW_PAGE_HEADER + chunk.len()]
                            .copy_from_slice(chunk);
                    }
                    cursor += n_pages;
                }
                debug_assert_eq!(cursor, pages.len());
            };
            if collect_digests {
                let digests = self.pager.allocate_initialized_pages_with_digests(
                    PageType::Overflow,
                    total_pages,
                    true,
                    fill,
                )?;
                all_digests.extend(digests);
            } else {
                self.pager.allocate_initialized_pages(
                    PageType::Overflow,
                    total_pages,
                    true,
                    fill,
                )?;
            }
            results.extend(chain_heads);
            start = end;
        }
        Ok((results, all_digests))
    }

    /// Walk the chain and return the concatenated payload.
    ///
    /// Uses zero-clone borrowed page reads (`PageStore::with_read_page`) so
    /// authoritative cached pages retain their warmed `OnceLock` BLAKE3 proof
    /// digest across warm reads without cloning 16 KiB pages or re-hashing.
    ///
    /// `total_len` must match the actual bytes carried by the chain; if it
    /// does not, a `LengthMismatch` error is returned (no truncation, no
    /// silent extension).
    pub fn read(&self, head_page_id: u32, total_len: u64) -> Result<Vec<u8>, OverflowError> {
        let expected = total_len as usize;
        let mut out = Vec::with_capacity(expected);
        let mut current = head_page_id;
        let mut collected: u64 = 0;
        let mut visited = VisitedOverflowPages::new();

        while current != 0 {
            if !visited.insert(current) {
                return Err(OverflowError::CycleDetected { page_id: current });
            }
            let next = self
                .pager
                .with_read_page(current, |page| -> Result<u32, OverflowError> {
                    let (next, len) = read_chain_header(page)?;
                    let len_usize = len as usize;
                    let next_collected = collected + len as u64;

                    if next_collected > total_len {
                        return Err(OverflowError::LengthMismatch {
                            expected: total_len,
                            actual: next_collected,
                        });
                    }

                    let payload =
                        &page.content()[OVERFLOW_PAGE_HEADER..OVERFLOW_PAGE_HEADER + len_usize];
                    out.extend_from_slice(payload);
                    collected = next_collected;
                    Ok(next)
                })
                .map_err(OverflowError::from)??;
            current = next;
        }

        if collected != total_len {
            return Err(OverflowError::LengthMismatch {
                expected: total_len,
                actual: collected,
            });
        }

        Ok(out)
    }

    /// Walk the chain starting at `head_page_id` and return every page to the
    /// free list.
    pub fn free(&self, head_page_id: u32) -> Result<(), OverflowError> {
        let mut current = head_page_id;
        let mut first = true;
        let mut visited = VisitedOverflowPages::new();
        while current != 0 {
            if !visited.insert(current) {
                return Err(OverflowError::CycleDetected { page_id: current });
            }
            let next = self
                .pager
                .with_read_page(current, |page| -> Result<u32, OverflowError> {
                    if page.page_type().map_err(PagerError::from)? != PageType::Overflow {
                        return Err(if first {
                            OverflowError::InvalidHead { page_id: current }
                        } else {
                            OverflowError::NotOverflowPage { page_id: current }
                        });
                    }
                    let (next, _) = read_chain_header(page)?;
                    Ok(next)
                })
                .map_err(OverflowError::from)??;
            self.pager.free_page(current)?;
            current = next;
            first = false;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::page_cache::{borrowed_page_stats_snapshot, owned_page_clone_hits_total};
    use crate::storage::pager::{NoWal, Pager, PagerConfig};
    use reddb_file::{OpenMode, StdVfs, Vfs};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempRdbGuard(PathBuf);

    impl TempRdbGuard {
        fn new(label: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(1);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "reddb-overflow-{label}-{}-{n}.rdb",
                std::process::id()
            ));
            let _ = std::fs::remove_file(&path);
            Self(path)
        }
    }

    impl Drop for TempRdbGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn make_pager(label: &str) -> (TempRdbGuard, Pager<<StdVfs as Vfs>::File, NoWal>) {
        let guard = TempRdbGuard::new(label);
        let file = StdVfs
            .open(&guard.0, OpenMode::create_keep())
            .expect("open temp rdb");
        let pager = Pager::open_owned(
            file,
            guard.0.clone(),
            PagerConfig {
                cache_size: 64,
                ..Default::default()
            },
            NoWal,
            true,
        )
        .expect("create pager");
        (guard, pager)
    }

    #[test]
    fn overflow_read_uses_borrowed_pages_with_zero_hot_clones_and_exact_payloads() {
        let (_guard, pager) = make_pager("borrowed-read");
        let chain = OverflowChain::new(&pager);

        // Single-page (~8 KiB), multi-page (~40 KiB), and spill-path (>8 pages = ~160 KiB).
        for size in [0usize, 1, 8_192, 40_000, 160_000] {
            let payload: Vec<u8> = (0..size).map(|i| ((i * 31 + 7) & 0xFF) as u8).collect();
            let (head, total_len) = chain.store(&payload).expect("store overflow chain");
            assert_eq!(total_len, size as u64);

            // Warm read once, then verify 16 repeated reads perform 0 16 KiB Page::clones,
            // record borrowed page hits, and return byte-identical payloads.
            assert_eq!(chain.read(head, total_len).expect("warm read"), payload);
            let clones_before = owned_page_clone_hits_total();
            let borrowed_before = borrowed_page_stats_snapshot();
            for _ in 0..16 {
                let got = chain.read(head, total_len).expect("borrowed overflow read");
                assert_eq!(got, payload);
            }
            let clones_after = owned_page_clone_hits_total();
            let borrowed_after = borrowed_page_stats_snapshot();
            assert_eq!(
                clones_after.saturating_sub(clones_before),
                0,
                "overflow read of {size} B must not clone resident cached pages"
            );
            assert!(
                borrowed_after.borrowed_hits_total > borrowed_before.borrowed_hits_total,
                "overflow read of {size} B must record zero-copy borrowed page hits"
            );

            // Length mismatch errors preserved identically (short and long).
            if total_len > 0 {
                assert!(matches!(
                    chain.read(head, total_len - 1),
                    Err(OverflowError::LengthMismatch { .. })
                ));
            }
            assert!(matches!(
                chain.read(head, total_len + 1),
                Err(OverflowError::LengthMismatch { .. })
            ));

            chain.free(head).expect("free overflow chain");
        }
    }

    #[test]
    fn overflow_read_and_free_preserve_cycle_and_type_validation() {
        let (_guard, pager) = make_pager("cycle-type");
        let chain = OverflowChain::new(&pager);

        // Non-overflow page rejected on both read and free.
        let non_ovf = pager.allocate_page(PageType::BTreeLeaf).expect("alloc");
        let non_ovf_id = non_ovf.page_id();
        pager.write_page(non_ovf_id, non_ovf).expect("write");
        assert!(matches!(
            chain.read(non_ovf_id, 10),
            Err(OverflowError::NotOverflowPage { page_id }) if page_id == non_ovf_id
        ));
        assert!(matches!(
            chain.free(non_ovf_id),
            Err(OverflowError::InvalidHead { page_id }) if page_id == non_ovf_id
        ));

        // Self-cycle rejected on both read and free.
        let mut cyc = pager.allocate_page(PageType::Overflow).expect("alloc ovf");
        let cyc_id = cyc.page_id();
        write_chain_header(&mut cyc, cyc_id, 16);
        pager.write_page(cyc_id, cyc).expect("write cyc");
        assert!(matches!(
            chain.read(cyc_id, 64),
            Err(OverflowError::CycleDetected { page_id }) if page_id == cyc_id
        ));
        assert!(matches!(
            chain.free(cyc_id),
            Err(OverflowError::CycleDetected { page_id }) if page_id == cyc_id
        ));
    }
}
