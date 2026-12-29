use super::page::{Page, PageType, CONTENT_SIZE, HEADER_SIZE, PAGE_SIZE};
use super::page_store::PageStore;
use super::pager::PagerError;
use std::collections::HashSet;

pub const OVERFLOW_PAGE_HEADER: usize = 8;

pub const OVERFLOW_PAYLOAD_PER_PAGE: usize = CONTENT_SIZE - OVERFLOW_PAGE_HEADER;

const _: () = assert!(OVERFLOW_PAYLOAD_PER_PAGE == PAGE_SIZE - HEADER_SIZE - OVERFLOW_PAGE_HEADER);

#[derive(Debug)]
pub enum OverflowError {
    Pager(PagerError),
    NotOverflowPage { page_id: u32 },
    PayloadTooLarge { page_id: u32, len: u32 },
    LengthMismatch { expected: u64, actual: u64 },
    InvalidHead { page_id: u32 },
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

pub struct OverflowChain<'p, P: PageStore> {
    pager: &'p P,
}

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

        for size in [0usize, 1, 8_192, 40_000, 160_000] {
            let payload: Vec<u8> = (0..size).map(|i| ((i * 31 + 7) & 0xFF) as u8).collect();
            let (head, total_len) = chain.store(&payload).expect("store overflow chain");
            assert_eq!(total_len, size as u64);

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
