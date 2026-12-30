#[path = "support/tracked_alloc.rs"]
mod tracked_alloc;
use reddb_server::storage::engine::{PageType, Pager, PagerConfig};
use std::sync::atomic::Ordering;
use tracked_alloc::{TrackedAllocator, LIVE_BYTES, PEAK_BYTES};

#[global_allocator]
static ALLOCATOR: TrackedAllocator = TrackedAllocator;

#[test]
fn pager_flush_bounds_staging_memory_and_cold_reopens_all_pages() {
    let directory = tempfile::tempdir().expect("temporary pager");
    let path = directory.path().join("flush.rdb");
    let pager = Pager::open(
        &path,
        PagerConfig {
            cache_size: 16384,
            ..Default::default()
        },
    )
    .expect("pager");
    let mut ids = Vec::new();
    for value in 0_u64..8192 {
        let mut page = pager
            .allocate_page(PageType::Overflow)
            .expect("allocate page");
        let id = page.page_id();
        page.content_mut()[..8].copy_from_slice(&value.to_le_bytes());
        pager.write_page(id, page).expect("dirty page");
        ids.push(id);
    }
    assert!(pager.dirty_page_count() >= ids.len());
    let baseline = LIVE_BYTES.load(Ordering::Relaxed);
    PEAK_BYTES.store(baseline, Ordering::Relaxed);
    pager.sync().expect("durable dirty flush");
    let extra = PEAK_BYTES.load(Ordering::Relaxed).saturating_sub(baseline);
    eprintln!("pager_flush_extra_peak_bytes={extra}");
    assert!(
        extra < 8 * 1024 * 1024,
        "flush cloned {extra} transient bytes from a 128 MiB dirty cache"
    );
    assert_eq!(pager.dirty_page_count(), 0);
    drop(pager);
    let reopened = Pager::open_default(&path).expect("cold reopen");
    for (value, id) in ids.into_iter().enumerate() {
        assert_eq!(
            &reopened.read_page(id).expect("durable page").content()[..8],
            &(value as u64).to_le_bytes()
        );
    }
}
