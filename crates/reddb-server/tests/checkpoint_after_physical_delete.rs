use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use reddb_server::storage::{EntityId, UnifiedEntity, UnifiedStore, UnifiedStoreConfig};
use reddb_types::Value;

struct TrackedAllocator;

#[global_allocator]
static ALLOCATOR: TrackedAllocator = TrackedAllocator;
static TRACK: AtomicBool = AtomicBool::new(false);
static ALLOCATED: AtomicUsize = AtomicUsize::new(0);

fn account(bytes: usize) {
    if TRACK.load(Ordering::Relaxed) {
        ALLOCATED.fetch_add(bytes, Ordering::Relaxed);
    }
}

unsafe impl GlobalAlloc for TrackedAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            account(layout.size());
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            account(layout.size());
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let replacement = unsafe { System.realloc(pointer, layout, size) };
        if !replacement.is_null() {
            account(size);
        }
        replacement
    }
}

#[test]
fn physical_delete_checkpoint_does_not_reencode_wide_survivors() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let store = UnifiedStore::open_with_config(
        &path,
        UnifiedStoreConfig::default().with_page_cache_slots(8),
    )
    .expect("");
    store.create_collection("rows").expect("");
    for id in 1..=128 {
        store
            .insert(
                "rows",
                UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::text("x".repeat(64 * 1024))],
                ),
            )
            .expect("");
    }
    store.persist().expect("");
    assert_eq!(
        store
            .delete_batch(
                "rows",
                &[EntityId::new(1), EntityId::new(64), EntityId::new(128)]
            )
            .expect(""),
        [EntityId::new(1), EntityId::new(64), EntityId::new(128)]
    );

    ALLOCATED.store(0, Ordering::Relaxed);
    TRACK.store(true, Ordering::Relaxed);
    let checkpoint = store.persist();
    TRACK.store(false, Ordering::Relaxed);
    checkpoint.expect("");
    let allocated = ALLOCATED.load(Ordering::Relaxed);
    eprintln!("checkpoint_after_delete_allocated_bytes={allocated}");
    assert!(allocated < 4 * 1024 * 1024);
    store
        .get_collection("rows")
        .expect("")
        .update(UnifiedEntity::table_row(
            EntityId::new(2),
            "rows",
            2,
            vec![Value::text("changed")],
        ))
        .expect("");
    assert_eq!(
        store.delete_batch("rows", &[EntityId::new(3)]).expect(""),
        [EntityId::new(3)]
    );
    store.persist().expect("");
    drop(store);
    let reopened = UnifiedStore::open(&path).expect("");
    assert_eq!(reopened.get_collection("rows").expect("").count(), 124);
    for id in [1, 3, 64, 128] {
        assert!(reopened.get("rows", EntityId::new(id)).is_none());
    }
    assert_eq!(
        reopened
            .get("rows", EntityId::new(2))
            .expect("")
            .data
            .as_row()
            .expect("")
            .columns,
        [Value::text("changed")]
    );
    let survivor = reopened.get("rows", EntityId::new(4)).expect("");
    assert_eq!(
        survivor.data.as_row().expect("").columns,
        [Value::text("x".repeat(64 * 1024))]
    );
}
