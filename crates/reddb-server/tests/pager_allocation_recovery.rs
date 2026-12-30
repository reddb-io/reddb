use reddb_server::storage::engine::{Page, PageType, Pager, PagerConfig, PAGE_SIZE};
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};

#[test]
fn reopen_never_allocates_over_a_page_written_beyond_the_persisted_counter() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let stale_count;
    {
        let pager = Pager::open_default(&path).expect("");
        stale_count = pager.page_count().expect("");
        pager.sync().expect("");
    }
    let mut retained = Page::new(PageType::Overflow, stale_count + 3);
    retained.content_mut()[..8].copy_from_slice(b"retained");
    retained.update_checksum();
    {
        let mut file = OpenOptions::new().write(true).open(&path).expect("");
        file.seek(SeekFrom::Start(
            u64::from(retained.page_id()) * PAGE_SIZE as u64,
        ))
        .expect("");
        file.write_all(retained.as_bytes()).expect("");
        file.sync_all().expect("");
    }
    let original = std::fs::read(&path).expect("");
    {
        let read_only = Pager::open(
            &path,
            PagerConfig {
                read_only: true,
                create: false,
                ..Default::default()
            },
        )
        .expect("");
        assert!(read_only.page_count().expect("") > retained.page_id());
    }
    assert_eq!(std::fs::read(&path).expect(""), original);
    {
        let reopened = Pager::open_default(&path).expect("");
        for _ in 0..5 {
            let allocated = reopened.allocate_page(PageType::NativeMeta).expect("");
            assert!(allocated.page_id() > retained.page_id());
        }
        reopened.sync().expect("");
        assert_eq!(
            reopened.read_page(retained.page_id()).expect("").as_bytes(),
            retained.as_bytes()
        );
    }
    let reopened = Pager::open_default(&path).expect("");
    assert!(reopened.page_count().expect("") > retained.page_id());
    assert_eq!(
        reopened.read_page(retained.page_id()).expect("").as_bytes(),
        retained.as_bytes()
    );
}

#[test]
fn reopen_quarantines_a_partial_tail_instead_of_allocating_over_it() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let stale_count;
    {
        let pager = Pager::open_default(&path).expect("");
        stale_count = pager.page_count().expect("");
        pager.sync().expect("");
    }
    let mut file = OpenOptions::new().append(true).open(&path).expect("");
    file.write_all(b"torn").expect("");
    file.sync_all().expect("");
    drop(file);
    let reopened = Pager::open_default(&path).expect("");
    let allocated = reopened.allocate_page(PageType::BTreeLeaf).expect("");
    assert!(allocated.page_id() > stale_count);
}
