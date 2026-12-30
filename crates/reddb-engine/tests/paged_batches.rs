#![allow(dead_code)]

#[path = "support/codec_corpus.rs"]
mod codec_corpus;
#[path = "support/pager.rs"]
mod support;

use reddb_engine::storage::{
    page::{Page, PageType},
    pager::{NoWal, Pager, PagerConfig},
    pager_io::FIRST_ALLOCATABLE_PAGE,
};
use support::MemoryFile;

fn open(bytes: Option<Vec<u8>>) -> Pager<MemoryFile, NoWal> {
    let create = bytes.is_none();
    Pager::open_owned(
        bytes.map(MemoryFile::from_bytes).unwrap_or_default(),
        "batch.rdb".into(),
        PagerConfig {
            cache_size: 2,
            ..PagerConfig::default()
        },
        NoWal,
        create,
    )
    .expect("")
}

fn page(id: u32, value: u8) -> Page {
    let mut page = Page::new(PageType::BTreeLeaf, id);
    page.as_bytes_mut()[128] = value;
    page
}

fn prepare(pager: &Pager<MemoryFile, NoWal>) -> Result<(), Box<dyn std::error::Error>> {
    for id in FIRST_ALLOCATABLE_PAGE..FIRST_ALLOCATABLE_PAGE + 4 {
        pager.write_page(id, page(id, 2))?;
    }
    for id in FIRST_ALLOCATABLE_PAGE..FIRST_ALLOCATABLE_PAGE + 4 {
        assert_eq!(pager.read_page(id)?.as_bytes()[128], 2);
        assert_eq!(
            pager
                .with_file(|file| reddb_engine::storage::pager_io::read_page(file, id, true))??
                .as_bytes()[128],
            1
        );
    }
    Ok(())
}

#[test]
fn prepared_pages_are_atomic_at_every_write_and_barrier() {
    let pager = open(None);
    for id in FIRST_ALLOCATABLE_PAGE..FIRST_ALLOCATABLE_PAGE + 4 {
        assert_eq!(
            pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("")
                .page_id(),
            id
        );
        pager.write_page(id, page(id, 1)).expect("");
    }
    pager.sync().expect("");
    let baseline = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);

    let pager = open(Some(baseline.clone()));
    pager.begin_write_batch().expect("");
    pager
        .with_file(|file| file.operations.borrow_mut().clear())
        .expect("");
    prepare(&pager).expect("");
    pager.commit_write_batch().expect("");
    let operations = pager
        .with_file(|file| file.operations.borrow().len())
        .expect("");
    assert!(operations > 10);
    drop(pager);

    for fail_at in 1..=operations {
        let pager = open(Some(baseline.clone()));
        pager.begin_write_batch().expect("");
        pager
            .with_file(|file| {
                file.operations.borrow_mut().clear();
                file.fail_at = Some(fail_at);
                file.fail_prefix = Some(1);
            })
            .expect("");
        let result = prepare(&pager).and_then(|()| pager.commit_write_batch().map_err(Into::into));
        assert!(result.is_err());
        pager.fence_write_batch();
        let durable = pager
            .with_file(|file| file.durable.borrow().clone())
            .expect("");
        drop(pager);
        let recovered = open(Some(durable));
        let values: Vec<_> = (FIRST_ALLOCATABLE_PAGE..FIRST_ALLOCATABLE_PAGE + 4)
            .map(|id| recovered.read_page(id).expect("").as_bytes()[128])
            .collect();
        assert!(values == [1, 1, 1, 1] || values == [2, 2, 2, 2]);
    }
}

#[test]
fn oversized_preparation_never_publishes_a_prefix() {
    let pager = open(None);
    let end = FIRST_ALLOCATABLE_PAGE + 65;
    for id in FIRST_ALLOCATABLE_PAGE..end {
        pager.allocate_page(PageType::BTreeLeaf).expect("");
        pager.write_page(id, page(id, 1)).expect("");
    }
    pager.sync().expect("");
    pager.begin_write_batch().expect("");
    let result = (|| -> Result<(), reddb_engine::storage::pager::PagerError> {
        for id in FIRST_ALLOCATABLE_PAGE..end {
            pager.write_page(id, page(id, 2))?;
        }
        pager.commit_write_batch()
    })();
    assert!(result.is_err());
    pager.fence_write_batch();
    let durable = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);
    let recovered = open(Some(durable));
    for id in FIRST_ALLOCATABLE_PAGE..end {
        assert_eq!(recovered.read_page(id).expect("").as_bytes()[128], 1);
    }
}

#[test]
fn full_storage_is_rejected_before_the_prepared_frame_is_sealed() {
    let pager = open(None);
    let original = pager.allocate_page(PageType::BTreeLeaf).expect("");
    pager
        .write_page(original.page_id(), page(original.page_id(), 1))
        .expect("");
    pager.sync().expect("");
    let baseline = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);

    let mut file = MemoryFile::from_bytes(baseline.clone());
    file.max_len = Some(u64::try_from(baseline.len()).expect(""));
    let pager = Pager::open_owned(
        file,
        "full.rdb".into(),
        PagerConfig {
            cache_size: 1,
            ..PagerConfig::default()
        },
        NoWal,
        false,
    )
    .expect("");
    pager.begin_write_batch().expect("");
    let added = pager.allocate_page(PageType::BTreeLeaf).expect("");
    pager
        .write_page(added.page_id(), page(added.page_id(), 2))
        .expect("");
    assert!(pager.commit_write_batch().is_err());
    let durable = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);

    assert_eq!(durable, baseline);
    let recovered = open(Some(durable));
    assert_eq!(
        recovered
            .read_page(original.page_id())
            .expect("")
            .as_bytes()[128],
        1
    );
    assert!(recovered.read_page(added.page_id()).is_err());
}

#[test]
fn guarded_files_reject_prepared_batches_without_modifying_the_source() {
    let pager = open(None);
    pager
        .fence_required_capabilities(reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION)
        .expect("");
    let baseline = pager
        .with_file(|file| file.bytes.borrow().clone())
        .expect("");
    pager
        .begin_write_batch()
        .expect_err("prepared batches do not publish independent DWB authority");
    assert!(pager
        .with_file(|file| file.bytes.borrow().as_slice() == baseline)
        .expect(""));
    let home = pager.allocate_page(PageType::BTreeLeaf).expect("");
    pager
        .write_page(home.page_id(), page(home.page_id(), 3))
        .expect("");
    pager.sync().expect("");
    let cold = open(Some(pager.into_inner().durable.into_inner()));
    assert_eq!(cold.read_page(home.page_id()).expect("").as_bytes()[128], 3);
}

#[test]
fn capability_fence_rejects_an_active_prepared_batch_without_abandoning_it() {
    let pager = open(None);
    let home = pager.allocate_page(PageType::BTreeLeaf).expect("");
    pager
        .write_page(home.page_id(), page(home.page_id(), 1))
        .expect("");
    pager.sync().expect("");
    pager.begin_write_batch().expect("");
    pager
        .write_page(home.page_id(), page(home.page_id(), 2))
        .expect("");
    let staged = pager
        .with_file(|file| file.bytes.borrow().clone())
        .expect("");
    pager
        .fence_required_capabilities(reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION)
        .expect_err("capability fence must not authorize an unpublished prepared frame");
    assert!(pager
        .with_file(|file| file.bytes.borrow().as_slice() == staged)
        .expect(""));
    pager.commit_write_batch().expect("");
    let cold = open(Some(pager.into_inner().durable.into_inner()));
    assert_eq!(cold.read_page(home.page_id()).expect("").as_bytes()[128], 2);
}
