use crate::runtime_ext::RuntimeTestExt;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::storage::wal::reader::WalReader;
use reddb::storage::wal::record::WalRecord;
use reddb::storage::wal::writer::WalWriter;
use reddb::{
    fold_dwb_into_wal_enabled, set_fold_dwb_into_wal_enabled, RedDBOptions, RedDBRuntime,
    StorageDeployPreset,
};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

static POLICY_GUARD: Mutex<()> = Mutex::new(());

fn dwb_path(data: &Path) -> PathBuf {
    let mut p = data.to_path_buf().into_os_string();
    p.push("-dwb");
    PathBuf::from(p)
}

fn open_persistent(path: &Path) -> RedDBRuntime {
    let mut last_error = String::new();
    for _ in 0..20 {
        let options = RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("");
        match RedDBRuntime::with_options(options) {
            Ok(rt) => return rt,
            Err(err) if err.to_string().contains("Database is locked") => {
                last_error = err.to_string();
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(err) => panic!("{err}"),
        }
    }
    panic!("{last_error}");
}

#[test]
fn fold_dwb_off_default_uses_in_file_zone_without_sidecar() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    set_fold_dwb_into_wal_enabled(false);
    std::env::remove_var("REDDB_FOLD_DWB_INTO_WAL");
    assert!(!fold_dwb_into_wal_enabled());

    let db = support::temp_db_file("fold_dwb_off");
    let path = db.path();

    {
        let rt = open_persistent(path);
        rt.exec("CREATE TABLE dwb_off_a (name TEXT)");
        rt.exec("INSERT INTO dwb_off_a (name) VALUES ('a')");
        rt.checkpoint().expect("");
    }

    let dwb = dwb_path(path);
    assert!(!dwb.exists());
}

#[test]
fn fold_dwb_on_keeps_fresh_store_sidecar_free() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());

    let db = support::temp_db_file("fold_dwb_on");
    let path = db.path();

    set_fold_dwb_into_wal_enabled(true);
    {
        let rt = open_persistent(path);
        rt.exec("CREATE TABLE dwb_on_a (name TEXT)");
        rt.exec("INSERT INTO dwb_on_a (name) VALUES ('alpha')");
        rt.checkpoint().expect("");
    }

    assert!(!dwb_path(path).exists());
    {
        let rt = open_persistent(path);
        let _ = rt.exec("SELECT name FROM dwb_on_a");
    }

    set_fold_dwb_into_wal_enabled(false);
}

#[test]
fn full_page_image_record_roundtrips_through_wal_file() {
    let dir = support::temp_data_dir("fpi-roundtrip");
    let wal = dir.join("roundtrip.wal");

    let payload: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();

    {
        let mut w = WalWriter::open(&wal).expect("");
        w.append(&WalRecord::FullPageImage {
            tx_id: 1,
            page_id: 17,
            ckpt_epoch: 5,
            data: payload.clone(),
        })
        .expect("");
        let mut newer = payload.clone();
        newer[0] = 0xAA;
        w.append(&WalRecord::FullPageImage {
            tx_id: 2,
            page_id: 17,
            ckpt_epoch: 6,
            data: newer.clone(),
        })
        .expect("");
        w.append(&WalRecord::FullPageImage {
            tx_id: 3,
            page_id: 99,
            ckpt_epoch: 6,
            data: vec![0xCD; 4096],
        })
        .expect("");
        w.sync().expect("");
    }

    let images = WalReader::collect_full_page_images(&wal).expect("");
    assert_eq!(images.len(), 2);
    let (_lsn, image) = images.get(&17).expect("");
    assert_eq!(image[0], 0xAA);
    assert_eq!(image.len(), 4096);
    let (_lsn99, image99) = images.get(&99).expect("");
    assert_eq!(image99, &vec![0xCD; 4096]);
}
