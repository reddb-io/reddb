use super::*;
use reddb_mcu::transport::{Radio, Transport};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

struct FailFlush<F>(F, Arc<AtomicBool>);

impl<F: VfsFile> VfsFile for FailFlush<F> {
    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self(self.0.try_clone()?, self.1.clone()))
    }

    fn file_len(&self) -> io::Result<u64> {
        self.0.file_len()
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        self.0.write_all(data)
    }
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.0.read(out)
    }
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.0.seek(pos)
    }
    fn sync_all(&self) -> io::Result<()> {
        if self.1.swap(false, Ordering::Relaxed) {
            return Err(io::Error::other("simulated flush failure"));
        }
        self.0.sync_all()
    }
}

#[test]
fn failed_flush_requires_reopen_before_upload_or_reclaim() {
    let dir = tempfile::tempdir().unwrap();
    let file = StdVfs
        .open(&dir.path().join("samples"), OpenMode::create_keep())
        .unwrap();
    let fail = Arc::new(AtomicBool::new(false));
    let mut sensor = Sensor::open(
        FailFlush(file, fail.clone()),
        16384,
        stream(),
        Destination::Standalone,
        SigningKey::from_bytes(&[7; 32]).verifying_key().to_bytes(),
    )
    .unwrap();
    sensor.append(1, b"saved").unwrap();
    let active = prepare(&mut sensor, 0);
    fail.store(true, Ordering::Relaxed);
    assert!(matches!(
        sensor.append(2, b"uncertain"),
        Err(EdgeJournalError::Io(_))
    ));
    let ack = receipt(stream(), 1, CustodyTier::Cloud, 1, 7);
    assert!(sensor.finish_upload(0, active, Ok((200, &ack))).is_err());
    assert_eq!(sensor.stats().durable_receipt_seq, 0);
    assert!(sensor.prepare_upload(1, true).is_err());
    assert!(sensor.read_pending(0, 2).is_err());
    assert!(sensor.append(3, b"later").is_err());
    drop(sensor);
    let mut recovered = open(&dir, Destination::Standalone);
    assert_eq!(recovered.read_pending(0, 2).unwrap()[0].payload, b"saved");
    assert!(matches!(
        recovered.prepare_upload(2, true),
        Ok(Preparation::Ready(_))
    ));
}

#[cfg(feature = "host-flash-model")]
#[test]
fn recovered_tail_must_survive_power_loss_before_replay() {
    use reddb_mcu::flash_emulator::{FlashEmulatorFile, FlashGeometry};

    let fail = Arc::new(AtomicBool::new(false));
    let open_flash = |file: &FlashEmulatorFile| {
        Sensor::open(
            FailFlush(file.try_clone().unwrap(), fail.clone()),
            16384,
            stream(),
            Destination::Standalone,
            SigningKey::from_bytes(&[7; 32]).verifying_key().to_bytes(),
        )
    };
    for retry_open in [false, true] {
        let file = FlashEmulatorFile::new(FlashGeometry::with_capacity(16384));
        let mut sensor = open_flash(&file).unwrap();
        sensor.append(1, b"saved").unwrap();
        fail.store(true, Ordering::Relaxed);
        assert!(matches!(
            sensor.append(2, b"uncertain"),
            Err(EdgeJournalError::Io(_))
        ));
        drop(sensor);

        fail.store(true, Ordering::Relaxed);
        assert!(matches!(open_flash(&file), Err(EdgeJournalError::Io(_))));
        let replay = retry_open.then(|| {
            let mut reopened = open_flash(&file).unwrap();
            let batch = decode_sync_batch_json(prepare(&mut reopened, 0).body()).unwrap();
            assert_eq!(batch.records.len(), 2);
            assert_eq!(batch.records[1].payload, b"uncertain");
            batch.records
        });
        let mut rebooted = open_flash(&file.power_cycle().unwrap()).unwrap();
        let batch = decode_sync_batch_json(prepare(&mut rebooted, 0).body()).unwrap();
        if let Some(records) = replay {
            assert_eq!(batch.records, records);
        } else {
            assert_eq!(batch.records.len(), 1);
            assert_eq!(batch.records[0].payload, b"saved");
        }
    }
}

#[test]
fn capture_continues_during_an_unanswered_exchange() {
    let dir = tempfile::tempdir().unwrap();
    let sensor = Mutex::new(open(&dir, Destination::Standalone));
    sensor.lock().unwrap().append(1, b"one").unwrap();
    let radio = Radio::new(
        |_, _| Ok(()),
        |_, _| {
            let mut writer = sensor.try_lock().expect("network held the journal");
            writer.append(2, b"two").unwrap();
            Err(io::ErrorKind::TimedOut.into())
        },
    );
    let mut link = Transport::new(radio, [3; 32], 512, Duration::from_secs(1)).unwrap();
    let mut reply = [0; MAX_REPLY_BYTES];
    assert!(matches!(
        link.sync_shared(&sensor, 0, true, &mut reply).unwrap(),
        Progress::Retry {
            reason: RetryReason::Transport,
            ..
        }
    ));
    drop(sensor);
    let reopened = open(&dir, Destination::Standalone);
    assert_eq!(reopened.stats().durable_receipt_seq, 0);
    let pending = reopened.read_pending(0, 2).unwrap();
    assert_eq!(pending[0].payload, b"one");
    assert_eq!(pending[1].payload, b"two");
}
