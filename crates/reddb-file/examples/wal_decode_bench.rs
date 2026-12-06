use reddb_file::wal_record::{
    decode_main_wal_record_frame, encode_main_wal_record_frame, MainWalRecordFrame,
};
use reddb_file::WAL_FILE_VERSION;
use std::hint::black_box;
use std::io::Cursor;
use std::time::{Duration, Instant};

fn measure(
    name: &str,
    frame: MainWalRecordFrame,
    records: usize,
    target: Duration,
) -> std::io::Result<()> {
    let encoded = encode_main_wal_record_frame(&frame, 3)?;
    assert_eq!(
        decode_main_wal_record_frame(&mut Cursor::new(&encoded), WAL_FILE_VERSION, 0)?,
        Some((3, frame))
    );
    let bytes = encoded.repeat(records);
    let decode = || -> std::io::Result<()> {
        let mut reader = Cursor::new(bytes.as_slice());
        for _ in 0..records {
            let decoded = decode_main_wal_record_frame(&mut reader, WAL_FILE_VERSION, 0)?;
            assert!(black_box(decoded).is_some());
        }
        assert_eq!(reader.position(), bytes.len() as u64);
        Ok(())
    };
    decode()?;
    let start = Instant::now();
    let mut passes = 0;
    let elapsed = loop {
        decode()?;
        passes += 1;
        let elapsed = start.elapsed();
        if elapsed >= target {
            break elapsed;
        }
    };
    println!(
        "{name},{records},{},{passes},{}",
        bytes.len(),
        elapsed.as_nanos()
    );
    Ok(())
}

fn main() -> std::io::Result<()> {
    let target = Duration::from_millis(350);
    let payload = |len: usize| (0..len).map(|i| (i.wrapping_mul(31) % 251) as u8).collect();
    measure(
        "commit",
        MainWalRecordFrame::Commit { tx_id: 7 },
        8192,
        target,
    )?;
    measure(
        "batch",
        MainWalRecordFrame::TxCommitBatch {
            tx_id: 7,
            actions: (0..64).map(|_| payload(256)).collect(),
        },
        1024,
        target,
    )?;
    measure(
        "page",
        MainWalRecordFrame::FullPageImage {
            tx_id: 7,
            page_id: 42,
            ckpt_epoch: 3,
            data: payload(8192),
        },
        2048,
        target,
    )?;
    measure(
        "vector",
        MainWalRecordFrame::VectorInsert {
            collection: String::from("embeddings"),
            entity_id: 7,
            vector: (0..1536).map(|i| i as f32 / 1536.0).collect(),
        },
        2048,
        target,
    )
}
