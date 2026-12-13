use reddb_file::append_only_segment::streaming::StreamingAppendOnlySegment;
use reddb_file::{
    append_only_segment_chunk_checksums, encode_append_only_segment, AppendOnlySegmentCodec,
    AppendOnlySegmentRow, OpenMode, StdVfs, Vfs,
};

fn row(key: &[u8], payload: &[u8]) -> AppendOnlySegmentRow {
    AppendOnlySegmentRow {
        primary_key: key.to_vec(),
        payload: payload.to_vec(),
    }
}

fn open_reader(
    bytes: &[u8],
    checksums: Vec<reddb_file::AppendOnlySegmentChunkChecksum>,
    row_limit: usize,
) -> (
    tempfile::TempDir,
    StreamingAppendOnlySegment<<StdVfs as Vfs>::File>,
) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("segment.raos");
    std::fs::write(&path, bytes).expect("write segment");
    let file = StdVfs.open(&path, OpenMode::read_only()).expect("open");
    let reader = StreamingAppendOnlySegment::new(file, checksums, row_limit).expect("reader");
    (dir, reader)
}

fn frame_segment(magic: &[u8], header: &[u8], body: &[u8]) -> Vec<u8> {
    let mut bytes = magic.to_vec();
    bytes.extend_from_slice(
        &u32::try_from(header.len())
            .expect("header length")
            .to_le_bytes(),
    );
    bytes.extend_from_slice(&(body.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&crc32fast::hash(header).to_le_bytes());
    bytes.extend_from_slice(&crc32fast::hash(body).to_le_bytes());
    bytes.extend_from_slice(header);
    bytes.extend_from_slice(body);
    bytes
}

fn read_in_steps(
    codec: AppendOnlySegmentCodec,
    rows: &[AppendOnlySegmentRow],
    file_budget: usize,
    plain_budget: usize,
    row_budget: usize,
) {
    let bytes = encode_append_only_segment(codec, rows).expect("encode");
    let (_dir, mut reader) = open_reader(
        &bytes,
        append_only_segment_chunk_checksums(&bytes),
        1024 * 1024,
    );
    let mut actual = Vec::new();
    for _ in 0..1_000_000 {
        let p = reader
            .step(file_budget, plain_budget, row_budget, |r| {
                actual.push(r);
                Ok(())
            })
            .expect("step");
        assert!(
            p.file_bytes <= file_budget && p.plain_bytes <= plain_budget && p.rows <= row_budget
        );
        if p.complete {
            assert_eq!(actual, rows);
            return;
        }
        assert!(
            p.file_bytes > 0 || p.plain_bytes > 0 || p.rows > 0,
            "stream stalled"
        );
    }
    panic!("stream did not complete");
}

#[test]
fn incremental_segment_reader_handles_single_byte_ticks() {
    let rows = vec![row(&[1], b"first"), row(&[2], b"second")];
    for codec in [AppendOnlySegmentCodec::None, AppendOnlySegmentCodec::Zstd] {
        read_in_steps(codec, &rows, 1, 1, 1);
    }
}

#[test]
fn incremental_segment_reader_reaches_rows_in_large_compressed_files() {
    let mut random = 0x1234_5678_9abc_def0_u64;
    let rows: Vec<_> = (0_u64..12_000)
        .map(|id| {
            let payload = (0..128)
                .map(|_| {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    random as u8
                })
                .collect();
            AppendOnlySegmentRow {
                primary_key: id.to_be_bytes().to_vec(),
                payload,
            }
        })
        .collect();
    let bytes = encode_append_only_segment(AppendOnlySegmentCodec::Zstd, &rows).expect("encode");
    assert!(
        bytes.len() > 1024 * 1024,
        "fixture exceeds the previous compressed-file limit"
    );
    read_in_steps(AppendOnlySegmentCodec::Zstd, &rows, 8192, 8192, 9);
}

#[test]
fn incremental_segment_reader_never_completes_on_corruption() {
    let mut bytes = encode_append_only_segment(AppendOnlySegmentCodec::Zstd, &[row(b"1", b"old")])
        .expect("encode");
    let checksums = append_only_segment_chunk_checksums(&bytes);
    *bytes.last_mut().expect("non-empty") ^= 1;
    let (_dir, mut reader) = open_reader(&bytes, checksums, 1024);
    let result = loop {
        match reader.step(17, 31, 1, |_| Ok(())) {
            Ok(p) if !p.complete => continue,
            other => break other,
        }
    };
    assert!(
        result.is_err(),
        "corruption must not produce a verified stream"
    );
}

fn replace_uncompressed_body(original: &[u8], body: &[u8]) -> Vec<u8> {
    let header_len = u32::from_le_bytes(original[8..12].try_into().expect("header len")) as usize;
    let mut header: serde_json::Value =
        serde_json::from_slice(&original[28..28 + header_len]).expect("header");
    header["uncompressed_len"] = serde_json::Value::from(body.len() as u64);
    header["chunk_checksums"] =
        serde_json::to_value(append_only_segment_chunk_checksums(body)).expect("checksums");
    frame_segment(
        &original[..8],
        &serde_json::to_vec(&header).expect("encode header"),
        body,
    )
}

fn assert_stream_rejects(bytes: &[u8], row_limit: usize) {
    let (_dir, mut reader) =
        open_reader(bytes, append_only_segment_chunk_checksums(bytes), row_limit);
    for _ in 0..100_000 {
        match reader.step(7, 11, 1, |_| Ok(())) {
            Err(_) => return,
            Ok(p) => {
                assert!(!p.complete, "malformed input must never become verified");
                assert!(p.file_bytes > 0 || p.plain_bytes > 0 || p.rows > 0);
            }
        }
    }
    panic!("invalid stream did not terminate");
}

#[test]
fn incremental_segment_reader_rejects_malformed_json_and_oversized_rows() {
    let original =
        encode_append_only_segment(AppendOnlySegmentCodec::None, &[row(b"1", &[42; 100])])
            .expect("encode");
    for body in [
        b"[\x0b{\"primary_key_hex\":\"31\",\"payload_hex\":\"00\"}]".as_slice(),
        b"[{\"primary_key_hex\":\"31\",\"payload_hex\":\"00\"},]".as_slice(),
        b"[{\"primary_key_hex\":\"31\",\"payload_hex\":\"0\"}]".as_slice(),
    ] {
        assert_stream_rejects(&replace_uncompressed_body(&original, body), 1024);
    }
    assert_stream_rejects(&original, 32);
}

#[test]
fn incremental_segment_reader_checks_frame_crc_even_when_outer_checksums_match() {
    let mut bytes =
        encode_append_only_segment(AppendOnlySegmentCodec::None, &[row(b"1", b"payload")])
            .expect("encode");
    *bytes.last_mut().expect("non-empty") ^= 1;
    assert_stream_rejects(&bytes, 1024);
}

#[test]
fn header_row_and_zstd_window_above_old_limits_resume_with_bounded_reads() {
    use std::io::{Read, Write};
    let payload = vec![0xab; 9 * 1024 * 1024];
    let plain = serde_json::to_vec(&serde_json::json!([{
        "primary_key_hex": "01", "payload_hex": hex::encode(&payload)
    }]))
    .expect("row JSON");
    assert!(plain.len() > 16 * 1024 * 1024);
    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).expect("encoder");
    encoder.window_log(24).expect("16 MiB window");
    encoder.include_contentsize(false).expect("stream frame");
    encoder.write_all(&plain).expect("encode");
    let body = encoder.finish().expect("finish frame");
    let mut old_decoder = zstd::stream::read::Decoder::new(body.as_slice()).expect("decoder");
    old_decoder.window_log_max(23).expect("old window limit");
    assert!(old_decoder.read_to_end(&mut Vec::new()).is_err());
    let header = serde_json::to_vec(&serde_json::json!({
        "version": 1, "codec": "zstd", "chunk_size": 512 * 1024,
        "row_count": 1, "uncompressed_len": plain.len(),
        "primary_bloom": { "num_hashes": 1, "bit_size": 9 * 1024 * 1024 * 8, "inserted": 1,
            "bits_hex": "00".repeat(9 * 1024 * 1024) },
        "chunk_checksums": append_only_segment_chunk_checksums(&body)
    }))
    .expect("large header");
    assert!(header.len() > 16 * 1024 * 1024);
    let bytes = frame_segment(b"RDBAOS01", &header, &body);
    let dir = tempfile::tempdir().expect("temp");
    let path = dir.path().join("large.raos");
    std::fs::write(&path, &bytes).expect("segment");
    // Drop in the middle of the header, then reopen as a cold boot would.
    for interrupted in [true, false] {
        let file = StdVfs.open(&path, OpenMode::read_only()).expect("open");
        let mut reader = StreamingAppendOnlySegment::new(
            file,
            append_only_segment_chunk_checksums(&bytes),
            2 * reddb_file::BTREE_VALUE_MAX_SIZE + 1024,
        )
        .expect("reader");
        let (mut rows, mut completed) = (0, false);
        for _ in 0..100 {
            let p = reader
                .step(1024 * 1024, 1024 * 1024, 1, |r| {
                    assert_eq!(r.primary_key, [1]);
                    assert_eq!(r.payload, payload);
                    rows += 1;
                    Ok(())
                })
                .expect("bounded validation");
            assert!(p.file_bytes <= 1024 * 1024 && p.plain_bytes <= 1024 * 1024);
            if interrupted {
                assert!(!p.complete);
                break;
            }
            if p.complete {
                completed = true;
                break;
            }
        }
        if !interrupted {
            assert!(completed && rows == 1);
        }
    }
}
