#![no_main]

use libfuzzer_sys::fuzz_target;
use reddb_wire::redwire::bulk_binary::BulkBinaryFlavor;
use reddb_wire::redwire::{bulk_binary, bulk_json, bulk_stream};

fuzz_target!(|data: &[u8]| {
    for flavor in [BulkBinaryFlavor::Binary, BulkBinaryFlavor::Prevalidated] {
        let _ = bulk_binary::decode_bulk_binary_payload(data, flavor);
    }
    let _ = bulk_json::decode_bulk_json_payload(data);
    for column_count in [0usize, 1, 4, 64] {
        let _ = bulk_stream::decode_bulk_stream_rows_payload(data, column_count);
    }
    let _ = bulk_stream::decode_bulk_stream_start_payload(data);
});
