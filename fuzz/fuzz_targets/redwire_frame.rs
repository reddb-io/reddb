#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = reddb_wire::redwire::codec::decode_frame(data);
});
