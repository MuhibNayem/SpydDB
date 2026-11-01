#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let mut reader = data;
    let _ = sonic_server::protocol::read_frame(&mut reader, 1024 * 1024);
});
