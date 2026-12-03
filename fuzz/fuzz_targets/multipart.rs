//! The multipart splitter that parses uploads straight off the socket: it
//! must agree with the whole-body parser, whatever the body and the chunking.
#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&size, body)) = data.split_first() else { return };
    kernway_server::fuzz_splitter_against_parser(body, "B", 1 + size as usize % 64);
});
