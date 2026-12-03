//! The chunked body decoder: never panics, and gives the same bytes and the
//! same verdict when its input arrives whole or split at the fuzzer's cuts.
#![no_main]
use kernway_http::chunked::ChunkDecoder;
use libfuzzer_sys::fuzz_target;

fn decode(input: &[u8], cuts: &[usize]) -> (Vec<u8>, bool, bool) {
    let mut dec = ChunkDecoder::new();
    let (mut buf, mut out, mut last) = (Vec::new(), Vec::new(), 0);
    for &cut in cuts.iter().chain(std::iter::once(&input.len())) {
        buf.extend_from_slice(&input[last..cut]);
        last = cut;
        if dec.pull(&mut buf, &mut out).is_err() {
            return (out, false, true);
        }
        if dec.is_done() {
            return (out, true, false);
        }
    }
    (out, dec.is_done(), false)
}

fuzz_target!(|data: &[u8]| {
    // The first bytes choose the cuts; the rest is the body.
    let Some((&n, rest)) = data.split_first() else { return };
    let (cut_bytes, input) = rest.split_at((n as usize % 8).min(rest.len()));
    let mut cuts: Vec<usize> = cut_bytes.iter().map(|&b| b as usize % (input.len() + 1)).collect();
    cuts.sort_unstable();
    let (out_whole, done_whole, failed_whole) = decode(input, &[]);
    let (out, done, failed) = decode(input, &cuts);
    assert_eq!(failed, failed_whole);
    assert_eq!(done, done_whole);
    if !failed {
        assert_eq!(out, out_whole);
    }
});
