//! The request head parser: never panics, and answers the same however the
//! bytes were split (every prefix is Incomplete until one answer, then that
//! answer for good) — the property a connection and a proxy rely on.
#![no_main]
use kernway_http::{parse_bytes, parse_head, ParsedHead};
use libfuzzer_sys::fuzz_target;

fn outcome(buf: &[u8]) -> Option<String> {
    match parse_head(buf) {
        Ok(ParsedHead::Incomplete) => None,
        Err(e) => Some(format!("refused {} {e}", e.status())),
        Ok(ParsedHead::Complete { request, head_end, content_length, chunked }) => {
            assert!(head_end <= buf.len());
            assert!(!(chunked && content_length != 0));
            Some(format!("{} {} {head_end} {content_length} {chunked} {:?}", request.method, request.path, request.headers.iter().collect::<Vec<_>>()))
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let whole = outcome(data);
    let _ = parse_bytes(data);
    let mut first: Option<(usize, String)> = None;
    for n in 0..data.len() {
        let now = outcome(&data[..n]);
        match (&first, now) {
            (None, None) => {}
            (None, Some(answer)) => first = Some((n, answer)),
            (Some((at, answer)), now) => assert_eq!(Some(answer), now.as_ref(), "the answer at {at} bytes changed at {n}"),
        }
    }
    if let Some((_, answer)) = first {
        assert_eq!(Some(answer), whole);
    }
});
