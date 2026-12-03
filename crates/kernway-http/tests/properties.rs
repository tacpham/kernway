//! Property tests for the bytes-from-the-network decoders: the request head
//! parser and the chunked body decoder.
//!
//! Inputs are generated (well-formed requests built from the grammar), then
//! mutated (bytes flipped, inserted, deleted, lines duplicated) — so most are
//! *almost* valid, which is where parsers break and where request smuggling
//! lives. A seeded PRNG keeps every failure reproducible: the panic message
//! names the seed. `KW_FUZZ_ITERS` raises the count (CI's fuzz job does).
//!
//! The properties are the ones a connection relies on:
//!
//! - nothing panics, whatever the bytes;
//! - **prefix stability**: the bytes of a request arrive in any split, so the
//!   parse of a prefix must be `Incomplete` until the head is in, and from
//!   then on every longer input gives the *same* answer — the same request,
//!   or the same refusal. A parser that answers differently depending on how
//!   the bytes were split is a parser a proxy can disagree with;
//! - **framing is unambiguous**: a parsed head is chunked xor has one
//!   Content-Length, and the headers it hands on agree with that;
//! - the chunked decoder gives the same bytes and the same verdict in any
//!   split, and round-trips any body in any chunking.

use kernway_http::chunked::ChunkDecoder;
use kernway_http::{parse_bytes, parse_head, Parsed, ParsedHead};

/// xorshift64*: small, fast, seedable; no dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

fn iterations(default: usize) -> usize {
    std::env::var("KW_FUZZ_ITERS").ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

const METHODS: &[&str] = &["GET", "POST", "PUT", "HEAD", "DELETE", "OPTIONS", "PATCH", "X-CUSTOM", "get", ""];
const TARGETS: &[&str] = &["/", "/a/b?c=d&e", "/%2e%2e/x", "*", "http://h/p", "/sp ace", "/\u{00e9}", ""];
const VERSIONS: &[&str] = &["HTTP/1.1", "HTTP/1.0", "HTTP/2.0", "HTTP/1.1 ", "http/1.1", "HTTP/1", ""];
const NAMES: &[&str] = &[
    "Host", "Content-Length", "Transfer-Encoding", "content-length", "TRANSFER-ENCODING", "Connection", "Expect",
    "X-A", "Bad Name", "Bad:Name", "", "Content-Length ", " Host",
];
const VALUES: &[&str] = &[
    "x", "0", "5", "05", "5, 5", "5,6", "-1", "+5", "99999999999999999999999", "chunked", "Chunked", "gzip, chunked",
    "chunked, gzip", "identity", "", " chunked", "a\tb", "a\x01b", "close", "100-continue",
];
const SPICE: &[u8] = b"\r\n:\t \x00\x7f\xff;,\"";

/// A request head from the grammar, often with a body after it.
fn generate(rng: &mut Rng) -> Vec<u8> {
    let mut out = Vec::new();
    if rng.chance(5) {
        out.extend_from_slice(b"\r\n");
    }
    let line = format!("{} {} {}", rng.pick(METHODS), rng.pick(TARGETS), rng.pick(VERSIONS));
    out.extend_from_slice(line.as_bytes());
    let eol: &[u8] = if rng.chance(85) { b"\r\n" } else { b"\n" };
    out.extend_from_slice(eol);
    for _ in 0..rng.below(6) {
        out.extend_from_slice(format!("{}: {}", rng.pick(NAMES), rng.pick(VALUES)).as_bytes());
        out.extend_from_slice(eol);
    }
    out.extend_from_slice(eol);
    if rng.chance(50) {
        out.extend_from_slice(b"5\r\nhello\r\n0\r\n\r\nGET /next HTTP/1.1\r\n\r\n");
    }
    out
}

fn mutate(rng: &mut Rng, input: &mut Vec<u8>) {
    for _ in 0..rng.below(4) {
        let at = rng.below(input.len() + 1);
        match rng.below(5) {
            0 if !input.is_empty() => {
                let at = at.min(input.len() - 1);
                input[at] = *rng.pick(SPICE);
            }
            1 => input.insert(at, *rng.pick(SPICE)),
            2 if at < input.len() => {
                input.remove(at);
            }
            3 if !input.is_empty() => {
                let at = at.min(input.len() - 1);
                input[at] = rng.next() as u8;
            }
            _ => {
                // Duplicate a line: repeated headers are a smuggling classic.
                let text = input.clone();
                if let Some(start) = text.iter().skip(at).position(|&b| b == b'\n').map(|p| at + p + 1) {
                    if let Some(len) = text[start..].iter().position(|&b| b == b'\n') {
                        let line = text[start..=start + len].to_vec();
                        input.splice(start..start, line);
                    }
                }
            }
        }
    }
}

/// A parse outcome, reduced to what must not depend on how bytes were split.
#[derive(Debug, PartialEq)]
enum Outcome {
    Incomplete,
    Refused(u16, String),
    Head { method: String, path: String, head_end: usize, content_length: usize, chunked: bool, headers: Vec<(String, String)> },
}

fn outcome(buf: &[u8]) -> Outcome {
    match parse_head(buf) {
        Ok(ParsedHead::Incomplete) => Outcome::Incomplete,
        Err(e) => Outcome::Refused(e.status(), e.to_string()),
        Ok(ParsedHead::Complete { request, head_end, content_length, chunked }) => Outcome::Head {
            method: request.method.clone(),
            path: request.path.clone(),
            head_end,
            content_length,
            chunked,
            headers: request.headers.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect(),
        },
    }
}

#[test]
fn the_head_parser_answers_the_same_however_the_bytes_are_split() {
    let mut rng = Rng(0x5EED_0001);
    let mut complete = 0;
    for case in 0..iterations(3000) {
        let seed = rng.next();
        let mut local = Rng(seed | 1);
        let mut input = generate(&mut local);
        if local.chance(70) {
            mutate(&mut local, &mut input);
        }
        let whole = outcome(&input);
        // Walk every prefix: Incomplete, Incomplete, ..., then one answer for good.
        let mut settled: Option<(usize, Outcome)> = None;
        for n in 0..=input.len() {
            let now = outcome(&input[..n]);
            match (&settled, &now) {
                (None, Outcome::Incomplete) => {}
                (None, _) => settled = Some((n, now)),
                (Some((at, first)), _) => assert_eq!(
                    first, &now,
                    "case {case} seed {seed:#x}: the answer at {at} bytes changed at {n} bytes\ninput: {:?}",
                    String::from_utf8_lossy(&input)
                ),
            }
        }
        match settled {
            None => assert_eq!(whole, Outcome::Incomplete),
            Some((_, first)) => assert_eq!(first, whole),
        }
        if let Outcome::Head { head_end, content_length, chunked, headers, .. } = &whole {
            complete += 1;
            assert!(*head_end <= input.len());
            let te: Vec<_> = headers.iter().filter(|(n, _)| n.eq_ignore_ascii_case("transfer-encoding")).collect();
            let cl: Vec<_> = headers.iter().filter(|(n, _)| n.eq_ignore_ascii_case("content-length")).collect();
            if *chunked {
                assert_eq!(*content_length, 0, "seed {seed:#x}");
                assert!(cl.is_empty() && !te.is_empty(), "chunked with a Content-Length: seed {seed:#x}");
            } else {
                assert!(te.is_empty(), "a Transfer-Encoding not taken as chunked was accepted: seed {seed:#x} {:?}", String::from_utf8_lossy(&input));
                for (_, v) in cl {
                    assert!(
                        v.split(',').all(|x| x.trim().parse::<usize>().ok() == Some(*content_length)),
                        "a Content-Length value disagrees with the framing: seed {seed:#x} {v:?} vs {content_length}"
                    );
                }
            }
            // The buffered parser frames the same head the same way.
            if let Ok(Parsed::Complete { request, consumed }) = parse_bytes(&input) {
                assert!(consumed >= *head_end && consumed <= input.len());
                if !chunked {
                    assert_eq!(consumed, head_end + content_length);
                    assert_eq!(request.body.len(), *content_length);
                }
            }
        }
    }
    assert!(complete > 100, "the generator must reach parsed heads, not only refusals ({complete})");
}

#[test]
fn arbitrary_bytes_never_panic_the_head_parser() {
    let mut rng = Rng(0x5EED_0002);
    for _ in 0..iterations(20_000) {
        let len = rng.below(300);
        let input: Vec<u8> = (0..len).map(|_| if rng.chance(30) { *rng.pick(SPICE) } else { rng.next() as u8 }).collect();
        let _ = parse_head(&input);
        let _ = parse_bytes(&input);
    }
}

/// Decode `input` delivered in pieces split at `cuts`.
fn decode_split(input: &[u8], cuts: &[usize]) -> (Vec<u8>, bool, bool, Vec<u8>) {
    let mut dec = ChunkDecoder::new();
    let mut buf = Vec::new();
    let mut out = Vec::new();
    let mut last = 0;
    for &cut in cuts.iter().chain(std::iter::once(&input.len())) {
        buf.extend_from_slice(&input[last..cut]);
        last = cut;
        if dec.pull(&mut buf, &mut out).is_err() {
            return (out, false, true, buf);
        }
        if dec.is_done() {
            buf.extend_from_slice(&input[last..]);
            return (out, true, false, buf);
        }
    }
    (out, dec.is_done(), false, buf)
}

fn random_cuts(rng: &mut Rng, len: usize) -> Vec<usize> {
    let mut cuts: Vec<usize> = (0..rng.below(8)).map(|_| rng.below(len + 1)).collect();
    cuts.sort_unstable();
    cuts
}

#[test]
fn any_body_in_any_chunking_round_trips_in_any_split() {
    let mut rng = Rng(0x5EED_0003);
    for case in 0..iterations(3000) {
        let body: Vec<u8> = (0..rng.below(600)).map(|_| rng.next() as u8).collect();
        let mut wire = Vec::new();
        let mut rest = &body[..];
        while !rest.is_empty() {
            let n = (1 + rng.below(200)).min(rest.len());
            let ext = if rng.chance(20) { ";name=value" } else { "" };
            let hex = if rng.chance(50) { format!("{n:x}") } else { format!("{n:X}") };
            wire.extend_from_slice(format!("{hex}{ext}\r\n").as_bytes());
            wire.extend_from_slice(&rest[..n]);
            wire.extend_from_slice(b"\r\n");
            rest = &rest[n..];
        }
        wire.extend_from_slice(b"0\r\n");
        if rng.chance(30) {
            wire.extend_from_slice(b"X-Trailer: t\r\n");
        }
        wire.extend_from_slice(b"\r\n");
        let next = b"GET /next HTTP/1.1\r\n\r\n";
        wire.extend_from_slice(next);
        let cuts = random_cuts(&mut rng, wire.len());
        let (out, done, failed, left) = decode_split(&wire, &cuts);
        assert!(!failed && done, "case {case}: {cuts:?}");
        assert_eq!(out, body, "case {case}: {cuts:?}");
        assert_eq!(left, next, "case {case}: what follows the body is left for the next request");
    }
}

#[test]
fn the_chunked_decoder_gives_one_verdict_whatever_the_split() {
    let mut rng = Rng(0x5EED_0004);
    let base: &[&[u8]] = &[b"5\r\nhello\r\n0\r\n\r\n", b"a;x=y\r\n0123456789\r\n0\r\nT: v\r\n\r\n", b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n"];
    for case in 0..iterations(5000) {
        let mut input = rng.pick(base).to_vec();
        mutate(&mut rng, &mut input);
        let (out_whole, done_whole, failed_whole, _) = decode_split(&input, &[]);
        let cuts = random_cuts(&mut rng, input.len());
        let (out, done, failed, _) = decode_split(&input, &cuts);
        let shown = String::from_utf8_lossy(&input);
        assert_eq!(failed, failed_whole, "case {case}: refused in one split but not another: {shown:?} {cuts:?}");
        assert_eq!(done, done_whole, "case {case}: {shown:?} {cuts:?}");
        if !failed {
            assert_eq!(out, out_whole, "case {case}: {shown:?} {cuts:?}");
        }
    }
}
