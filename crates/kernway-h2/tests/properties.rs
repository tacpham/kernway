//! The properties the fuzz targets check (`fuzz/fuzz_targets/hpack.rs`,
//! `h2_server.rs`), run on stable in every test run over seeded inputs:
//! frame sequences built to be nearly valid, so they reach deep into the
//! state machine, cut at random points.

use kernway_h2::frame::{self, PREFACE};
use kernway_h2::hpack::{Decoder, Encoder, Field};
use kernway_h2::server::{Config, Connection};
use kernway_h2::{ConnectionError, Event};

/// xorshift64*: deterministic, no dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.next() as u8).collect()
    }
    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len() as u64) as usize]
    }
}

const NAMES: &[&str] = &[":method", ":path", ":scheme", ":authority", "content-length", "cookie", "x-a", "te", "connection", "accept"];
const VALUES: &[&str] = &["GET", "POST", "/", "/a?b", "http", "x", "3", "0", "trailers", "a=1", "", "keep-alive"];

/// A header block: mostly a valid request, sometimes not.
fn block(rng: &mut Rng, enc: &mut Encoder) -> Vec<u8> {
    let mut fields: Vec<(&[u8], &[u8])> = Vec::new();
    if rng.below(4) != 0 {
        fields.extend([(&b":method"[..], &b"GET"[..]), (b":scheme", b"http"), (b":path", b"/")]);
    }
    for _ in 0..rng.below(4) {
        fields.push((rng.pick(NAMES).as_bytes(), rng.pick(VALUES).as_bytes()));
    }
    let mut out = Vec::new();
    enc.encode(fields, &mut out);
    if rng.below(10) == 0 {
        let at = rng.below(out.len() as u64 + 1) as usize;
        out.insert(at, rng.next() as u8);
    }
    out
}

/// A run of frames, nearly valid.
fn frames(rng: &mut Rng) -> Vec<u8> {
    let mut enc = Encoder::new();
    let mut out = Vec::new();
    // Mostly the stream opened last or a new one past it, as a client does;
    // now and then stream 0, an even one or an old one.
    let mut last = 0u32;
    for _ in 0..rng.below(12) + 1 {
        let kind = rng.below(30);
        let opens = matches!(kind, 0..=8 | 23..=27);
        let stream = match rng.below(90) {
            0 => 0,
            1 => 2,
            2 => 1,
            _ if opens && rng.below(5) != 0 || last == 0 => {
                last = if last == 0 { 1 } else { last + 2 };
                last
            }
            _ => last,
        };
        match kind {
            0..=8 => {
                let b = block(rng, &mut enc);
                frame::write_headers(&mut out, stream, &b, rng.below(2) == 0, 16_384);
            }
            9..=15 => {
                let n = rng.below(40) as usize;
                let payload = rng.bytes(n);
                frame::write_data(&mut out, stream, &payload, rng.below(3) == 0);
            }
            16 | 17 => frame::write_window_update(&mut out, stream, rng.below(1 << 20) as u32),
            18 => frame::write_rst(&mut out, stream, kernway_h2::Reason::Cancel),
            19 | 20 => frame::write_settings(&mut out, &[(rng.below(8) as u16, rng.below(1 << 24) as u32)]),
            21 | 22 => {
                let ack = rng.below(2) == 0;
                let data: [u8; 8] = rng.bytes(8).try_into().unwrap();
                frame::write_ping(&mut out, ack, data);
            }
            23..=27 => {
                // HEADERS cut in two, the rest in a CONTINUATION.
                let b = block(rng, &mut enc);
                let at = rng.below(b.len() as u64 + 1) as usize;
                frame::write_head(&mut out, at, frame::kind::HEADERS, 0, stream);
                out.extend_from_slice(&b[..at]);
                frame::write_head(&mut out, b.len() - at, frame::kind::CONTINUATION, frame::flag::END_HEADERS, stream);
                out.extend_from_slice(&b[at..]);
            }
            28 => frame::write_goaway(&mut out, last, kernway_h2::Reason::NoError, b""),
            _ => {
                // Any frame header at all, a short random payload.
                let len = rng.below(24) as usize;
                let (kind, flags) = (rng.below(12) as u8, rng.next() as u8);
                frame::write_head(&mut out, len, kind, flags, stream);
                let payload = rng.bytes(len);
                out.extend(payload);
            }
        }
    }
    out
}

type Outcome = (Vec<Event>, Vec<u8>, Option<ConnectionError>);

fn run(input: &[u8], cuts: &[usize]) -> Outcome {
    let mut conn = Connection::new(Config::default());
    let mut start = PREFACE.to_vec();
    frame::write_settings(&mut start, &[]);
    conn.receive(&start).expect("a clean start");
    let (mut events, mut output, mut last) = (Vec::new(), Vec::new(), 0);
    for &cut in cuts.iter().chain(std::iter::once(&input.len())) {
        let fed = conn.receive(&input[last..cut]);
        last = cut;
        while let Some(e) = conn.poll_event() {
            events.push(e);
        }
        output.extend(conn.take_output(usize::MAX));
        if let Err(e) = fed {
            return (events, output, Some(e));
        }
    }
    (events, output, None)
}

#[test]
fn the_server_reaches_the_same_place_however_the_bytes_arrive() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut errors, mut requests) = (0, 0);
    for case in 0..4000 {
        let input = frames(&mut rng);
        let mut cuts: Vec<usize> = (0..rng.below(6)).map(|_| rng.below(input.len() as u64 + 1) as usize).collect();
        cuts.sort_unstable();
        let whole = run(&input, &[]);
        let split = run(&input, &cuts);
        assert_eq!(whole, split, "case {case}: cut at {cuts:?}, input {input:02x?}");
        errors += usize::from(whole.2.is_some());
        requests += whole.0.iter().filter(|e| matches!(e, Event::Request { .. })).count();
    }
    // The inputs reach both sides: requests made, and connections refused.
    assert!(requests > 1000 && errors > 500, "requests {requests}, errors {errors}");
}

#[test]
fn decoded_headers_survive_a_round_trip_and_stay_under_the_limit() {
    const MAX_LIST: usize = 1 << 10;
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    for case in 0..4000 {
        // Half real blocks with a byte changed now and then, half noise.
        let input = if rng.below(2) == 0 {
            block(&mut rng, &mut Encoder::new())
        } else {
            let n = rng.below(64) as usize;
            rng.bytes(n)
        };
        let mut fields: Vec<Field> = Vec::new();
        let mut size = 0;
        let decoded = Decoder::new(4096).decode(&input, MAX_LIST, |f| {
            size += f.name.len() + f.value.len() + 32;
            fields.push(f);
        });
        assert!(size <= MAX_LIST, "case {case}");
        if decoded.is_ok() {
            let mut again = Vec::new();
            Encoder::new().encode(fields.iter().map(|f| (f.name.as_slice(), f.value.as_slice())), &mut again);
            let mut back = Vec::new();
            Decoder::new(4096).decode(&again, usize::MAX, |f| back.push(f)).unwrap();
            assert_eq!(back, fields, "case {case}: {input:02x?}");
        }
    }
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

/// Inputs the fuzzers found, replayed as their targets replay them.
#[test]
fn inputs_the_fuzzers_found_stay_handled() {
    // hpack: an integer with zero continuation bytes shifted past 64 bits.
    let data = unhex("863f941a7f9090909080808080808020b4b5");
    let (one, two) = data[1..].split_at(usize::from(data[0]).min(data.len() - 1));
    let mut dec = Decoder::new(4096);
    for block in [one, two] {
        if dec.decode(block, 16 << 10, |_| {}).is_err() {
            break;
        }
    }
    // h2_server: the same integer inside a header block.
    let data = unhex("0000001501c7773f3f3f3fca80808080808080808000000000effffa0000000000ff0000000000");
    let (cut_bytes, input) = data[1..].split_at((usize::from(data[0]) % 8).min(data.len() - 1));
    let mut cuts: Vec<usize> = cut_bytes.iter().map(|&b| usize::from(b) * 7 % (input.len() + 1)).collect();
    cuts.sort_unstable();
    let whole = run(input, &[]);
    assert!(whole.2.is_some(), "the bad integer ends the connection");
    assert_eq!(whole, run(input, &cuts));
}
