//! The HTTP/2 server state machine: after the preface and an empty SETTINGS,
//! the fuzzer's bytes as frames. It never panics, and it reaches the same
//! events, the same output and the same verdict whether the bytes arrive
//! whole or cut at the fuzzer's points.
#![no_main]
use kernway_h2::frame::{self, PREFACE};
use kernway_h2::server::{Config, Connection};
use libfuzzer_sys::fuzz_target;

fn run(input: &[u8], cuts: &[usize]) -> (Vec<kernway_h2::Event>, Vec<u8>, Option<kernway_h2::ConnectionError>) {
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

fuzz_target!(|data: &[u8]| {
    let Some((&n, rest)) = data.split_first() else { return };
    let (cut_bytes, input) = rest.split_at((n as usize % 8).min(rest.len()));
    let mut cuts: Vec<usize> = cut_bytes.iter().map(|&b| b as usize * 7 % (input.len() + 1)).collect();
    cuts.sort_unstable();
    let whole = run(input, &[]);
    let split = run(input, &cuts);
    assert_eq!(whole.2, split.2, "the verdict depends on how the bytes arrived");
    assert_eq!(whole.0, split.0, "the events depend on how the bytes arrived");
    assert_eq!(whole.1, split.1, "the output depends on how the bytes arrived");
});
