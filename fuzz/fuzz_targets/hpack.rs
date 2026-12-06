//! The HPACK decoder (RFC 7541): never panics, never emits more than the
//! header list limit, and what it decodes survives a trip through our
//! encoder and a fresh decoder unchanged.
#![no_main]
use kernway_h2::hpack::{Decoder, Encoder, Field};
use libfuzzer_sys::fuzz_target;

const MAX_LIST: usize = 16 << 10;

fuzz_target!(|data: &[u8]| {
    // The first byte splits the input into two blocks decoded in turn, so
    // the second sees the dynamic table the first left.
    let Some((&n, rest)) = data.split_first() else { return };
    let (one, two) = rest.split_at((n as usize).min(rest.len()));
    let mut dec = Decoder::new(4096);
    for block in [one, two] {
        let mut fields: Vec<Field> = Vec::new();
        let mut size = 0usize;
        let decoded = dec.decode(block, MAX_LIST, |f| {
            size += f.name.len() + f.value.len() + 32;
            fields.push(f);
        });
        assert!(size <= MAX_LIST, "the list limit was overrun: {size}");
        if decoded.is_err() {
            return; // the connection ends here; the table is not used again
        }
        let mut again = Vec::new();
        Encoder::new().encode(fields.iter().map(|f| (f.name.as_slice(), f.value.as_slice())), &mut again);
        let mut back = Vec::new();
        Decoder::new(4096).decode(&again, usize::MAX, |f| back.push(f)).expect("our own encoding decodes");
        assert_eq!(back, fields);
    }
});
