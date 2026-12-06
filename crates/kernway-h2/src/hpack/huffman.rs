//! Huffman coding for HPACK strings (RFC 7541 §5.2, Appendix B).
//!
//! The RFC's code is canonical: within one length, codes count up in symbol
//! order, and each length starts where the shorter ones left off. So the
//! lengths alone define it — [`LENGTHS`] is the whole table, and the codes are
//! derived from it at compile time. A test holds the derived codes to the
//! RFC's own examples (Appendix C.4, C.6).

/// Bits in the code of each symbol: bytes `0..=255`, then EOS (256).
const LENGTHS: [u8; 257] = [
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28,
    28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 28,
    6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6,
    5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10,
    13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
    7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6,
    15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6, 6, 5,
    6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28,
    20, 22, 20, 20, 22, 22, 22, 23, 22, 23, 23, 23, 23, 23, 24, 23,
    24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24,
    22, 21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23,
    21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
    26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25,
    19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27,
    20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23,
    26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26,
    30,
];

/// The end-of-string symbol: never sent; its leading bits pad a string.
const EOS: usize = 256;
/// The shortest and longest code lengths in the table.
const MIN_LEN: usize = 5;
const MAX_LEN: usize = 30;

/// The canonical code, derived from [`LENGTHS`]: the code of each symbol, and
/// per length the first code, how many codes have it, and where its symbols
/// start in [`Code::by_code`].
struct Code {
    codes: [u32; 257],
    first: [u32; MAX_LEN + 1],
    count: [u16; MAX_LEN + 1],
    start: [u16; MAX_LEN + 1],
    /// Symbols in code order.
    by_code: [u16; 257],
}

const CODE: Code = derive();

const fn derive() -> Code {
    let mut code = Code { codes: [0; 257], first: [0; MAX_LEN + 1], count: [0; MAX_LEN + 1], start: [0; MAX_LEN + 1], by_code: [0; 257] };
    let mut next: u32 = 0;
    let mut placed: u16 = 0;
    let mut len = 1;
    while len <= MAX_LEN {
        code.first[len] = next;
        code.start[len] = placed;
        let mut sym = 0;
        while sym < 257 {
            if LENGTHS[sym] as usize == len {
                code.codes[sym] = next;
                code.by_code[placed as usize] = sym as u16;
                next += 1;
                placed += 1;
                code.count[len] += 1;
            }
            sym += 1;
        }
        next <<= 1;
        len += 1;
    }
    code
}

/// How many bytes `data` takes Huffman-coded.
pub(crate) fn encoded_len(data: &[u8]) -> usize {
    let bits: usize = data.iter().map(|&b| LENGTHS[b as usize] as usize).sum();
    bits.div_ceil(8)
}

/// Append `data` Huffman-coded to `out`, padded with the EOS prefix (ones).
pub(crate) fn encode(data: &[u8], out: &mut Vec<u8>) {
    // At most 30 bits go in at a time, and fewer than 8 stay behind.
    let mut acc: u64 = 0;
    let mut bits: u32 = 0;
    for &b in data {
        let len = u32::from(LENGTHS[b as usize]);
        acc = (acc << len) | u64::from(CODE.codes[b as usize]);
        bits += len;
        while bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
        acc &= (1 << bits) - 1;
    }
    if bits > 0 {
        let pad = 8 - bits;
        out.push(((acc << pad) | ((1 << pad) - 1)) as u8);
    }
}

/// A string that is not valid Huffman code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InvalidHuffman;

/// Append the decoding of `data` to `out`. Refused: a code for EOS, padding
/// longer than seven bits, or padding that is not the EOS prefix (§5.2).
pub(crate) fn decode(data: &[u8], out: &mut Vec<u8>) -> Result<(), InvalidHuffman> {
    let mut acc: u64 = 0;
    let mut bits: usize = 0;
    for &byte in data {
        acc = (acc << 8) | u64::from(byte);
        bits += 8;
        // Take every whole symbol now in the accumulator.
        'symbols: loop {
            let mut len = MIN_LEN;
            while len <= bits.min(MAX_LEN) {
                let candidate = ((acc >> (bits - len)) & ((1 << len) - 1)) as u32;
                let offset = candidate.wrapping_sub(CODE.first[len]);
                if offset < u32::from(CODE.count[len]) {
                    let sym = CODE.by_code[(CODE.start[len] as u32 + offset) as usize] as usize;
                    if sym == EOS {
                        return Err(InvalidHuffman);
                    }
                    out.push(sym as u8);
                    bits -= len;
                    acc &= (1 << bits) - 1;
                    continue 'symbols;
                }
                len += 1;
            }
            if bits >= MAX_LEN {
                // Thirty bits that start no code: cannot happen with a
                // complete code, but a bound beats trusting that.
                return Err(InvalidHuffman);
            }
            break;
        }
    }
    // What is left is padding: under eight bits, all ones.
    if bits > 7 || acc != (1 << bits) - 1 {
        return Err(InvalidHuffman);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        let s: String = s.split_whitespace().collect();
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }

    /// RFC 7541 Appendix C.4 and C.6: strings and their Huffman coding.
    const RFC: &[(&str, &str)] = &[
        ("www.example.com", "f1e3 c2e5 f23a 6ba0 ab90 f4ff"),
        ("no-cache", "a8eb 1064 9cbf"),
        ("custom-key", "25a8 49e9 5ba9 7d7f"),
        ("custom-value", "25a8 49e9 5bb8 e8b4 bf"),
        ("302", "6402"),
        ("private", "aec3 771a 4b"),
        ("Mon, 21 Oct 2013 20:13:21 GMT", "d07a be94 1054 d444 a820 0595 040b 8166 e082 a62d 1bff"),
        ("https://www.example.com", "9d29 ad17 1863 c78f 0b97 c8e9 ae82 ae43 d3"),
        ("307", "640e ff"),
        ("gzip", "9bd9 ab"),
        (
            "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1",
            "94e7 821d d7f2 e6c7 b335 dfdf cd5b 3960 d5af 2708 7f36 72c1 ab27 0fb5 291f 9587 3160 65c0 03ed 4ee5 b106 3d50 07",
        ),
    ];

    #[test]
    fn the_rfc_examples_encode_and_decode() {
        for (text, coded) in RFC {
            let coded = hex(coded);
            let mut out = Vec::new();
            encode(text.as_bytes(), &mut out);
            assert_eq!(out, coded, "encoding {text:?}");
            assert_eq!(encoded_len(text.as_bytes()), coded.len());
            let mut back = Vec::new();
            decode(&coded, &mut back).unwrap();
            assert_eq!(back, text.as_bytes(), "decoding {text:?}");
        }
    }

    #[test]
    fn every_byte_value_survives_the_round_trip() {
        let all: Vec<u8> = (0..=255u8).chain((0..=255u8).rev()).collect();
        let mut coded = Vec::new();
        encode(&all, &mut coded);
        let mut back = Vec::new();
        decode(&coded, &mut back).unwrap();
        assert_eq!(back, all);
    }

    #[test]
    fn the_code_is_complete_and_prefix_free() {
        // Kraft equality: a complete prefix code fills the space exactly.
        let sum: u64 = LENGTHS.iter().map(|&l| 1u64 << (MAX_LEN - l as usize)).sum();
        assert_eq!(sum, 1 << MAX_LEN);
        assert_eq!(CODE.codes[EOS], 0x3fff_ffff, "EOS is thirty ones");
    }

    #[test]
    fn bad_padding_and_eos_are_refused() {
        let mut out = Vec::new();
        // "0" is 00000 (5 bits): padded with three zeros instead of ones.
        assert_eq!(decode(&[0b0000_0000], &mut out), Err(InvalidHuffman));
        // A whole byte of padding (eight ones) after a complete symbol.
        out.clear();
        assert_eq!(decode(&[0b0000_0111, 0xff], &mut out), Err(InvalidHuffman));
        // EOS itself: thirty ones, then two ones of padding.
        out.clear();
        assert_eq!(decode(&[0xff, 0xff, 0xff, 0xff], &mut out), Err(InvalidHuffman));
        // Good padding is accepted: "0" then three ones.
        out.clear();
        assert_eq!(decode(&[0b0000_0111], &mut out), Ok(()));
        assert_eq!(out, b"0");
    }
}
