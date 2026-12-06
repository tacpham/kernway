use super::*;

fn hex(s: &str) -> Vec<u8> {
    let s: String = s.split_whitespace().collect();
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

fn decode_all(d: &mut Decoder, block: &[u8]) -> Result<Vec<(String, String)>, DecodeError> {
    let mut out = Vec::new();
    d.decode(block, 64 * 1024, |f| out.push((String::from_utf8(f.name).unwrap(), String::from_utf8(f.value).unwrap())))?;
    Ok(out)
}

fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect()
}

/// RFC 7541 C.3 (plain) and C.4 (Huffman): three requests on one connection.
const REQUESTS: [&[(&str, &str)]; 3] = [
    &[(":method", "GET"), (":scheme", "http"), (":path", "/"), (":authority", "www.example.com")],
    &[(":method", "GET"), (":scheme", "http"), (":path", "/"), (":authority", "www.example.com"), ("cache-control", "no-cache")],
    &[(":method", "GET"), (":scheme", "https"), (":path", "/index.html"), (":authority", "www.example.com"), ("custom-key", "custom-value")],
];

#[test]
fn the_rfc_request_examples_decode_in_sequence() {
    let plain = [
        "8286 8441 0f77 7777 2e65 7861 6d70 6c65 2e63 6f6d",
        "8286 84be 5808 6e6f 2d63 6163 6865",
        "8287 85bf 400a 6375 7374 6f6d 2d6b 6579 0c63 7573 746f 6d2d 7661 6c75 65",
    ];
    let huffman = [
        "8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff",
        "8286 84be 5886 a8eb 1064 9cbf",
        "8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf",
    ];
    let sizes = [57, 110, 164];
    for blocks in [plain, huffman] {
        let mut d = Decoder::new(4096);
        for i in 0..3 {
            assert_eq!(decode_all(&mut d, &hex(blocks[i])).unwrap(), pairs(REQUESTS[i]), "request {i}");
            assert_eq!(d.table.size(), sizes[i]);
        }
    }
}

#[test]
fn the_encoder_writes_the_rfc_huffman_examples_byte_for_byte() {
    let expected = [
        "8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff",
        "8286 84be 5886 a8eb 1064 9cbf",
        "8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf",
    ];
    let mut e = Encoder::new();
    for (i, request) in REQUESTS.iter().enumerate() {
        let mut out = Vec::new();
        e.encode(request.iter().map(|(n, v)| (n.as_bytes(), v.as_bytes())), &mut out);
        assert_eq!(out, hex(expected[i]), "request {i}");
    }
}

#[test]
fn responses_round_trip_through_a_shared_table() {
    let mut e = Encoder::new();
    let mut d = Decoder::new(4096);
    let response: &[(&str, &str)] = &[
        (":status", "200"),
        ("content-type", "application/json"),
        ("content-length", "1234"),
        ("set-cookie", "session=abc; HttpOnly"),
        ("x-request-id", "7f3a"),
    ];
    let mut sizes = Vec::new();
    for _ in 0..3 {
        let mut out = Vec::new();
        e.encode(response.iter().map(|(n, v)| (n.as_bytes(), v.as_bytes())), &mut out);
        sizes.push(out.len());
        assert_eq!(decode_all(&mut d, &out).unwrap(), pairs(response));
    }
    assert!(sizes[1] < sizes[0] / 2, "a repeat costs little: {sizes:?}");
    // The cookie is never indexed: it costs the same every time.
    let mut out = Vec::new();
    e.encode([(&b"set-cookie"[..], &b"session=abc; HttpOnly"[..])], &mut out);
    assert_eq!(out[0] & 0xf0, 0x10, "never-indexed literal");
}

#[test]
fn a_smaller_table_is_announced_before_the_next_block() {
    let mut e = Encoder::new();
    let mut d = Decoder::new(4096);
    let mut out = Vec::new();
    e.encode([(&b"x-a"[..], &b"1"[..])], &mut out);
    decode_all(&mut d, &out).unwrap();
    e.set_max_table_size(0);
    e.set_max_table_size(100);
    out.clear();
    e.encode([(&b"x-a"[..], &b"1"[..])], &mut out);
    // Both the low point and the final size are announced (§4.2).
    assert_eq!(&out[..2], &[0x20, 0x3f]);
    assert_eq!(decode_all(&mut d, &out).unwrap(), pairs(&[("x-a", "1")]));
}

#[test]
fn malformed_blocks_are_refused() {
    let cases: &[(&str, DecodeError)] = &[
        ("80", DecodeError::BadIndex),                    // index 0
        ("be", DecodeError::BadIndex),                    // 62, table empty
        ("ff 80 80 80 80 80 01", DecodeError::IntegerOverflow),
        // Found by the fuzzer: zero continuation bytes, the shift past 64.
        ("ff 80 80 80 80 80 80 80 80 80 80 80 01", DecodeError::IntegerOverflow),
        ("ff", DecodeError::Truncated),
        ("41 05 61 62", DecodeError::Truncated),          // string runs past the block
        ("82 20", DecodeError::BadSizeUpdate),            // size update after a field
        ("3f e2 1f", DecodeError::BadSizeUpdate),         // 4097 > 4096
        ("41 81 00", DecodeError::BadHuffman),            // zero padding
    ];
    for (block, want) in cases {
        let mut d = Decoder::new(4096);
        assert_eq!(decode_all(&mut d, &hex(block)), Err(*want), "{block}");
    }
}

#[test]
fn an_oversized_list_stops_emitting_but_keeps_the_table_in_step() {
    let mut e = Encoder::new();
    let mut d = Decoder::new(4096);
    let big = vec![b'v'; 300];
    let mut out = Vec::new();
    e.encode([(&b"x-big"[..], &big[..]), (&b"x-small"[..], &b"1"[..])], &mut out);
    let mut seen = Vec::new();
    assert_eq!(d.decode(&out, 200, |f| seen.push(f.name)), Err(DecodeError::TooLarge));
    assert!(seen.is_empty(), "nothing past the limit is handed out");
    // The next block refers to both entries by index: the decoder still has them.
    out.clear();
    e.encode([(&b"x-small"[..], &b"1"[..])], &mut out);
    assert_eq!(out, [0xbe], "indexed from the dynamic table");
    assert_eq!(decode_all(&mut d, &out).unwrap(), pairs(&[("x-small", "1")]));
}

#[test]
fn a_size_update_cannot_grow_the_table_past_what_we_allow() {
    let mut d = Decoder::new(100);
    assert_eq!(decode_all(&mut d, &hex("3f 45")), Ok(vec![]), "100: allowed");
    assert_eq!(decode_all(&mut d, &hex("3f 46")), Err(DecodeError::BadSizeUpdate), "101: refused");
}
