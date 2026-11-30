//! URL percent-decoding (RFC 3986 §2.1).

fn decode_with(s: &str, plus_is_space: bool) -> Vec<u8> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let hex = |c: u8| (c as char).to_digit(16);
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => match (hex(b[i + 1]), hex(b[i + 2])) {
                (Some(h), Some(l)) => {
                    out.push((h * 16 + l) as u8);
                    i += 3;
                    continue;
                }
                _ => out.push(b'%'),
            },
            b'+' if plus_is_space => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    out
}

/// Percent-decode a path or query component's bytes: `%XX` → the byte; a
/// `%` not followed by two hex digits stays as it is; `+` stays `+`.
#[must_use]
pub fn decode_bytes(s: &str) -> Vec<u8> {
    decode_with(s, false)
}

/// [`decode_bytes`] as UTF-8 (invalid sequences replaced).
#[must_use]
pub fn decode(s: &str) -> String {
    String::from_utf8_lossy(&decode_with(s, false)).into_owned()
}

/// Decode strictly (a request path to resolve): every `%` must start a
/// two-hex-digit escape, else `None`; `+` stays `+`.
#[must_use]
pub fn decode_strict(s: &str) -> Option<Vec<u8>> {
    let b = s.as_bytes();
    let hex = |c: u8| (c as char).to_digit(16).map(|v| v as u8);
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            out.push(hex(*b.get(i + 1)?)? << 4 | hex(*b.get(i + 2)?)?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    Some(out)
}

/// Decode an `application/x-www-form-urlencoded` value: also `+` → space.
#[must_use]
pub fn decode_form(s: &str) -> String {
    String::from_utf8_lossy(&decode_with(s, true)).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_paths_and_forms() {
        assert_eq!(decode("a%20b%2Fc"), "a b/c");
        assert_eq!(decode("a+b"), "a+b");
        assert_eq!(decode_form("a+b%2B"), "a b+");
        assert_eq!(decode("100%"), "100%", "a trailing % stays");
        assert_eq!(decode("%zz%4"), "%zz%4", "not two hex digits");
        assert_eq!(decode("%E1%BA%A3nh"), "ảnh");
        assert_eq!(decode_bytes("%ff"), [0xff]);
        assert_eq!(decode("%€"), "%€", "a multi-byte character after % is kept, never sliced");
        assert_eq!(decode_strict("a%2Fb+c").unwrap(), b"a/b+c");
        assert!(decode_strict("100%").is_none() && decode_strict("%zz").is_none() && decode_strict("%4").is_none());
    }
}
