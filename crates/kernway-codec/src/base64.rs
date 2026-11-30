//! Base64 (RFC 4648): the standard alphabet (§4) for SCRAM, PEM, SSH keys and
//! the WebSocket handshake, the URL-safe one (§5) for tokens and JOSE.

const STD: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn enc(alpha: &[u8; 64], data: &[u8], pad: bool) -> String {
    let mut s = String::with_capacity(data.len().div_ceil(3) * 4);
    for c in data.chunks(3) {
        let n = (u32::from(c[0]) << 16) | (u32::from(*c.get(1).unwrap_or(&0)) << 8) | u32::from(*c.get(2).unwrap_or(&0));
        for i in 0..4 {
            if i <= c.len() {
                s.push(alpha[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else if pad {
                s.push('=');
            }
        }
    }
    s
}

fn value(alpha: &[u8; 64], c: u8) -> Option<u32> {
    alpha.iter().position(|&b| b == c).map(|v| v as u32)
}

/// Decode `s`. Lenient: `=` skipped anywhere (and ASCII whitespace too with
/// `skip_ws`). Strict: no padding, and an impossible length or non-zero
/// leftover bits is `None`.
fn dec(alpha: &[u8; 64], s: &str, strict: bool, skip_ws: bool) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let (mut acc, mut bits, mut n) = (0u32, 0u32, 0usize);
    for c in s.bytes() {
        if !strict && (c == b'=' || (skip_ws && c.is_ascii_whitespace())) {
            continue;
        }
        let v = value(alpha, c)?;
        acc = (acc << 6) | v;
        bits += 6;
        n += 1;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    if strict && (n % 4 == 1 || acc != 0) {
        return None;
    }
    Some(out)
}

/// Standard base64 with `=` padding.
#[must_use]
pub fn encode(data: &[u8]) -> String {
    enc(STD, data, true)
}

/// Standard base64 without padding (OpenSSH `SHA256:` fingerprints).
#[must_use]
pub fn encode_unpadded(data: &[u8]) -> String {
    enc(STD, data, false)
}

/// Decode standard base64, lenient: padding optional (anywhere), ASCII
/// whitespace ignored. `None` on a character outside the alphabet.
#[must_use]
pub fn decode(s: &str) -> Option<Vec<u8>> {
    dec(STD, s, false, true)
}

/// Decode standard base64, strict (RFC 4648 §3.3 / §3.5): a multiple of four
/// characters, padding only at the end, no whitespace, no non-zero
/// leftover bits.
#[must_use]
pub fn decode_strict(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(4) {
        return None;
    }
    let body = s.trim_end_matches('=');
    if s.len() - body.len() > 2 {
        return None;
    }
    dec(STD, body, true, false)
}

/// URL-safe base64 without padding (JWT, JOSE, PKCE, session tokens).
#[must_use]
pub fn url_encode(data: &[u8]) -> String {
    enc(URL, data, false)
}

/// Decode URL-safe base64, lenient: `=` padding ignored (tokens carry no
/// whitespace, so none is skipped).
#[must_use]
pub fn url_decode(s: &str) -> Option<Vec<u8>> {
    dec(URL, s, false, false)
}

/// Decode URL-safe base64, strict (RFC 7515 §2): no padding, no stray
/// characters, no non-zero leftover bits.
#[must_use]
pub fn url_decode_strict(s: &str) -> Option<Vec<u8>> {
    dec(URL, s, true, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc_4648_vectors() {
        let v: [(&[u8], &str); 7] = [(b"", ""), (b"f", "Zg=="), (b"fo", "Zm8="), (b"foo", "Zm9v"), (b"foob", "Zm9vYg=="), (b"fooba", "Zm9vYmE="), (b"foobar", "Zm9vYmFy")];
        for (raw, b64) in v {
            assert_eq!(encode(raw), b64);
            assert_eq!(decode(b64).unwrap(), raw);
            assert_eq!(decode_strict(b64).unwrap(), raw);
            assert_eq!(encode_unpadded(raw), b64.trim_end_matches('='));
            assert_eq!(decode(b64.trim_end_matches('=')).unwrap(), raw, "padding optional");
        }
    }

    #[test]
    fn strict_and_url_safe() {
        assert!(decode_strict("Zg=").is_none() && decode_strict("Zg").is_none() && decode_strict("Z===").is_none());
        assert!(decode_strict("Zh==").is_none(), "non-zero leftover bits");
        assert!(decode_strict("Zm9v\n").is_none());
        assert_eq!(decode("Zm9v\nYmFy").unwrap(), b"foobar", "lenient skips whitespace");
        assert!(decode("Zm9v!").is_none());
        let bytes: Vec<u8> = (0..=255).collect();
        assert_eq!(url_decode(&url_encode(&bytes)).unwrap(), bytes);
        assert_eq!(url_decode_strict(&url_encode(&bytes)).unwrap(), bytes);
        assert_eq!(url_encode(&[0xfb, 0xff]), "-_8");
        assert!(url_decode_strict("-_8=").is_none() && url_decode_strict("A").is_none() && url_decode_strict("AB").is_none());
        assert_eq!(url_decode("-_8=").unwrap(), [0xfb, 0xff], "lenient tolerates padding");
        assert!(url_decode("+/").is_none(), "standard alphabet is not URL-safe");
        assert!(url_decode("-_8 ").is_none(), "no whitespace in a token");
    }
}
