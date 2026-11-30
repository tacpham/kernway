//! Hexadecimal.

/// Lowercase hex.
#[must_use]
pub fn encode(data: &[u8]) -> String {
    const D: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(data.len() * 2);
    for b in data {
        s.push(D[(b >> 4) as usize] as char);
        s.push(D[(b & 15) as usize] as char);
    }
    s
}

/// Uppercase hex.
#[must_use]
pub fn encode_upper(data: &[u8]) -> String {
    encode(data).to_ascii_uppercase()
}

/// Decode hex of either case; `None` on an odd length or a non-hex digit.
#[must_use]
pub fn decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let d = |c: u8| (c as char).to_digit(16).map(|v| v as u8);
    s.as_bytes().chunks(2).map(|p| Some(d(p[0])? << 4 | d(p[1])?)).collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn round_trips() {
        let all: Vec<u8> = (0..=255).collect();
        assert_eq!(super::decode(&super::encode(&all)).unwrap(), all);
        assert_eq!(super::encode(&[0xde, 0xad, 0x0f]), "dead0f");
        assert_eq!(super::encode_upper(&[0xde, 0xad]), "DEAD");
        assert_eq!(super::decode("DeAd").unwrap(), [0xde, 0xad]);
        assert!(super::decode("abc").is_none() && super::decode("zz").is_none());
    }
}
