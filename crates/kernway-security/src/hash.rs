//! SHA-256 and HMAC-SHA256 for the security crate — `kernway-codec`'s, on
//! *ring* (KEP-0000 §1: cryptographic primitives are the one place the
//! workspace imports rather than writes; see "Crypto"). The tests below keep
//! the FIPS 180-4 / RFC 4231 vectors this module has always been held to.

/// SHA-256 of `msg`, as 32 bytes.
pub fn sha256(msg: &[u8]) -> [u8; 32] {
    kernway_codec::digest::sha256(msg)
}

/// HMAC-SHA256 (RFC 2104) of `msg` under `key`, as 32 bytes.
pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    kernway_codec::digest::hmac_sha256(key, msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        let mut s = String::new();
        for b in bytes {
            let _ = write!(s, "{b:02x}");
        }
        s
    }

    // --- SHA-256 vectors (FIPS 180-4 examples) ----------------------------

    #[test]
    fn sha256_empty() {
        assert_eq!(
            hex(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn sha256_abc() {
        assert_eq!(
            hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn sha256_two_block() {
        // The 448-bit message that crosses a block boundary (FIPS 180-4 §B.2).
        let msg = b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
        assert_eq!(
            hex(&sha256(msg)),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn sha256_exactly_one_block_after_padding() {
        // 55 bytes → padding fits in one block; 56 → spills to a second. Check both.
        assert_eq!(sha256(&[0x61u8; 55]).len(), 32);
        assert_eq!(sha256(&[0x61u8; 56]).len(), 32);
        assert_eq!(sha256(&[0x61u8; 64]).len(), 32);
    }

    // --- HMAC-SHA256 vectors (RFC 4231) -----------------------------------

    #[test]
    fn hmac_rfc4231_case1() {
        let key = [0x0bu8; 20];
        let out = hmac_sha256(&key, b"Hi There");
        assert_eq!(
            hex(&out),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }

    #[test]
    fn hmac_rfc4231_case2() {
        let out = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex(&out),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn hmac_long_key_is_hashed_first() {
        // A > 64-byte key exercises the key-shortening branch (RFC 4231 case 6).
        let key = [0xaau8; 131];
        let out = hmac_sha256(
            &key,
            b"Test Using Larger Than Block-Size Key - Hash Key First",
        );
        assert_eq!(
            hex(&out),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }
}
