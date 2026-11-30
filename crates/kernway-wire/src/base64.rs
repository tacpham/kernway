//! Standard base64 (RFC 4648 §4), shared by the protocols that carry binary in
//! text: SCRAM messages, SSH public keys and fingerprints, PEM bodies — the
//! workspace's one implementation, `kernway-codec`, re-exported here.

pub use kernway_codec::base64::{decode, encode, encode_unpadded};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc_4648_vectors() {
        for (plain, coded) in [("", ""), ("f", "Zg=="), ("fo", "Zm8="), ("foo", "Zm9v"), ("foob", "Zm9vYg=="), ("fooba", "Zm9vYmE="), ("foobar", "Zm9vYmFy")] {
            assert_eq!(encode(plain.as_bytes()), coded);
            assert_eq!(decode(coded).unwrap(), plain.as_bytes());
            assert_eq!(decode(coded.trim_end_matches('=')).unwrap(), plain.as_bytes());
        }
        assert_eq!(encode_unpadded(b"f"), "Zg");
        assert_eq!(decode("Zm9v\nYmFy").unwrap(), b"foobar", "line breaks inside, as in PEM");
        assert!(decode("Zm9v!").is_none());
    }
}
