//! Digests, HMAC and PBKDF2 — on *ring*, the one implementation in the
//! workspace. SHA-1 is here for the protocols that still require it (SCRAM-SHA-1,
//! the WebSocket accept key, MySQL / Oracle authentication, SSH known-hosts).

use ring::{digest as rd, hmac as rh, pbkdf2 as rp};
use std::num::NonZeroU32;

/// A hash function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Alg {
    /// SHA-1 (legacy protocols only).
    Sha1,
    /// SHA-256.
    Sha256,
    /// SHA-384.
    Sha384,
    /// SHA-512.
    Sha512,
}

impl Alg {
    fn digest_alg(self) -> &'static rd::Algorithm {
        match self {
            Alg::Sha1 => &rd::SHA1_FOR_LEGACY_USE_ONLY,
            Alg::Sha256 => &rd::SHA256,
            Alg::Sha384 => &rd::SHA384,
            Alg::Sha512 => &rd::SHA512,
        }
    }

    fn hmac_alg(self) -> rh::Algorithm {
        match self {
            Alg::Sha1 => rh::HMAC_SHA1_FOR_LEGACY_USE_ONLY,
            Alg::Sha256 => rh::HMAC_SHA256,
            Alg::Sha384 => rh::HMAC_SHA384,
            Alg::Sha512 => rh::HMAC_SHA512,
        }
    }

    /// The digest length in bytes.
    #[must_use]
    pub fn output_len(self) -> usize {
        self.digest_alg().output_len()
    }

    /// The hash of `data`.
    #[must_use]
    pub fn hash(self, data: &[u8]) -> Vec<u8> {
        rd::digest(self.digest_alg(), data).as_ref().to_vec()
    }

    /// The hash of the concatenation of `parts`.
    #[must_use]
    pub fn hash_parts(self, parts: &[&[u8]]) -> Vec<u8> {
        let mut c = rd::Context::new(self.digest_alg());
        for p in parts {
            c.update(p);
        }
        c.finish().as_ref().to_vec()
    }

    /// HMAC (RFC 2104) of `data` under `key`.
    #[must_use]
    pub fn hmac(self, key: &[u8], data: &[u8]) -> Vec<u8> {
        rh::sign(&rh::Key::new(self.hmac_alg(), key), data).as_ref().to_vec()
    }

    /// Whether `tag` is the HMAC of `data` under `key` — compared in constant time.
    #[must_use]
    pub fn hmac_verify(self, key: &[u8], data: &[u8], tag: &[u8]) -> bool {
        rh::verify(&rh::Key::new(self.hmac_alg(), key), data, tag).is_ok()
    }

    /// PBKDF2-HMAC (RFC 8018) into `out` (any length). `iterations` ≥ 1.
    ///
    /// # Panics
    /// If `iterations` is 0.
    pub fn pbkdf2(self, password: &[u8], salt: &[u8], iterations: u32, out: &mut [u8]) {
        let alg = match self {
            Alg::Sha1 => rp::PBKDF2_HMAC_SHA1,
            Alg::Sha256 => rp::PBKDF2_HMAC_SHA256,
            Alg::Sha384 => rp::PBKDF2_HMAC_SHA384,
            Alg::Sha512 => rp::PBKDF2_HMAC_SHA512,
        };
        let n = NonZeroU32::new(iterations).expect("PBKDF2 needs at least one iteration");
        rp::derive(alg, n, salt, password, out);
    }
}

/// SHA-1 of `data`.
#[must_use]
pub fn sha1(data: &[u8]) -> [u8; 20] {
    Alg::Sha1.hash(data).try_into().expect("20 bytes")
}

/// SHA-256 of `data`.
#[must_use]
pub fn sha256(data: &[u8]) -> [u8; 32] {
    Alg::Sha256.hash(data).try_into().expect("32 bytes")
}

/// SHA-512 of `data`.
#[must_use]
pub fn sha512(data: &[u8]) -> [u8; 64] {
    Alg::Sha512.hash(data).try_into().expect("64 bytes")
}

/// HMAC-SHA-256 of `data` under `key`.
#[must_use]
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    Alg::Sha256.hmac(key, data).try_into().expect("32 bytes")
}

/// Whether `a == b`, in time that depends only on the lengths (for MACs,
/// tokens and other secrets compared against an input).
#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hex::encode as hex;

    #[test]
    fn fips_180_vectors() {
        assert_eq!(hex(&sha1(b"abc")), "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(hex(&sha256(b"abc")), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        assert_eq!(
            hex(&sha512(b"abc")),
            "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"
        );
        assert_eq!(hex(&Alg::Sha256.hash_parts(&[b"a", b"", b"bc"])), hex(&sha256(b"abc")));
        assert_eq!(Alg::Sha384.output_len(), 48);
    }

    #[test]
    fn rfc_4231_hmac_vectors() {
        // Test case 2: key "Jefe".
        let tag = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(hex(&tag), "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
        assert!(Alg::Sha256.hmac_verify(b"Jefe", b"what do ya want for nothing?", &tag));
        assert!(!Alg::Sha256.hmac_verify(b"Jefe", b"what do ya want for nothing!", &tag));
        // Test case 6: a key longer than the block.
        let tag = Alg::Sha512.hmac(&[0xaa; 131], b"Test Using Larger Than Block-Size Key - Hash Key First");
        assert_eq!(
            hex(&tag),
            "80b24263c7c1a3ebb71493c1dd7be8b49b46d1f41b4aeec1121b013783f8f3526b56d037e05f2598bd0fd2215d6a1e5295e64f73f63f0aec8b915a985d786598"
        );
    }

    #[test]
    fn rfc_6070_and_7914_pbkdf2_vectors() {
        let mut out = [0u8; 20];
        Alg::Sha1.pbkdf2(b"password", b"salt", 4096, &mut out);
        assert_eq!(hex(&out), "4b007901b765489abead49d926f721d065a429c1");
        let mut out = [0u8; 64];
        Alg::Sha256.pbkdf2(b"passwd", b"salt", 1, &mut out);
        assert_eq!(
            hex(&out),
            "55ac046e56e3089fec1691c22544b605f94185216dde0465e68b9d57c20dacbc49ca9cccf179b645991664b39d77ef317c71b845b1e30bd509112041d3a19783"
        );
    }

    #[test]
    fn constant_time_eq_compares() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd") && !constant_time_eq(b"abc", b"ab"));
    }
}
