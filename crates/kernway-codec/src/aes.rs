//! AES block modes *ring* does not offer, on the `aes` crate's block cipher:
//! CBC (NIST SP 800-38A §6.2) and the AES Key Wrap (RFC 3394). AES-GCM is
//! *ring*'s — use `ring::aead`, not this.
//!
//! CBC is here for the protocols that still require it: Oracle O5LOGON and
//! JWE's `A*CBC-HS*` content encryption (which MACs it; plain CBC is not an
//! authenticated cipher and must not be used as one).

use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};

/// An AES key schedule: AES-128, AES-192 or AES-256 by the key's length.
#[derive(Clone)]
pub enum Aes {
    /// 16-byte key.
    A128(aes::Aes128),
    /// 24-byte key.
    A192(aes::Aes192),
    /// 32-byte key.
    A256(aes::Aes256),
}

impl std::fmt::Debug for Aes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print key material.
        f.write_str(match self {
            Aes::A128(_) => "Aes::A128",
            Aes::A192(_) => "Aes::A192",
            Aes::A256(_) => "Aes::A256",
        })
    }
}

impl Aes {
    /// The schedule for `key`; `None` unless it is 16, 24 or 32 bytes.
    #[must_use]
    pub fn new(key: &[u8]) -> Option<Aes> {
        Some(match key.len() {
            16 => Aes::A128(aes::Aes128::new_from_slice(key).ok()?),
            24 => Aes::A192(aes::Aes192::new_from_slice(key).ok()?),
            32 => Aes::A256(aes::Aes256::new_from_slice(key).ok()?),
            _ => return None,
        })
    }

    /// Encrypt one block in place.
    pub fn encrypt_block(&self, block: &mut [u8; 16]) {
        let b = aes::Block::from_mut_slice(block);
        match self {
            Aes::A128(c) => c.encrypt_block(b),
            Aes::A192(c) => c.encrypt_block(b),
            Aes::A256(c) => c.encrypt_block(b),
        }
    }

    /// Decrypt one block in place.
    pub fn decrypt_block(&self, block: &mut [u8; 16]) {
        let b = aes::Block::from_mut_slice(block);
        match self {
            Aes::A128(c) => c.decrypt_block(b),
            Aes::A192(c) => c.decrypt_block(b),
            Aes::A256(c) => c.decrypt_block(b),
        }
    }
}

fn xor(a: &mut [u8; 16], b: &[u8]) {
    for (x, y) in a.iter_mut().zip(b) {
        *x ^= y;
    }
}

/// CBC-encrypt `data`, a whole number of blocks, in place.
///
/// # Panics
/// If `data` is not a multiple of 16 bytes.
pub fn cbc_encrypt_blocks(aes: &Aes, iv: &[u8; 16], data: &mut [u8]) {
    assert!(data.len().is_multiple_of(16), "CBC works on whole blocks");
    let mut prev = *iv;
    for chunk in data.chunks_mut(16) {
        xor(&mut prev, chunk);
        aes.encrypt_block(&mut prev);
        chunk.copy_from_slice(&prev);
    }
}

/// CBC-decrypt `data`, a whole number of blocks, in place (padding left as is).
///
/// # Panics
/// If `data` is not a multiple of 16 bytes.
pub fn cbc_decrypt_blocks(aes: &Aes, iv: &[u8; 16], data: &mut [u8]) {
    assert!(data.len().is_multiple_of(16), "CBC works on whole blocks");
    let mut prev = *iv;
    for chunk in data.chunks_mut(16) {
        let mut block: [u8; 16] = (&*chunk).try_into().expect("16 bytes");
        let saved = block;
        aes.decrypt_block(&mut block);
        xor(&mut block, &prev);
        chunk.copy_from_slice(&block);
        prev = saved;
    }
}

/// AES-CBC with PKCS #7 padding (RFC 5652 §6.3): always 1–16 bytes of
/// padding, so a whole-block plaintext gains a block.
#[must_use]
pub fn cbc_encrypt(aes: &Aes, iv: &[u8; 16], plain: &[u8]) -> Vec<u8> {
    let pad = 16 - plain.len() % 16;
    let mut data = Vec::with_capacity(plain.len() + pad);
    data.extend_from_slice(plain);
    data.extend(std::iter::repeat_n(pad as u8, pad));
    cbc_encrypt_blocks(aes, iv, &mut data);
    data
}

/// Undo [`cbc_encrypt`]: `None` if `cipher` is not whole blocks or its
/// padding is malformed. Not an integrity check — MAC the ciphertext first
/// (a padding error must not be told apart from a MAC failure).
#[must_use]
pub fn cbc_decrypt(aes: &Aes, iv: &[u8; 16], cipher: &[u8]) -> Option<Vec<u8>> {
    if cipher.is_empty() || !cipher.len().is_multiple_of(16) {
        return None;
    }
    let mut data = cipher.to_vec();
    cbc_decrypt_blocks(aes, iv, &mut data);
    let pad = *data.last()?;
    let n = usize::from(pad);
    if n == 0 || n > 16 || !data[data.len() - n..].iter().all(|&b| b == pad) {
        return None;
    }
    data.truncate(data.len() - n);
    Some(data)
}

/// RFC 3394 §2.2.3.1's default initial value.
const KW_IV: [u8; 8] = [0xa6; 8];

/// Wrap `key` (a multiple of 8 bytes, at least 16) under the key-encryption
/// key (RFC 3394 §2.2.1). `None` for a key of any other length.
#[must_use]
pub fn key_wrap(kek: &Aes, key: &[u8]) -> Option<Vec<u8>> {
    if key.len() < 16 || !key.len().is_multiple_of(8) {
        return None;
    }
    let n = key.len() / 8;
    let mut a = KW_IV;
    let mut r: Vec<[u8; 8]> = key.chunks(8).map(|c| c.try_into().expect("8 bytes")).collect();
    for j in 0..6 {
        for (i, ri) in r.iter_mut().enumerate() {
            let mut b = [0u8; 16];
            b[..8].copy_from_slice(&a);
            b[8..].copy_from_slice(ri);
            kek.encrypt_block(&mut b);
            let t = (n * j + i + 1) as u64;
            a.copy_from_slice(&b[..8]);
            for (x, y) in a.iter_mut().zip(t.to_be_bytes()) {
                *x ^= y;
            }
            ri.copy_from_slice(&b[8..]);
        }
    }
    let mut out = a.to_vec();
    for ri in r {
        out.extend_from_slice(&ri);
    }
    Some(out)
}

/// Unwrap a key wrapped by [`key_wrap`] (RFC 3394 §2.2.2), checking its
/// integrity value: `None` if it does not match (wrong key-encryption key or
/// altered data) or the input is not 24 or more bytes in 8-byte steps.
#[must_use]
pub fn key_unwrap(kek: &Aes, wrapped: &[u8]) -> Option<Vec<u8>> {
    if wrapped.len() < 24 || !wrapped.len().is_multiple_of(8) {
        return None;
    }
    let n = wrapped.len() / 8 - 1;
    let mut a: [u8; 8] = wrapped[..8].try_into().expect("8 bytes");
    let mut r: Vec<[u8; 8]> = wrapped[8..].chunks(8).map(|c| c.try_into().expect("8 bytes")).collect();
    for j in (0..6).rev() {
        for i in (0..n).rev() {
            let t = (n * j + i + 1) as u64;
            for (x, y) in a.iter_mut().zip(t.to_be_bytes()) {
                *x ^= y;
            }
            let mut b = [0u8; 16];
            b[..8].copy_from_slice(&a);
            b[8..].copy_from_slice(&r[i]);
            kek.decrypt_block(&mut b);
            a.copy_from_slice(&b[..8]);
            r[i].copy_from_slice(&b[8..]);
        }
    }
    // Constant time: how far the check got must not leak.
    if a.iter().zip(KW_IV).fold(0u8, |acc, (x, y)| acc | (x ^ y)) != 0 {
        return None;
    }
    Some(r.concat())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hex::{decode as unhex, encode as hex};

    fn aes(k: &str) -> Aes {
        Aes::new(&unhex(k).unwrap()).unwrap()
    }

    #[test]
    fn fips_197_block_vectors() {
        // FIPS 197 Appendix C.1 / C.2 / C.3.
        let pt = "00112233445566778899aabbccddeeff";
        for (k, ct) in [
            ("000102030405060708090a0b0c0d0e0f", "69c4e0d86a7b0430d8cdb78070b4c55a"),
            ("000102030405060708090a0b0c0d0e0f1011121314151617", "dda97ca4864cdfe06eaf70a0ec0d7191"),
            ("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f", "8ea2b7ca516745bfeafc49904b496089"),
        ] {
            let mut b: [u8; 16] = unhex(pt).unwrap().try_into().unwrap();
            aes(k).encrypt_block(&mut b);
            assert_eq!(hex(&b), ct);
            aes(k).decrypt_block(&mut b);
            assert_eq!(hex(&b), pt);
        }
        assert!(Aes::new(&[0; 15]).is_none() && Aes::new(&[0; 33]).is_none());
    }

    #[test]
    fn sp_800_38a_cbc_vectors() {
        // NIST SP 800-38A F.2.1 (CBC-AES128) and F.2.5 (CBC-AES256), all four blocks.
        let iv: [u8; 16] = unhex("000102030405060708090a0b0c0d0e0f").unwrap().try_into().unwrap();
        let pt = "6bc1bee22e409f96e93d7e117393172aae2d8a571e03ac9c9eb76fac45af8e5130c81c46a35ce411e5fbc1191a0a52eff69f2445df4f9b17ad2b417be66c3710";
        for (k, ct) in [
            (
                "2b7e151628aed2a6abf7158809cf4f3c",
                "7649abac8119b246cee98e9b12e9197d5086cb9b507219ee95db113a917678b273bed6b8e3c1743b7116e69e222295163ff1caa1681fac09120eca307586e1a7",
            ),
            (
                "603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff4",
                "f58c4c04d6e5f1ba779eabfb5f7bfbd69cfc4e967edb808d679f777bc6702c7d39f23369a9d9bacfa530e26304231461b2eb05e2c39be9fcda6c19078c6a9d1b",
            ),
        ] {
            let mut data = unhex(pt).unwrap();
            cbc_encrypt_blocks(&aes(k), &iv, &mut data);
            assert_eq!(hex(&data), ct);
            cbc_decrypt_blocks(&aes(k), &iv, &mut data);
            assert_eq!(hex(&data), pt);
        }
    }

    #[test]
    fn cbc_pkcs7_round_trips_and_rejects_bad_padding() {
        let k = aes("2b7e151628aed2a6abf7158809cf4f3c");
        let iv = [7u8; 16];
        for len in [0, 1, 15, 16, 17, 32, 100] {
            let plain: Vec<u8> = (0..len as u8).collect();
            let c = cbc_encrypt(&k, &iv, &plain);
            assert_eq!(c.len(), (len / 16 + 1) * 16, "always 1–16 bytes of padding");
            assert_eq!(cbc_decrypt(&k, &iv, &c).unwrap(), plain);
        }
        let c = cbc_encrypt(&k, &iv, b"0123456789");
        let mut bad_iv = iv;
        bad_iv[15] ^= 1; // flips the last plaintext byte: padding 6 -> 7
        assert!(cbc_decrypt(&k, &bad_iv, &c).is_none());
        assert!(cbc_decrypt(&k, &iv, &[]).is_none() && cbc_decrypt(&k, &iv, &[0; 15]).is_none());
    }

    #[test]
    fn rfc_3394_key_wrap_vectors() {
        // RFC 3394 §4.1–4.6: every KEK / key-data size combination.
        let kek = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let data = "00112233445566778899aabbccddeeff000102030405060708090a0b0c0d0e0f";
        for (kek_len, data_len, wrapped) in [
            (16, 16, "1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5"),
            (24, 16, "96778b25ae6ca435f92b5b97c050aed2468ab8a17ad84e5d"),
            (32, 16, "64e8c3f9ce0f5ba263e9777905818a2a93c8191e7d6e8ae7"),
            (24, 24, "031d33264e15d33268f24ec260743edce1c6c7ddee725a936ba814915c6762d2"),
            (32, 24, "a8f9bc1612c68b3ff6e6f4fbe30e71e4769c8b80a32cb8958cd5d17d6b254da1"),
            (32, 32, "28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43bfb988b9b7a02dd21"),
        ] {
            let k = aes(&kek[..kek_len * 2]);
            let d = unhex(&data[..data_len * 2]).unwrap();
            assert_eq!(hex(&key_wrap(&k, &d).unwrap()), wrapped);
            assert_eq!(key_unwrap(&k, &unhex(wrapped).unwrap()).unwrap(), d);
        }
        let k = aes(&kek[..32]);
        let mut w = key_wrap(&k, &[9; 16]).unwrap();
        w[10] ^= 1;
        assert!(key_unwrap(&k, &w).is_none(), "integrity check");
        assert!(key_unwrap(&aes(&kek[..48]), &key_wrap(&k, &[9; 16]).unwrap()).is_none(), "wrong KEK");
        assert!(key_wrap(&k, &[0; 8]).is_none() && key_wrap(&k, &[0; 20]).is_none());
        assert!(key_unwrap(&k, &[0; 16]).is_none() && key_unwrap(&k, &[0; 25]).is_none());
    }
}
