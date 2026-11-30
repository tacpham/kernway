//! JSON Web Encryption (RFC 7516) in the compact, general JSON and flattened
//! JSON serializations, with additional authenticated data, unprotected and
//! per-recipient headers, several recipients and `zip: DEF` (feature `jwe`).
//!
//! | `alg` (key management) | key |
//! |---|---|
//! | `dir` | `oct`, the content key itself |
//! | `A128KW` / `A192KW` / `A256KW` (RFC 3394 key wrap) | `oct` 16 / 24 / 32 bytes |
//! | `A128GCMKW` / `A256GCMKW` | `oct` 16 / 32 bytes |
//! | `PBES2-HS256+A128KW` / `-HS384+A192KW` / `-HS512+A256KW` | `oct`: the password |
//!
//! | `enc` (content) | |
//! |---|---|
//! | `A128CBC-HS256` / `A192CBC-HS384` / `A256CBC-HS512` | AES-CBC + HMAC (RFC 7518 §5.2) |
//! | `A128GCM` / `A256GCM` | AES-GCM (*ring*) |
//!
//! Not provided, and refused as unsupported: RSA (`RSA1_5`, `RSA-OAEP*` —
//! *ring* does not decrypt RSA), ECDH-ES (*ring* agrees only with ephemeral
//! keys, so a recipient's static key cannot be used), and the 192-bit GCM
//! variants (not in *ring*).
//!
//! A decrypter names the algorithms it accepts ([`Jwe::decrypt`](crate::jose::jwe::Jwe::decrypt)); anything
//! else is refused before the key is touched. Every failure after that —
//! a wrong key, an altered key, header, IV, ciphertext or tag, bad padding —
//! is the one [`JoseError::DecryptionFailed`], and the CBC padding is only
//! looked at once the MAC has verified. Checked against RFC 7520 §5 and
//! RFC 7518 Appendix B.

use std::io::{Read, Write};

use kernway_codec::aes::{self, Aes};
use kernway_codec::digest::{constant_time_eq, Alg as Hash};
use ring::aead;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Map, Value};

use super::{b64, bad, JoseError, Jwk, Result, REGISTERED};
use crate::token::b64url_encode;

/// The most PBES2 iterations a JWE may ask a decrypter to run: `p2c` is the
/// sender's to choose, so it is bounded (each one is an HMAC per derived block).
pub const PBES2_MAX_COUNT: u32 = 1_000_000;

/// PBES2 iterations when encrypting without a `p2c` header (OWASP's figure
/// for PBKDF2-HMAC-SHA256).
pub const PBES2_DEFAULT_COUNT: u32 = 600_000;

/// The most a `zip: DEF` plaintext may inflate to (a decompression bomb is
/// refused, not expanded).
pub const MAX_INFLATED: usize = 16 << 20;

/// A key management algorithm (RFC 7518 §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyAlg {
    /// The shared key is the content key.
    Dir,
    /// AES Key Wrap, 128-bit key.
    A128Kw,
    /// AES Key Wrap, 192-bit key.
    A192Kw,
    /// AES Key Wrap, 256-bit key.
    A256Kw,
    /// AES-GCM key wrap, 128-bit key.
    A128GcmKw,
    /// AES-GCM key wrap, 256-bit key.
    A256GcmKw,
    /// PBES2 with HMAC SHA-256 and A128KW.
    Pbes2Hs256A128Kw,
    /// PBES2 with HMAC SHA-384 and A192KW.
    Pbes2Hs384A192Kw,
    /// PBES2 with HMAC SHA-512 and A256KW.
    Pbes2Hs512A256Kw,
}

impl KeyAlg {
    const ALL: [KeyAlg; 9] = [
        KeyAlg::Dir,
        KeyAlg::A128Kw,
        KeyAlg::A192Kw,
        KeyAlg::A256Kw,
        KeyAlg::A128GcmKw,
        KeyAlg::A256GcmKw,
        KeyAlg::Pbes2Hs256A128Kw,
        KeyAlg::Pbes2Hs384A192Kw,
        KeyAlg::Pbes2Hs512A256Kw,
    ];

    /// The `alg` header value.
    pub fn name(self) -> &'static str {
        match self {
            KeyAlg::Dir => "dir",
            KeyAlg::A128Kw => "A128KW",
            KeyAlg::A192Kw => "A192KW",
            KeyAlg::A256Kw => "A256KW",
            KeyAlg::A128GcmKw => "A128GCMKW",
            KeyAlg::A256GcmKw => "A256GCMKW",
            KeyAlg::Pbes2Hs256A128Kw => "PBES2-HS256+A128KW",
            KeyAlg::Pbes2Hs384A192Kw => "PBES2-HS384+A192KW",
            KeyAlg::Pbes2Hs512A256Kw => "PBES2-HS512+A256KW",
        }
    }

    /// Parse an `alg` header value.
    pub fn from_name(name: &str) -> Result<KeyAlg> {
        KeyAlg::ALL.into_iter().find(|a| a.name() == name).ok_or_else(|| JoseError::UnsupportedAlg(name.into()))
    }

    /// The key-encryption key length (`None`: a password or the content key).
    fn kek_len(self) -> Option<usize> {
        match self {
            KeyAlg::A128Kw | KeyAlg::A128GcmKw => Some(16),
            KeyAlg::A192Kw => Some(24),
            KeyAlg::A256Kw | KeyAlg::A256GcmKw => Some(32),
            KeyAlg::Dir | KeyAlg::Pbes2Hs256A128Kw | KeyAlg::Pbes2Hs384A192Kw | KeyAlg::Pbes2Hs512A256Kw => None,
        }
    }

    fn pbes2(self) -> Option<(Hash, usize)> {
        match self {
            KeyAlg::Pbes2Hs256A128Kw => Some((Hash::Sha256, 16)),
            KeyAlg::Pbes2Hs384A192Kw => Some((Hash::Sha384, 24)),
            KeyAlg::Pbes2Hs512A256Kw => Some((Hash::Sha512, 32)),
            _ => None,
        }
    }
}

/// A content encryption algorithm (RFC 7518 §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Enc {
    /// AES-128-CBC + HMAC SHA-256 (truncated to 128 bits).
    A128CbcHs256,
    /// AES-192-CBC + HMAC SHA-384 (truncated to 192 bits).
    A192CbcHs384,
    /// AES-256-CBC + HMAC SHA-512 (truncated to 256 bits).
    A256CbcHs512,
    /// AES-128-GCM.
    A128Gcm,
    /// AES-256-GCM.
    A256Gcm,
}

impl Enc {
    const ALL: [Enc; 5] = [Enc::A128CbcHs256, Enc::A192CbcHs384, Enc::A256CbcHs512, Enc::A128Gcm, Enc::A256Gcm];

    /// The `enc` header value.
    pub fn name(self) -> &'static str {
        match self {
            Enc::A128CbcHs256 => "A128CBC-HS256",
            Enc::A192CbcHs384 => "A192CBC-HS384",
            Enc::A256CbcHs512 => "A256CBC-HS512",
            Enc::A128Gcm => "A128GCM",
            Enc::A256Gcm => "A256GCM",
        }
    }

    /// Parse an `enc` header value.
    pub fn from_name(name: &str) -> Result<Enc> {
        Enc::ALL.into_iter().find(|e| e.name() == name).ok_or_else(|| JoseError::UnsupportedAlg(name.into()))
    }

    /// The content key length in bytes.
    pub fn key_len(self) -> usize {
        match self {
            Enc::A128Gcm => 16,
            Enc::A128CbcHs256 | Enc::A256Gcm => 32,
            Enc::A192CbcHs384 => 48,
            Enc::A256CbcHs512 => 64,
        }
    }

    fn iv_len(self) -> usize {
        match self {
            Enc::A128Gcm | Enc::A256Gcm => 12,
            _ => 16,
        }
    }

    fn hmac(self) -> Option<Hash> {
        match self {
            Enc::A128CbcHs256 => Some(Hash::Sha256),
            Enc::A192CbcHs384 => Some(Hash::Sha384),
            Enc::A256CbcHs512 => Some(Hash::Sha512),
            Enc::A128Gcm | Enc::A256Gcm => None,
        }
    }

    /// Encrypt; `(ciphertext, tag)`.
    fn seal(self, cek: &[u8], iv: &[u8], aad: &[u8], plain: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        match self.hmac() {
            None => gcm_seal(cek, iv, aad, plain),
            Some(h) => {
                let (mac_key, enc_key) = cek.split_at(cek.len() / 2);
                let aes = Aes::new(enc_key).ok_or_else(|| bad("content key length"))?;
                let iv: &[u8; 16] = iv.try_into().map_err(|_| bad("the IV is 16 bytes"))?;
                let e = aes::cbc_encrypt(&aes, iv, plain);
                let tag = cbc_hmac_tag(h, mac_key, aad, iv, &e);
                Ok((e, tag))
            }
        }
    }

    /// Decrypt; every failure is `DecryptionFailed`.
    fn open(self, cek: &[u8], iv: &[u8], aad: &[u8], cipher: &[u8], tag: &[u8]) -> Result<Vec<u8>> {
        match self.hmac() {
            None => gcm_open(cek, iv, aad, cipher, tag),
            Some(h) => {
                let (mac_key, enc_key) = cek.split_at(cek.len() / 2);
                let iv: &[u8; 16] = iv.try_into().map_err(|_| JoseError::DecryptionFailed)?;
                // The MAC first: the padding of an unauthenticated ciphertext is never examined.
                if !constant_time_eq(&cbc_hmac_tag(h, mac_key, aad, iv, cipher), tag) {
                    return Err(JoseError::DecryptionFailed);
                }
                let aes = Aes::new(enc_key).ok_or(JoseError::DecryptionFailed)?;
                aes::cbc_decrypt(&aes, iv, cipher).ok_or(JoseError::DecryptionFailed)
            }
        }
    }
}

/// RFC 7518 §5.2.2.1: HMAC over `A || IV || E || AL`, truncated to the MAC key's length.
fn cbc_hmac_tag(h: Hash, mac_key: &[u8], aad: &[u8], iv: &[u8], e: &[u8]) -> Vec<u8> {
    let al = (aad.len() as u64 * 8).to_be_bytes();
    let mut m = Vec::with_capacity(aad.len() + iv.len() + e.len() + 8);
    for part in [aad, iv, e, &al[..]] {
        m.extend_from_slice(part);
    }
    let mut t = h.hmac(mac_key, &m);
    t.truncate(mac_key.len());
    t
}

fn gcm_key(key: &[u8]) -> Result<aead::LessSafeKey> {
    let alg = match key.len() {
        16 => &aead::AES_128_GCM,
        32 => &aead::AES_256_GCM,
        n => return Err(JoseError::UnsupportedAlg(format!("AES-GCM with a {}-bit key", n * 8))),
    };
    Ok(aead::LessSafeKey::new(aead::UnboundKey::new(alg, key).map_err(|_| bad("AES-GCM key"))?))
}

fn gcm_seal(key: &[u8], iv: &[u8], aad: &[u8], plain: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
    let nonce = aead::Nonce::try_assume_unique_for_key(iv).map_err(|_| bad("the AES-GCM IV is 12 bytes"))?;
    let mut data = plain.to_vec();
    let tag = gcm_key(key)?.seal_in_place_separate_tag(nonce, aead::Aad::from(aad), &mut data).map_err(|_| bad("AES-GCM seal"))?;
    Ok((data, tag.as_ref().to_vec()))
}

fn gcm_open(key: &[u8], iv: &[u8], aad: &[u8], cipher: &[u8], tag: &[u8]) -> Result<Vec<u8>> {
    let nonce = aead::Nonce::try_assume_unique_for_key(iv).map_err(|_| JoseError::DecryptionFailed)?;
    if tag.len() != 16 {
        return Err(JoseError::DecryptionFailed);
    }
    let mut data = Vec::with_capacity(cipher.len() + 16);
    data.extend_from_slice(cipher);
    data.extend_from_slice(tag);
    let n = gcm_key(key).map_err(|_| JoseError::DecryptionFailed)?.open_in_place(nonce, aead::Aad::from(aad), &mut data).map_err(|_| JoseError::DecryptionFailed)?.len();
    data.truncate(n);
    Ok(data)
}

fn random(n: usize) -> Result<Vec<u8>> {
    let mut v = vec![0u8; n];
    SystemRandom::new().fill(&mut v).map_err(|_| bad("the system RNG failed"))?;
    Ok(v)
}

/// PBES2's key-encryption key (RFC 7518 §4.8.1.1): the salt is `alg || 0x00 || p2s`.
fn pbes2_kek(alg: KeyAlg, password: &[u8], p2s: &[u8], p2c: u32) -> Vec<u8> {
    let (h, len) = alg.pbes2().expect("a PBES2 algorithm");
    let mut salt = alg.name().as_bytes().to_vec();
    salt.push(0);
    salt.extend_from_slice(p2s);
    let mut kek = vec![0u8; len];
    h.pbkdf2(password, &salt, p2c, &mut kek);
    kek
}

fn header_b64(h: &Map<String, Value>, k: &str) -> Result<Option<Vec<u8>>> {
    match h.get(k) {
        None => Ok(None),
        Some(Value::String(s)) => b64(s, k).map(Some),
        Some(_) => Err(bad(format!("{k} is a base64url string"))),
    }
}

fn header_p2c(h: &Map<String, Value>) -> Result<Option<u32>> {
    match h.get("p2c") {
        None => Ok(None),
        Some(v) => v.as_u64().and_then(|n| u32::try_from(n).ok()).filter(|&n| n >= 1).map(Some).ok_or_else(|| bad("p2c is a positive integer")),
    }
}

/// One recipient of a JWE: its header and the content key encrypted to it.
#[derive(Debug, Clone, PartialEq)]
pub struct JweRecipient {
    /// The per-recipient unprotected header, if any.
    pub header: Option<Map<String, Value>>,
    /// The encrypted content key (empty for `dir`).
    pub encrypted_key: Vec<u8>,
}

/// Who a JWE is encrypted to.
#[derive(Debug, Clone)]
pub struct Recipient<'a> {
    /// The recipient's key (an `oct` secret, or the password for PBES2).
    pub key: &'a Jwk,
    /// How the content key reaches them.
    pub alg: KeyAlg,
    /// Per-recipient unprotected header members. PBES2's `p2s` / `p2c` and
    /// AES-GCM key wrap's `iv` are taken from the JOSE header when present
    /// (random / [`PBES2_DEFAULT_COUNT`] otherwise).
    pub header: Option<Map<String, Value>>,
}

/// How [`Jwe::encrypt`] lays the JWE out. The defaults give the usual
/// single-recipient token: a protected header holding `alg`, `kid`, `enc`
/// (and `zip`), fresh random content key and IV.
#[derive(Debug, Clone, Default)]
pub struct EncryptOptions {
    /// The protected header, exactly as encoded (JSON text). When set, every
    /// header member is the caller's: nothing is added to it, so key
    /// management parameters (`iv`, `tag`, `p2s`, `p2c`) not in some header
    /// go to the recipient's unprotected one.
    pub protected: Option<String>,
    /// The shared unprotected header.
    pub unprotected: Option<Map<String, Value>>,
    /// Additional authenticated data (JSON serializations only).
    pub aad: Option<Vec<u8>>,
    /// Compress the plaintext (`zip: DEF`, raw DEFLATE) before encryption.
    pub zip: bool,
    /// The content key — only to reproduce a test vector.
    pub cek: Option<Vec<u8>>,
    /// The content IV — only to reproduce a test vector. Reusing an IV under
    /// the same key breaks AES-GCM.
    pub iv: Option<Vec<u8>>,
}

/// A JSON Web Encryption: protected content and its recipients.
#[derive(Debug, Clone, PartialEq)]
pub struct Jwe {
    /// The protected header as sent (base64url), if any.
    pub protected: Option<String>,
    /// The shared unprotected header, if any.
    pub unprotected: Option<Map<String, Value>>,
    /// The recipients.
    pub recipients: Vec<JweRecipient>,
    /// Additional authenticated data, if any.
    pub aad: Option<Vec<u8>>,
    /// The initialization vector.
    pub iv: Vec<u8>,
    /// The ciphertext.
    pub ciphertext: Vec<u8>,
    /// The authentication tag.
    pub tag: Vec<u8>,
}

/// The secret of an `oct` key fit for `alg`.
fn secret(key: &Jwk, alg: KeyAlg, enc: Enc) -> Result<&[u8]> {
    if key.use_.as_deref().is_some_and(|u| u != "enc") {
        return Err(JoseError::KeyMismatch("the key is not for encryption".into()));
    }
    // A key bound to an algorithm: for `dir` the binding names the content encryption.
    if let Some(a) = &key.alg {
        if a != alg.name() && !(alg == KeyAlg::Dir && a == enc.name()) {
            return Err(JoseError::KeyMismatch(format!("the key is for {a}")));
        }
    }
    let s = key.oct_secret().ok_or_else(|| JoseError::KeyMismatch(format!("{} needs an oct key", alg.name())))?;
    let want = match alg {
        KeyAlg::Dir => Some(enc.key_len()),
        _ => alg.kek_len(),
    };
    match want {
        Some(n) if s.len() != n => Err(JoseError::KeyMismatch(format!("{} needs a {}-byte key", alg.name(), n))),
        _ => Ok(s),
    }
}

fn joint(parts: [Option<&Map<String, Value>>; 3]) -> Result<Map<String, Value>> {
    let mut out = Map::new();
    for h in parts.into_iter().flatten() {
        for (k, v) in h {
            if out.insert(k.clone(), v.clone()).is_some() {
                return Err(bad(format!("header parameter {k} appears twice")));
            }
        }
    }
    Ok(out)
}

fn deflate(data: &[u8]) -> Result<Vec<u8>> {
    let mut z = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
    z.write_all(data).and_then(|()| z.finish()).map_err(|e| bad(format!("deflate: {e}")))
}

fn inflate(data: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut z = flate2::read::DeflateDecoder::new(data).take(MAX_INFLATED as u64 + 1);
    z.read_to_end(&mut out).map_err(|_| JoseError::DecryptionFailed)?;
    if out.len() > MAX_INFLATED {
        return Err(bad(format!("the plaintext inflates past {MAX_INFLATED} bytes")));
    }
    Ok(out)
}

impl Jwe {
    /// Encrypt `plaintext` with `enc` to `recipients`.
    pub fn encrypt(plaintext: &[u8], enc: Enc, recipients: &[Recipient<'_>], opts: EncryptOptions) -> Result<Jwe> {
        let Some(first) = recipients.first() else { return Err(bad("a JWE needs a recipient")) };
        if recipients.len() > 1 && recipients.iter().any(|r| r.alg == KeyAlg::Dir) {
            return Err(bad("dir is the only recipient's key"));
        }
        let given = opts.protected.is_some();
        let mut protected: Map<String, Value> = match &opts.protected {
            Some(p) => match serde_json::from_str(p) {
                Ok(Value::Object(o)) => o,
                _ => return Err(bad("the protected header is a JSON object")),
            },
            None => {
                // What no unprotected header already says.
                let elsewhere = |k: &str| opts.unprotected.as_ref().is_some_and(|u| u.contains_key(k)) || (recipients.len() == 1 && first.header.as_ref().is_some_and(|h| h.contains_key(k)));
                let mut p = Map::new();
                if recipients.len() == 1 {
                    if !elsewhere("alg") {
                        p.insert("alg".into(), first.alg.name().into());
                    }
                    if let (Some(kid), false) = (&first.key.kid, elsewhere("kid")) {
                        p.insert("kid".into(), kid.clone().into());
                    }
                }
                if !elsewhere("enc") {
                    p.insert("enc".into(), enc.name().into());
                }
                if opts.zip {
                    p.insert("zip".into(), "DEF".into());
                }
                p
            }
        };
        let zip = match protected.get("zip") {
            None => false,
            Some(z) if z == "DEF" => true,
            Some(z) => return Err(JoseError::UnsupportedAlg(format!("zip {z}"))),
        };
        if zip != opts.zip {
            return Err(bad("zip: DEF belongs in the protected header"));
        }

        let cek = match (first.alg, &opts.cek) {
            (KeyAlg::Dir, Some(_)) => return Err(bad("with dir the key is the content key")),
            (KeyAlg::Dir, None) => secret(first.key, KeyAlg::Dir, enc)?.to_vec(),
            (_, Some(c)) if c.len() != enc.key_len() => return Err(bad(format!("{} needs a {}-byte content key", enc.name(), enc.key_len()))),
            (_, Some(c)) => c.clone(),
            (_, None) => random(enc.key_len())?,
        };

        // Key management: each recipient's encrypted key, and the parameters
        // it produced that no header holds yet.
        let mut out = Vec::with_capacity(recipients.len());
        for r in recipients {
            let h = joint([Some(&protected), opts.unprotected.as_ref(), r.header.as_ref()])?;
            match h.get("alg").and_then(Value::as_str) {
                Some(a) if a == r.alg.name() => {}
                Some(a) => return Err(bad(format!("the header says alg {a}, the recipient {}", r.alg.name()))),
                None => return Err(bad("no header holds alg")),
            }
            if h.get("enc").and_then(Value::as_str) != Some(enc.name()) {
                return Err(bad("the header must name this enc"));
            }
            let s = secret(r.key, r.alg, enc)?;
            let mut params = Map::new();
            let encrypted_key = match r.alg {
                KeyAlg::Dir => Vec::new(),
                KeyAlg::A128Kw | KeyAlg::A192Kw | KeyAlg::A256Kw => aes::key_wrap(&Aes::new(s).expect("checked length"), &cek).ok_or_else(|| bad("key wrap"))?,
                KeyAlg::A128GcmKw | KeyAlg::A256GcmKw => {
                    let iv = match header_b64(&h, "iv")? {
                        Some(iv) => iv,
                        None => {
                            let iv = random(12)?;
                            params.insert("iv".into(), b64url_encode(&iv).into());
                            iv
                        }
                    };
                    let (wrapped, tag) = gcm_seal(s, &iv, &[], &cek)?;
                    match header_b64(&h, "tag")? {
                        Some(t) if t != tag => return Err(bad("the header's tag is not this key wrap's")),
                        Some(_) => {}
                        None => {
                            params.insert("tag".into(), b64url_encode(&tag).into());
                        }
                    }
                    wrapped
                }
                KeyAlg::Pbes2Hs256A128Kw | KeyAlg::Pbes2Hs384A192Kw | KeyAlg::Pbes2Hs512A256Kw => {
                    let p2s = match header_b64(&h, "p2s")? {
                        Some(p) if p.len() < 8 => return Err(bad("p2s is at least 8 bytes")),
                        Some(p) => p,
                        None => {
                            let p = random(16)?;
                            params.insert("p2s".into(), b64url_encode(&p).into());
                            p
                        }
                    };
                    let p2c = match header_p2c(&h)? {
                        Some(c) => c,
                        None => {
                            params.insert("p2c".into(), PBES2_DEFAULT_COUNT.into());
                            PBES2_DEFAULT_COUNT
                        }
                    };
                    let kek = pbes2_kek(r.alg, s, &p2s, p2c);
                    aes::key_wrap(&Aes::new(&kek).expect("derived length"), &cek).ok_or_else(|| bad("key wrap"))?
                }
            };
            out.push((r.header.clone(), encrypted_key, params));
        }
        let recipients: Vec<JweRecipient> = if !given && out.len() == 1 {
            // The default single-recipient layout protects everything.
            let (header, encrypted_key, params) = out.pop().expect("one");
            protected.extend(params);
            vec![JweRecipient { header, encrypted_key }]
        } else {
            out.into_iter()
                .map(|(header, encrypted_key, params)| {
                    let header = match (header, params.is_empty()) {
                        (h, true) => h,
                        (h, false) => Some(h.unwrap_or_default().into_iter().chain(params).collect()),
                    };
                    JweRecipient { header, encrypted_key }
                })
                .collect()
        };

        let protected = match (opts.protected, protected.is_empty()) {
            (Some(p), _) => Some(b64url_encode(p.as_bytes())),
            (None, true) => None,
            (None, false) => Some(b64url_encode(Value::Object(protected).to_string().as_bytes())),
        };
        let iv = match opts.iv {
            Some(iv) if iv.len() != enc.iv_len() => return Err(bad(format!("{} needs a {}-byte IV", enc.name(), enc.iv_len()))),
            Some(iv) => iv,
            None => random(enc.iv_len())?,
        };
        let mut jwe = Jwe { protected, unprotected: opts.unprotected, recipients, aad: opts.aad, iv, ciphertext: Vec::new(), tag: Vec::new() };
        let plain = if zip { deflate(plaintext)? } else { plaintext.to_vec() };
        let (c, t) = enc.seal(&cek, &jwe.iv, jwe.aad_input().as_bytes(), &plain)?;
        jwe.ciphertext = c;
        jwe.tag = t;
        Ok(jwe)
    }

    /// RFC 7516 §5.1 step 14: `ASCII(protected [|| '.' || base64url(aad)])`.
    fn aad_input(&self) -> String {
        let mut s = self.protected.clone().unwrap_or_default();
        if let Some(a) = &self.aad {
            s.push('.');
            s.push_str(&b64url_encode(a));
        }
        s
    }

    /// The protected header, parsed.
    pub fn protected_header(&self) -> Result<Map<String, Value>> {
        match &self.protected {
            None => Ok(Map::new()),
            Some(p) => match serde_json::from_slice(&b64(p, "protected header")?) {
                Ok(Value::Object(o)) => Ok(o),
                _ => Err(bad("the protected header is not a JSON object")),
            },
        }
    }

    /// Recipient `index`'s JOSE header: the protected, shared and
    /// per-recipient members, which must not overlap (RFC 7516 §7.2.1).
    pub fn joint_header(&self, index: usize) -> Result<Map<String, Value>> {
        let r = self.recipients.get(index).ok_or_else(|| bad("no such recipient"))?;
        joint([Some(&self.protected_header()?), self.unprotected.as_ref(), r.header.as_ref()])
    }

    /// Decrypt with `key`: the recipient whose `kid` matches the key's (or
    /// each recipient in turn when either has none), accepting only the
    /// `algs` and `encs` named. The plaintext is only returned authenticated.
    pub fn decrypt(&self, key: &Jwk, algs: &[KeyAlg], encs: &[Enc]) -> Result<Vec<u8>> {
        let mut last = JoseError::DecryptionFailed;
        for i in 0..self.recipients.len() {
            let kid = self.joint_header(i)?.get("kid").and_then(Value::as_str).map(String::from);
            if let (Some(a), Some(b)) = (&kid, &key.kid) {
                if a != b {
                    continue;
                }
            }
            match self.decrypt_recipient(i, key, algs, encs) {
                Ok(p) => return Ok(p),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Decrypt as recipient `index` with `key`, accepting only the `algs` and `encs` named.
    pub fn decrypt_recipient(&self, index: usize, key: &Jwk, algs: &[KeyAlg], encs: &[Enc]) -> Result<Vec<u8>> {
        let h = self.joint_header(index)?;
        let protected = self.protected_header()?;
        if self.unprotected.as_ref().is_some_and(|u| u.contains_key("crit") || u.contains_key("zip"))
            || self.recipients[index].header.as_ref().is_some_and(|u| u.contains_key("crit") || u.contains_key("zip"))
        {
            return Err(JoseError::Critical("crit and zip must be protected".into()));
        }
        if let Some(crit) = protected.get("crit") {
            // No extension is understood: any listed one is refused (RFC 7516 §4.1.13).
            let names = crit.as_array().filter(|a| !a.is_empty()).ok_or_else(|| JoseError::Critical("crit is a non-empty array".into()))?;
            let n = names[0].as_str().ok_or_else(|| JoseError::Critical("crit lists names".into()))?;
            return Err(JoseError::Critical(if REGISTERED.contains(&n) { format!("{n} is a registered parameter") } else { format!("extension {n} not understood") }));
        }
        let alg_name = h.get("alg").and_then(Value::as_str).ok_or_else(|| bad("the header has no alg"))?;
        let enc_name = h.get("enc").and_then(Value::as_str).ok_or_else(|| bad("the header has no enc"))?;
        let alg = KeyAlg::from_name(alg_name)?;
        let enc = Enc::from_name(enc_name)?;
        if !algs.contains(&alg) {
            return Err(JoseError::AlgNotAllowed(alg_name.into()));
        }
        if !encs.contains(&enc) {
            return Err(JoseError::AlgNotAllowed(enc_name.into()));
        }
        let zip = match protected.get("zip") {
            None => false,
            Some(z) if z == "DEF" => true,
            Some(z) => return Err(JoseError::UnsupportedAlg(format!("zip {z}"))),
        };
        let s = secret(key, alg, enc)?;
        let ek = &self.recipients[index].encrypted_key;
        let cek = match alg {
            KeyAlg::Dir if ek.is_empty() => s.to_vec(),
            KeyAlg::Dir => return Err(bad("dir carries no encrypted key")),
            KeyAlg::A128Kw | KeyAlg::A192Kw | KeyAlg::A256Kw => aes::key_unwrap(&Aes::new(s).expect("checked length"), ek).ok_or(JoseError::DecryptionFailed)?,
            KeyAlg::A128GcmKw | KeyAlg::A256GcmKw => {
                let iv = header_b64(&h, "iv")?.ok_or_else(|| bad("AES-GCM key wrap needs iv"))?;
                let tag = header_b64(&h, "tag")?.ok_or_else(|| bad("AES-GCM key wrap needs tag"))?;
                gcm_open(s, &iv, &[], ek, &tag)?
            }
            KeyAlg::Pbes2Hs256A128Kw | KeyAlg::Pbes2Hs384A192Kw | KeyAlg::Pbes2Hs512A256Kw => {
                let p2s = header_b64(&h, "p2s")?.filter(|p| p.len() >= 8).ok_or_else(|| bad("PBES2 needs p2s of at least 8 bytes"))?;
                let p2c = header_p2c(&h)?.ok_or_else(|| bad("PBES2 needs p2c"))?;
                if p2c > PBES2_MAX_COUNT {
                    return Err(bad(format!("p2c {p2c} is above {PBES2_MAX_COUNT}")));
                }
                aes::key_unwrap(&Aes::new(&pbes2_kek(alg, s, &p2s, p2c)).expect("derived length"), ek).ok_or(JoseError::DecryptionFailed)?
            }
        };
        if cek.len() != enc.key_len() {
            return Err(JoseError::DecryptionFailed);
        }
        if self.iv.len() != enc.iv_len() {
            return Err(JoseError::DecryptionFailed);
        }
        let plain = enc.open(&cek, &self.iv, self.aad_input().as_bytes(), &self.ciphertext, &self.tag)?;
        if zip {
            inflate(&plain)
        } else {
            Ok(plain)
        }
    }

    /// The compact serialization: one recipient, everything in the
    /// protected header, no AAD.
    pub fn to_compact(&self) -> Result<String> {
        let [r] = self.recipients.as_slice() else { return Err(bad("the compact form has one recipient")) };
        if self.unprotected.is_some() || r.header.is_some() || self.aad.is_some() {
            return Err(bad("the compact form has no unprotected header and no AAD"));
        }
        let p = self.protected.as_deref().ok_or_else(|| bad("the compact form needs a protected header"))?;
        Ok(format!("{p}.{}.{}.{}.{}", b64url_encode(&r.encrypted_key), b64url_encode(&self.iv), b64url_encode(&self.ciphertext), b64url_encode(&self.tag)))
    }

    fn shared_json(&self, o: &mut Map<String, Value>) {
        if let Some(p) = &self.protected {
            o.insert("protected".into(), p.clone().into());
        }
        if let Some(u) = &self.unprotected {
            o.insert("unprotected".into(), Value::Object(u.clone()));
        }
        if let Some(a) = &self.aad {
            o.insert("aad".into(), b64url_encode(a).into());
        }
        o.insert("iv".into(), b64url_encode(&self.iv).into());
        o.insert("ciphertext".into(), b64url_encode(&self.ciphertext).into());
        o.insert("tag".into(), b64url_encode(&self.tag).into());
    }

    fn recipient_json(r: &JweRecipient, o: &mut Map<String, Value>) {
        if let Some(h) = &r.header {
            o.insert("header".into(), Value::Object(h.clone()));
        }
        if !r.encrypted_key.is_empty() {
            o.insert("encrypted_key".into(), b64url_encode(&r.encrypted_key).into());
        }
    }

    /// The general JSON serialization.
    pub fn to_json(&self) -> Value {
        let mut o = Map::new();
        self.shared_json(&mut o);
        let rs = self
            .recipients
            .iter()
            .map(|r| {
                let mut m = Map::new();
                Jwe::recipient_json(r, &mut m);
                Value::Object(m)
            })
            .collect();
        o.insert("recipients".into(), Value::Array(rs));
        Value::Object(o)
    }

    /// The flattened JSON serialization (one recipient).
    pub fn to_json_flattened(&self) -> Result<Value> {
        let [r] = self.recipients.as_slice() else { return Err(bad("the flattened form has one recipient")) };
        let mut o = Map::new();
        self.shared_json(&mut o);
        Jwe::recipient_json(r, &mut o);
        Ok(Value::Object(o))
    }

    /// Parse the compact serialization.
    pub fn from_compact(token: &str) -> Result<Jwe> {
        let parts: Vec<&str> = token.split('.').collect();
        let [p, k, iv, c, t] = parts.as_slice() else { return Err(bad("compact form is header.key.iv.ciphertext.tag")) };
        if p.is_empty() {
            return Err(bad("the compact form needs a protected header"));
        }
        let jwe = Jwe {
            protected: Some((*p).to_string()),
            unprotected: None,
            recipients: vec![JweRecipient { header: None, encrypted_key: b64(k, "encrypted key")? }],
            aad: None,
            iv: b64(iv, "iv")?,
            ciphertext: b64(c, "ciphertext")?,
            tag: b64(t, "tag")?,
        };
        jwe.protected_header()?;
        Ok(jwe)
    }

    /// Parse the general or flattened JSON serialization.
    pub fn from_json(json: &[u8]) -> Result<Jwe> {
        let v: Value = serde_json::from_slice(json).map_err(|e| bad(e.to_string()))?;
        let o = v.as_object().ok_or_else(|| bad("a JWE JSON serialization is an object"))?;
        let s = |k: &str| -> Result<Option<&str>> {
            match o.get(k) {
                None => Ok(None),
                Some(Value::String(s)) => Ok(Some(s)),
                Some(_) => Err(bad(format!("{k} is a string"))),
            }
        };
        let obj = |m: &Map<String, Value>, k: &str| -> Result<Option<Map<String, Value>>> {
            match m.get(k) {
                None => Ok(None),
                Some(Value::Object(h)) => Ok(Some(h.clone())),
                Some(_) => Err(bad(format!("{k} is an object"))),
            }
        };
        let recipient = |m: &Map<String, Value>| -> Result<JweRecipient> {
            let encrypted_key = match m.get("encrypted_key") {
                None => Vec::new(),
                Some(Value::String(k)) => b64(k, "encrypted_key")?,
                Some(_) => return Err(bad("encrypted_key is a string")),
            };
            Ok(JweRecipient { header: obj(m, "header")?, encrypted_key })
        };
        let recipients = match o.get("recipients") {
            Some(Value::Array(list)) => {
                if o.contains_key("header") || o.contains_key("encrypted_key") {
                    return Err(bad("general and flattened members mixed"));
                }
                list.iter().map(|r| r.as_object().ok_or_else(|| bad("a recipient is an object")).and_then(recipient)).collect::<Result<Vec<_>>>()?
            }
            Some(_) => return Err(bad("recipients is an array")),
            None => vec![recipient(o)?],
        };
        if recipients.is_empty() {
            return Err(bad("no recipient"));
        }
        let need = |k: &str| -> Result<Vec<u8>> { b64(s(k)?.ok_or_else(|| bad(format!("a JWE needs {k}")))?, k) };
        let jwe = Jwe {
            protected: s("protected")?.map(String::from),
            unprotected: obj(o, "unprotected")?,
            recipients,
            aad: s("aad")?.map(|a| b64(a, "aad")).transpose()?,
            iv: need("iv")?,
            ciphertext: need("ciphertext")?,
            tag: need("tag")?,
        };
        jwe.protected_header()?;
        Ok(jwe)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kernway_codec::hex::decode as unhex;

    /// RFC 7518 Appendix B: AES_CBC_HMAC_SHA2 test cases (K, IV, E, T).
    #[test]
    fn rfc_7518_appendix_b() {
        let p = b"A cipher system must not be required to be secret, and it must be able to fall into the hands of the enemy without inconvenience";
        let a = b"The second principle of Auguste Kerckhoffs";
        let iv = unhex("1af38c2dc2b96ffdd86694092341bc04").unwrap();
        let k: Vec<u8> = (0..64).collect();
        for (enc, e, t) in [
            (
                Enc::A128CbcHs256,
                "c80edfa32ddf39d5ef00c0b468834279a2e46a1b8049f792f76bfe54b903a9c9a94ac9b47ad2655c5f10f9aef71427e2fc6f9b3f399a221489f16362c703233609d45ac69864e3321cf82935ac4096c86e133314c54019e8ca7980dfa4b9cf1b384c486f3a54c51078158ee5d79de59fbd34d848b3d69550a67646344427ade54b8851ffb598f7f80074b9473c82e2db",
                "652c3fa36b0a7c5b3219fab3a30bc1c4",
            ),
            (
                Enc::A192CbcHs384,
                "ea65da6b59e61edb419be62d19712ae5d303eeb50052d0dfd6697f77224c8edb000d279bdc14c1072654bd30944230c657bed4ca0c9f4a8466f22b226d1746214bf8cfc2400add9f5126e479663fc90b3bed787a2f0ffcbf3904be2a641d5c2105bfe591bae23b1d7449e532eef60a9ac8bb6c6b01d35d49787bcd57ef484927f280adc91ac0c4e79c7b11efc60054e3",
                "8490ac0e58949bfe51875d733f93ac2075168039ccc733d7",
            ),
            (
                Enc::A256CbcHs512,
                "4affaaadb78c31c5da4b1b590d10ffbd3dd8d5d302423526912da037ecbcc7bd822c301dd67c373bccb584ad3e9279c2e6d12a1374b77f077553df829410446b36ebd97066296ae6427ea75c2e0846a11a09ccf5370dc80bfecbad28c73f09b3a3b75e662a2594410ae496b2e2e6609e31e6e02cc837f053d21f37ff4f51950bbe2638d09dd7a4930930806d0703b1f6",
                "4dd3b4c088a7f45c216839645b2012bf2e6269a8c56a816dbc1b267761955bc5",
            ),
        ] {
            let cek = &k[..enc.key_len()];
            let (c, tag) = enc.seal(cek, &iv, a, p).unwrap();
            assert_eq!((c.clone(), tag.clone()), (unhex(e).unwrap(), unhex(t).unwrap()), "{}", enc.name());
            assert_eq!(enc.open(cek, &iv, a, &c, &tag).unwrap(), p);
            let mut bad_tag = tag.clone();
            bad_tag[0] ^= 1;
            assert_eq!(enc.open(cek, &iv, a, &c, &bad_tag), Err(JoseError::DecryptionFailed));
            assert_eq!(enc.open(cek, &iv, b"other aad", &c, &tag), Err(JoseError::DecryptionFailed));
        }
    }

    #[test]
    fn names_round_trip_and_unsupported_ones_are_refused() {
        for a in KeyAlg::ALL {
            assert_eq!(KeyAlg::from_name(a.name()), Ok(a));
        }
        for e in Enc::ALL {
            assert_eq!(Enc::from_name(e.name()), Ok(e));
        }
        for n in ["RSA1_5", "RSA-OAEP", "RSA-OAEP-256", "ECDH-ES", "ECDH-ES+A128KW", "A192GCMKW", "none"] {
            assert!(matches!(KeyAlg::from_name(n), Err(JoseError::UnsupportedAlg(_))), "{n}");
        }
        assert!(matches!(Enc::from_name("A192GCM"), Err(JoseError::UnsupportedAlg(_))));
    }
}
