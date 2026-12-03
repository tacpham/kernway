//! JOSE signatures: JSON Web Keys (RFC 7517) and JSON Web Signatures (RFC 7515)
//! in the compact, general JSON and flattened JSON serializations, with
//! detached and unencoded (RFC 7797) payloads, critical headers, and the
//! RFC 7518 / RFC 8037 algorithms *ring* provides (feature = `jose`):
//!
//! | `alg` | key |
//! |---|---|
//! | HS256 / HS384 / HS512 | `oct` |
//! | RS256 / RS384 / RS512, PS256 / PS384 / PS512 | `RSA` (≥ 2048 bits) |
//! | ES256 / ES384 | `EC` P-256 / P-384 |
//! | EdDSA | `OKP` Ed25519 |
//!
//! ES512 (P-521) is not in *ring*: it is refused as unsupported, never
//! verified loosely. `none` is not an algorithm here at all.
//!
//! A verifier names the algorithms it accepts ([`Jws::verify`](crate::jose::Jws::verify)); a signature
//! whose header names any other is refused before the key is touched, and
//! the key must fit the algorithm (an RSA public key is never used as an
//! HMAC secret). Checked against RFC 7520 ("Examples of Protecting Content
//! Using JOSE"), RFC 7515 Appendix A, RFC 7797, RFC 8037 and RFC 7638.

use ring::rand::SystemRandom;
use ring::{hmac, rsa, signature as sig};
use serde_json::{Map, Value};

use crate::token::b64url_encode;

/// JWE: encryption with AES key wrap / AES-GCM key wrap / PBES2 / dir and
/// AES-CBC-HMAC / AES-GCM content encryption (feature = `jwe`).
#[cfg(feature = "jwe")]
pub mod jwe;

/// Why a JWK or JWS was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoseError {
    /// Not valid JSON / base64url / serialization.
    Malformed(String),
    /// An algorithm this implementation does not provide (or `none`).
    UnsupportedAlg(String),
    /// An algorithm the verifier did not allow.
    AlgNotAllowed(String),
    /// The key does not fit the algorithm (type, curve, size, public only).
    KeyMismatch(String),
    /// A `crit` header names an extension this implementation does not
    /// understand, or is itself malformed (RFC 7515 §4.1.11).
    Critical(String),
    /// The signature does not verify.
    InvalidSignature,
    /// A JWE did not decrypt: wrong key, or altered key, header, IV,
    /// ciphertext or tag — deliberately not told apart.
    DecryptionFailed,
}

impl std::fmt::Display for JoseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JoseError::Malformed(m) => write!(f, "malformed JOSE object: {m}"),
            JoseError::UnsupportedAlg(a) => write!(f, "unsupported algorithm {a}"),
            JoseError::AlgNotAllowed(a) => write!(f, "algorithm {a} not allowed"),
            JoseError::KeyMismatch(m) => write!(f, "key does not fit: {m}"),
            JoseError::Critical(m) => write!(f, "critical header: {m}"),
            JoseError::InvalidSignature => f.write_str("invalid signature"),
            JoseError::DecryptionFailed => f.write_str("decryption failed"),
        }
    }
}

impl std::error::Error for JoseError {}

type Result<T> = std::result::Result<T, JoseError>;

fn bad(m: impl Into<String>) -> JoseError {
    JoseError::Malformed(m.into())
}

/// Strict base64url (RFC 7515 §2): no padding, no stray characters, no
/// non-zero leftover bits.
pub fn b64url_decode_strict(s: &str) -> Option<Vec<u8>> {
    kernway_codec::base64::url_decode_strict(s)
}

fn b64(s: &str, what: &str) -> Result<Vec<u8>> {
    b64url_decode_strict(s).ok_or_else(|| bad(format!("{what} is not base64url")))
}

/// A JWS algorithm (RFC 7518 §3, RFC 8037 §3.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Alg {
    /// HMAC SHA-256.
    HS256,
    /// HMAC SHA-384.
    HS384,
    /// HMAC SHA-512.
    HS512,
    /// RSASSA-PKCS1-v1_5 SHA-256.
    RS256,
    /// RSASSA-PKCS1-v1_5 SHA-384.
    RS384,
    /// RSASSA-PKCS1-v1_5 SHA-512.
    RS512,
    /// RSASSA-PSS SHA-256.
    PS256,
    /// RSASSA-PSS SHA-384.
    PS384,
    /// RSASSA-PSS SHA-512.
    PS512,
    /// ECDSA P-256 SHA-256.
    ES256,
    /// ECDSA P-384 SHA-384.
    ES384,
    /// Ed25519.
    EdDSA,
}

impl Alg {
    /// Every algorithm provided.
    pub const ALL: [Alg; 12] = [Alg::HS256, Alg::HS384, Alg::HS512, Alg::RS256, Alg::RS384, Alg::RS512, Alg::PS256, Alg::PS384, Alg::PS512, Alg::ES256, Alg::ES384, Alg::EdDSA];

    /// The `alg` value.
    pub fn name(self) -> &'static str {
        match self {
            Alg::HS256 => "HS256",
            Alg::HS384 => "HS384",
            Alg::HS512 => "HS512",
            Alg::RS256 => "RS256",
            Alg::RS384 => "RS384",
            Alg::RS512 => "RS512",
            Alg::PS256 => "PS256",
            Alg::PS384 => "PS384",
            Alg::PS512 => "PS512",
            Alg::ES256 => "ES256",
            Alg::ES384 => "ES384",
            Alg::EdDSA => "EdDSA",
        }
    }

    /// The algorithm an `alg` value names (`UnsupportedAlg` otherwise —
    /// `none` and ES512 included).
    pub fn from_name(name: &str) -> Result<Alg> {
        Alg::ALL.into_iter().find(|a| a.name() == name).ok_or_else(|| JoseError::UnsupportedAlg(name.to_string()))
    }
}

#[derive(Clone)]
enum Key {
    Oct(Vec<u8>),
    Rsa { n: Vec<u8>, e: Vec<u8>, private: Option<[Vec<u8>; 6]> },
    Ec { crv: String, x: Vec<u8>, y: Vec<u8>, d: Option<Vec<u8>> },
    Okp { crv: String, x: Vec<u8>, d: Option<Vec<u8>> },
}

/// A JSON Web Key (RFC 7517): `oct`, `RSA`, `EC` or `OKP`.
#[derive(Clone)]
pub struct Jwk {
    /// `kid`.
    pub kid: Option<String>,
    /// `alg`, when the key is bound to one algorithm.
    pub alg: Option<String>,
    /// `use` (`sig` / `enc`).
    pub use_: Option<String>,
    key: Key,
}

impl std::fmt::Debug for Jwk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print key material.
        f.debug_struct("Jwk").field("kty", &self.kty()).field("kid", &self.kid).field("alg", &self.alg).field("private", &self.is_private()).finish()
    }
}

fn field<'a>(o: &'a Map<String, Value>, k: &str) -> Result<Option<&'a str>> {
    match o.get(k) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(bad(format!("JWK member {k} is not a string"))),
    }
}

fn need(o: &Map<String, Value>, k: &str) -> Result<Vec<u8>> {
    b64(field(o, k)?.ok_or_else(|| bad(format!("JWK lacks {k}")))?, k)
}

fn opt(o: &Map<String, Value>, k: &str) -> Result<Option<Vec<u8>>> {
    field(o, k)?.map(|s| b64(s, k)).transpose()
}

impl Jwk {
    /// Parse a JWK JSON object.
    pub fn from_json(json: &[u8]) -> Result<Jwk> {
        let v: Value = serde_json::from_slice(json).map_err(|e| bad(e.to_string()))?;
        Jwk::from_value(&v)
    }

    /// A JWK from a parsed JSON value.
    pub fn from_value(v: &Value) -> Result<Jwk> {
        let o = v.as_object().ok_or_else(|| bad("a JWK is a JSON object"))?;
        let kty = field(o, "kty")?.ok_or_else(|| bad("JWK lacks kty"))?;
        let key = match kty {
            "oct" => Key::Oct(need(o, "k")?),
            "RSA" => {
                let private = match opt(o, "d")? {
                    None => None,
                    // ring signs with the CRT form: every prime parameter is needed.
                    Some(d) => Some([d, need(o, "p")?, need(o, "q")?, need(o, "dp")?, need(o, "dq")?, need(o, "qi")?]),
                };
                Key::Rsa { n: need(o, "n")?, e: need(o, "e")?, private }
            }
            "EC" => Key::Ec { crv: field(o, "crv")?.ok_or_else(|| bad("EC JWK lacks crv"))?.into(), x: need(o, "x")?, y: need(o, "y")?, d: opt(o, "d")? },
            "OKP" => Key::Okp { crv: field(o, "crv")?.ok_or_else(|| bad("OKP JWK lacks crv"))?.into(), x: need(o, "x")?, d: opt(o, "d")? },
            other => return Err(JoseError::KeyMismatch(format!("key type {other}"))),
        };
        Ok(Jwk { kid: field(o, "kid")?.map(String::from), alg: field(o, "alg")?.map(String::from), use_: field(o, "use")?.map(String::from), key })
    }

    /// The secret of an `oct` key.
    #[cfg(feature = "jwe")]
    pub(crate) fn oct_secret(&self) -> Option<&[u8]> {
        match &self.key {
            Key::Oct(k) => Some(k),
            _ => None,
        }
    }

    /// An HMAC secret.
    pub fn oct(secret: impl Into<Vec<u8>>) -> Jwk {
        Jwk { kid: None, alg: None, use_: None, key: Key::Oct(secret.into()) }
    }

    /// `kty`.
    pub fn kty(&self) -> &'static str {
        match self.key {
            Key::Oct(_) => "oct",
            Key::Rsa { .. } => "RSA",
            Key::Ec { .. } => "EC",
            Key::Okp { .. } => "OKP",
        }
    }

    /// Whether the key can sign (holds private / secret material).
    pub fn is_private(&self) -> bool {
        match &self.key {
            Key::Oct(_) => true,
            Key::Rsa { private, .. } => private.is_some(),
            Key::Ec { d, .. } | Key::Okp { d, .. } => d.is_some(),
        }
    }

    /// The JWK thumbprint (RFC 7638): base64url SHA-256 of the required
    /// public members in lexicographic order, no whitespace.
    pub fn thumbprint(&self) -> String {
        let e = b64url_encode;
        let json = match &self.key {
            Key::Oct(k) => format!(r#"{{"k":"{}","kty":"oct"}}"#, e(k)),
            Key::Rsa { n, e: ex, .. } => format!(r#"{{"e":"{}","kty":"RSA","n":"{}"}}"#, e(ex), e(n)),
            Key::Ec { crv, x, y, .. } => format!(r#"{{"crv":"{crv}","kty":"EC","x":"{}","y":"{}"}}"#, e(x), e(y)),
            Key::Okp { crv, x, .. } => format!(r#"{{"crv":"{crv}","kty":"OKP","x":"{}"}}"#, e(x)),
        };
        b64url_encode(&crate::hash::sha256(json.as_bytes()))
    }

    fn mismatch(&self, alg: Alg) -> JoseError {
        JoseError::KeyMismatch(format!("{} key for {}", self.kty(), alg.name()))
    }

    fn check_alg(&self, alg: Alg) -> Result<()> {
        match &self.alg {
            Some(a) if a != alg.name() => Err(JoseError::KeyMismatch(format!("key is for {a}, not {}", alg.name()))),
            _ => Ok(()),
        }
    }

    fn ec(&self, alg: Alg, crv: &str) -> Result<(Vec<u8>, Option<&Vec<u8>>)> {
        match &self.key {
            Key::Ec { crv: c, x, y, d } if c == crv => {
                let mut point = vec![4u8];
                point.extend_from_slice(x);
                point.extend_from_slice(y);
                Ok((point, d.as_ref()))
            }
            _ => Err(self.mismatch(alg)),
        }
    }

    /// Sign `input` with `alg`.
    pub fn sign(&self, alg: Alg, input: &[u8]) -> Result<Vec<u8>> {
        self.check_alg(alg)?;
        let rng = SystemRandom::new();
        let failed = |_| JoseError::KeyMismatch(format!("{} key refused by the signer", self.kty()));
        match alg {
            Alg::HS256 | Alg::HS384 | Alg::HS512 => match &self.key {
                Key::Oct(k) => Ok(hmac::sign(&hmac::Key::new(hmac_alg(alg), k), input).as_ref().to_vec()),
                _ => Err(self.mismatch(alg)),
            },
            Alg::RS256 | Alg::RS384 | Alg::RS512 | Alg::PS256 | Alg::PS384 | Alg::PS512 => match &self.key {
                Key::Rsa { n, e, private: Some([d, p, q, dp, dq, qi]) } => {
                    let pair = rsa::KeyPair::from_components(&rsa::KeyPairComponents { public_key: rsa::PublicKeyComponents { n, e }, d, p, q, dP: dp, dQ: dq, qInv: qi })
                        .map_err(|e| JoseError::KeyMismatch(format!("RSA key: {e}")))?;
                    let padding: &'static dyn sig::RsaEncoding = match alg {
                        Alg::RS256 => &sig::RSA_PKCS1_SHA256,
                        Alg::RS384 => &sig::RSA_PKCS1_SHA384,
                        Alg::RS512 => &sig::RSA_PKCS1_SHA512,
                        Alg::PS256 => &sig::RSA_PSS_SHA256,
                        Alg::PS384 => &sig::RSA_PSS_SHA384,
                        _ => &sig::RSA_PSS_SHA512,
                    };
                    let mut out = vec![0; pair.public().modulus_len()];
                    pair.sign(padding, &rng, input, &mut out).map_err(|_| JoseError::KeyMismatch("RSA signing failed".into()))?;
                    Ok(out)
                }
                _ => Err(self.mismatch(alg)),
            },
            Alg::ES256 | Alg::ES384 => {
                let (signing, crv) = if alg == Alg::ES256 { (&sig::ECDSA_P256_SHA256_FIXED_SIGNING, "P-256") } else { (&sig::ECDSA_P384_SHA384_FIXED_SIGNING, "P-384") };
                let (point, d) = self.ec(alg, crv)?;
                let d = d.ok_or_else(|| self.mismatch(alg))?;
                let pair = sig::EcdsaKeyPair::from_private_key_and_public_key(signing, d, &point, &rng).map_err(failed)?;
                Ok(pair.sign(&rng, input).map_err(|_| JoseError::KeyMismatch("ECDSA signing failed".into()))?.as_ref().to_vec())
            }
            Alg::EdDSA => match &self.key {
                Key::Okp { crv, x, d: Some(d) } if crv == "Ed25519" => {
                    let pair = sig::Ed25519KeyPair::from_seed_and_public_key(d, x).map_err(failed)?;
                    Ok(pair.sign(input).as_ref().to_vec())
                }
                _ => Err(self.mismatch(alg)),
            },
        }
    }

    /// Verify `signature` over `input` with `alg`.
    pub fn verify(&self, alg: Alg, input: &[u8], signature: &[u8]) -> Result<()> {
        self.check_alg(alg)?;
        let refused = |_| JoseError::InvalidSignature;
        match alg {
            Alg::HS256 | Alg::HS384 | Alg::HS512 => match &self.key {
                Key::Oct(k) => hmac::verify(&hmac::Key::new(hmac_alg(alg), k), input, signature).map_err(refused),
                _ => Err(self.mismatch(alg)),
            },
            Alg::RS256 | Alg::RS384 | Alg::RS512 | Alg::PS256 | Alg::PS384 | Alg::PS512 => match &self.key {
                Key::Rsa { n, e, .. } => {
                    let params: &sig::RsaParameters = match alg {
                        Alg::RS256 => &sig::RSA_PKCS1_2048_8192_SHA256,
                        Alg::RS384 => &sig::RSA_PKCS1_2048_8192_SHA384,
                        Alg::RS512 => &sig::RSA_PKCS1_2048_8192_SHA512,
                        Alg::PS256 => &sig::RSA_PSS_2048_8192_SHA256,
                        Alg::PS384 => &sig::RSA_PSS_2048_8192_SHA384,
                        _ => &sig::RSA_PSS_2048_8192_SHA512,
                    };
                    sig::RsaPublicKeyComponents { n, e }.verify(params, input, signature).map_err(refused)
                }
                _ => Err(self.mismatch(alg)),
            },
            Alg::ES256 | Alg::ES384 => {
                let (verifying, crv) = if alg == Alg::ES256 { (&sig::ECDSA_P256_SHA256_FIXED, "P-256") } else { (&sig::ECDSA_P384_SHA384_FIXED, "P-384") };
                let (point, _) = self.ec(alg, crv)?;
                sig::UnparsedPublicKey::new(verifying, &point).verify(input, signature).map_err(refused)
            }
            Alg::EdDSA => match &self.key {
                Key::Okp { crv, x, .. } if crv == "Ed25519" => sig::UnparsedPublicKey::new(&sig::ED25519, x).verify(input, signature).map_err(refused),
                _ => Err(self.mismatch(alg)),
            },
        }
    }
}

fn hmac_alg(alg: Alg) -> hmac::Algorithm {
    match alg {
        Alg::HS256 => hmac::HMAC_SHA256,
        Alg::HS384 => hmac::HMAC_SHA384,
        _ => hmac::HMAC_SHA512,
    }
}

/// A JWK Set (RFC 7517 §5). Keys of a type or curve this implementation
/// does not use are skipped, as §5 asks.
#[derive(Debug, Clone, Default)]
pub struct JwkSet {
    /// The usable keys.
    pub keys: Vec<Jwk>,
}

impl JwkSet {
    /// Parse a JWK Set document.
    pub fn from_json(json: &[u8]) -> Result<JwkSet> {
        let v: Value = serde_json::from_slice(json).map_err(|e| bad(e.to_string()))?;
        let keys = v.get("keys").and_then(Value::as_array).ok_or_else(|| bad("a JWK Set has a keys array"))?;
        Ok(JwkSet { keys: keys.iter().filter_map(|k| Jwk::from_value(k).ok()).collect() })
    }

    /// The key a header names by `kid` — or, without `kid`, the only key.
    pub fn find(&self, kid: Option<&str>) -> Option<&Jwk> {
        match kid {
            Some(kid) => self.keys.iter().find(|k| k.kid.as_deref() == Some(kid)),
            None if self.keys.len() == 1 => self.keys.first(),
            None => None,
        }
    }
}

/// Header parameters registered by RFC 7515 / 7516 / 7518: never valid in
/// `crit` (RFC 7515 §4.1.11).
const REGISTERED: &[&str] = &["alg", "jku", "jwk", "kid", "x5u", "x5c", "x5t", "x5t#S256", "typ", "cty", "crit", "enc", "zip", "epk", "apu", "apv", "iv", "tag", "p2s", "p2c"];
/// The extensions this implementation understands.
const UNDERSTOOD: &[&str] = &["b64"];

/// One signature of a JWS.
#[derive(Debug, Clone, PartialEq)]
pub struct JwsSignature {
    /// The protected header as sent (base64url), if any.
    pub protected: Option<String>,
    /// The unprotected header, if any.
    pub header: Option<Map<String, Value>>,
    /// The signature.
    pub signature: Vec<u8>,
}

impl JwsSignature {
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

    /// The JOSE header: protected and unprotected members, which must not
    /// overlap (RFC 7515 §7.2.1).
    pub fn joint_header(&self) -> Result<Map<String, Value>> {
        let mut joint = self.protected_header()?;
        for (k, v) in self.header.iter().flatten() {
            if joint.insert(k.clone(), v.clone()).is_some() {
                return Err(bad(format!("header parameter {k} is both protected and unprotected")));
            }
        }
        Ok(joint)
    }

    /// `alg`, as a string.
    pub fn alg(&self) -> Result<String> {
        self.joint_header()?.get("alg").and_then(Value::as_str).map(String::from).ok_or_else(|| bad("the header has no alg"))
    }

    /// `kid`, if any.
    pub fn kid(&self) -> Option<String> {
        self.joint_header().ok()?.get("kid").and_then(Value::as_str).map(String::from)
    }

    /// Whether the payload is base64url-encoded (RFC 7797 `b64`, default
    /// true), with `crit` checked.
    fn b64_payload(&self) -> Result<bool> {
        let protected = self.protected_header()?;
        if self.header.as_ref().is_some_and(|h| h.contains_key("crit") || h.contains_key("b64")) {
            return Err(JoseError::Critical("crit and b64 must be protected".into()));
        }
        if let Some(crit) = protected.get("crit") {
            let names = crit.as_array().filter(|a| !a.is_empty()).ok_or_else(|| JoseError::Critical("crit is a non-empty array".into()))?;
            for n in names {
                let n = n.as_str().ok_or_else(|| JoseError::Critical("crit lists names".into()))?;
                if REGISTERED.contains(&n) {
                    return Err(JoseError::Critical(format!("{n} is a registered parameter")));
                }
                if !UNDERSTOOD.contains(&n) {
                    return Err(JoseError::Critical(format!("extension {n} not understood")));
                }
                if !protected.contains_key(n) {
                    return Err(JoseError::Critical(format!("{n} is critical but absent")));
                }
            }
        }
        match protected.get("b64") {
            None => Ok(true),
            Some(Value::Bool(b)) => {
                // RFC 7797 §6: b64 is only understood when listed in crit.
                let listed = protected.get("crit").and_then(Value::as_array).is_some_and(|a| a.iter().any(|n| n == "b64"));
                if !listed {
                    return Err(JoseError::Critical("b64 must be listed in crit".into()));
                }
                Ok(*b)
            }
            Some(_) => Err(bad("b64 is a boolean")),
        }
    }
}

/// A JSON Web Signature: a payload and one or more signatures.
#[derive(Debug, Clone, PartialEq)]
pub struct Jws {
    /// The payload (decoded).
    pub payload: Vec<u8>,
    /// The signatures.
    pub signatures: Vec<JwsSignature>,
}

impl Jws {
    /// An unsigned JWS over `payload`.
    pub fn new(payload: impl Into<Vec<u8>>) -> Jws {
        Jws { payload: payload.into(), signatures: Vec::new() }
    }

    fn payload_part(&self, b64: bool) -> Result<String> {
        if b64 {
            Ok(b64url_encode(&self.payload))
        } else {
            String::from_utf8(self.payload.clone()).map_err(|_| bad("an unencoded payload must be UTF-8 here"))
        }
    }

    /// Add a signature. `protected` is the protected header's exact JSON
    /// (it is signed byte for byte; `None` for none), `header` the
    /// unprotected one; `alg` must be in one of them.
    pub fn sign(&mut self, key: &Jwk, protected: Option<&str>, header: Option<Map<String, Value>>) -> Result<&mut Jws> {
        let mut s = JwsSignature { protected: protected.map(|p| b64url_encode(p.as_bytes())), header, signature: Vec::new() };
        let alg = Alg::from_name(&s.alg()?)?;
        let b64 = s.b64_payload()?;
        if let Some(other) = self.signatures.first() {
            if other.b64_payload()? != b64 {
                return Err(bad("every signature must agree on b64"));
            }
        }
        let input = format!("{}.{}", s.protected.as_deref().unwrap_or(""), self.payload_part(b64)?);
        s.signature = key.sign(alg, input.as_bytes())?;
        self.signatures.push(s);
        Ok(self)
    }

    fn b64(&self) -> Result<bool> {
        self.signatures.first().map(JwsSignature::b64_payload).unwrap_or(Ok(true))
    }

    fn only(&self) -> Result<&JwsSignature> {
        match self.signatures.as_slice() {
            [s] if s.header.is_none() && s.protected.is_some() => Ok(s),
            [_] => Err(bad("the compact form needs a protected header and no unprotected one")),
            _ => Err(bad("the compact form carries exactly one signature")),
        }
    }

    /// The compact serialization (RFC 7515 §7.1).
    pub fn to_compact(&self) -> Result<String> {
        let s = self.only()?;
        let payload = self.payload_part(self.b64()?)?;
        if payload.contains('.') {
            return Err(bad("an unencoded payload with '.' cannot be compact"));
        }
        Ok(format!("{}.{payload}.{}", s.protected.as_deref().unwrap_or(""), b64url_encode(&s.signature)))
    }

    /// The compact serialization with a detached payload (RFC 7515
    /// Appendix F): `header..signature`.
    pub fn to_compact_detached(&self) -> Result<String> {
        let s = self.only()?;
        Ok(format!("{}..{}", s.protected.as_deref().unwrap_or(""), b64url_encode(&s.signature)))
    }

    fn signature_json(s: &JwsSignature) -> Map<String, Value> {
        let mut o = Map::new();
        if let Some(p) = &s.protected {
            o.insert("protected".into(), Value::String(p.clone()));
        }
        if let Some(h) = &s.header {
            o.insert("header".into(), Value::Object(h.clone()));
        }
        o.insert("signature".into(), Value::String(b64url_encode(&s.signature)));
        o
    }

    fn json_payload(&self, o: &mut Map<String, Value>, detached: bool) -> Result<()> {
        if !detached {
            o.insert("payload".into(), Value::String(self.payload_part(self.b64()?)?));
        }
        Ok(())
    }

    /// The general JSON serialization (RFC 7515 §7.2.1); `detached` leaves
    /// the payload out.
    pub fn to_json(&self, detached: bool) -> Result<Value> {
        let mut o = Map::new();
        self.json_payload(&mut o, detached)?;
        o.insert("signatures".into(), Value::Array(self.signatures.iter().map(|s| Value::Object(Jws::signature_json(s))).collect()));
        Ok(Value::Object(o))
    }

    /// The flattened JSON serialization (RFC 7515 §7.2.2).
    pub fn to_json_flattened(&self, detached: bool) -> Result<Value> {
        let [s] = self.signatures.as_slice() else { return Err(bad("the flattened form carries exactly one signature")) };
        let mut o = Jws::signature_json(s);
        self.json_payload(&mut o, detached)?;
        Ok(Value::Object(o))
    }

    fn payload_from(part: &str, b64: bool) -> Result<Vec<u8>> {
        if b64 {
            self::b64(part, "payload")
        } else {
            Ok(part.as_bytes().to_vec())
        }
    }

    /// Parse the compact serialization; `detached` supplies the payload of
    /// a `header..signature` JWS.
    pub fn from_compact(token: &str, detached: Option<&[u8]>) -> Result<Jws> {
        let mut parts = token.splitn(3, '.');
        let (Some(h), Some(p), Some(s)) = (parts.next(), parts.next(), parts.next()) else { return Err(bad("compact form is header.payload.signature")) };
        if s.contains('.') {
            return Err(bad("compact form is header.payload.signature"));
        }
        let sig = JwsSignature { protected: Some(h.to_string()), header: None, signature: b64(s, "signature")? };
        let b64p = sig.b64_payload()?;
        let payload = match detached {
            Some(d) if p.is_empty() => d.to_vec(),
            Some(_) => return Err(bad("a detached payload was given, but the JWS carries one")),
            None => Jws::payload_from(p, b64p)?,
        };
        Ok(Jws { payload, signatures: vec![sig] })
    }

    /// Parse the general or flattened JSON serialization; `detached`
    /// supplies a payload left out of it.
    pub fn from_json(json: &[u8], detached: Option<&[u8]>) -> Result<Jws> {
        let v: Value = serde_json::from_slice(json).map_err(|e| bad(e.to_string()))?;
        let o = v.as_object().ok_or_else(|| bad("a JWS JSON serialization is an object"))?;
        let one = |s: &Map<String, Value>| -> Result<JwsSignature> {
            let protected = match s.get("protected") {
                None => None,
                Some(Value::String(p)) => Some(p.clone()),
                Some(_) => return Err(bad("protected is a string")),
            };
            let header = match s.get("header") {
                None => None,
                Some(Value::Object(h)) => Some(h.clone()),
                Some(_) => return Err(bad("header is an object")),
            };
            if protected.is_none() && header.is_none() {
                return Err(bad("a signature needs a protected or an unprotected header"));
            }
            let signature = b64(s.get("signature").and_then(Value::as_str).ok_or_else(|| bad("signature is a string"))?, "signature")?;
            Ok(JwsSignature { protected, header, signature })
        };
        let signatures = match o.get("signatures") {
            Some(Value::Array(list)) => {
                if o.contains_key("signature") || o.contains_key("protected") || o.contains_key("header") {
                    return Err(bad("general and flattened members mixed"));
                }
                list.iter().map(|s| s.as_object().ok_or_else(|| bad("a signature is an object")).and_then(one)).collect::<Result<Vec<_>>>()?
            }
            Some(_) => return Err(bad("signatures is an array")),
            None => vec![one(o)?],
        };
        if signatures.is_empty() {
            return Err(bad("no signature"));
        }
        let b64p = signatures[0].b64_payload()?;
        for s in &signatures[1..] {
            if s.b64_payload()? != b64p {
                return Err(bad("signatures disagree on b64"));
            }
        }
        let payload = match (o.get("payload"), detached) {
            (Some(Value::String(p)), None) => Jws::payload_from(p, b64p)?,
            (None, Some(d)) => d.to_vec(),
            (Some(_), Some(_)) => return Err(bad("a detached payload was given, but the JWS carries one")),
            (None, None) => return Err(bad("no payload (detached: pass it in)")),
            (Some(_), None) => return Err(bad("payload is a string")),
        };
        Ok(Jws { payload, signatures })
    }

    /// Verify signature `index` with `key`, accepting only `allowed`
    /// algorithms.
    pub fn verify_signature(&self, index: usize, key: &Jwk, allowed: &[Alg]) -> Result<Alg> {
        let s = self.signatures.get(index).ok_or_else(|| bad("no such signature"))?;
        let name = s.alg()?;
        let alg = Alg::from_name(&name)?;
        if !allowed.contains(&alg) {
            return Err(JoseError::AlgNotAllowed(name));
        }
        let b64 = s.b64_payload()?;
        let input = format!("{}.{}", s.protected.as_deref().unwrap_or(""), self.payload_part(b64)?);
        key.verify(alg, input.as_bytes(), &s.signature)?;
        Ok(alg)
    }

    /// Verify the (first) signature with `key`, accepting only `allowed`
    /// algorithms; the payload is only trustworthy after this returns `Ok`.
    pub fn verify(&self, key: &Jwk, allowed: &[Alg]) -> Result<Alg> {
        self.verify_signature(0, key, allowed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_base64url() {
        assert_eq!(b64url_decode_strict("eyJhbGciOiJIUzI1NiJ9").unwrap(), br#"{"alg":"HS256"}"#);
        assert!(b64url_decode_strict("eyJhbGciOiJIUzI1NiJ9=").is_none(), "padding");
        assert!(b64url_decode_strict("eyJ+").is_none(), "base64, not base64url");
        assert!(b64url_decode_strict("A").is_none(), "impossible length");
        assert!(b64url_decode_strict("AB").is_none(), "non-zero leftover bits");
        assert_eq!(b64url_decode_strict("AA").unwrap(), [0]);
    }
}
