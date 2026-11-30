//! JWE against RFC 7520 §5 ("Examples of Protecting Content Using JOSE"),
//! machine-readable from ietf-jose/cookbook (vendored in
//! tests/support/jose-cookbook/jwe).
//!
//! Every example is parsed from each serialization it lists and must
//! serialize back to it; every recipient whose algorithms are provided is
//! decrypted to the example's plaintext; every reproducible example is
//! encrypted again from its generated content key and IV and must come out
//! byte-identical. An algorithm this implementation lacks must be refused as
//! unsupported — and only the ones named in `UNSUPPORTED`.
#![cfg(feature = "jwe")]

use kernway_security::jose::jwe::{Enc, EncryptOptions, Jwe, KeyAlg, Recipient};
use kernway_security::jose::{b64url_decode_strict, JoseError, Jwk};
use serde_json::{Map, Value};
use std::path::PathBuf;

/// RSA (ring does not decrypt it) and ECDH-ES (ring agrees only with
/// ephemeral keys): example file and recipient index.
const UNSUPPORTED: &[&str] = &[
    "5_1.key_encryption_using_rsa_v15_and_aes-hmac-sha2.json #0 RSA1_5",
    "5_13.encrypting_to_multiple_recipients.json #0 RSA1_5",
    "5_13.encrypting_to_multiple_recipients.json #1 ECDH-ES+A256KW",
    "5_2.key_encryption_using_rsa-oaep_with_aes-gcm.json #0 RSA-OAEP",
    "5_4.key_agreement_with_key_wrapping_using_ecdh-es_and_aes-keywrap_with_aes-gcm.json #0 ECDH-ES+A128KW",
    "5_5.key_agreement_using_ecdh-es_with_aes-cbc-hmac-sha2.json #0 ECDH-ES",
];
/// Compressed (`zip: DEF`) examples: the DEFLATE bytes, and so the
/// ciphertext and tag, depend on the compressor (see `run`).
const COMPRESSOR_DIFFERS: &[&str] = &["5_9.compressed_content.json"];
/// RFC 7520 §5.1–5.13.
const CASES: usize = 13;
/// The reproducible examples whose algorithms are all provided (§5.3,
/// §5.6–5.12), less the compressed one: byte-identical in every serialization.
const REPRODUCED: usize = 7;

const ALL_ALGS: &[KeyAlg] = &[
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
const ALL_ENCS: &[Enc] = &[Enc::A128CbcHs256, Enc::A192CbcHs384, Enc::A256CbcHs512, Enc::A128Gcm, Enc::A256Gcm];

fn files() -> Vec<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/support/jose-cookbook/jwe");
    let mut f: Vec<PathBuf> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|x| x == "json")).collect();
    f.sort();
    f
}

fn list(v: &Value) -> Vec<Value> {
    match v {
        Value::Array(a) => a.clone(),
        other => vec![other.clone()],
    }
}

fn b64(v: &Value) -> Vec<u8> {
    b64url_decode_strict(v.as_str().unwrap()).unwrap()
}

/// RFC 7516 §7.2.1 makes `recipients` required in the general serialization;
/// the cookbook leaves it out for `dir` (§5.6). Read that as one recipient
/// with no members.
fn normalized(mut json: Value) -> Value {
    if let Some(o) = json.as_object_mut() {
        o.entry("recipients").or_insert_with(|| serde_json::json!([{}]));
    }
    json
}

/// The keys of an example: JWKs, or the PBES2 password as an `oct` key.
fn keys(input: &Value) -> Vec<Jwk> {
    match input.get("pwd") {
        Some(p) => vec![Jwk::oct(p.as_str().unwrap().as_bytes())],
        None => list(&input["key"]).iter().map(|k| Jwk::from_value(k).unwrap()).collect(),
    }
}

#[derive(Default)]
struct Outcome {
    checks: usize,
    reproduced: usize,
    unsupported: Vec<String>,
    failures: Vec<String>,
}

impl Outcome {
    fn check(&mut self, ok: bool, what: impl FnOnce() -> String) {
        self.checks += 1;
        if !ok {
            self.failures.push(what());
        }
    }
}

fn run(path: &PathBuf, out: &mut Outcome) {
    let name = path.file_name().unwrap().to_string_lossy().to_string();
    let v: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let input = &v["input"];
    let plaintext = input["plaintext"].as_str().unwrap().as_bytes();
    let keys = keys(input);
    let algs: Vec<String> = list(&input["alg"]).iter().map(|a| a.as_str().unwrap().to_string()).collect();

    // Parse every serialization and serialize it back.
    let mut parsed = Vec::new();
    for (form, value) in v["output"].as_object().unwrap() {
        let jwe = match form.as_str() {
            "compact" => Jwe::from_compact(value.as_str().unwrap()),
            _ => Jwe::from_json(value.to_string().as_bytes()),
        };
        let jwe = match jwe {
            Ok(j) => j,
            Err(e) => {
                out.check(false, || format!("{name} {form}: parse: {e}"));
                continue;
            }
        };
        let again = match form.as_str() {
            "compact" => jwe.to_compact().map(Value::String),
            "json" => Ok(jwe.to_json()),
            _ => jwe.to_json_flattened(),
        };
        let expected = if form == "json" { normalized(value.clone()) } else { value.clone() };
        let ok = again.as_ref().is_ok_and(|a| *a == expected);
        out.check(ok, || format!("{name} {form}: serialized back as {again:?}"));
        parsed.push((form.clone(), jwe));
    }

    // Decrypt each recipient with its key.
    let mut supported = true;
    for (form, jwe) in &parsed {
        for (i, alg) in algs.iter().enumerate() {
            let key = &keys[i.min(keys.len() - 1)];
            let r = jwe.decrypt_recipient(i, key, ALL_ALGS, ALL_ENCS);
            if KeyAlg::from_name(alg).is_err() {
                supported = false;
                let ok = matches!(r, Err(JoseError::UnsupportedAlg(_)));
                out.check(ok, || format!("{name} {form} #{i}: {alg} should be unsupported, got {r:?}"));
                let id = format!("{name} #{i} {alg}");
                if !out.unsupported.contains(&id) {
                    out.unsupported.push(id);
                }
                continue;
            }
            let ok = r.as_deref() == Ok(plaintext);
            out.check(ok, || format!("{name} {form} #{i}: decrypt gave {r:?}"));
            // The same through `decrypt`, which picks the recipient by kid.
            let r = jwe.decrypt(key, ALL_ALGS, ALL_ENCS);
            out.check(r.as_deref() == Ok(plaintext), || format!("{name} {form} #{i}: decrypt by kid gave {r:?}"));
        }
    }

    // Encrypt again from the generated values: byte-identical output.
    if v["reproducible"] != Value::Bool(true) || !supported {
        return;
    }
    let content = &v["encrypting_content"];
    let generated = &v["generated"];
    let protected = content.get("protected_b64u").map(|p| String::from_utf8(b64(p)).unwrap());
    let enc_name = content.get("protected").and_then(|p| p.get("enc")).or_else(|| content["unprotected"].get("enc")).unwrap().as_str().unwrap();
    let enc = Enc::from_name(enc_name).unwrap();
    let opts = EncryptOptions {
        protected,
        unprotected: content.get("unprotected").and_then(Value::as_object).cloned(),
        aad: input.get("aad").map(|a| a.as_str().unwrap().as_bytes().to_vec()),
        zip: input.get("zip").is_some_and(|z| z == "DEF"),
        cek: generated.get("cek").map(b64),
        iv: Some(b64(&generated["iv"])),
    };
    let alg = KeyAlg::from_name(&algs[0]).unwrap();
    let recipient = Recipient { key: &keys[0], alg, header: None };
    let jwe = match Jwe::encrypt(plaintext, enc, &[recipient], opts) {
        Ok(j) => j,
        Err(e) => {
            out.check(false, || format!("{name}: encrypt: {e}"));
            return;
        }
    };
    // DEFLATE output is not canonical: the cookbook compressed with zlib,
    // flate2 here is miniz_oxide (same length, other bytes). Everything but
    // the ciphertext and tag must still match, and the result must decrypt.
    let compressor_differs = COMPRESSOR_DIFFERS.contains(&name.as_str());
    if compressor_differs {
        let r = jwe.decrypt(&keys[0], ALL_ALGS, ALL_ENCS);
        out.check(r.as_deref() == Ok(plaintext), || format!("{name}: own compressed encryption decrypted as {r:?}"));
    } else {
        out.reproduced += 1;
    }
    for (form, value) in v["output"].as_object().unwrap() {
        let got = match form.as_str() {
            "compact" => jwe.to_compact().map(Value::String),
            "json" => Ok(jwe.to_json()),
            _ => jwe.to_json_flattened(),
        };
        let mut expected = if form == "json" { normalized(value.clone()) } else { value.clone() };
        let mut got = got;
        if compressor_differs {
            let strip = |v: &mut Value| match v {
                Value::String(s) => *s = s.split('.').take(3).collect::<Vec<_>>().join("."),
                Value::Object(o) => {
                    o.remove("ciphertext");
                    o.remove("tag");
                }
                _ => {}
            };
            strip(&mut expected);
            if let Ok(g) = got.as_mut() {
                strip(g);
            }
        }
        let ok = got.as_ref().is_ok_and(|g| *g == expected);
        out.check(ok, || format!("{name} {form}: encrypted as {got:?}"));
    }
}

#[test]
fn rfc_7520_jwe_examples() {
    let files = files();
    assert_eq!(files.len(), CASES, "vendored JWE examples");
    let mut out = Outcome::default();
    for f in &files {
        run(f, &mut out);
    }
    println!("RFC 7520 §5: {CASES} examples, {} checks, {} reproduced byte-identical, unsupported: {:?}", out.checks, out.reproduced, out.unsupported);
    assert!(out.failures.is_empty(), "{} failures:\n{}", out.failures.len(), out.failures.join("\n"));
    let mut unsupported = out.unsupported.clone();
    unsupported.sort();
    assert_eq!(unsupported, UNSUPPORTED, "only these algorithms may be unsupported");
    assert_eq!(out.reproduced, REPRODUCED, "reproducible examples encrypted again");
}

/// One encryption per provided `alg` × `enc`, each decrypted in every serialization it fits.
#[test]
fn every_algorithm_round_trips() {
    for &alg in ALL_ALGS {
        for &enc in ALL_ENCS {
            let key = match alg {
                KeyAlg::Dir => Jwk::oct(vec![7u8; enc.key_len()]),
                KeyAlg::A128Kw | KeyAlg::A128GcmKw => Jwk::oct([1u8; 16]),
                KeyAlg::A192Kw => Jwk::oct([2u8; 24]),
                KeyAlg::A256Kw | KeyAlg::A256GcmKw => Jwk::oct([3u8; 32]),
                _ => Jwk::oct(b"correct horse battery staple".to_vec()),
            };
            let mut header = None;
            if alg.name().starts_with("PBES2") {
                // A cheaper count than the default keeps the test quick.
                header = Some(Map::from_iter([("p2c".to_string(), Value::from(1000))]));
            }
            let opts = EncryptOptions { protected: None, ..Default::default() };
            // p2c lives in the recipient header, so this is not a compact token.
            let jwe = Jwe::encrypt(b"round trip", enc, &[Recipient { key: &key, alg, header: header.clone() }], opts).unwrap();
            let what = format!("{} {}", alg.name(), enc.name());
            assert_eq!(jwe.decrypt(&key, &[alg], &[enc]).unwrap(), b"round trip", "{what}");
            let flat = Jwe::from_json(jwe.to_json_flattened().unwrap().to_string().as_bytes()).unwrap();
            assert_eq!(flat.decrypt(&key, &[alg], &[enc]).unwrap(), b"round trip", "{what} flattened");
            if header.is_none() {
                let compact = Jwe::from_compact(&jwe.to_compact().unwrap()).unwrap();
                assert_eq!(compact.decrypt(&key, &[alg], &[enc]).unwrap(), b"round trip", "{what} compact");
            }
            // Fresh randomness each time.
            let again = Jwe::encrypt(b"round trip", enc, &[Recipient { key: &key, alg, header }], EncryptOptions::default()).unwrap();
            assert_ne!(jwe.ciphertext, again.ciphertext, "{what}: a fresh IV / key each time");
        }
    }
}

fn sample() -> (Jwk, Jwe) {
    let key = Jwk::oct([5u8; 16]);
    let jwe = Jwe::encrypt(b"attack at dawn", Enc::A128CbcHs256, &[Recipient { key: &key, alg: KeyAlg::A128Kw, header: None }], EncryptOptions { aad: Some(b"context".to_vec()), ..Default::default() }).unwrap();
    (key, jwe)
}

#[test]
fn any_alteration_fails_the_same_way() {
    let (key, jwe) = sample();
    assert_eq!(jwe.decrypt(&key, &[KeyAlg::A128Kw], &[Enc::A128CbcHs256]).unwrap(), b"attack at dawn");
    fn flip(v: &mut [u8]) {
        v[0] ^= 1;
    }
    let mut cases: Vec<(&str, Jwe)> = Vec::new();
    for (what, f) in [
        ("ciphertext", (|j: &mut Jwe| flip(&mut j.ciphertext)) as fn(&mut Jwe)),
        ("tag", |j| flip(&mut j.tag)),
        ("iv", |j| flip(&mut j.iv)),
        ("encrypted key", |j| flip(&mut j.recipients[0].encrypted_key)),
        ("aad", |j| flip(j.aad.as_mut().unwrap())),
        ("dropped aad", |j| j.aad = None),
        ("truncated tag", |j| {
            j.tag.pop();
        }),
    ] {
        let mut j = jwe.clone();
        f(&mut j);
        cases.push((what, j));
    }
    for (what, j) in cases {
        assert_eq!(j.decrypt(&key, &[KeyAlg::A128Kw], &[Enc::A128CbcHs256]), Err(JoseError::DecryptionFailed), "{what}");
    }
    // A protected header re-encoded (same meaning, other bytes) changes the AAD.
    let mut j = jwe.clone();
    let h = j.protected_header().unwrap();
    let mut reordered: Vec<(String, Value)> = h.into_iter().collect();
    reordered.reverse();
    let text = format!("{{{}}}", reordered.iter().map(|(k, v)| format!("{}:{v}", Value::from(k.as_str()))).collect::<Vec<_>>().join(", "));
    j.protected = Some(kernway_security::token::b64url_encode(text.as_bytes()));
    assert_eq!(j.decrypt(&key, &[KeyAlg::A128Kw], &[Enc::A128CbcHs256]), Err(JoseError::DecryptionFailed));
    // The wrong key.
    assert_eq!(jwe.decrypt(&Jwk::oct([6u8; 16]), &[KeyAlg::A128Kw], &[Enc::A128CbcHs256]), Err(JoseError::DecryptionFailed));
}

#[test]
fn only_allowed_algorithms_and_fitting_keys_are_used() {
    let (key, jwe) = sample();
    assert!(matches!(jwe.decrypt(&key, &[KeyAlg::A256Kw], &[Enc::A128CbcHs256]), Err(JoseError::AlgNotAllowed(a)) if a == "A128KW"));
    assert!(matches!(jwe.decrypt(&key, &[KeyAlg::A128Kw], &[Enc::A128Gcm]), Err(JoseError::AlgNotAllowed(a)) if a == "A128CBC-HS256"));
    assert!(matches!(jwe.decrypt(&Jwk::oct([5u8; 32]), &[KeyAlg::A128Kw], &[Enc::A128CbcHs256]), Err(JoseError::KeyMismatch(_))));
    let signing = Jwk::from_json(br#"{"kty":"oct","use":"sig","k":"BQUFBQUFBQUFBQUFBQUFBQ"}"#).unwrap();
    assert!(matches!(jwe.decrypt(&signing, &[KeyAlg::A128Kw], &[Enc::A128CbcHs256]), Err(JoseError::KeyMismatch(_))));
    let rsa = Jwk::from_json(br#"{"kty":"RSA","n":"AQAB","e":"AQAB"}"#).unwrap();
    assert!(matches!(jwe.decrypt(&rsa, &[KeyAlg::A128Kw], &[Enc::A128CbcHs256]), Err(JoseError::KeyMismatch(_))));
}

fn with_protected(header: &str) -> Jwe {
    let (_, mut jwe) = sample();
    jwe.protected = Some(kernway_security::token::b64url_encode(header.as_bytes()));
    jwe
}

#[test]
fn headers_are_checked_before_decryption() {
    let key = Jwk::oct([5u8; 16]);
    let d = |j: &Jwe| j.decrypt(&key, ALL_ALGS, ALL_ENCS);
    assert!(matches!(d(&with_protected(r#"{"alg":"A128KW","enc":"A128CBC-HS256","crit":["exp"],"exp":1}"#)), Err(JoseError::Critical(_))));
    assert!(matches!(d(&with_protected(r#"{"alg":"A128KW","enc":"A128CBC-HS256","crit":["alg"]}"#)), Err(JoseError::Critical(_))));
    assert!(matches!(d(&with_protected(r#"{"alg":"A128KW","enc":"A128CBC-HS256","zip":"GZIP"}"#)), Err(JoseError::UnsupportedAlg(_))));
    assert!(matches!(d(&with_protected(r#"{"alg":"none","enc":"A128CBC-HS256"}"#)), Err(JoseError::UnsupportedAlg(_))));
    assert!(matches!(d(&with_protected(r#"{"alg":"A128KW","enc":"A192GCM"}"#)), Err(JoseError::UnsupportedAlg(_))));
    let mut j = with_protected(r#"{"enc":"A128CBC-HS256"}"#);
    j.unprotected = Some(Map::from_iter([("alg".to_string(), Value::from("A128KW")), ("enc".to_string(), Value::from("A128CBC-HS256"))]));
    assert!(matches!(d(&j), Err(JoseError::Malformed(_))), "a parameter both protected and unprotected");
    let mut j = with_protected(r#"{"alg":"A128KW","enc":"A128CBC-HS256"}"#);
    j.unprotected = Some(Map::from_iter([("zip".to_string(), Value::from("DEF"))]));
    assert!(matches!(d(&j), Err(JoseError::Critical(_))), "zip must be protected");
    // PBES2's count is bounded before any work is done.
    let pw = Jwk::oct(b"pw".to_vec());
    let header = format!(r#"{{"alg":"PBES2-HS256+A128KW","enc":"A128CBC-HS256","p2s":"AAAAAAAAAAA","p2c":{}}}"#, kernway_security::jose::jwe::PBES2_MAX_COUNT + 1);
    assert!(matches!(with_protected(&header).decrypt(&pw, ALL_ALGS, ALL_ENCS), Err(JoseError::Malformed(m)) if m.contains("p2c")));
    let short_salt = r#"{"alg":"PBES2-HS256+A128KW","enc":"A128CBC-HS256","p2s":"AAAA","p2c":1000}"#;
    assert!(matches!(with_protected(short_salt).decrypt(&pw, ALL_ALGS, ALL_ENCS), Err(JoseError::Malformed(_))));
}

#[test]
fn serializations_are_validated() {
    let (_, jwe) = sample();
    assert!(jwe.to_compact().is_err(), "AAD has no place in the compact form");
    for bad in ["a.b.c.d", "a.b.c.d.e.f", ".AA.AA.AA.AA", "e30.!!.AA.AA.AA"] {
        assert!(Jwe::from_compact(bad).is_err(), "{bad}");
    }
    for bad in [r#"[]"#, r#"{"recipients":[]}"#, r#"{"recipients":{},"iv":"AA","ciphertext":"AA","tag":"AA"}"#, r#"{"recipients":[{}],"encrypted_key":"AA","iv":"AA","ciphertext":"AA","tag":"AA"}"#, r#"{"iv":"AA","ciphertext":"AA"}"#] {
        assert!(Jwe::from_json(bad.as_bytes()).is_err(), "{bad}");
    }
}

#[test]
fn compressed_content_inflates_within_bounds() {
    let key = Jwk::oct([9u8; 32]);
    let r = [Recipient { key: &key, alg: KeyAlg::A256Kw, header: None }];
    let big = vec![b'a'; 100_000];
    let jwe = Jwe::encrypt(&big, Enc::A256Gcm, &r, EncryptOptions { zip: true, ..Default::default() }).unwrap();
    assert!(jwe.ciphertext.len() < 1_000, "compressed before encryption");
    assert_eq!(jwe.decrypt(&key, &[KeyAlg::A256Kw], &[Enc::A256Gcm]).unwrap(), big);
    // More than the bound inflates to an error, not an allocation.
    let bomb = vec![0u8; kernway_security::jose::jwe::MAX_INFLATED + 1];
    let jwe = Jwe::encrypt(&bomb, Enc::A256Gcm, &r, EncryptOptions { zip: true, ..Default::default() }).unwrap();
    assert!(matches!(jwe.decrypt(&key, &[KeyAlg::A256Kw], &[Enc::A256Gcm]), Err(JoseError::Malformed(m)) if m.contains("inflates")));
}

#[test]
fn several_recipients_share_one_content_key() {
    let a = Jwk::from_json(br#"{"kty":"oct","kid":"a","k":"AQEBAQEBAQEBAQEBAQEBAQ"}"#).unwrap();
    let b = Jwk::from_json(br#"{"kty":"oct","kid":"b","k":"AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI"}"#).unwrap();
    let ha = Map::from_iter([("alg".to_string(), Value::from("A128KW")), ("kid".to_string(), Value::from("a"))]);
    let hb = Map::from_iter([("alg".to_string(), Value::from("A256GCMKW")), ("kid".to_string(), Value::from("b"))]);
    let jwe = Jwe::encrypt(
        b"to both",
        Enc::A128Gcm,
        &[Recipient { key: &a, alg: KeyAlg::A128Kw, header: Some(ha) }, Recipient { key: &b, alg: KeyAlg::A256GcmKw, header: Some(hb) }],
        EncryptOptions::default(),
    )
    .unwrap();
    assert!(jwe.to_compact().is_err() && jwe.to_json_flattened().is_err());
    let parsed = Jwe::from_json(jwe.to_json().to_string().as_bytes()).unwrap();
    assert_eq!(parsed.recipients.len(), 2);
    // GCM key wrap's iv and tag went to its recipient's header.
    assert!(parsed.recipients[1].header.as_ref().unwrap().contains_key("tag"));
    for k in [&a, &b] {
        assert_eq!(parsed.decrypt(k, ALL_ALGS, ALL_ENCS).unwrap(), b"to both");
    }
    let dir = Jwk::oct([1u8; 16]);
    let r = [Recipient { key: &dir, alg: KeyAlg::Dir, header: None }, Recipient { key: &a, alg: KeyAlg::A128Kw, header: None }];
    assert!(Jwe::encrypt(b"x", Enc::A128Gcm, &r, EncryptOptions::default()).is_err(), "dir is the only recipient");
}

