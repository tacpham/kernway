//! JWS and JWK against the published test vectors: RFC 7520 ("Examples of
//! Protecting Content Using JOSE", machine-readable from ietf-jose/cookbook,
//! vendored in tests/support/jose-cookbook) and the examples of RFC 7515
//! Appendix A, RFC 7797, RFC 8037 and RFC 7638.
//!
//! Every reproducible example is signed and must come out byte-identical in
//! each serialization it lists; every example is parsed back from each
//! serialization and verified. An algorithm this implementation lacks must
//! be refused as unsupported — and only the ones named in `UNSUPPORTED`.
#![cfg(feature = "jose")]

use kernway_security::jose::{Alg, JoseError, Jwk, JwkSet, Jws};
use serde_json::{Map, Value};
use std::path::PathBuf;

/// Examples that need P-521 (ES512), which ring does not provide.
const UNSUPPORTED: &[&str] = &["4_3.ecdsa_signature.json #0 ES512", "4_8.multiple_signatures.json #1 ES512"];
/// The vendored JWS examples: 8 from RFC 7520 §4, 1 from RFC 8037.
const JWS_CASES: usize = 9;

fn dir(sub: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/support/jose-cookbook").join(sub)
}

fn files(sub: &str) -> Vec<PathBuf> {
    let mut f: Vec<PathBuf> = std::fs::read_dir(dir(sub)).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|x| x == "json")).collect();
    f.sort();
    f
}

fn list(v: &Value) -> Vec<Value> {
    match v {
        Value::Array(a) => a.clone(),
        other => vec![other.clone()],
    }
}

/// The protected header exactly as the example encodes it.
fn protected_json(signing: &Value) -> Option<String> {
    let b = signing.get("protected_b64u")?.as_str()?;
    Some(String::from_utf8(kernway_security::jose::b64url_decode_strict(b).unwrap()).unwrap())
}

fn unprotected(signing: &Value) -> Option<Map<String, Value>> {
    signing.get("unprotected").and_then(Value::as_object).cloned()
}

struct Outcome {
    checks: usize,
    unsupported: Vec<String>,
    failures: Vec<String>,
}

fn run_jws(path: &PathBuf, out: &mut Outcome) {
    let name = path.file_name().unwrap().to_string_lossy().to_string();
    let v: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let input = &v["input"];
    let payload = input["payload"].as_str().unwrap().as_bytes().to_vec();
    let keys: Vec<Jwk> = list(&input["key"]).iter().map(|k| Jwk::from_value(k).unwrap_or_else(|e| panic!("{name}: key: {e}"))).collect();
    let algs: Vec<String> = list(&input["alg"]).iter().map(|a| a.as_str().unwrap().to_string()).collect();
    let signings = list(&v["signing"]);
    let reproducible = v["reproducible"].as_bool().unwrap_or(false);
    let output = &v["output"];
    let detached = output.get("json").is_some_and(|j| j.get("payload").is_none());
    let mut fail = |what: String| out.failures.push(format!("{name}: {what}"));

    // Sign every signature; compare when the example is deterministic.
    let mut jws = Jws::new(payload.clone());
    let mut signable = true;
    for (i, s) in signings.iter().enumerate() {
        let alg = &algs[i];
        let tag = format!("{name} #{i} {alg}");
        match jws.sign(&keys[i], protected_json(s).as_deref(), unprotected(s)) {
            Ok(_) => {
                out.checks += 1;
                if reproducible {
                    let want = kernway_security::jose::b64url_decode_strict(s["sig"].as_str().unwrap()).unwrap();
                    if jws.signatures[i].signature != want {
                        fail(format!("#{i} {alg}: signature differs"));
                    }
                }
            }
            Err(JoseError::UnsupportedAlg(_)) => {
                out.unsupported.push(tag);
                signable = false;
            }
            Err(e) => fail(format!("#{i} {alg}: sign: {e}")),
        }
    }
    if signable {
        // Our own (possibly randomized) signatures verify.
        for (i, key) in keys.iter().enumerate().take(jws.signatures.len()) {
            out.checks += 1;
            if let Err(e) = jws.verify_signature(i, key, &Alg::ALL) {
                fail(format!("#{i}: own signature does not verify: {e}"));
            }
        }
        if reproducible {
            let compare = |what: &str, got: Result<Value, JoseError>, want: Option<&Value>, out: &mut Outcome| {
                let Some(want) = want else { return };
                out.checks += 1;
                match got {
                    Ok(g) if &g == want => {}
                    Ok(g) => out.failures.push(format!("{name}: {what}:\n  want {want}\n  got  {g}")),
                    Err(e) => out.failures.push(format!("{name}: {what}: {e}")),
                }
            };
            let compact = if detached { jws.to_compact_detached() } else { jws.to_compact() };
            compare("compact", compact.map(Value::String), output.get("compact"), out);
            compare("general JSON", jws.to_json(detached), output.get("json"), out);
            compare("flattened JSON", jws.to_json_flattened(detached), output.get("json_flat"), out);
        }
    }

    // Parse every serialization the example gives and verify each signature.
    let detached_payload = detached.then_some(payload.as_slice());
    let mut parsed: Vec<(&str, Result<Jws, JoseError>)> = Vec::new();
    if let Some(c) = output.get("compact").and_then(Value::as_str) {
        parsed.push(("compact", Jws::from_compact(c, detached_payload)));
    }
    for form in ["json", "json_flat"] {
        if let Some(j) = output.get(form) {
            parsed.push((form, Jws::from_json(j.to_string().as_bytes(), detached_payload)));
        }
    }
    for (form, p) in parsed {
        let p = match p {
            Ok(p) => p,
            Err(e) => {
                out.failures.push(format!("{name}: parse {form}: {e}"));
                continue;
            }
        };
        out.checks += 1;
        if p.payload != payload {
            out.failures.push(format!("{name}: {form}: payload differs"));
        }
        for i in 0..p.signatures.len() {
            let alg = p.signatures[i].alg().unwrap();
            match p.verify_signature(i, &keys[i], &Alg::ALL) {
                Ok(_) => out.checks += 1,
                Err(JoseError::UnsupportedAlg(_)) if out.unsupported.contains(&format!("{name} #{i} {alg}")) => {}
                Err(e) => out.failures.push(format!("{name}: {form} #{i} {alg}: verify: {e}")),
            }
        }
    }
}

#[test]
fn the_rfc_7520_jws_examples_sign_byte_identically_and_verify() {
    let mut out = Outcome { checks: 0, unsupported: Vec::new(), failures: Vec::new() };
    let cases = files("jws");
    for f in &cases {
        run_jws(f, &mut out);
    }
    for f in &out.failures {
        println!("jose-vectors: FAILED {f}");
    }
    for u in &out.unsupported {
        println!("jose-vectors: unsupported {u}");
    }
    println!("jose-vectors: TOTAL {} JWS examples, {} checks passed, {} unsupported, {} failed", cases.len(), out.checks, out.unsupported.len(), out.failures.len());
    assert_eq!(cases.len(), JWS_CASES, "the vendored examples are incomplete");
    assert!(out.failures.is_empty(), "{:#?}", out.failures);
    assert_eq!(out.unsupported, UNSUPPORTED, "exactly the known unsupported algorithms");
}

#[test]
fn the_rfc_7520_keys_parse() {
    // §3: EC P-521 public / private, RSA public / private, two symmetric keys.
    let want = [("EC", false), ("EC", true), ("RSA", false), ("RSA", true), ("oct", true), ("oct", true)];
    let files = files("jwk");
    assert_eq!(files.len(), want.len());
    for (f, (kty, private)) in files.iter().zip(want) {
        let k = Jwk::from_json(&std::fs::read(f).unwrap()).unwrap_or_else(|e| panic!("{}: {e}", f.display()));
        assert_eq!((k.kty(), k.is_private()), (kty, private), "{}", f.display());
        assert!(k.kid.is_some());
    }
    // A key's material never shows in Debug.
    let rsa = Jwk::from_json(&std::fs::read(&files[3]).unwrap()).unwrap();
    assert!(!format!("{rsa:?}").contains("bWUC9B"), "{rsa:?}");
}

/// RFC 7515 Appendix A.1's HMAC key, also used by RFC 7797.
const A1_KEY: &str = r#"{"kty":"oct","k":"AyM1SysPpbyDfgZld3umj1qzKObwVMkoqQ-EstJQLr_T-1qS0gZH75aKtMN3Yj0iPS4hcgUuTwjAzZr1Z9CAow"}"#;

#[test]
fn the_rfc_7515_appendix_a_examples() {
    // The JWT claims of the examples, with their CRLF line breaks.
    let payload = b"{\"iss\":\"joe\",\r\n \"exp\":1300819380,\r\n \"http://example.com/is_root\":true}";
    // A.1 HS256: deterministic, so signed and compared.
    let mut jws = Jws::new(payload.to_vec());
    jws.sign(&Jwk::from_json(A1_KEY.as_bytes()).unwrap(), Some("{\"typ\":\"JWT\",\r\n \"alg\":\"HS256\"}"), None).unwrap();
    assert_eq!(
        jws.to_compact().unwrap(),
        "eyJ0eXAiOiJKV1QiLA0KICJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ.dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
    );
    // A.3 ES256: randomized, so the RFC's signature is verified, and ours round-trips.
    let es = Jwk::from_json(br#"{"kty":"EC","crv":"P-256","x":"f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU","y":"x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0","d":"jpsQnnGQmL-YBIffH1136cspYG6-0iY7X1fCE9-E9LI"}"#).unwrap();
    let token = "eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ.DtEhU3ljbEg8L38VWAfUAqOyKAM6-Xx-F4GawxaepmXFCgfTjDxw5djxLa8ISlSApmWQxfKTUJqPP3-Kg6NU1Q";
    let parsed = Jws::from_compact(token, None).unwrap();
    assert_eq!(parsed.payload, payload);
    assert_eq!(parsed.verify(&es, &[Alg::ES256]).unwrap(), Alg::ES256);
    let mut ours = Jws::new(payload.to_vec());
    ours.sign(&es, Some(r#"{"alg":"ES256"}"#), None).unwrap();
    Jws::from_compact(&ours.to_compact().unwrap(), None).unwrap().verify(&es, &[Alg::ES256]).unwrap();
    // A.5: an unsecured JWS ("alg":"none") is never accepted.
    let none = "eyJhbGciOiJub25lIn0.eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ.";
    let p = Jws::from_compact(none, None).unwrap();
    assert!(matches!(p.verify(&Jwk::from_json(A1_KEY.as_bytes()).unwrap(), &Alg::ALL), Err(JoseError::UnsupportedAlg(a)) if a == "none"));
}

#[test]
fn the_rfc_7797_unencoded_payload_example() {
    // §4.2: {"alg":"HS256","b64":false,"crit":["b64"]} over "$.02".
    let key = Jwk::from_json(A1_KEY.as_bytes()).unwrap();
    let mut jws = Jws::new(b"$.02".to_vec());
    jws.sign(&key, Some(r#"{"alg":"HS256","b64":false,"crit":["b64"]}"#), None).unwrap();
    assert_eq!(jws.to_compact_detached().unwrap(), "eyJhbGciOiJIUzI1NiIsImI2NCI6ZmFsc2UsImNyaXQiOlsiYjY0Il19..A5dxf2s96_n5FLueVuW1Z_vh161FwXZC4YLPff6dmDY");
    let flat = serde_json::json!({"protected": "eyJhbGciOiJIUzI1NiIsImI2NCI6ZmFsc2UsImNyaXQiOlsiYjY0Il19", "payload": "$.02", "signature": "A5dxf2s96_n5FLueVuW1Z_vh161FwXZC4YLPff6dmDY"});
    assert_eq!(jws.to_json_flattened(false).unwrap(), flat);
    // "$.02" holds a '.', so it cannot travel unencoded in the compact form.
    assert!(jws.to_compact().is_err());
    let back = Jws::from_json(flat.to_string().as_bytes(), None).unwrap();
    assert_eq!(back.payload, b"$.02");
    back.verify(&key, &[Alg::HS256]).unwrap();
    // §4.1: the same payload, encoded.
    let mut enc = Jws::new(b"$.02".to_vec());
    enc.sign(&key, Some(r#"{"alg":"HS256"}"#), None).unwrap();
    assert_eq!(enc.to_compact().unwrap(), "eyJhbGciOiJIUzI1NiJ9.JC4wMg.5mvfOroL-g7HyqJoozehmsaqmvTYGEq5jTI1gVvoEoQ");
}

#[test]
fn the_rfc_7638_thumbprint_example() {
    let k = Jwk::from_json(br#"{"kty":"RSA","n":"0vx7agoebGcQSuuPiLJXZptN9nndrQmbXEps2aiAFbWhM78LhWx4cbbfAAtVT86zwu1RK7aPFFxuhDR1L6tSoc_BJECPebWKRXjBZCiFV4n3oknjhMstn64tZ_2W-5JsGY4Hc5n9yBXArwl93lqt7_RN5w6Cf0h4QyQ5v-65YGjQR0_FDW2QvzqY368QQMicAtaSqzs8KJZgnYb9c7d0zgdAZHzu6qMQvRL5hajrn1n91CbOpbISD08qNLyrdkt-bFTWhAI4vMQFh6WeZu0fM4lFd2NcRwr3XPksINHaQ-G_xBniIqbw0Ls1jF44-csFCur-kEgU8awapJzKnqDKgw","e":"AQAB","alg":"RS256","kid":"2011-04-29"}"#).unwrap();
    assert_eq!(k.thumbprint(), "NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs");
}

#[test]
fn refusals() {
    let key = Jwk::from_json(A1_KEY.as_bytes()).unwrap();
    let mut jws = Jws::new(b"payload".to_vec());
    jws.sign(&key, Some(r#"{"alg":"HS256"}"#), None).unwrap();
    let token = jws.to_compact().unwrap();
    let p = Jws::from_compact(&token, None).unwrap();
    // An algorithm the verifier did not allow is refused before the key is used.
    assert!(matches!(p.verify(&key, &[Alg::RS256]), Err(JoseError::AlgNotAllowed(_))));
    // A wrong key, a tampered payload.
    assert_eq!(p.verify(&Jwk::oct(b"another secret, long enough for HS256".to_vec()), &[Alg::HS256]), Err(JoseError::InvalidSignature));
    let mut parts: Vec<&str> = token.split('.').collect();
    parts[1] = "cGF5bG9hZA0";
    let tampered = parts.join(".");
    assert!(matches!(Jws::from_compact(&tampered, None).map(|j| j.verify(&key, &[Alg::HS256])), Ok(Err(JoseError::InvalidSignature)) | Err(_)));
    // RS256-as-HS256 confusion: an RSA public key never serves as an HMAC secret.
    let rsa = Jwk::from_json(&std::fs::read(dir("jwk").join("3_3.rsa_public_key.json")).unwrap()).unwrap();
    assert!(matches!(p.verify(&rsa, &Alg::ALL), Err(JoseError::KeyMismatch(_))));
    // A public key cannot sign; a key bound to another alg is refused.
    assert!(matches!(Jws::new(b"x".to_vec()).sign(&rsa, Some(r#"{"alg":"RS256"}"#), None), Err(JoseError::KeyMismatch(_))));
    // crit: unknown extensions, registered names, absent names, unprotected crit.
    for h in [r#"{"alg":"HS256","crit":["exp"],"exp":1}"#, r#"{"alg":"HS256","crit":["alg"]}"#, r#"{"alg":"HS256","crit":["b64"]}"#, r#"{"alg":"HS256","crit":[]}"#, r#"{"alg":"HS256","b64":false}"#] {
        assert!(matches!(Jws::new(b"x".to_vec()).sign(&key, Some(h), None), Err(JoseError::Critical(_))), "{h}");
    }
    let mut un = Map::new();
    un.insert("crit".into(), serde_json::json!(["b64"]));
    assert!(Jws::new(b"x".to_vec()).sign(&key, Some(r#"{"alg":"HS256"}"#), Some(un)).is_err());
    // A header parameter both protected and unprotected.
    let mut dup = Map::new();
    dup.insert("alg".into(), "HS256".into());
    assert!(Jws::new(b"x".to_vec()).sign(&key, Some(r#"{"alg":"HS256"}"#), Some(dup)).is_err());
    // Malformed compact forms and base64url.
    for t in ["a.b", "a.b.c.d", "eyJhbGciOiJIUzI1NiJ9.cGF5bG9hZA.c2ln=", "eyJhbGciOiJIUzI1NiJ9.cGF5bG9hZA+.c2ln"] {
        assert!(matches!(Jws::from_compact(t, None), Err(JoseError::Malformed(_))), "{t}");
    }
    // A JWK Set: unknown key types skipped; no kid → only a lone key.
    let set = JwkSet::from_json(br#"{"keys":[{"kty":"oct","kid":"a","k":"c2VjcmV0"},{"kty":"weird","kid":"b"}]}"#).unwrap();
    assert_eq!(set.keys.len(), 1);
    assert!(set.find(Some("a")).is_some() && set.find(Some("b")).is_none() && set.find(None).is_some());
}
