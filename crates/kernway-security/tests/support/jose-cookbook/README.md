# JOSE Cookbook (RFC 7520) — JWK, JWS and JWE examples

Vendored unchanged from ietf-jose/cookbook at commit
13692b68bfc18b99557a5b1ed311fd5077bfff04 (public domain, see `LICENSE`):
`jws/` and `jwk/` are RFC 7520 §3–4, `jws/rfc8037_ed25519.json` is
`curve25519/jws.json` (RFC 8037 Appendix A.4). The repository's `rfc7797`
files are not used: one is not valid JSON and the other omits `crit`, so
the RFC 7797 example is taken from the RFC text in
`crates/kernway-security/tests/jose_vectors.rs`. `jwe/` is RFC 7520 §5,
for `crates/kernway-security/tests/jwe_vectors.rs`.
