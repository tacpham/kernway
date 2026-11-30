//! AWS Signature Version 4 for S3: signed request headers and presigned
//! URLs. HMAC-SHA256 and SHA-256 come from `kernway-wire` (shared with the
//! SCRAM clients); the canonical forms are written out here.

use kernway_wire::scram::Hash;

/// The SHA-256 of an empty payload.
pub const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Credentials and region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Credentials {
    /// Access key id.
    pub access_key: String,
    /// Secret access key.
    pub secret_key: String,
    /// Session token (temporary credentials), if any.
    pub session_token: Option<String>,
    /// Region (`us-east-1` for MinIO and most S3-compatible stores).
    pub region: String,
}

/// Lowercase hex.
pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// SHA-256 as lowercase hex.
pub fn sha256_hex(data: &[u8]) -> String {
    hex(&Hash::Sha256.hash(data))
}

/// URI-encode per SigV4: unreserved characters kept, everything else
/// `%XX`; `/` kept when `keep_slash` (object key paths).
pub fn uri_encode(s: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            b'/' if keep_slash => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// `YYYYMMDD'T'HHMMSS'Z'` for a Unix time (UTC).
pub fn amz_date(unix: u64) -> String {
    let days = (unix / 86_400) as i64;
    let secs = unix % 86_400;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z", secs / 3600, secs / 60 % 60, secs % 60)
}

/// The signing key for a day, region and service.
pub fn signing_key(c: &Credentials, date: &str, service: &str) -> Vec<u8> {
    let k = Hash::Sha256.hmac(format!("AWS4{}", c.secret_key).as_bytes(), date.as_bytes());
    let k = Hash::Sha256.hmac(&k, c.region.as_bytes());
    let k = Hash::Sha256.hmac(&k, service.as_bytes());
    Hash::Sha256.hmac(&k, b"aws4_request")
}

/// The canonical query string: parameters sorted by key, then value; keys
/// and values encoded.
pub fn canonical_query(query: &[(String, String)]) -> String {
    let mut q: Vec<(String, String)> = query.iter().map(|(k, v)| (uri_encode(k, false), uri_encode(v, false))).collect();
    q.sort();
    q.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&")
}

/// Remove `.` / `..` segments and empty segments (`//`) from a path
/// (RFC 3986 §5.2.4), keeping a trailing slash.
pub fn normalize_path(path: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for seg in path.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                out.pop();
            }
            s => out.push(s),
        }
    }
    let trailing = path.ends_with('/') && !out.is_empty();
    let mut p = format!("/{}", out.join("/"));
    if trailing {
        p.push('/');
    }
    p
}

/// The canonical headers and the signed-header list: names lowercased and
/// sorted, values trimmed with inner whitespace runs (folded lines too)
/// collapsed to one space, repeated headers joined with `,` in the order
/// they were given.
pub fn canonical_headers(headers: &[(String, String)]) -> (String, String) {
    let mut h: Vec<(String, String)> = Vec::new();
    for (k, v) in headers {
        let k = k.to_ascii_lowercase();
        let v = v.split_whitespace().collect::<Vec<_>>().join(" ");
        match h.iter_mut().find(|(n, _)| *n == k) {
            Some((_, have)) => {
                have.push(',');
                have.push_str(&v);
            }
            None => h.push((k, v)),
        }
    }
    h.sort_by(|a, b| a.0.cmp(&b.0));
    let canonical = h.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed = h.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>().join(";");
    (canonical, signed)
}

/// A request to sign.
#[derive(Debug, Clone, Copy)]
pub struct SignRequest<'a> {
    /// `GET`, `PUT` …
    pub method: &'a str,
    /// The path: raw, or already URI-encoded when the signer does not
    /// encode it (S3).
    pub path: &'a str,
    /// Query parameters, decoded.
    pub query: &'a [(String, String)],
    /// Every header to sign (`host` included), names in any case.
    pub headers: &'a [(String, String)],
    /// The payload's SHA-256 (hex), `UNSIGNED-PAYLOAD` or a
    /// `STREAMING-…` marker.
    pub payload_hash: &'a str,
}

/// A computed signature, with its intermediate forms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signed {
    /// The canonical request.
    pub canonical_request: String,
    /// The string to sign.
    pub string_to_sign: String,
    /// The signature (hex).
    pub signature: String,
    /// Header mode: headers to add to the request (`X-Amz-Date`,
    /// `X-Amz-Security-Token`, `Authorization`). Query mode: parameters to
    /// add to the URL (`X-Amz-*`, `X-Amz-Signature` last).
    pub add: Vec<(String, String)>,
}

impl Signed {
    /// The `Authorization` header (header mode).
    pub fn authorization(&self) -> Option<&str> {
        self.add.iter().find(|(k, _)| k == "Authorization").map(|(_, v)| v.as_str())
    }
}

/// An AWS Signature Version 4 signer for one service and instant.
#[derive(Debug, Clone, Copy)]
pub struct Signer<'a> {
    /// Credentials and region.
    pub credentials: &'a Credentials,
    /// The signing name (`s3`, `sts`, `execute-api` …).
    pub service: &'a str,
    /// `YYYYMMDD'T'HHMMSS'Z'`.
    pub amz_date: &'a str,
    /// Normalize the path (every service but S3).
    pub normalize_path: bool,
    /// URI-encode the path given; S3 is given its already-encoded path and
    /// signs it as is (no double encoding).
    pub encode_path: bool,
    /// Sign the session token (the default); some services want it added
    /// after signing.
    pub sign_session_token: bool,
}

impl<'a> Signer<'a> {
    /// A signer for a service other than S3 (path normalized and encoded).
    pub fn new(credentials: &'a Credentials, service: &'a str, amz_date: &'a str) -> Self {
        Signer { credentials, service, amz_date, normalize_path: true, encode_path: true, sign_session_token: true }
    }

    /// A signer for S3: the path signed exactly as sent.
    pub fn s3(credentials: &'a Credentials, amz_date: &'a str) -> Self {
        Signer { credentials, service: "s3", amz_date, normalize_path: false, encode_path: false, sign_session_token: true }
    }

    /// `YYYYMMDD/region/service/aws4_request`.
    pub fn scope(&self) -> String {
        format!("{}/{}/{}/aws4_request", &self.amz_date[..8], self.credentials.region, self.service)
    }

    fn key(&self) -> Vec<u8> {
        signing_key(self.credentials, &self.amz_date[..8], self.service)
    }

    /// The canonical URI of a path.
    pub fn canonical_uri(&self, path: &str) -> String {
        let p = if path.is_empty() { "/" } else { path };
        let p = if self.normalize_path { normalize_path(p) } else { p.to_string() };
        if self.encode_path {
            uri_encode(&p, true)
        } else {
            p
        }
    }

    fn sign(&self, method: &str, path: &str, query: &str, headers: &[(String, String)], payload_hash: &str) -> (String, String, String, String) {
        let (canonical_headers, signed_headers) = canonical_headers(headers);
        let canonical_request = format!("{method}\n{}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}", self.canonical_uri(path));
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", self.amz_date, self.scope(), sha256_hex(canonical_request.as_bytes()));
        let signature = hex(&Hash::Sha256.hmac(&self.key(), string_to_sign.as_bytes()));
        (canonical_request, string_to_sign, signature, signed_headers)
    }

    /// Sign with the `Authorization` header. `X-Amz-Date` (and the session
    /// token) are added and signed; anything else to sign, such as
    /// `x-amz-content-sha256`, must be in `req.headers`.
    pub fn sign_headers(&self, req: &SignRequest) -> Signed {
        let mut headers = req.headers.to_vec();
        let mut add = vec![("X-Amz-Date".to_string(), self.amz_date.to_string())];
        headers.push(("x-amz-date".into(), self.amz_date.into()));
        let token = self.credentials.session_token.clone();
        if let (Some(t), true) = (&token, self.sign_session_token) {
            headers.push(("x-amz-security-token".into(), t.clone()));
            add.push(("X-Amz-Security-Token".into(), t.clone()));
        }
        let (canonical_request, string_to_sign, signature, signed_headers) = self.sign(req.method, req.path, &canonical_query(req.query), &headers, req.payload_hash);
        if let (Some(t), false) = (token, self.sign_session_token) {
            add.push(("X-Amz-Security-Token".into(), t));
        }
        add.push(("Authorization".into(), format!("AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={signed_headers}, Signature={signature}", self.credentials.access_key, self.scope())));
        Signed { canonical_request, string_to_sign, signature, add }
    }

    /// Sign in the query string (a presigned URL), valid for
    /// `expires_secs`; every header in `req.headers` is signed.
    pub fn presign(&self, req: &SignRequest, expires_secs: u64) -> Signed {
        let (_, signed_headers) = canonical_headers(req.headers);
        let mut add = vec![
            ("X-Amz-Algorithm".to_string(), "AWS4-HMAC-SHA256".to_string()),
            ("X-Amz-Credential".into(), format!("{}/{}", self.credentials.access_key, self.scope())),
            ("X-Amz-Date".into(), self.amz_date.into()),
            ("X-Amz-Expires".into(), expires_secs.to_string()),
        ];
        let token = self.credentials.session_token.clone();
        if let (Some(t), true) = (&token, self.sign_session_token) {
            add.push(("X-Amz-Security-Token".into(), t.clone()));
        }
        add.push(("X-Amz-SignedHeaders".into(), signed_headers));
        let mut query = req.query.to_vec();
        query.extend(add.iter().cloned());
        let (canonical_request, string_to_sign, signature, _) = self.sign(req.method, req.path, &canonical_query(&query), req.headers, req.payload_hash);
        if let (Some(t), false) = (token, self.sign_session_token) {
            add.push(("X-Amz-Security-Token".into(), t));
        }
        add.push(("X-Amz-Signature".into(), signature.clone()));
        Signed { canonical_request, string_to_sign, signature, add }
    }

    /// The signer of an `aws-chunked` body's chunks, chained from the
    /// request's (seed) signature.
    pub fn chunks(&self, seed_signature: &str) -> ChunkSigner {
        ChunkSigner { key: self.key(), amz_date: self.amz_date.to_string(), scope: self.scope(), previous: seed_signature.to_string() }
    }
}

/// The `x-amz-content-sha256` of a signed `aws-chunked` body.
pub const STREAMING_PAYLOAD: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
/// The same, with signed trailing headers (checksums).
pub const STREAMING_PAYLOAD_TRAILER: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";

/// Signs the chunks of an `aws-chunked` upload, each chained to the one
/// before (S3 "Signature Calculations for the Authorization Header:
/// Transferring Payload in Multiple Chunks").
#[derive(Debug, Clone)]
pub struct ChunkSigner {
    key: Vec<u8>,
    amz_date: String,
    scope: String,
    previous: String,
}

impl ChunkSigner {
    fn chain(&mut self, to_sign: String) -> String {
        let sig = hex(&Hash::Sha256.hmac(&self.key, to_sign.as_bytes()));
        self.previous = sig.clone();
        sig
    }

    /// The signature of the next chunk (empty for the final one).
    pub fn sign_chunk(&mut self, data: &[u8]) -> String {
        let to_sign = format!("AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{EMPTY_SHA256}\n{}", self.amz_date, self.scope, self.previous, sha256_hex(data));
        self.chain(to_sign)
    }

    /// The next chunk framed for the wire: `hex-size;chunk-signature=…`.
    pub fn frame_chunk(&mut self, data: &[u8]) -> Vec<u8> {
        let sig = self.sign_chunk(data);
        let mut out = format!("{:x};chunk-signature={sig}\r\n", data.len()).into_bytes();
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
        out
    }

    /// The signature of the trailing headers, after the final chunk.
    pub fn sign_trailer(&mut self, trailers: &[(String, String)]) -> String {
        let canonical: String = trailers.iter().map(|(k, v)| format!("{}:{}\n", k.to_ascii_lowercase(), v.trim())).collect();
        let to_sign = format!("AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{}\n{}", self.amz_date, self.scope, self.previous, sha256_hex(canonical.as_bytes()));
        self.chain(to_sign)
    }
}

/// The wire length of an `aws-chunked` body of `len` bytes sent in
/// `chunk` -byte chunks (each line carries a 64-hex signature), for
/// `Content-Length`.
pub fn chunked_length(len: u64, chunk: u64) -> u64 {
    let line = |n: u64| format!("{n:x}").len() as u64 + ";chunk-signature=".len() as u64 + 64 + 2 + n + 2;
    let full = len / chunk;
    let rest = len % chunk;
    full * line(chunk) + if rest > 0 { line(rest) } else { 0 } + line(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn example() -> Credentials {
        // The credentials of the AWS S3 SigV4 documentation examples.
        Credentials {
            access_key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
            region: "us-east-1".into(),
        }
    }

    fn h(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    fn s3_auth(method: &str, path: &str, query: &[(String, String)], headers: &[(&str, &str)], payload: &str) -> String {
        let c = example();
        let mut headers = h(headers);
        headers.push(("x-amz-content-sha256".into(), payload.into()));
        let req = SignRequest { method, path, query, headers: &headers, payload_hash: payload };
        Signer::s3(&c, "20130524T000000Z").sign_headers(&req).authorization().unwrap().to_string()
    }

    // The examples of the S3 API reference, "Signature Calculations for the
    // Authorization Header: Transferring Payload in a Single Chunk".

    #[test]
    fn matches_the_aws_get_object_example() {
        let auth = s3_auth("GET", "/test.txt", &[], &[("Host", "examplebucket.s3.amazonaws.com"), ("Range", "bytes=0-9")], EMPTY_SHA256);
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn matches_the_aws_put_object_example() {
        // The key "test$file.text": S3 signs the path as sent, `$` encoded once.
        let payload = sha256_hex(b"Welcome to Amazon S3.");
        assert_eq!(payload, "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072");
        let auth = s3_auth(
            "PUT",
            &format!("/{}", uri_encode("test$file.text", true)),
            &[],
            &[("Host", "examplebucket.s3.amazonaws.com"), ("Date", "Fri, 24 May 2013 00:00:00 GMT"), ("x-amz-storage-class", "REDUCED_REDUNDANCY")],
            &payload,
        );
        assert!(auth.contains("SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class,"), "{auth}");
        assert!(auth.ends_with("Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"), "{auth}");
    }

    #[test]
    fn matches_the_aws_bucket_lifecycle_and_list_objects_examples() {
        let host = [("Host", "examplebucket.s3.amazonaws.com")];
        let auth = s3_auth("GET", "/", &h(&[("lifecycle", "")]), &host, EMPTY_SHA256);
        assert!(auth.ends_with("Signature=fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"), "{auth}");
        let auth = s3_auth("GET", "/", &h(&[("max-keys", "2"), ("prefix", "J")]), &host, EMPTY_SHA256);
        assert!(auth.ends_with("Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"), "{auth}");
    }

    #[test]
    fn matches_the_aws_presigned_url_example() {
        // "Authenticating Requests: Using Query Parameters".
        let c = example();
        let headers = h(&[("Host", "examplebucket.s3.amazonaws.com")]);
        let req = SignRequest { method: "GET", path: "/test.txt", query: &[], headers: &headers, payload_hash: "UNSIGNED-PAYLOAD" };
        let s = Signer::s3(&c, "20130524T000000Z").presign(&req, 86_400);
        assert_eq!(s.signature, "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
        let q = canonical_query(&s.add);
        assert!(q.contains("X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"), "{q}");
    }

    // "Signature Calculations for the Authorization Header: Transferring
    // Payload in Multiple Chunks" — and the variant with trailing headers.

    #[test]
    fn matches_the_aws_chunked_upload_example() {
        let c = example();
        let headers = h(&[
            ("Host", "s3.amazonaws.com"),
            ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
            ("Content-Encoding", "aws-chunked"),
            ("x-amz-decoded-content-length", "66560"),
            ("Content-Length", &chunked_length(66_560, 65_536).to_string()),
            ("x-amz-content-sha256", STREAMING_PAYLOAD),
        ]);
        assert_eq!(chunked_length(66_560, 65_536), 66_824, "the example's Content-Length");
        let signer = Signer::s3(&c, "20130524T000000Z");
        let req = SignRequest { method: "PUT", path: "/examplebucket/chunkObject.txt", query: &[], headers: &headers, payload_hash: STREAMING_PAYLOAD };
        let seed = signer.sign_headers(&req).signature;
        assert_eq!(seed, "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9");
        let mut chunks = signer.chunks(&seed);
        let first = chunks.frame_chunk(&[b'a'; 65_536]);
        assert!(first.starts_with(b"10000;chunk-signature=ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648\r\n"));
        assert_eq!(chunks.sign_chunk(&[b'a'; 1024]), "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497");
        assert_eq!(chunks.frame_chunk(&[]), b"0;chunk-signature=b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9\r\n\r\n");
    }

    #[test]
    fn matches_the_aws_chunked_upload_with_trailer_example() {
        let c = example();
        let headers = h(&[
            ("Host", "s3.amazonaws.com"),
            ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
            ("Content-Encoding", "aws-chunked"),
            ("x-amz-decoded-content-length", "66560"),
            ("x-amz-trailer", "x-amz-checksum-crc32c"),
            ("x-amz-content-sha256", STREAMING_PAYLOAD_TRAILER),
        ]);
        let signer = Signer::s3(&c, "20130524T000000Z");
        let req = SignRequest { method: "PUT", path: "/examplebucket/chunkObject.txt", query: &[], headers: &headers, payload_hash: STREAMING_PAYLOAD_TRAILER };
        let seed = signer.sign_headers(&req);
        assert_eq!(seed.string_to_sign.rsplit('\n').next(), Some("44d48b8c2f70eae815a0198cc73d7a546a73a93359c070abbaa5e6c7de112559"));
        assert_eq!(seed.signature, "106e2a8a18243abcf37539882f36619c00e2dfc72633413f02d3b74544bfeb8e");
        let mut chunks = signer.chunks(&seed.signature);
        assert_eq!(chunks.sign_chunk(&[b'a'; 65_536]), "b474d8862b1487a5145d686f57f013e54db672cee1c953b3010fb58501ef5aa2");
        assert_eq!(chunks.sign_chunk(&[b'a'; 1024]), "1c1344b170168f8e65b41376b44b20fe354e373826ccbbe2c1d40a8cae51e5c7");
        assert_eq!(chunks.sign_chunk(&[]), "2ca2aba2005185cf7159c6277faf83795951dd77a3a99e6e65d5c9f85863f992");
        assert_eq!(chunks.sign_trailer(&h(&[("x-amz-checksum-crc32c", "sOO8/Q==")])), "d81f82fc3505edab99d459891051a732e8730629a2e4a59689829ca17fe2e435");
    }

    #[test]
    fn dates_and_encoding() {
        assert_eq!(amz_date(0), "19700101T000000Z");
        assert_eq!(amz_date(1_369_353_600), "20130524T000000Z");
        assert_eq!(amz_date(951_782_400 + 3661), "20000229T010101Z", "leap day");
        assert_eq!(uri_encode("ảnh/khách hàng 1.jpg", true), "%E1%BA%A3nh/kh%C3%A1ch%20h%C3%A0ng%201.jpg");
        assert_eq!(uri_encode("a/b+c=d", false), "a%2Fb%2Bc%3Dd");
        assert_eq!(sha256_hex(b""), EMPTY_SHA256);
        assert_eq!(normalize_path("//a/./b/../c//"), "/a/c/");
        assert_eq!(normalize_path("/a/.."), "/");
    }
}
