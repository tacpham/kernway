//! Write a self-signed certificate for `localhost` and its key, for the
//! HTTPS mode: `gen_cert <dir>` → `<dir>/cert.pem`, `<dir>/key.pem`.

fn main() {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).expect("usage: gen_cert <dir>"));
    std::fs::create_dir_all(&dir).expect("dir");
    let key = rcgen::KeyPair::generate().expect("key");
    let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("params").self_signed(&key).expect("cert");
    std::fs::write(dir.join("cert.pem"), cert.pem()).expect("write cert");
    std::fs::write(dir.join("key.pem"), key.serialize_pem()).expect("write key");
}
