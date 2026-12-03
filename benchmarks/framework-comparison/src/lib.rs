//! What the `json` workload deserializes and serializes — one definition shared
//! by all three servers, so each does exactly the same serde work and returns
//! byte-identical bodies.

use serde::{Deserialize, Serialize};

/// The request body the load driver POSTs to `/json`.
#[derive(Deserialize)]
pub struct Order {
    pub id: u64,
    pub customer: String,
    pub email: String,
    pub items: Vec<Item>,
    pub express: bool,
}

#[derive(Deserialize)]
pub struct Item {
    pub sku: String,
    pub qty: u32,
    pub price: f64,
}

/// The reply: computed from the order, so the handler cannot skip the parse.
#[derive(Serialize)]
pub struct Receipt {
    pub id: u64,
    pub customer: String,
    pub lines: usize,
    pub units: u32,
    pub total: f64,
    pub express: bool,
}

impl Receipt {
    pub fn for_order(order: Order) -> Receipt {
        Receipt {
            id: order.id,
            lines: order.items.len(),
            units: order.items.iter().map(|i| i.qty).sum(),
            total: order.items.iter().map(|i| f64::from(i.qty) * i.price).sum(),
            customer: order.customer,
            express: order.express,
        }
    }
}

/// The `/plaintext` body.
pub const HELLO: &str = "Hello, World!";

/// The HTTPS mode's certificate and key, PEM, if `TLS_CERT` and `TLS_KEY`
/// name them (`gen_cert` writes a pair).
pub fn tls_paths() -> Option<(String, String)> {
    Some((std::env::var("TLS_CERT").ok()?, std::env::var("TLS_KEY").ok()?))
}

/// A rustls server config for axum and actix in the HTTPS mode: the same
/// certificate, ring, ALPN `http/1.1` — what Kernway builds from the files.
pub fn rustls_server_config() -> Option<rustls::ServerConfig> {
    use rustls::pki_types::pem::PemObject;
    let (cert, key) = tls_paths()?;
    let certs = rustls::pki_types::CertificateDer::pem_file_iter(cert).ok()?.collect::<Result<Vec<_>, _>>().ok()?;
    let key = rustls::pki_types::PrivateKeyDer::from_pem_file(key).ok()?;
    let mut config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .ok()?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .ok()?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Some(config)
}
