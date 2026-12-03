//! `ServerTlsStream` and `server_config` against real clients over loopback,
//! certificates minted per run: the handshake with ALPN and SNI, bulk
//! transfer both ways, mutual TLS, session resumption, the split halves
//! working at the same time, close_notify, and bad input.

use std::cell::Cell;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::rc::Rc;
use std::sync::Arc;
use std::thread::JoinHandle;

use kernway_tls::rustls::{self, ClientConnection, HandshakeKind, StreamOwned};
use kernway_tls::{client_config, client_config_with_identity, server_config, AsyncTlsStream, CertCheck, ClientIdentity, ServerIdentity, ServerTlsStream};
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair};
use rt_net::AsyncTcpStream;

struct Ca {
    cert: rcgen::Certificate,
    key: KeyPair,
}

struct Leaf {
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
}

impl Ca {
    fn new(name: &str) -> Self {
        let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        p.distinguished_name.push(rcgen::DnType::CommonName, name);
        let key = KeyPair::generate().unwrap();
        let cert = p.self_signed(&key).unwrap();
        Self { cert, key }
    }

    fn pem(&self) -> Vec<u8> {
        self.cert.pem().into_bytes()
    }

    fn leaf(&self, names: &[&str], purpose: ExtendedKeyUsagePurpose) -> Leaf {
        let mut p = CertificateParams::new(names.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap();
        p.extended_key_usages = vec![purpose];
        let key = KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, &self.cert, &self.key).unwrap();
        Leaf { cert_pem: cert.pem().into_bytes(), key_pem: key.serialize_pem().into_bytes() }
    }
}

fn identity(leaf: &Leaf) -> ServerIdentity<'_> {
    ServerIdentity { cert_pem: &leaf.cert_pem, key_pem: &leaf.key_pem, client_ca_pem: None }
}

/// Accept `n` connections, one after another, each served by `serve` on an
/// executor of its own thread.
fn serve<T: Send + 'static>(
    config: Arc<rustls::ServerConfig>,
    n: usize,
    serve: impl Fn(ServerTlsStream) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<T>>>> + Send + 'static,
) -> (SocketAddr, JoinHandle<Vec<io::Result<T>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let h = std::thread::spawn(move || {
        let ex = rt_core::Executor::new().unwrap();
        (0..n)
            .map(|_| {
                let (tcp, _) = listener.accept().unwrap();
                ex.block_on(async {
                    let tcp = AsyncTcpStream::from_std(tcp)?;
                    let tls = ServerTlsStream::accept(tcp, Arc::clone(&config)).await?;
                    serve(tls).await
                })
                .unwrap()
            })
            .collect()
    });
    (addr, h)
}

/// A blocking rustls client.
fn dial(addr: SocketAddr, config: Arc<rustls::ClientConfig>, name: &str) -> io::Result<StreamOwned<ClientConnection, TcpStream>> {
    let tcp = TcpStream::connect(addr)?;
    tcp.set_read_timeout(Some(std::time::Duration::from_secs(10)))?;
    let conn = ClientConnection::new(config, name.to_string().try_into().unwrap()).map_err(io::Error::other)?;
    let mut tls = StreamOwned::new(conn, tcp);
    while tls.conn.is_handshaking() {
        tls.conn.complete_io(&mut tls.sock)?;
    }
    Ok(tls)
}

fn with_alpn(config: Arc<rustls::ClientConfig>, protocols: &[&[u8]]) -> Arc<rustls::ClientConfig> {
    let mut c = (*config).clone();
    c.alpn_protocols = protocols.iter().map(|p| p.to_vec()).collect();
    Arc::new(c)
}

fn pattern(len: usize, seed: u32) -> Vec<u8> {
    (0..len as u32).map(|i| (i.wrapping_mul(31).wrapping_add(seed) % 251) as u8).collect()
}

#[test]
fn a_client_is_answered_with_the_protocol_and_name_it_asked_for() {
    let ca = Ca::new("kw server CA");
    let leaf = ca.leaf(&["localhost"], ExtendedKeyUsagePurpose::ServerAuth);
    let config = server_config(identity(&leaf), &[b"h2", b"http/1.1"]).unwrap();
    let (addr, server) = serve(config, 1, |mut tls| {
        Box::pin(async move {
            let seen = (tls.alpn_protocol().map(<[u8]>::to_vec), tls.server_name().map(String::from));
            let mut buf = [0u8; 64];
            let n = tls.read(&mut buf).await?;
            tls.write_all(&buf[..n].to_ascii_uppercase()).await?;
            tls.close().await?;
            Ok(seen)
        })
    });
    let client = with_alpn(client_config(Some(&ca.pem()), CertCheck::Full).unwrap(), &[b"http/1.1"]);
    let mut c = dial(addr, client, "localhost").unwrap();
    assert_eq!(c.conn.alpn_protocol(), Some(&b"http/1.1"[..]), "the server's first choice the client offers");
    c.write_all(b"hello").unwrap();
    let mut got = Vec::new();
    c.read_to_end(&mut got).unwrap();
    assert_eq!(got, b"HELLO", "answered, then a clean close_notify ends the stream");
    let (alpn, sni) = server.join().unwrap().pop().unwrap().unwrap();
    assert_eq!(alpn.as_deref(), Some(&b"http/1.1"[..]));
    assert_eq!(sni.as_deref(), Some("localhost"));
}

#[test]
fn megabytes_both_ways_arrive_intact() {
    const UP: usize = 3 << 20;
    const DOWN: usize = 8 << 20;
    let ca = Ca::new("kw server CA");
    let leaf = ca.leaf(&["localhost"], ExtendedKeyUsagePurpose::ServerAuth);
    let (addr, server) = serve(server_config(identity(&leaf), &[]).unwrap(), 1, |mut tls| {
        Box::pin(async move {
            let mut got = Vec::with_capacity(UP);
            let mut buf = vec![0u8; 50_000];
            while got.len() < UP {
                let n = tls.read(&mut buf).await?;
                assert!(n > 0, "ended early");
                got.extend_from_slice(&buf[..n]);
            }
            let down = pattern(DOWN, 7);
            // A head and a body, as the HTTP layer writes them.
            tls.write_all_vectored(&[b"HEAD", &down]).await?;
            tls.close().await?;
            Ok(got == pattern(UP, 3))
        })
    });
    let mut c = dial(addr, client_config(Some(&ca.pem()), CertCheck::Full).unwrap(), "localhost").unwrap();
    c.write_all(&pattern(UP, 3)).unwrap();
    let mut down = Vec::new();
    c.read_to_end(&mut down).unwrap();
    assert_eq!(&down[..4], b"HEAD");
    assert!(down[4..] == pattern(DOWN, 7), "download corrupted ({} bytes)", down.len());
    assert!(server.join().unwrap().pop().unwrap().unwrap(), "upload corrupted");
}

#[test]
fn mutual_tls_lets_in_only_a_client_with_a_certificate_from_the_ca() {
    let ca = Ca::new("kw server CA");
    let clients = Ca::new("kw client CA");
    let strangers = Ca::new("kw stranger CA");
    let leaf = ca.leaf(&["localhost"], ExtendedKeyUsagePurpose::ServerAuth);
    let client_ca = clients.pem();
    let config = server_config(ServerIdentity { client_ca_pem: Some(&client_ca), ..identity(&leaf) }, &[]).unwrap();
    let (addr, server) = serve(config, 3, |mut tls| {
        Box::pin(async move {
            let cert = tls.peer_certificate().map(<[u8]>::to_vec);
            tls.write_all(b"in").await?;
            tls.close().await?;
            Ok(cert)
        })
    });
    let member = clients.leaf(&["client"], ExtendedKeyUsagePurpose::ClientAuth);
    let stranger = strangers.leaf(&["client"], ExtendedKeyUsagePurpose::ClientAuth);
    let attempt = |id: Option<&Leaf>| -> io::Result<Vec<u8>> {
        let id = id.map(|l| ClientIdentity { cert_pem: &l.cert_pem, key_pem: &l.key_pem });
        let cfg = client_config_with_identity(Some(&ca.pem()), CertCheck::Full, id).unwrap();
        let mut c = dial(addr, cfg, "localhost")?;
        let mut got = Vec::new();
        c.read_to_end(&mut got)?;
        Ok(got)
    };
    assert_eq!(attempt(Some(&member)).unwrap(), b"in");
    assert!(attempt(None).is_err(), "no certificate");
    assert!(attempt(Some(&stranger)).is_err(), "a certificate from another CA");
    let results = server.join().unwrap();
    assert!(results[0].as_ref().unwrap().is_some(), "the member's certificate is visible");
    assert!(results[1].is_err() && results[2].is_err(), "both refused at the handshake");
}

#[test]
fn a_returning_client_resumes_its_session() {
    let ca = Ca::new("kw server CA");
    let leaf = ca.leaf(&["localhost"], ExtendedKeyUsagePurpose::ServerAuth);
    let (addr, server) = serve(server_config(identity(&leaf), &[]).unwrap(), 2, |mut tls| {
        Box::pin(async move {
            tls.write_all(b"x").await?;
            tls.close().await?;
            Ok(())
        })
    });
    let client = client_config(Some(&ca.pem()), CertCheck::Full).unwrap();
    let mut kinds = Vec::new();
    for _ in 0..2 {
        let mut c = dial(addr, Arc::clone(&client), "localhost").unwrap();
        let mut got = Vec::new();
        // Reading takes the ticket the server sends after the handshake.
        c.read_to_end(&mut got).unwrap();
        kinds.push(c.conn.handshake_kind());
    }
    server.join().unwrap();
    assert_eq!(kinds, [Some(HandshakeKind::Full), Some(HandshakeKind::Resumed)]);
}

/// Both peers write 16 MiB before reading anything: far past what the
/// sockets buffer, so this finishes only if each side's reader runs while
/// its writer waits — the halves really are independent.
#[test]
fn split_halves_read_and_write_at_the_same_time() {
    const EACH: usize = 16 << 20;
    let ca = Ca::new("kw server CA");
    let leaf = ca.leaf(&["localhost"], ExtendedKeyUsagePurpose::ServerAuth);
    async fn both_ways<R, W>(mut read: R, mut write: W, seed: u32) -> io::Result<bool>
    where
        R: ReadHalf + 'static,
        W: WriteHalf,
    {
        let got = Rc::new(Cell::new(None));
        let out = Rc::clone(&got);
        rt_core::spawn(async move {
            let mut all = Vec::with_capacity(EACH);
            let mut buf = vec![0u8; 64 * 1024];
            while all.len() < EACH {
                match read.read_some(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => all.extend_from_slice(&buf[..n]),
                }
            }
            out.set(Some(all));
        });
        write.write_everything(&pattern(EACH, seed)).await?;
        loop {
            if let Some(all) = got.take() {
                return Ok(all == pattern(EACH, seed ^ 1));
            }
            rt_core::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
    let (addr, server) = serve(server_config(identity(&leaf), &[]).unwrap(), 1, |tls| {
        Box::pin(async move {
            let (r, w) = tls.into_split();
            both_ways(r, w, 1).await
        })
    });
    let client = client_config(Some(&ca.pem()), CertCheck::Full).unwrap();
    let ok = rt_core::Executor::new()
        .unwrap()
        .block_on(async move {
            let tcp = AsyncTcpStream::connect(addr).await.unwrap();
            let tls = AsyncTlsStream::connect(tcp, client, "localhost").await.unwrap();
            let (r, w) = tls.into_split();
            both_ways(r, w, 0).await.unwrap()
        })
        .unwrap();
    assert!(ok, "the client's download corrupted");
    assert!(server.join().unwrap().pop().unwrap().unwrap(), "the server's upload corrupted");
}

trait ReadHalf {
    async fn read_some(&mut self, buf: &mut [u8]) -> io::Result<usize>;
}
trait WriteHalf {
    async fn write_everything(&mut self, buf: &[u8]) -> io::Result<()>;
}
impl<C, D> ReadHalf for kernway_tls::TlsReadHalf<C>
where
    C: std::ops::DerefMut<Target = rustls::ConnectionCommon<D>>,
    D: rustls::SideData + 'static,
{
    async fn read_some(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.read(buf).await
    }
}
impl<C, D> WriteHalf for kernway_tls::TlsWriteHalf<C>
where
    C: std::ops::DerefMut<Target = rustls::ConnectionCommon<D>>,
    D: rustls::SideData + 'static,
{
    async fn write_everything(&mut self, buf: &[u8]) -> io::Result<()> {
        self.write_all(buf).await
    }
}

#[test]
fn a_client_that_does_not_speak_tls_fails_the_accept() {
    let ca = Ca::new("kw server CA");
    let leaf = ca.leaf(&["localhost"], ExtendedKeyUsagePurpose::ServerAuth);
    let (addr, server) = serve(server_config(identity(&leaf), &[]).unwrap(), 2, |_tls| Box::pin(async { Ok(()) }));
    let mut plain = TcpStream::connect(addr).unwrap();
    plain.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    drop(TcpStream::connect(addr).unwrap()); // hangs up before a byte
    let results = server.join().unwrap();
    assert!(results.iter().all(Result::is_err), "{results:?}");
}

#[test]
fn bad_identities_are_invalid_data() {
    let ca = Ca::new("kw server CA");
    let leaf = ca.leaf(&["localhost"], ExtendedKeyUsagePurpose::ServerAuth);
    let other = ca.leaf(&["localhost"], ExtendedKeyUsagePurpose::ServerAuth);
    for (cert, key) in [(&b""[..], &leaf.key_pem[..]), (&leaf.cert_pem[..], &b"nope"[..]), (&leaf.cert_pem[..], &other.key_pem[..])] {
        let err = server_config(ServerIdentity { cert_pem: cert, key_pem: key, client_ca_pem: None }, &[]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    }
}
