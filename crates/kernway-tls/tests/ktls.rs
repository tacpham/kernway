//! Kernel TLS against a real rustls client, for every version and cipher the
//! kernel runs: a request sent right behind the handshake (decrypted by
//! rustls or still in the socket when the keys move), data both ways, a file
//! by `sendfile`, and
//! `close_notify` from each side. Where this kernel has no TLS (a container
//! without the module) the probe says so and each case is skipped.
#![cfg(target_os = "linux")]

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;

use kernway_tls::ktls::IntoKernel;
use kernway_tls::rustls::{self, ClientConnection, StreamOwned};
use kernway_tls::{server_config, ServerIdentity, ServerTlsStream};
use rt_net::ktls::{Cipher, Version};
use rt_net::AsyncTcpStream;

struct Identity {
    ca_der: Vec<u8>,
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
}

fn identity() -> Identity {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut p = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = p.self_signed(&ca_key).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let leaf = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap().signed_by(&key, &ca, &ca_key).unwrap();
    Identity { ca_der: ca.der().to_vec(), cert_pem: leaf.pem().into_bytes(), key_pem: key.serialize_pem().into_bytes() }
}

/// A client limited to one version and one cipher suite.
fn client(id: &Identity, version: Version, cipher: Cipher) -> Arc<rustls::ClientConfig> {
    let base = rustls::crypto::ring::default_provider();
    let suites = base
        .cipher_suites
        .iter()
        .copied()
        .filter(|s| {
            let name = format!("{:?}", s.suite());
            let v = match s.version().version {
                rustls::ProtocolVersion::TLSv1_3 => Version::Tls13,
                _ => Version::Tls12,
            };
            let c = if name.contains("AES_128_GCM") {
                Cipher::Aes128Gcm
            } else if name.contains("AES_256_GCM") {
                Cipher::Aes256Gcm
            } else {
                Cipher::Chacha20Poly1305
            };
            v == version && c == cipher
        })
        .collect();
    let provider = rustls::crypto::CryptoProvider { cipher_suites: suites, ..base };
    let versions: &[&rustls::SupportedProtocolVersion] = match version {
        Version::Tls13 => &[&rustls::version::TLS13],
        Version::Tls12 => &[&rustls::version::TLS12],
    };
    let mut roots = rustls::RootCertStore::empty();
    roots.add(rustls::pki_types::CertificateDer::from(id.ca_der.clone())).unwrap();
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(config)
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len as u32).map(|i| (i.wrapping_mul(31) % 251) as u8).collect()
}

const FILE_LEN: usize = 3 * 1024 * 1024 + 17;

/// Serve one connection on a thread of its own: hand the session to the
/// kernel, answer "ping" with "pong" + 100 KiB, send a file, then read until
/// the client's close_notify. Returns whether the kernel took the session,
/// and whether the socket did completion I/O (io_uring), which keeps it in
/// rustls — then the same exchange runs there.
fn serve(config: Arc<rustls::ServerConfig>, file: std::path::PathBuf) -> (SocketAddr, std::thread::JoinHandle<io::Result<(bool, bool)>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let h = std::thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        rt_core::Executor::new().unwrap().block_on(async move {
            let tcp = AsyncTcpStream::from_std(tcp)?;
            let completion = tcp.is_completion();
            let tls = ServerTlsStream::accept(tcp, config).await?;
            let body = std::fs::read(&file)?;
            match tls.into_kernel() {
                Ok(mut k) => {
                    let mut buf = [0u8; 4];
                    let mut got = 0;
                    while got < 4 {
                        let n = k.read(&mut buf[got..]).await?;
                        assert!(n > 0, "the pipelined request arrives through the kernel");
                        got += n;
                    }
                    assert_eq!(&buf, b"ping");
                    k.write_head_body(b"pong", &pattern(100 * 1024)).await?;
                    let f = std::fs::File::open(&file)?;
                    let mut sent = 0;
                    while sent < FILE_LEN {
                        sent += k.send_file(&f, sent as u64, FILE_LEN - sent).await?;
                    }
                    let mut rest = [0u8; 16];
                    assert_eq!(k.read(&mut rest).await?, 0, "the client's close_notify is the end");
                    k.close_now();
                    Ok((true, completion))
                }
                Err(IntoKernel::Kept(mut tls)) => {
                    let mut buf = [0u8; 4];
                    let mut got = 0;
                    while got < 4 {
                        got += tls.read(&mut buf[got..]).await?;
                    }
                    assert_eq!(&buf, b"ping");
                    tls.write_all_vectored(&[b"pong", &pattern(100 * 1024), &body]).await?;
                    let mut rest = [0u8; 16];
                    assert_eq!(tls.read(&mut rest).await?, 0);
                    tls.close().await?;
                    Ok((false, completion))
                }
                Err(IntoKernel::Lost(e)) => Err(e),
            }
        })?
    });
    (addr, h)
}

#[test]
fn a_session_handed_to_the_kernel_talks_to_rustls_for_every_cipher_it_runs() {
    let support = rt_net::ktls::probe();
    assert!(support.any() || std::env::var_os("KW_EXPECT_KTLS").is_none(), "the tls module is loaded, yet the probe found nothing");
    if !support.any() {
        eprintln!("no kernel TLS here: skipped");
        return;
    }
    let id = identity();
    let config = server_config(ServerIdentity { cert_pem: &id.cert_pem, key_pem: &id.key_pem, client_ca_pem: None }, &[]).unwrap();
    let dir = std::env::temp_dir().join(format!("kw-ktls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("body");
    let content = pattern(FILE_LEN);
    std::fs::write(&file, &content).unwrap();
    let mut ran = 0;
    for version in [Version::Tls13, Version::Tls12] {
        for cipher in [Cipher::Aes128Gcm, Cipher::Aes256Gcm, Cipher::Chacha20Poly1305] {
            if !support.has(version, cipher) {
                eprintln!("{version:?} {cipher:?}: not in this kernel");
                continue;
            }
            let (addr, server) = serve(Arc::clone(&config), file.clone());
            let tcp = TcpStream::connect(addr).unwrap();
            tcp.set_read_timeout(Some(std::time::Duration::from_secs(10))).unwrap();
            let conn = ClientConnection::new(client(&id, version, cipher), "localhost".try_into().unwrap()).unwrap();
            let mut c = StreamOwned::new(conn, tcp);
            // The request goes out with the client's Finished, before the
            // server has moved anything to the kernel.
            c.write_all(b"ping").unwrap();
            c.flush().unwrap();
            let mut want = b"pong".to_vec();
            want.extend(pattern(100 * 1024));
            want.extend(&content);
            let mut got = vec![0u8; want.len()];
            c.read_exact(&mut got).unwrap();
            assert!(got == want, "{version:?} {cipher:?}: the bytes differ");
            c.conn.send_close_notify();
            c.flush().unwrap();
            let mut end = [0u8; 1];
            assert_eq!(c.read(&mut end).unwrap(), 0, "{version:?} {cipher:?}: the server's close_notify");
            let (moved, completion) = server.join().unwrap().unwrap();
            assert_eq!(moved, !completion, "{version:?} {cipher:?}: moved {moved}, completion I/O {completion}");
            ran += 1;
        }
    }
    std::fs::remove_dir_all(&dir).ok();
    assert!(ran > 0);
}

#[test]
fn a_session_holding_part_of_a_record_is_kept_in_user_space() {
    if !rt_net::ktls::probe().any() {
        return;
    }
    let id = identity();
    let config = server_config(ServerIdentity { cert_pem: &id.cert_pem, key_pem: &id.key_pem, client_ca_pem: None }, &[]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        rt_core::Executor::new().unwrap().block_on(async move {
            let mut tls = ServerTlsStream::accept(AsyncTcpStream::from_std(tcp).unwrap(), config).await.unwrap();
            let mut buf = [0u8; 4];
            let mut got = 0;
            while got < 4 {
                got += tls.read(&mut buf[got..]).await.unwrap();
            }
            // The read took the start of the next record too: rustls holds
            // bytes the kernel would never see, so the keys must not move.
            matches!(tls.into_kernel(), Err(IntoKernel::Kept(_)))
        })
    });
    let tcp = TcpStream::connect(addr).unwrap();
    let conn = ClientConnection::new(client(&id, Version::Tls13, Cipher::Aes128Gcm), "localhost".try_into().unwrap()).unwrap();
    let mut c = StreamOwned::new(conn, tcp);
    while c.conn.is_handshaking() {
        c.conn.complete_io(&mut c.sock).unwrap();
    }
    // One write: a whole record ("ping") and three bytes of the next header.
    c.conn.writer().write_all(b"ping").unwrap();
    let mut wire = Vec::new();
    while c.conn.wants_write() {
        c.conn.write_tls(&mut wire).unwrap();
    }
    wire.extend([23, 3, 3]);
    c.sock.write_all(&wire).unwrap();
    assert!(server.join().unwrap().unwrap(), "kept");
}

/// The server's case: requests and responses over rustls first (an upload
/// among them), then the move right after a response head written by
/// rustls, a file by sendfile, and more requests — for every version and
/// cipher the kernel runs.
#[test]
fn a_session_moves_mid_connection_after_rustls_carried_it() {
    let support = rt_net::ktls::probe();
    if !support.any() {
        return;
    }
    let id = identity();
    let config = server_config(ServerIdentity { cert_pem: &id.cert_pem, key_pem: &id.key_pem, client_ca_pem: None }, &[]).unwrap();
    let dir = std::env::temp_dir().join(format!("kw-ktls-mid-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("body");
    std::fs::write(&file, pattern(FILE_LEN)).unwrap();
    for version in [Version::Tls13, Version::Tls12] {
        for cipher in [Cipher::Aes128Gcm, Cipher::Aes256Gcm, Cipher::Chacha20Poly1305] {
            if !support.has(version, cipher) {
                continue;
            }
            mid_connection(&id, Arc::clone(&config), version, cipher, &file);
        }
    }
    std::fs::remove_dir_all(&dir).ok();
}

fn mid_connection(id: &Identity, config: Arc<rustls::ServerConfig>, version: Version, cipher: Cipher, file: &std::path::Path) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let upload = pattern(2 << 20);
    let want = upload.len();
    let path = file.to_path_buf();
    let server = std::thread::spawn(move || -> Result<(), String> {
        let (tcp, _) = listener.accept().unwrap();
        rt_core::Executor::new().unwrap().block_on(async move {
            let mut tls = ServerTlsStream::accept(AsyncTcpStream::from_std(tcp).unwrap(), config).await.map_err(|e| e.to_string())?;
            let mut got = 0;
            let mut buf = vec![0u8; 64 * 1024];
            while got < want {
                got += tls.read(&mut buf).await.map_err(|e| e.to_string())?;
            }
            tls.write_all(b"head").await.map_err(|e| e.to_string())?;
            let mut k = match tls.into_kernel() {
                Ok(k) => k,
                Err(IntoKernel::Kept(_)) => return Err("kept".into()),
                Err(IntoKernel::Lost(e)) => return Err(format!("lost: {e}")),
            };
            let f = std::fs::File::open(&path).map_err(|e| e.to_string())?;
            let mut sent = 0;
            while sent < FILE_LEN {
                let n = k.send_file(&f, sent as u64, FILE_LEN - sent).await.map_err(|e| format!("kernel sendfile: {e}"))?;
                if n == 0 {
                    return Err(format!("kernel sendfile sent 0 at {sent}"));
                }
                sent += n;
            }
            let mut four = [0u8; 4];
            let mut n = 0;
            while n < 4 {
                let r = k.read(&mut four[n..]).await.map_err(|e| format!("kernel read: {e}"))?;
                if r == 0 {
                    return Err(format!("kernel read: end of stream after {n}"));
                }
                n += r;
            }
            assert_eq!(&four, b"next");
            k.write_all(b"done").await.map_err(|e| format!("kernel write: {e}"))?;
            Ok(())
        })
        .unwrap()
    });
    let tcp = TcpStream::connect(addr).unwrap();
    tcp.set_read_timeout(Some(std::time::Duration::from_secs(10))).unwrap();
    let conn = ClientConnection::new(client(id, version, cipher), "localhost".try_into().unwrap()).unwrap();
    let mut c = StreamOwned::new(conn, tcp);
    c.write_all(&upload).unwrap();
    c.flush().unwrap();
    let mut want_body = b"head".to_vec();
    want_body.extend(pattern(FILE_LEN));
    let mut got = vec![0u8; want_body.len()];
    if let Err(e) = c.read_exact(&mut got) {
        panic!("{version:?} {cipher:?} client: {e}; server: {:?}", server.join().unwrap());
    }
    assert!(got == want_body, "{version:?} {cipher:?}: the bytes differ");
    c.write_all(b"next").unwrap();
    c.flush().unwrap();
    let mut done = [0u8; 4];
    let r = c.read_exact(&mut done);
    assert_eq!(server.join().unwrap(), Ok(()), "{version:?} {cipher:?} server side");
    r.unwrap();
    assert_eq!(&done, b"done");
}
