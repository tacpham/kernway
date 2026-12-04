//! `wss://` on the server itself: kernway-server terminates TLS and hands the
//! encrypted stream to a WebSocket — handshake, a text and a binary message
//! echoed, and a close handshake, all through rustls. The certificate is
//! minted per run; the client checks it against that CA.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use kernway_core::request::Request;
use kernway_server::{KernwayApp, RequestScope};
use kernway_tls::rustls::{ClientConnection, StreamOwned};
use kernway_tls::{client_config, CertCheck};
use kernway_ws::{upgrade, Message, WsConfig};

type Tls = StreamOwned<ClientConnection, TcpStream>;

/// A CA, and a `localhost` certificate + key it signed (PEM).
fn certs() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = p.self_signed(&ca_key).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap().signed_by(&leaf_key, &ca, &ca_key).unwrap();
    (ca.pem().into_bytes(), leaf.pem().into_bytes(), leaf_key.serialize_pem().into_bytes())
}

/// Send one masked client frame.
fn send(tls: &mut Tls, b0: u8, payload: &[u8]) {
    let mask = [7u8, 1, 9, 3];
    let mut f = vec![b0];
    if payload.len() < 126 {
        f.push(0x80 | payload.len() as u8);
    } else {
        f.push(0x80 | 126);
        f.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    }
    f.extend_from_slice(&mask);
    f.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i & 3]));
    tls.write_all(&f).unwrap();
}

/// The next server frame that is not a ping: (opcode, payload).
fn frame(tls: &mut Tls) -> (u8, Vec<u8>) {
    loop {
        let mut h = [0u8; 2];
        tls.read_exact(&mut h).unwrap();
        assert_eq!(h[1] & 0x80, 0, "a server frame is never masked");
        let len = match h[1] & 0x7f {
            126 => {
                let mut l = [0u8; 2];
                tls.read_exact(&mut l).unwrap();
                usize::from(u16::from_be_bytes(l))
            }
            127 => panic!("unexpected huge frame"),
            n => usize::from(n),
        };
        let mut payload = vec![0u8; len];
        tls.read_exact(&mut payload).unwrap();
        if h[0] & 0x0f != 0x9 {
            return (h[0] & 0x0f, payload);
        }
    }
}

#[test]
fn wss_handshake_echo_and_close_over_tls() {
    let (ca, cert, key) = certs();
    let dir = std::env::temp_dir().join(format!("kw-wss-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert_path, key_path) = (dir.join("cert.pem"), dir.join("key.pem"));
    std::fs::write(&cert_path, cert).unwrap();
    std::fs::write(&key_path, key).unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();

    let app = KernwayApp::builder()
        .bind(&format!("127.0.0.1:{port}"))
        .workers(1)
        .tls_files(&cert_path, &key_path)
        .get("/ws", |r: Request, _s: &RequestScope| {
            let response = upgrade(&r, WsConfig::default(), |mut ws| async move {
                let tx = ws.sender();
                while let Some(m) = ws.recv().await {
                    let _ = match m {
                        Message::Text(t) => tx.send_text(&t),
                        Message::Binary(b) => tx.send_binary(&b),
                    };
                }
            });
            async move { response }
        })
        .build();
    let stop = app.shutdown_handle();
    let server = std::thread::spawn(move || app.run_until_shutdown());
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let tcp = TcpStream::connect(("127.0.0.1", port)).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut config = (*client_config(Some(&ca), CertCheck::Full).unwrap()).clone();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let conn = ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
    let mut tls = StreamOwned::new(conn, tcp);

    tls.write_all(
        b"GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
          Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
    )
    .unwrap();
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        tls.read_exact(&mut byte).unwrap();
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap();
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    assert!(head.to_ascii_lowercase().contains("sec-websocket-accept: s3pplmbitxaq9kygzzhzrbk+xoo="), "{head}");

    send(&mut tls, 0x81, "xin chào qua TLS".as_bytes());
    assert_eq!(frame(&mut tls), (0x1, "xin chào qua TLS".as_bytes().to_vec()));
    let big = vec![0xa5u8; 5000];
    send(&mut tls, 0x82, &big);
    assert_eq!(frame(&mut tls), (0x2, big));
    send(&mut tls, 0x88, &1000u16.to_be_bytes());
    let (op, payload) = frame(&mut tls);
    assert_eq!((op, &payload[..2]), (0x8, &1000u16.to_be_bytes()[..]), "the close is echoed");

    drop(tls);
    stop.trigger();
    server.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
