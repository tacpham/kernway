//! A SOCKS5 client (RFC 1928, CONNECT only) with "no authentication" and
//! username / password authentication (RFC 1929). The destination host is
//! handed to the proxy as given — a domain name is never resolved locally.

use std::io;

/// Username / password for the proxy (RFC 1929; each 1–255 bytes).
#[derive(Clone, PartialEq, Eq)]
pub struct Socks5Auth {
    /// User name.
    pub username: String,
    /// Password.
    pub password: String,
}

impl std::fmt::Debug for Socks5Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Socks5Auth").field("username", &self.username).field("password", &"…").finish()
    }
}

fn err(kind: io::ErrorKind, m: impl Into<String>) -> io::Error {
    io::Error::new(kind, format!("SOCKS5: {}", m.into()))
}

async fn read_exact(s: &mut rt_net::AsyncTcpStream, buf: &mut [u8]) -> io::Result<()> {
    let mut got = 0;
    while got < buf.len() {
        match s.read(&mut buf[got..]).await? {
            0 => return Err(err(io::ErrorKind::UnexpectedEof, "the proxy closed the connection")),
            n => got += n,
        }
    }
    Ok(())
}

/// The CONNECT request for `host:port`: an IPv4 / IPv6 literal as an
/// address, anything else as a domain name (ATYP 3).
pub fn connect_request(host: &str, port: u16) -> io::Result<Vec<u8>> {
    let mut req = vec![5, 1, 0];
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match bare.parse::<std::net::IpAddr>() {
        Ok(std::net::IpAddr::V4(a)) => {
            req.push(1);
            req.extend_from_slice(&a.octets());
        }
        Ok(std::net::IpAddr::V6(a)) => {
            req.push(4);
            req.extend_from_slice(&a.octets());
        }
        Err(_) => {
            let len = u8::try_from(host.len()).ok().filter(|n| *n > 0).ok_or_else(|| err(io::ErrorKind::InvalidInput, "host name must be 1–255 bytes"))?;
            req.push(3);
            req.push(len);
            req.extend_from_slice(host.as_bytes());
        }
    }
    req.extend_from_slice(&port.to_be_bytes());
    Ok(req)
}

/// Connect to `host:port` through the SOCKS5 proxy at `proxy_host:proxy_port`.
/// With `auth`, both "no authentication" and username / password are
/// offered; without, only "no authentication". Every failure — reaching the
/// proxy, the handshake, authentication, the proxy's refusal — is an
/// `io::Error`, as a direct connection's would be.
pub async fn connect(proxy_host: &str, proxy_port: u16, host: &str, port: u16, auth: Option<&Socks5Auth>) -> io::Result<rt_net::AsyncTcpStream> {
    let mut s = crate::offload::connect_tcp(proxy_host, proxy_port).await?;
    // Greeting: the methods we accept.
    let greeting: &[u8] = if auth.is_some() { &[5, 2, 0, 2] } else { &[5, 1, 0] };
    s.write_all(greeting).await?;
    let mut choice = [0u8; 2];
    read_exact(&mut s, &mut choice).await?;
    if choice[0] != 5 {
        return Err(err(io::ErrorKind::InvalidData, format!("not a SOCKS5 proxy (version {})", choice[0])));
    }
    match (choice[1], auth) {
        (0, _) => {}
        (2, Some(a)) => {
            let (u, p) = (a.username.as_bytes(), a.password.as_bytes());
            if u.is_empty() || u.len() > 255 || p.is_empty() || p.len() > 255 {
                return Err(err(io::ErrorKind::InvalidInput, "user name and password must be 1–255 bytes"));
            }
            let mut m = vec![1, u.len() as u8];
            m.extend_from_slice(u);
            m.push(p.len() as u8);
            m.extend_from_slice(p);
            s.write_all(&m).await?;
            let mut status = [0u8; 2];
            read_exact(&mut s, &mut status).await?;
            if status[1] != 0 {
                return Err(err(io::ErrorKind::PermissionDenied, "the proxy refused the user name / password"));
            }
        }
        (0xff, _) => return Err(err(io::ErrorKind::PermissionDenied, "the proxy accepts none of the offered authentication methods")),
        (m, _) => return Err(err(io::ErrorKind::InvalidData, format!("the proxy chose method {m}, which was not offered"))),
    }
    s.write_all(&connect_request(host, port)?).await?;
    let mut head = [0u8; 4];
    read_exact(&mut s, &mut head).await?;
    if head[1] != 0 {
        let why = match head[1] {
            1 => "general failure",
            2 => "not allowed by its rules",
            3 => "network unreachable",
            4 => "host unreachable",
            5 => "connection refused",
            6 => "TTL expired",
            7 => "command not supported",
            8 => "address type not supported",
            _ => "unknown error",
        };
        let kind = if head[1] == 5 { io::ErrorKind::ConnectionRefused } else { io::ErrorKind::Other };
        return Err(err(kind, format!("the proxy could not connect to {host}:{port}: {why}")));
    }
    // The bound address: skipped.
    let rest = match head[3] {
        1 => 4 + 2,
        4 => 16 + 2,
        3 => {
            let mut n = [0u8; 1];
            read_exact(&mut s, &mut n).await?;
            n[0] as usize + 2
        }
        t => return Err(err(io::ErrorKind::InvalidData, format!("bad address type {t} in the reply"))),
    };
    let mut skip = vec![0u8; rest];
    read_exact(&mut s, &mut skip).await?;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_name_ipv4_and_ipv6_destinations() {
        assert_eq!(connect_request("db.example.net", 27017).unwrap(), [&[5, 1, 0, 3, 14][..], b"db.example.net", &[0x69, 0x89]].concat());
        assert_eq!(connect_request("10.0.0.7", 80).unwrap(), [5, 1, 0, 1, 10, 0, 0, 7, 0, 80]);
        let v6 = connect_request("[::1]", 443).unwrap();
        assert_eq!((v6[3], v6.len()), (4, 4 + 16 + 2));
        assert!(connect_request(&"a".repeat(256), 1).is_err());
    }

    /// A one-connection SOCKS5 proxy: optional user / password, then CONNECT
    /// to a fixed echo answer.
    async fn proxy(mut listener: rt_net::AsyncTcpListener, auth: Option<(&'static str, &'static str)>) {
        let (mut c, _) = listener.accept().await.unwrap();
        let mut g = [0u8; 2];
        read_exact(&mut c, &mut g).await.unwrap();
        let mut methods = vec![0u8; g[1] as usize];
        read_exact(&mut c, &mut methods).await.unwrap();
        match auth {
            None => c.write_all(&[5, 0]).await.unwrap(),
            Some(_) if !methods.contains(&2) => return c.write_all(&[5, 0xff]).await.unwrap(),
            Some((u, p)) => {
                c.write_all(&[5, 2]).await.unwrap();
                let mut h = [0u8; 2];
                read_exact(&mut c, &mut h).await.unwrap();
                let mut user = vec![0u8; h[1] as usize];
                read_exact(&mut c, &mut user).await.unwrap();
                let mut pl = [0u8; 1];
                read_exact(&mut c, &mut pl).await.unwrap();
                let mut pass = vec![0u8; pl[0] as usize];
                read_exact(&mut c, &mut pass).await.unwrap();
                let ok = user == u.as_bytes() && pass == p.as_bytes();
                c.write_all(&[1, u8::from(!ok)]).await.unwrap();
                if !ok {
                    return;
                }
            }
        }
        let mut head = [0u8; 5];
        read_exact(&mut c, &mut head).await.unwrap();
        assert_eq!(&head[..4], &[5, 1, 0, 3], "a name, never resolved locally");
        let mut name = vec![0u8; head[4] as usize + 2];
        read_exact(&mut c, &mut name).await.unwrap();
        let refuse = name.starts_with(b"refused");
        c.write_all(&[5, if refuse { 5 } else { 0 }, 0, 3, 4, b'b', b'n', b'd', b'x', 0, 1]).await.unwrap();
        if !refuse {
            c.write_all(&name).await.unwrap();
        }
    }

    fn run(auth: Option<(&'static str, &'static str)>, client: Option<Socks5Auth>, host: &'static str) -> io::Result<Vec<u8>> {
        let ex = rt_core::Executor::new().unwrap();
        ex.block_on(async move {
            let l = rt_net::AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let port = l.local_addr().unwrap().port();
            rt_core::spawn(proxy(l, auth));
            let mut s = connect("127.0.0.1", port, host, 27017, client.as_ref()).await?;
            let mut echo = vec![0u8; host.len() + 2];
            read_exact(&mut s, &mut echo).await?;
            Ok(echo)
        })
        .unwrap()
    }

    #[test]
    fn connects_with_and_without_authentication() {
        let a = |u: &str, p: &str| Some(Socks5Auth { username: u.into(), password: p.into() });
        assert_eq!(run(None, None, "db.internal").unwrap(), [&b"db.internal"[..], &[0x69, 0x89]].concat());
        // Credentials offered to a proxy that needs none: fine (it picks "none").
        assert!(run(None, a("x", "y"), "db.internal").is_ok());
        assert!(run(Some(("username", "p4ssw0rd")), a("username", "p4ssw0rd"), "db.internal").is_ok());
        let e = run(Some(("username", "p4ssw0rd")), a("nonexistentuser", "badauth"), "db.internal").unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::PermissionDenied, "{e}");
        let e = run(Some(("username", "p4ssw0rd")), None, "db.internal").unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::PermissionDenied, "{e}");
        let e = run(None, None, "refused.internal").unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::ConnectionRefused, "{e}");
        assert!(!format!("{:?}", a("u", "secret")).contains("secret"));
    }
}
