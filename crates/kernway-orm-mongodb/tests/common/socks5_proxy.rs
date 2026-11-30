//! A SOCKS5 proxy for the SOCKS5 Support spec's prose tests, behaving as the
//! spec's `socks5srv.py` is run there: optional username / password
//! authentication (RFC 1929), CONNECT only, and address mappings
//! (`localhost:12345` → a real server), so that reaching a mapped address
//! proves the connection went through the proxy. Blocking `std::net` on its
//! own threads — a test fixture, off any reactor.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::Arc;

pub struct Proxy {
    pub port: u16,
}

/// Start a proxy on an ephemeral loopback port. `auth`: the only accepted
/// (user, password); `maps`: (`host:port` as requested → `host:port` to dial).
pub fn start(auth: Option<(&'static str, &'static str)>, maps: Vec<(String, String)>) -> Proxy {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let maps = Arc::new(maps);
    std::thread::spawn(move || {
        for c in l.incoming().flatten() {
            let maps = maps.clone();
            std::thread::spawn(move || {
                let _ = serve(c, auth, &maps);
            });
        }
    });
    Proxy { port }
}

fn serve(mut c: TcpStream, auth: Option<(&str, &str)>, maps: &[(String, String)]) -> std::io::Result<()> {
    let mut g = [0u8; 2];
    c.read_exact(&mut g)?;
    let mut methods = vec![0u8; g[1] as usize];
    c.read_exact(&mut methods)?;
    match auth {
        None if methods.contains(&0) => c.write_all(&[5, 0])?,
        Some((u, p)) if methods.contains(&2) => {
            c.write_all(&[5, 2])?;
            let mut h = [0u8; 2];
            c.read_exact(&mut h)?;
            let mut user = vec![0u8; h[1] as usize];
            c.read_exact(&mut user)?;
            let mut pl = [0u8; 1];
            c.read_exact(&mut pl)?;
            let mut pass = vec![0u8; pl[0] as usize];
            c.read_exact(&mut pass)?;
            let ok = user == u.as_bytes() && pass == p.as_bytes();
            c.write_all(&[1, u8::from(!ok)])?;
            if !ok {
                return Ok(());
            }
        }
        _ => return c.write_all(&[5, 0xff]),
    }
    let mut head = [0u8; 4];
    c.read_exact(&mut head)?;
    let host = match head[3] {
        1 => {
            let mut a = [0u8; 4];
            c.read_exact(&mut a)?;
            std::net::Ipv4Addr::from(a).to_string()
        }
        3 => {
            let mut n = [0u8; 1];
            c.read_exact(&mut n)?;
            let mut name = vec![0u8; n[0] as usize];
            c.read_exact(&mut name)?;
            String::from_utf8_lossy(&name).into_owned()
        }
        4 => {
            let mut a = [0u8; 16];
            c.read_exact(&mut a)?;
            format!("[{}]", std::net::Ipv6Addr::from(a))
        }
        _ => return c.write_all(&[5, 8, 0, 1, 0, 0, 0, 0, 0, 0]),
    };
    let mut pb = [0u8; 2];
    c.read_exact(&mut pb)?;
    let requested = format!("{host}:{}", u16::from_be_bytes(pb));
    let target = maps.iter().find(|(from, _)| *from == requested).map_or(requested.clone(), |(_, to)| to.clone());
    let Ok(up) = TcpStream::connect(&target) else { return c.write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0]) };
    c.write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 0])?;
    let (mut c2, mut up2) = (c.try_clone()?, up.try_clone()?);
    let (mut c1, mut up1) = (c, up);
    let t = std::thread::spawn(move || {
        let _ = std::io::copy(&mut c2, &mut up2);
        let _ = up2.shutdown(Shutdown::Write);
    });
    let _ = std::io::copy(&mut up1, &mut c1);
    let _ = c1.shutdown(Shutdown::Write);
    let _ = t.join();
    Ok(())
}
