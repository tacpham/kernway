//! A DNS server for tests, over UDP on loopback: answers SRV / TXT queries
//! from a fixed table (an unknown name is NXDOMAIN). Point the client at it
//! with `KERNWAY_DNS_SERVER`.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

/// `KERNWAY_DNS_SERVER` is process-wide: tests that set it hold this lock.
pub fn env_lock() -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

pub enum Answer {
    /// SRV records: (port, target).
    Srv(Vec<(u16, &'static str)>),
    /// TXT records, each a list of character strings.
    Txt(Vec<Vec<&'static str>>),
}

fn name(n: &str) -> Vec<u8> {
    let mut v = Vec::new();
    for l in n.trim_end_matches('.').split('.') {
        v.push(l.len() as u8);
        v.extend_from_slice(l.as_bytes());
    }
    v.push(0);
    v
}

/// Start the server; returns its port. It runs until the executor stops.
pub fn start(table: HashMap<&'static str, Vec<Answer>>) -> u16 {
    let sock = kernway_udp::AsyncUdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = sock.local_addr().unwrap().port();
    rt_core::spawn(async move {
        let mut buf = [0u8; 1500];
        loop {
            let (n, from) = match sock.recv_from(&mut buf).await {
                Ok(r) => r,
                // Windows reports an earlier reply's ICMP "port unreachable" on
                // the next receive (WSAECONNRESET): the server must keep going.
                Err(e) => {
                    eprintln!("fake_dns: recv_from: {e} (kind {:?}, os {:?}) — continuing", e.kind(), e.raw_os_error());
                    continue;
                }
            };
            let q = &buf[..n];
            let mut pos = 12;
            let mut labels = Vec::new();
            while q[pos] != 0 {
                let len = q[pos] as usize;
                labels.push(String::from_utf8_lossy(&q[pos + 1..pos + 1 + len]).to_ascii_lowercase());
                pos += 1 + len;
            }
            let qtype = u16::from_be_bytes([q[pos + 1], q[pos + 2]]);
            let question = &q[12..pos + 5];
            let qname = labels.join(".");
            let mut answers: Vec<(u16, Vec<u8>)> = Vec::new();
            let known = table.get(qname.as_str());
            for a in known.into_iter().flatten() {
                match (a, qtype) {
                    (Answer::Srv(list), 33) => {
                        for (port, target) in list {
                            let mut r = vec![0, 1, 0, 5];
                            r.extend_from_slice(&port.to_be_bytes());
                            r.extend_from_slice(&name(target));
                            answers.push((33, r));
                        }
                    }
                    (Answer::Txt(records), 16) => {
                        for strings in records {
                            let mut r = Vec::new();
                            for s in strings {
                                r.push(s.len() as u8);
                                r.extend_from_slice(s.as_bytes());
                            }
                            answers.push((16, r));
                        }
                    }
                    _ => {}
                }
            }
            let rcode: u16 = if known.is_none() { 3 } else { 0 };
            let mut m = Vec::new();
            m.extend_from_slice(&q[..2]);
            m.extend_from_slice(&(0x8180u16 | rcode).to_be_bytes());
            m.extend_from_slice(&1u16.to_be_bytes());
            m.extend_from_slice(&(answers.len() as u16).to_be_bytes());
            m.extend_from_slice(&[0, 0, 0, 0]);
            m.extend_from_slice(question);
            for (t, rd) in answers {
                m.extend_from_slice(&[0xc0, 12]);
                m.extend_from_slice(&t.to_be_bytes());
                m.extend_from_slice(&1u16.to_be_bytes());
                m.extend_from_slice(&300u32.to_be_bytes());
                m.extend_from_slice(&(rd.len() as u16).to_be_bytes());
                m.extend_from_slice(&rd);
            }
            if let Err(e) = sock.send_to(&m, from).await {
                eprintln!("fake_dns: send_to {from}: {e}");
            }
        }
    });
    port
}
