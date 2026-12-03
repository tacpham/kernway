//! A shard that runs out of file descriptors keeps serving once they come back.
//!
//! Its own test binary — and so its own process — because it lowers the
//! process's descriptor limit (`RLIMIT_NOFILE`), which would break any test
//! running beside it. Unix only: Windows has no per-process descriptor limit to
//! lower (the same back-off covers `WSAEMFILE`, but this cannot provoke it).
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use rt_core::Shutdown;
use rt_net::{run_shards_with_shutdown, ShardConfig};

/// Lower this process's soft descriptor limit to `n`.
fn limit_descriptors(n: libc::rlim_t) {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: plain libc calls on a stack value.
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
        limit.rlim_cur = n.min(limit.rlim_max);
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
    }
}

/// Connect and read the one greeting byte the server sends, or `None`.
fn greeting(addr: SocketAddr, wait: Duration) -> Option<TcpStream> {
    let mut client = TcpStream::connect_timeout(&addr, wait).ok()?;
    client.set_read_timeout(Some(wait)).unwrap();
    let mut byte = [0u8; 1];
    match client.read(&mut byte) {
        Ok(1) if byte[0] == b'x' => Some(client),
        _ => None,
    }
}

#[test]
fn a_shard_out_of_descriptors_recovers_when_they_are_released() {
    let addr = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap()
    };
    let config = ShardConfig::new(addr).shards(1).pin_threads(false);
    let shutdown = Shutdown::new();
    let server = std::thread::spawn({
        let shutdown = shutdown.clone();
        move || {
            run_shards_with_shutdown(config, shutdown, |mut stream| async move {
                // Greet, then hold the connection until the client hangs up.
                let _ = stream.write_all(b"x").await;
                let mut buf = [0u8; 16];
                while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
            })
        }
    });
    // Wait for the listener, served normally while descriptors are plentiful.
    let mut up = false;
    for _ in 0..500 {
        if greeting(addr, Duration::from_millis(200)).is_some() {
            up = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(up, "server never came up");

    // Now starve the process: every client socket and every accepted socket
    // costs a descriptor from the same small pool, so the shard's `accept`
    // starts failing with EMFILE while connections are still queued.
    limit_descriptors(64);
    let mut clients = Vec::new();
    while clients.len() < 256 {
        match TcpStream::connect_timeout(&addr, Duration::from_millis(500)) {
            Ok(c) => clients.push(c),
            Err(_) => break, // the client side ran out first — the pool is dry
        }
    }
    assert!(!clients.is_empty(), "no client could connect at all");
    // Give the shard time to hit the wall and back off.
    std::thread::sleep(Duration::from_millis(200));

    // Hand the descriptors back. A shard whose accept loop ended on EMFILE
    // would never greet anyone again; one that backed off picks up the queue.
    drop(clients);
    let mut recovered = false;
    for _ in 0..50 {
        if let Some(mut c) = greeting(addr, Duration::from_millis(500)) {
            let _ = c.write_all(b"bye");
            recovered = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(recovered, "the shard stopped serving after running out of descriptors");

    shutdown.trigger();
    server.join().unwrap().unwrap();
}
