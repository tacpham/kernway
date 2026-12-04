//! Reads under load, on whichever driver runs: under io_uring
//! (`KW_SERVER_IO_BACKEND=uring`) small reads come from completion receives
//! and the shard's buffer ring (KEP-0014 phase 2), large ones from the socket,
//! and these tests drive the hard cases. Small reads take a buffer apart,
//! large and small reads mix on one stream, and enough connections reading at
//! once run the ring dry (`ENOBUFS`). Every byte must arrive, in order.

use std::cell::Cell;
use std::io::Write;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use rt_core::Executor;
use rt_net::AsyncTcpListener;

/// Byte `i` of connection `c`'s stream: a different sequence per connection,
/// so a buffer delivered to the wrong one, twice or out of order shows.
fn byte(c: usize, i: usize) -> u8 {
    ((c * 131 + i * 7 + i / 4093) % 251) as u8
}

/// `conns` clients each send their id then `bytes` bytes. The server's
/// tasks wait `lag` before reading (their data piles up meanwhile), then read
/// in reads cycling through `chunks` sizes and check every byte.
fn every_byte_in_order(conns: usize, bytes: usize, lag: Duration, chunks: &'static [usize]) {
    let ex = Executor::new().unwrap();
    let ok = ex
        .block_on(async move {
            let mut listener = AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr: SocketAddr = listener.local_addr().unwrap();
            let sender = std::thread::spawn(move || {
                let mut socks = Vec::new();
                for c in 0..conns {
                    let mut s = std::net::TcpStream::connect(addr).unwrap();
                    s.write_all(&(c as u32).to_le_bytes()).unwrap();
                    socks.push(s);
                }
                // Interleave the connections' writes, so arrivals mix.
                let mut sent = 0;
                while sent < bytes {
                    let step = (bytes - sent).min(8 * 1024);
                    for (c, s) in socks.iter_mut().enumerate() {
                        let data: Vec<u8> = (sent..sent + step).map(|i| byte(c, i)).collect();
                        s.write_all(&data).unwrap();
                    }
                    sent += step;
                }
                socks // kept open until the server has read everything
            });
            let done = Rc::new(Cell::new(0usize));
            for _ in 0..conns {
                let (mut stream, _) = listener.accept().await.unwrap();
                let done = Rc::clone(&done);
                rt_core::spawn(async move {
                    rt_core::sleep(lag).await;
                    let mut id = [0u8; 4];
                    let mut got = 0;
                    while got < 4 {
                        got += stream.read(&mut id[got..]).await.unwrap();
                    }
                    let c = u32::from_le_bytes(id) as usize;
                    let mut buf = vec![0u8; chunks.iter().copied().max().unwrap_or(1)];
                    let mut at = 0;
                    for chunk in chunks.iter().cycle() {
                        if at == bytes {
                            break;
                        }
                        let want = chunk.min(&(bytes - at)).to_owned();
                        let n = stream.read(&mut buf[..want]).await.unwrap();
                        assert!(n > 0, "conn {c}: early end at {at} of {bytes}");
                        for (k, b) in buf[..n].iter().enumerate() {
                            assert_eq!(*b, byte(c, at + k), "conn {c}: byte {}", at + k);
                        }
                        at += n;
                    }
                    done.set(done.get() + 1);
                });
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while done.get() < conns && std::time::Instant::now() < deadline {
                rt_core::sleep(Duration::from_millis(5)).await;
            }
            drop(sender.join().unwrap());
            done.get()
        })
        .unwrap();
    assert_eq!(ok, conns, "connections that got every byte");
}

#[test]
fn a_large_stream_read_in_large_reads() {
    every_byte_in_order(1, 8 * 1024 * 1024, Duration::ZERO, &[64 * 1024]);
}

#[test]
fn small_reads_take_buffers_apart() {
    // 1000-byte reads: each received buffer serves many of them.
    every_byte_in_order(4, 1024 * 1024, Duration::from_millis(100), &[1000]);
}

#[test]
fn large_and_small_reads_mix_on_one_stream() {
    // Small reads leave part of a buffer queued; the large read after must
    // take that first, never the socket. Sizes chosen to straddle the 16 KiB
    // line in both directions.
    every_byte_in_order(8, 2 * 1024 * 1024, Duration::from_millis(50), &[700, 64 * 1024, 16 * 1024, 16 * 1024 + 1, 3]);
}

#[test]
fn connections_that_run_the_ring_dry_lose_nothing() {
    // More connections than a 512-buffer ring, all waking at once with data
    // waiting: some receives end with ENOBUFS and must resume as buffers come
    // back. (Fewer on other platforms, whose default fd limit is lower and
    // which have no ring to run dry.)
    let conns = if cfg!(target_os = "linux") { 700 } else { 100 };
    every_byte_in_order(conns, 64 * 1024, Duration::from_millis(150), &[16 * 1024]);
}
