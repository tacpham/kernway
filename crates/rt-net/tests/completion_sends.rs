//! Writes on whichever driver runs. Under io_uring
//! (`KW_SERVER_IO_BACKEND=uring`) small writes are queued and go out as the
//! shard's batched completion sends (KEP-0014 phase 2b), while large writes and
//! `sendfile` go to the socket directly once the queue has drained. These tests
//! hold that to the contract of a plain socket write. Bytes arrive in the order
//! written whatever path each took. A stream dropped or shut down right after
//! writing still delivers everything before the FIN. A peer that is gone shows
//! up as an error on a later write or flush.

use std::io::Read;
use std::net::{Shutdown, SocketAddr};
use std::time::Duration;

use rt_core::Executor;
use rt_net::AsyncTcpStream;

fn byte(i: usize) -> u8 {
    ((i * 7 + i / 4093) % 251) as u8
}

/// A peer that reads everything until EOF on its own thread, slowly at first
/// if `lag`, and returns it.
fn reader(lag: Duration) -> (SocketAddr, std::thread::JoinHandle<Vec<u8>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = std::thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        // A missing FIN fails the test rather than hanging it.
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        std::thread::sleep(lag);
        let mut all = Vec::new();
        s.read_to_end(&mut all).unwrap();
        all
    });
    (addr, handle)
}

fn check(got: &[u8], want: usize) {
    assert_eq!(got.len(), want, "bytes received");
    if let Some(i) = (0..want).find(|&i| got[i] != byte(i)) {
        panic!("byte {i} out of order: got {}, want {}", got[i], byte(i));
    }
}

/// Write `sizes` (cycled) until `total` bytes, through `write_all`.
async fn write_pattern(s: &mut AsyncTcpStream, total: usize, sizes: &[usize]) {
    let mut at = 0;
    for n in sizes.iter().cycle() {
        if at == total {
            break;
        }
        let n = (*n).min(total - at);
        let data: Vec<u8> = (at..at + n).map(byte).collect();
        s.write_all(&data).await.unwrap();
        at += n;
    }
}

#[test]
fn small_and_large_writes_arrive_in_order() {
    // Small writes queue; 100 KiB ones go direct once the queue drains; the
    // queue's 256 KiB limit makes writers wait while the peer lags.
    let (addr, peer) = reader(Duration::from_millis(100));
    let total = 6 * 1024 * 1024;
    Executor::new()
        .unwrap()
        .block_on(async move {
            let mut s = AsyncTcpStream::connect(addr).await.unwrap();
            write_pattern(&mut s, total, &[10, 100 * 1024, 3000, 1, 64 * 1024 + 1, 50_000]).await;
            s.flush().await.unwrap();
        })
        .unwrap();
    check(&peer.join().unwrap(), total);
}

#[test]
fn a_stream_dropped_right_after_writing_delivers_everything() {
    // Dropped with sends still queued (the peer has not started reading): the
    // driver keeps the socket open until they are out, then closes it.
    let (addr, peer) = reader(Duration::from_millis(200));
    let total = 200 * 1024;
    Executor::new()
        .unwrap()
        .block_on(async move {
            let mut s = AsyncTcpStream::connect(addr).await.unwrap();
            write_pattern(&mut s, total, &[1000]).await;
            drop(s);
            // Keep the shard running while the orphaned sends finish.
            rt_core::sleep(Duration::from_millis(600)).await;
        })
        .unwrap();
    check(&peer.join().unwrap(), total);
}

#[test]
fn shutdown_after_writing_sends_everything_before_the_fin() {
    let (addr, peer) = reader(Duration::from_millis(100));
    let total = 150 * 1024;
    Executor::new()
        .unwrap()
        .block_on(async move {
            let mut s = AsyncTcpStream::connect(addr).await.unwrap();
            write_pattern(&mut s, total, &[777]).await;
            s.shutdown(Shutdown::Write).unwrap();
            // The stream stays alive: only the shutdown ends the peer's read.
            rt_core::sleep(Duration::from_millis(600)).await;
            drop(s);
        })
        .unwrap();
    check(&peer.join().unwrap(), total);
}

#[cfg(unix)]
#[test]
fn send_file_goes_after_what_was_written() {
    let dir = std::env::temp_dir().join(format!("kw-sends-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("body");
    let head = 5000;
    let file_len = 300 * 1024;
    let data: Vec<u8> = (head..head + file_len).map(byte).collect();
    std::io::Write::write_all(&mut std::fs::File::create(&path).unwrap(), &data).unwrap();
    let (addr, peer) = reader(Duration::from_millis(50));
    Executor::new()
        .unwrap()
        .block_on(async move {
            let mut s = AsyncTcpStream::connect(addr).await.unwrap();
            write_pattern(&mut s, head, &[1000]).await;
            let file = std::fs::File::open(&path).unwrap();
            let mut at = 0;
            while at < file_len {
                match s.send_file(&file, at as u64, file_len - at).await {
                    Ok(0) => panic!("sendfile moved nothing at {at}"),
                    Ok(n) => at += n,
                    Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {
                        s.write_all(&data[at..]).await.unwrap();
                        at = file_len;
                    }
                    Err(e) => panic!("sendfile: {e}"),
                }
            }
        })
        .unwrap();
    check(&peer.join().unwrap(), head + file_len);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn a_peer_that_reset_shows_as_an_error_on_a_later_write() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (connected, wait_connected) = std::sync::mpsc::channel::<()>();
    let peer = std::thread::spawn(move || {
        let (s, _) = listener.accept().unwrap();
        // Reset only once the client has seen its connect finish: a RST
        // before that fails the connect itself.
        let _ = wait_connected.recv();
        // RST on close: linger 0.
        let s = socket2_linger_zero(s);
        drop(s);
    });
    let failed = Executor::new()
        .unwrap()
        .block_on(async move {
            let mut s = AsyncTcpStream::connect(addr).await.unwrap();
            connected.send(()).unwrap();
            peer.join().unwrap();
            rt_core::sleep(Duration::from_millis(50)).await;
            for _ in 0..200 {
                let wrote = s.write_all(&[7u8; 1000]).await;
                let flushed = s.flush().await;
                if wrote.is_err() || flushed.is_err() {
                    return true;
                }
                rt_core::sleep(Duration::from_millis(5)).await;
            }
            false
        })
        .unwrap();
    assert!(failed, "writes to a reset peer kept succeeding");
}

/// Set `SO_LINGER` to zero so that closing sends a RST.
#[cfg(unix)]
fn socket2_linger_zero(s: std::net::TcpStream) -> std::net::TcpStream {
    {
        use std::os::fd::AsRawFd;
        let l = libc::linger { l_onoff: 1, l_linger: 0 };
        // SAFETY: a valid fd and a correctly sized option value.
        unsafe {
            libc::setsockopt(
                s.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                (&l as *const libc::linger).cast(),
                std::mem::size_of::<libc::linger>() as libc::socklen_t,
            );
        }
    }
    s
}

#[test]
fn a_stream_dropped_as_its_executor_stops_still_delivers_everything() {
    // `block_on` returns right after the drop, and the shard never waits
    // again: the queued bytes must not depend on it. (The server's tests
    // hung this way before deregistration wrote them out itself.)
    let (addr, peer) = reader(Duration::ZERO);
    let total = 20 * 1024;
    let ex = Executor::new().unwrap();
    ex.block_on(async move {
        let mut s = AsyncTcpStream::connect(addr).await.unwrap();
        write_pattern(&mut s, total, &[500]).await;
        drop(s);
    })
    .unwrap();
    // The executor (and its ring) stays alive but idle while the peer reads.
    check(&peer.join().unwrap(), total);
    drop(ex);
}
