//! The io_uring driver with a deliberately tiny tuning (`server.uring.*`): 8
//! receive buffers of 1 KiB and a 16 KiB send budget per connection. Under
//! `KW_SERVER_IO_BACKEND=uring` almost every receive runs the ring dry
//! (`ENOBUFS`) and every echo waits on the send budget, and still every byte
//! must come back in order. On the readiness driver the tuning is ignored and
//! this is a plain echo test. Its own binary: the tuning is process-wide.

use std::io::{Read, Write};
use std::time::Duration;

use rt_core::{Executor, UringConfig};
use rt_net::AsyncTcpListener;

fn byte(c: usize, i: usize) -> u8 {
    ((c * 131 + i * 7 + i / 1021) % 251) as u8
}

#[test]
fn echo_through_a_tiny_ring_loses_nothing() {
    rt_core::set_uring_config(UringConfig { recv_buffers: 8, recv_buffer_size: 1024, send_budget: 16 * 1024 }).unwrap();
    let conns = 32;
    let bytes = 128 * 1024;
    let ex = Executor::new().unwrap();
    let ok = ex
        .block_on(async move {
            let mut listener = AsyncTcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = listener.local_addr().unwrap();
            let clients: Vec<_> = (0..conns)
                .map(|c| {
                    std::thread::spawn(move || {
                        let mut s = std::net::TcpStream::connect(addr).unwrap();
                        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                        let data: Vec<u8> = (0..bytes).map(|i| byte(c, i)).collect();
                        let mut w = s.try_clone().unwrap();
                        let writer = std::thread::spawn(move || w.write_all(&data).unwrap());
                        let mut back = vec![0u8; bytes];
                        s.read_exact(&mut back).unwrap();
                        writer.join().unwrap();
                        (0..bytes).all(|i| back[i] == byte(c, i))
                    })
                })
                .collect();
            for _ in 0..conns {
                let (mut stream, _) = listener.accept().await.unwrap();
                rt_core::spawn(async move {
                    let mut buf = [0u8; 700];
                    let mut left = bytes;
                    while left > 0 {
                        let n = stream.read(&mut buf).await.unwrap();
                        assert!(n > 0, "early end");
                        stream.write_all(&buf[..n]).await.unwrap();
                        left -= n;
                    }
                    stream.flush().await.unwrap();
                });
            }
            let mut good = 0;
            for c in clients {
                while !c.is_finished() {
                    rt_core::sleep(Duration::from_millis(5)).await;
                }
                good += usize::from(c.join().unwrap());
            }
            good
        })
        .unwrap();
    assert_eq!(ok, conns, "connections echoed intact");
    if let Some(d) = ex.block_on(async { rt_core::io_driver() }).unwrap() {
        if d.running == rt_core::IoBackend::Uring {
            assert!(d.completion_io, "the tiny tuning must still give completion I/O");
            assert_eq!(d.uring.map(|t| (t.recv_buffers, t.recv_buffer_size)), Some((8, 1024)), "the ring took the tuning");
        }
    }
}
