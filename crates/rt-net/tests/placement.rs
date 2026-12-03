//! Connections are spread evenly over the shards — on Linux, evening out the
//! kernel's `SO_REUSEPORT` hash; on macOS and Windows, where one listener
//! accepts for all, putting every shard to work.

use std::io::Read;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rt_core::Shutdown;
use rt_net::{run_shards_with_shutdown, shard_index, ShardConfig};

fn serve(place: bool) -> (std::net::SocketAddr, Arc<Mutex<Vec<usize>>>, Shutdown, std::thread::JoinHandle<()>) {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let shutdown = Shutdown::new();
    let (s, sd) = (Arc::clone(&seen), shutdown.clone());
    let config = ShardConfig::new(addr).shards(4).place_connections(place).drain_timeout(Duration::from_millis(200));
    let server = std::thread::spawn(move || {
        run_shards_with_shutdown(config, sd, move |mut stream| {
            let s = Arc::clone(&s);
            async move {
                // Say which shard serves us, then hold the connection open.
                let index = shard_index().unwrap();
                s.lock().unwrap().push(index);
                let _ = stream.write_all(&[u8::try_from(index).unwrap()]).await;
                let mut buf = [0u8; 1];
                let _ = stream.read(&mut buf).await;
            }
        })
        .unwrap();
    });
    for _ in 0..200 {
        if TcpStream::connect(addr).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(100)); // the probe connection closes
    seen.lock().unwrap().clear();
    (addr, seen, shutdown, server)
}

/// Open `n` connections one after another, each answered before the next.
fn connect(addr: std::net::SocketAddr, n: usize) -> (Vec<TcpStream>, Vec<usize>) {
    let mut held = Vec::new();
    let mut shards = Vec::new();
    for _ in 0..n {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut b = [0u8; 1];
        s.read_exact(&mut b).unwrap();
        shards.push(usize::from(b[0]));
        held.push(s);
    }
    (held, shards)
}

#[test]
fn sixteen_connections_over_four_shards_land_four_apiece() {
    let (addr, _seen, shutdown, server) = serve(true);
    let (held, shards) = connect(addr, 16);
    let mut per = [0usize; 4];
    for s in &shards {
        per[*s] += 1;
    }
    assert_eq!(per, [4, 4, 4, 4], "placement: {shards:?}");
    drop(held);
    shutdown.trigger();
    server.join().unwrap();
}

/// Without placement, a platform whose listeners the kernel does not balance
/// (macOS) serves everything on one shard — what placement exists to fix.
#[test]
fn without_placement_the_accepting_shard_keeps_its_connections() {
    let (addr, _seen, shutdown, server) = serve(false);
    let (held, shards) = connect(addr, 16);
    let distinct = shards.iter().collect::<std::collections::BTreeSet<_>>().len();
    if !rt_net::sys::balances_reuseport() {
        assert_eq!(distinct, 1, "listeners the kernel does not balance, no placement: one shard serves");
    }
    drop(held);
    shutdown.trigger();
    server.join().unwrap();
}
