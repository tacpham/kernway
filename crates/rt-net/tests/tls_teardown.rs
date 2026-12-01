//! A socket still held by a pending task when its thread ends — the executor kept in a
//! thread-local, dropped during teardown — must deregister quietly, not abort the
//! process (a panic inside a destructor during thread-local teardown is fatal).

use std::cell::RefCell;
use std::time::Duration;

use rt_net::AsyncTcpStream;

thread_local! {
    static PARKED: RefCell<Option<rt_core::Executor>> = const { RefCell::new(None) };
}

#[test]
fn a_socket_dropped_during_thread_teardown_does_not_abort() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        PARKED.with(|_| {});
        let ex = rt_core::Executor::new().unwrap();
        ex.block_on(async move {
            let stream = AsyncTcpStream::connect(addr).await.unwrap();
            // A background task (a driver's monitor) keeps the socket past block_on.
            rt_core::spawn(async move {
                let _held = stream;
                rt_core::sleep(Duration::from_secs(3600)).await;
            });
            rt_core::sleep(Duration::from_millis(1)).await;
        })
        .unwrap();
        PARKED.with(|p| *p.borrow_mut() = Some(ex));
    });
    let (_peer, _) = listener.accept().unwrap();
    worker.join().expect("worker thread finished cleanly");
}
