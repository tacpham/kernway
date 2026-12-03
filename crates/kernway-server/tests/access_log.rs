//! The access log, end to end: real requests over a socket, the server
//! stopped, and every line it wrote checked against what the client saw.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kernway_config::Config;
use kernway_core::request::Request;
use kernway_core::response::Response;
use kernway_server::{AccessFormat, AccessLog, AppBuilder, KernwayApp, RequestScope, StatusCode};

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);
impl Write for Capture {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Run an app, let `client` talk to it, stop it, and return the log.
fn with_server(configure: impl FnOnce(AppBuilder) -> AppBuilder, client: impl FnOnce(u16)) {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let builder = KernwayApp::builder()
        .bind(&format!("127.0.0.1:{port}"))
        .workers(2)
        .max_inmemory_body(1024)
        .max_upload_size(64 * 1024)
        .get("/hello", |_r: Request, _s: &RequestScope| async { Response::new(StatusCode::OK).body(b"Hello, World!".to_vec()) })
        .post("/upload", |r: Request, _s: &RequestScope| async move {
            let n = r.body_spool.as_ref().map_or(r.body.len() as u64, |s| s.len);
            Response::new(StatusCode::OK).body(n.to_string().into_bytes())
        });
    let app = configure(builder).build();
    let stop = app.shutdown_handle();
    let server = std::thread::spawn(move || app.run_until_shutdown().unwrap());
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    client(port);
    stop.trigger();
    server.join().unwrap();
}

fn exchange(port: u16, raw: &[u8]) -> String {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(raw).unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out);
    String::from_utf8_lossy(&out).into_owned()
}

fn lines(capture: &Capture) -> Vec<String> {
    String::from_utf8(capture.0.lock().unwrap().clone()).unwrap().lines().map(String::from).collect()
}

/// `ip - - [time] "request" status bytes "referer" "ua" micros` → the parts after the time.
fn after_time(line: &str) -> &str {
    line.split_once("] ").unwrap().1
}

#[test]
fn every_answer_and_every_refusal_gets_one_line_with_what_the_client_got() {
    let capture = Capture::default();
    let log = AccessLog::to(capture.clone()).flush_interval(Duration::from_secs(3600));
    with_server(
        |b| b.access_log(log),
        |port| {
            // Two on one kept-alive connection, then a close.
            let resp = exchange(
                port,
                b"GET /hello?token=secret HTTP/1.1\r\nHost: x\r\nUser-Agent: test/1.0\r\nReferer: http://r/\r\nX-Request-Id: abc\r\n\r\n\
                  HEAD /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
            );
            assert_eq!(resp.matches("HTTP/1.1 200").count(), 2, "{resp}");
            assert!(exchange(port, b"GET /missing HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").starts_with("HTTP/1.1 404"));
            // Spooled to disk (over the in-memory limit).
            let mut big = format!("POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", 4000).into_bytes();
            big.extend_from_slice(&[b'z'; 4000]);
            assert!(exchange(port, &big).ends_with("4000"));
            // Refused by the connection, before any handler.
            assert!(exchange(port, b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: 999999\r\n\r\n").starts_with("HTTP/1.1 413"));
            assert!(exchange(port, b"BROKEN\r\n\r\n").starts_with("HTTP/1.1 400"));
            assert!(exchange(port, b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nExpect: nope\r\n\r\nx").starts_with("HTTP/1.1 417"));
        },
    );
    let lines = lines(&capture);
    assert_eq!(lines.len(), 7, "{lines:#?}");
    let find = |needle: &str| lines.iter().find(|l| l.contains(needle)).unwrap_or_else(|| panic!("no line with {needle}: {lines:#?}"));

    let get = find("\"GET /hello HTTP/1.1\"");
    assert!(get.starts_with("127.0.0.1 - - ["), "{get}");
    let rest = after_time(get);
    assert!(rest.starts_with("\"GET /hello HTTP/1.1\" 200 13 \"http://r/\" \"test/1.0\" "), "{rest}");
    assert!(!get.contains("secret"), "the query string is not logged: {get}");
    assert!(after_time(find("\"HEAD /hello")).starts_with("\"HEAD /hello HTTP/1.1\" 200 0 \"-\" \"-\" "), "a HEAD sends no body");
    assert!(after_time(find("/missing")).starts_with("\"GET /missing HTTP/1.1\" 404 "));
    assert!(after_time(find("\"POST /upload HTTP/1.1\" 200")).starts_with("\"POST /upload HTTP/1.1\" 200 4 "));
    assert!(after_time(find("\" 413 ")).starts_with("\"POST /upload HTTP/1.1\" 413 "), "413 is logged with its request");
    assert!(after_time(find("\" 400 ")).starts_with("\"-\" 400 "), "an unparseable head has no request line");
    assert!(after_time(find("\" 417 ")).starts_with("\"POST /upload HTTP/1.1\" 417 "));
    // The time taken is the last field, in microseconds.
    for line in &lines {
        let micros: u64 = line.rsplit(' ').next().unwrap().parse().unwrap_or_else(|_| panic!("{line}"));
        assert!(micros < 5_000_000, "{line}");
    }
}

#[test]
fn json_lines_parse_and_carry_the_request_id() {
    let capture = Capture::default();
    let log = AccessLog::to(capture.clone()).format(AccessFormat::Json);
    with_server(
        |b| b.access_log(log),
        |port| {
            exchange(port, b"GET /hello HTTP/1.1\r\nHost: x\r\nX-Request-Id: r-42\r\nConnection: close\r\n\r\n");
        },
    );
    let lines = lines(&capture);
    assert_eq!(lines.len(), 1, "{lines:?}");
    let v: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    assert_eq!(v["method"], "GET");
    assert_eq!(v["target"], "/hello");
    assert_eq!(v["status"], 200);
    assert_eq!(v["bytes"], 13);
    assert_eq!(v["request_id"], "r-42");
    assert_eq!(v["remote"], "127.0.0.1");
}

#[test]
fn configuration_turns_it_on_and_a_file_receives_it() {
    let dir = std::env::temp_dir().join(format!("kw-access-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("access.log");
    let config = Config::builder()
        .parse(&format!("server.access-log = {}\nserver.access-log.format = json", path.display()))
        .build();
    with_server(
        |b| b.config(config),
        |port| {
            for _ in 0..3 {
                exchange(port, b"GET /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
            }
        },
    );
    let text = std::fs::read_to_string(&path).unwrap();
    assert_eq!(text.lines().count(), 3, "{text}");
    assert!(text.lines().all(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()["status"] == 200));
    std::fs::remove_dir_all(&dir).ok();
}
