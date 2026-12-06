//! The state machine driven frame by frame, as a client (or an attacker)
//! would.

use super::*;
use crate::frame::{write_data, write_head, write_headers, write_ping, write_rst, write_settings, write_window_update};

/// A client: encodes what it sends, decodes what the server answers.
struct Client {
    enc: hpack::Encoder,
    dec: hpack::Decoder,
}

/// One frame the server sent.
#[derive(Debug)]
struct Got {
    head: Head,
    payload: Vec<u8>,
}

impl Got {
    fn rst_reason(&self) -> Reason {
        assert_eq!(self.head.kind, kind::RST_STREAM, "{self:?}");
        Reason::from_code(u32::from_be_bytes(self.payload[..4].try_into().unwrap()))
    }
    fn goaway(&self) -> (u32, Reason) {
        assert_eq!(self.head.kind, kind::GOAWAY, "{self:?}");
        let last = u32::from_be_bytes(self.payload[..4].try_into().unwrap());
        (last, Reason::from_code(u32::from_be_bytes(self.payload[4..8].try_into().unwrap())))
    }
}

impl Client {
    fn new() -> Self {
        Self { enc: hpack::Encoder::new(), dec: hpack::Decoder::new(4096) }
    }

    fn headers(&mut self, stream: u32, fields: &[(&str, &str)], end_stream: bool) -> Vec<u8> {
        let mut block = Vec::new();
        self.enc.encode(fields.iter().map(|(n, v)| (n.as_bytes(), v.as_bytes())), &mut block);
        let mut out = Vec::new();
        write_headers(&mut out, stream, &block, end_stream, 16_384);
        out
    }

    fn get(&mut self, stream: u32, path: &str) -> Vec<u8> {
        self.headers(stream, &[(":method", "GET"), (":scheme", "https"), (":path", path), (":authority", "example.com")], true)
    }

    /// Parse what the server wrote into frames.
    fn frames(&mut self, bytes: &[u8]) -> Vec<Got> {
        let mut at = 0;
        let mut out = Vec::new();
        while at < bytes.len() {
            let head = Head::parse(bytes[at..at + 9].try_into().unwrap());
            let payload = bytes[at + 9..at + 9 + head.len as usize].to_vec();
            at += 9 + head.len as usize;
            out.push(Got { head, payload });
        }
        out
    }

    fn decode(&mut self, block: &[u8]) -> Vec<(String, String)> {
        let mut fields = Vec::new();
        self.dec
            .decode(block, 1 << 20, |f| fields.push((String::from_utf8(f.name).unwrap(), String::from_utf8(f.value).unwrap())))
            .unwrap();
        fields
    }
}

/// A connection past its handshake: preface and SETTINGS sent, the server's
/// own preface and ACK taken.
fn open(config: Config) -> (Connection, Client) {
    open_with(config, &[])
}

fn open_with(config: Config, settings: &[(u16, u32)]) -> (Connection, Client) {
    let mut conn = Connection::new(config);
    let mut hello = PREFACE.to_vec();
    write_settings(&mut hello, settings);
    conn.receive(&hello).unwrap();
    let mut client = Client::new();
    let frames = client.frames(&conn.take_output(usize::MAX));
    assert_eq!(frames[0].head.kind, kind::SETTINGS);
    assert!(frames.iter().any(|f| f.head.kind == kind::SETTINGS && f.head.has(flag::ACK)), "our SETTINGS were acknowledged");
    (conn, client)
}

fn events(conn: &mut Connection) -> Vec<Event> {
    std::iter::from_fn(|| conn.poll_event()).collect()
}

fn output(conn: &mut Connection, client: &mut Client) -> Vec<Got> {
    let bytes = conn.take_output(usize::MAX);
    client.frames(&bytes)
}

#[test]
fn the_server_speaks_first_and_acknowledges_the_client() {
    let mut conn = Connection::new(Config::default());
    let mut client = Client::new();
    let first = client.frames(&conn.take_output(usize::MAX));
    assert_eq!(first[0].head.kind, kind::SETTINGS);
    assert_eq!(first[1].head.kind, kind::WINDOW_UPDATE, "the connection window is raised at once");
    let mut hello = PREFACE.to_vec();
    write_settings(&mut hello, &[]);
    // A byte at a time: the preface and frames may arrive split anywhere.
    for b in hello {
        conn.receive(&[b]).unwrap();
    }
    let ack = output(&mut conn, &mut client);
    assert_eq!(ack.len(), 1);
    assert!(ack[0].head.kind == kind::SETTINGS && ack[0].head.has(flag::ACK));
}

#[test]
fn not_http2_is_refused_without_a_goaway() {
    let mut conn = Connection::new(Config::default());
    conn.take_output(usize::MAX);
    let err = conn.receive(b"GET / HTTP/1.1\r\n").unwrap_err();
    assert_eq!(err.reason, Reason::ProtocolError);
    assert!(conn.take_output(usize::MAX).is_empty());
    assert!(conn.is_done());
}

#[test]
fn the_first_frame_must_be_settings() {
    let mut conn = Connection::new(Config::default());
    conn.take_output(usize::MAX);
    let mut hello = PREFACE.to_vec();
    write_ping(&mut hello, false, [0; 8]);
    assert_eq!(conn.receive(&hello).unwrap_err().reason, Reason::ProtocolError);
    let mut client = Client::new();
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames.last().unwrap().goaway(), (0, Reason::ProtocolError));
}

#[test]
fn a_request_is_answered_with_headers_and_data() {
    let (mut conn, mut client) = open(Config::default());
    conn.receive(&client.get(1, "/hello?x=1")).unwrap();
    let ev = events(&mut conn);
    let Event::Request { stream: 1, head, end_stream: true } = &ev[0] else { panic!("{ev:?}") };
    assert_eq!((head.method.as_str(), head.path.as_str()), ("GET", "/hello?x=1"));
    assert_eq!(head.scheme.as_deref(), Some("https"));
    assert_eq!(head.authority.as_deref(), Some("example.com"));
    conn.send_headers(1, 200, &[(b"content-type", b"text/plain"), (b"connection", b"close")], false).unwrap();
    conn.send_data(1, b"hi".to_vec(), true).unwrap();
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].head.kind, kind::HEADERS);
    assert_eq!(
        client.decode(&frames[0].payload),
        [(":status".to_string(), "200".to_string()), ("content-type".to_string(), "text/plain".to_string())],
        "connection-specific fields are dropped"
    );
    assert_eq!((frames[1].head.kind, frames[1].head.flags, frames[1].payload.as_slice()), (kind::DATA, flag::END_STREAM, &b"hi"[..]));
    assert_eq!(conn.open_streams(), 0, "both sides closed: the stream is gone");
}

#[test]
fn a_body_arrives_in_order_and_is_checked_against_its_length() {
    let (mut conn, mut client) = open(Config::default());
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/up"), ("content-length", "5")], false);
    write_data(&mut bytes, 1, b"abc", false);
    write_data(&mut bytes, 1, b"de", true);
    conn.receive(&bytes).unwrap();
    let ev = events(&mut conn);
    assert!(matches!(&ev[0], Event::Request { end_stream: false, head, .. } if head.content_length == Some(5)));
    assert_eq!(ev[1], Event::Data { stream: 1, data: b"abc".to_vec(), end_stream: false });
    assert_eq!(ev[2], Event::Data { stream: 1, data: b"de".to_vec(), end_stream: true });

    // Declared 5, sent 6: the stream is malformed.
    let mut bytes = client.headers(3, &[(":method", "POST"), (":scheme", "http"), (":path", "/up"), ("content-length", "5")], false);
    write_data(&mut bytes, 3, b"abcdef", true);
    conn.receive(&bytes).unwrap();
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames.last().unwrap().rst_reason(), Reason::ProtocolError);
    assert!(events(&mut conn).iter().any(|e| matches!(e, Event::Reset { stream: 3, .. })));
}

#[test]
fn padding_is_removed_and_granted_back() {
    let (mut conn, mut client) = open(Config::default());
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    write_head(&mut bytes, 1 + 3 + 4, kind::DATA, flag::PADDED | flag::END_STREAM, 1);
    bytes.push(4);
    bytes.extend_from_slice(b"abc\0\0\0\0");
    conn.receive(&bytes).unwrap();
    let ev = events(&mut conn);
    assert_eq!(ev[1], Event::Data { stream: 1, data: b"abc".to_vec(), end_stream: true });
    // Padding longer than the frame is a connection error.
    let mut bad = Vec::new();
    write_head(&mut bad, 2, kind::DATA, flag::PADDED, 1);
    bad.extend_from_slice(&[5, 0]);
    assert_eq!(conn.receive(&bad).unwrap_err().reason, Reason::ProtocolError);
    let _ = client;
}

#[test]
fn data_waits_for_the_window_and_moves_when_it_opens() {
    let (mut conn, mut client) = open_with(Config::default(), &[(setting::INITIAL_WINDOW_SIZE, 10)]);
    conn.receive(&client.get(1, "/")).unwrap();
    conn.send_headers(1, 200, &[], false).unwrap();
    conn.send_data(1, vec![b'x'; 25], true).unwrap();
    let frames = output(&mut conn, &mut client);
    let data: Vec<_> = frames.iter().filter(|f| f.head.kind == kind::DATA).collect();
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].payload.len(), 10, "only the window's worth");
    assert_eq!(conn.queued(1), 15);
    assert!(output(&mut conn, &mut client).is_empty(), "nothing more until a WINDOW_UPDATE");

    let mut update = Vec::new();
    write_window_update(&mut update, 1, 100);
    conn.receive(&update).unwrap();
    let frames = output(&mut conn, &mut client);
    assert_eq!((frames[0].payload.len(), frames[0].head.flags), (15, flag::END_STREAM));
    assert_eq!(conn.open_streams(), 0);
}

#[test]
fn a_smaller_initial_window_can_leave_a_stream_owing() {
    let (mut conn, mut client) = open(Config::default());
    conn.receive(&client.get(1, "/")).unwrap();
    conn.send_headers(1, 200, &[], false).unwrap();
    conn.send_data(1, vec![0; 30_000], false).unwrap();
    output(&mut conn, &mut client); // 30000 of the 65535 window spent
    // The client shrinks every window to 1000: this stream is now 29000 in debt.
    let mut s = Vec::new();
    write_settings(&mut s, &[(setting::INITIAL_WINDOW_SIZE, 1000)]);
    conn.receive(&s).unwrap();
    conn.send_data(1, vec![0; 10], true).unwrap();
    let frames = output(&mut conn, &mut client);
    assert!(frames.iter().all(|f| f.head.kind != kind::DATA), "a negative window sends nothing");
    let mut update = Vec::new();
    write_window_update(&mut update, 1, 29_005);
    conn.receive(&update).unwrap();
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames.iter().filter(|f| f.head.kind == kind::DATA).map(|f| f.payload.len()).sum::<usize>(), 5);
}

#[test]
fn streams_past_the_limit_are_refused_and_the_rest_carry_on() {
    let config = Config { max_concurrent_streams: 2, ..Config::default() };
    let (mut conn, mut client) = open(config);
    let mut bytes = client.get(1, "/a");
    bytes.extend(client.get(3, "/b"));
    bytes.extend(client.get(5, "/c"));
    conn.receive(&bytes).unwrap();
    assert_eq!(events(&mut conn).len(), 2);
    let frames = output(&mut conn, &mut client);
    assert_eq!((frames[0].head.stream, frames[0].rst_reason()), (5, Reason::RefusedStream));
    // Once one finishes, a new stream is taken.
    conn.send_headers(1, 204, &[], true).unwrap();
    conn.receive(&client.get(7, "/d")).unwrap();
    assert!(matches!(events(&mut conn)[..], [Event::Request { stream: 7, .. }]));
}

#[test]
fn rapid_reset_is_cut_off() {
    let config = Config { reset_allowance: 10, ..Config::default() };
    let (mut conn, mut client) = open(config);
    let mut result = Ok(());
    let mut id = 1;
    for _ in 0..100 {
        let mut bytes = client.get(id, "/");
        write_rst(&mut bytes, id, Reason::Cancel);
        result = conn.receive(&bytes);
        if result.is_err() {
            break;
        }
        id += 2;
    }
    assert_eq!(result.unwrap_err().reason, Reason::EnhanceYourCalm);
    assert_eq!(id, 21, "the eleventh reset is one too many");
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames.last().unwrap().goaway().1, Reason::EnhanceYourCalm);
}

#[test]
fn resets_are_fine_while_most_streams_complete() {
    let config = Config { reset_allowance: 10, ..Config::default() };
    let (mut conn, mut client) = open(config);
    let mut id = 1;
    for round in 0..200 {
        conn.receive(&client.get(id, "/")).unwrap();
        if round % 3 == 0 {
            let mut rst = Vec::new();
            write_rst(&mut rst, id, Reason::Cancel);
            conn.receive(&rst).unwrap();
        } else {
            conn.send_headers(id, 200, &[], true).unwrap();
        }
        id += 2;
    }
    events(&mut conn);
    output(&mut conn, &mut client);
}

#[test]
fn a_header_block_that_never_ends_is_cut_off() {
    let (mut conn, mut client) = open(Config { max_header_list_size: 1024, ..Config::default() });
    let mut bytes = Vec::new();
    write_head(&mut bytes, 0, kind::HEADERS, 0, 1);
    conn.receive(&bytes).unwrap();
    let mut result = Ok(());
    for _ in 0..1000 {
        let mut c = Vec::new();
        write_head(&mut c, 100, kind::CONTINUATION, 0, 1);
        c.extend_from_slice(&[0x40; 100]);
        result = conn.receive(&c);
        if result.is_err() {
            break;
        }
    }
    assert_eq!(result.unwrap_err().reason, Reason::EnhanceYourCalm);
    let _ = output(&mut conn, &mut client);
}

#[test]
fn a_header_block_cannot_be_interrupted() {
    let (mut conn, _) = open(Config::default());
    let mut bytes = Vec::new();
    write_head(&mut bytes, 0, kind::HEADERS, 0, 1);
    write_ping(&mut bytes, false, [0; 8]);
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::ProtocolError);
}

#[test]
fn a_frame_larger_than_allowed_ends_the_connection() {
    let (mut conn, _) = open(Config::default());
    let mut bytes = Vec::new();
    write_head(&mut bytes, 16_385, kind::DATA, 0, 1);
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::FrameSizeError);
}

#[test]
fn malformed_requests_reset_their_stream_only() {
    let bad: &[&[(&str, &str)]] = &[
        &[(":method", "GET"), (":scheme", "http"), (":path", "/"), ("X-Upper", "1")],
        &[(":method", "GET"), (":scheme", "http"), (":path", "/"), ("connection", "keep-alive")],
        &[(":method", "GET"), (":scheme", "http")],
        &[(":method", "GET"), (":scheme", "http"), (":path", "")],
        &[(":method", "GET"), (":scheme", "http"), (":path", "/"), ("te", "gzip")],
        &[(":method", "GET"), ("accept", "*/*"), (":scheme", "http"), (":path", "/")],
        &[(":method", "GET"), (":method", "GET"), (":scheme", "http"), (":path", "/")],
        &[(":method", "GET"), (":scheme", "http"), (":path", "/"), (":status", "200")],
        &[(":method", "GET"), (":scheme", "http"), (":path", "/"), ("x", " padded")],
        &[(":method", "GET"), (":scheme", "http"), (":path", "/"), ("content-length", "1"), ("content-length", "2")],
        &[(":method", "GET"), (":scheme", "http"), (":path", "/a b")],
        &[(":method", "G T"), (":scheme", "http"), (":path", "/")],
        &[(":method", "GET"), (":scheme", "http"), (":path", "/"), ("x", "a\x01b")],
    ];
    let (mut conn, mut client) = open(Config::default());
    let mut id = 1;
    for fields in bad {
        conn.receive(&client.headers(id, fields, true)).unwrap();
        let frames = output(&mut conn, &mut client);
        assert_eq!((frames[0].head.stream, frames[0].rst_reason()), (id, Reason::ProtocolError), "{fields:?}");
        assert!(events(&mut conn).is_empty(), "{fields:?}");
        id += 2;
    }
    // The connection is fine: a good request still goes through.
    conn.receive(&client.headers(id, &[(":method", "GET"), (":scheme", "http"), (":path", "/"), ("te", "trailers")], true)).unwrap();
    assert!(matches!(events(&mut conn)[..], [Event::Request { .. }]));
}

#[test]
fn data_on_streams_that_are_not_open() {
    let (mut conn, _) = open(Config::default());
    let mut bytes = Vec::new();
    write_data(&mut bytes, 0, b"x", false);
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::ProtocolError, "stream 0");
    let (mut conn, _) = open(Config::default());
    let mut bytes = Vec::new();
    write_data(&mut bytes, 1, b"x", false);
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::ProtocolError, "an idle stream");
    // After the body ended: a stream error.
    let (mut conn, mut client) = open(Config::default());
    conn.receive(&client.get(1, "/")).unwrap();
    let mut bytes = Vec::new();
    write_data(&mut bytes, 1, b"x", false);
    conn.receive(&bytes).unwrap();
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames[0].rst_reason(), Reason::StreamClosed);
}

#[test]
fn pings_are_answered_but_not_without_limit() {
    let (mut conn, mut client) = open(Config::default());
    let mut ping = Vec::new();
    write_ping(&mut ping, false, *b"12345678");
    conn.receive(&ping).unwrap();
    let frames = output(&mut conn, &mut client);
    assert_eq!((frames[0].head.flags, frames[0].payload.as_slice()), (flag::ACK, &b"12345678"[..]));
    // A client that never reads its answers.
    let mut result = Ok(());
    for _ in 0..100_000 {
        result = conn.receive(&ping);
        if result.is_err() {
            break;
        }
    }
    assert_eq!(result.unwrap_err().reason, Reason::EnhanceYourCalm);
}

#[test]
fn empty_frames_are_bounded() {
    let (mut conn, mut client) = open(Config::default());
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    conn.receive(&bytes).unwrap();
    bytes.clear();
    write_data(&mut bytes, 1, b"", false);
    let mut result = Ok(());
    for _ in 0..2000 {
        result = conn.receive(&bytes);
        if result.is_err() {
            break;
        }
    }
    assert_eq!(result.unwrap_err().reason, Reason::EnhanceYourCalm);
}

#[test]
fn the_receive_windows_are_enforced() {
    let config = Config { stream_window: 10, connection_window: 65_535, ..Config::default() };
    let (mut conn, mut client) = open(config);
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    write_data(&mut bytes, 1, &[0; 11], false);
    conn.receive(&bytes).unwrap();
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames[0].rst_reason(), Reason::FlowControlError, "past the stream window: a stream error");

    let config = Config { stream_window: 1 << 20, connection_window: 65_535, ..Config::default() };
    let (mut conn, mut client) = open(config);
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    for _ in 0..4 {
        write_data(&mut bytes, 1, &[0; 16_384], false);
    }
    write_data(&mut bytes, 1, &[0; 16_384], false);
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::FlowControlError, "past the connection window");
}

#[test]
fn released_bytes_are_granted_back_in_batches() {
    let config = Config { stream_window: 1000, connection_window: 65_535, ..Config::default() };
    let (mut conn, mut client) = open(config);
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    write_data(&mut bytes, 1, &[0; 1000], false);
    conn.receive(&bytes).unwrap();
    events(&mut conn);
    conn.release(1, 400);
    assert!(output(&mut conn, &mut client).is_empty(), "under half a window: not yet");
    conn.release(1, 200);
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames.len(), 1);
    assert_eq!((frames[0].head.stream, u32::from_be_bytes(frames[0].payload[..4].try_into().unwrap())), (1, 600));
    // Releasing more than was handed out grants nothing extra.
    conn.release(1, 10_000);
    assert!(output(&mut conn, &mut client).is_empty());
}

#[test]
fn a_reset_stream_gives_its_unread_bytes_back_to_the_connection() {
    let config = Config { stream_window: 60_000, connection_window: 65_535, ..Config::default() };
    let (mut conn, mut client) = open(config);
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    for _ in 0..3 {
        write_data(&mut bytes, 1, &[0; 16_000], false);
    }
    conn.receive(&bytes).unwrap();
    events(&mut conn);
    conn.reset(1, Reason::Cancel);
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames.iter().find(|f| f.head.kind == kind::RST_STREAM).unwrap().rst_reason(), Reason::Cancel);
    let update = frames.iter().find(|f| f.head.kind == kind::WINDOW_UPDATE && f.head.stream == 0).expect("connection window granted back");
    assert_eq!(u32::from_be_bytes(update.payload[..4].try_into().unwrap()), 48_000);
}

#[test]
fn graceful_shutdown_finishes_open_streams_and_ignores_new_ones() {
    let (mut conn, mut client) = open(Config::default());
    conn.receive(&client.get(1, "/")).unwrap();
    events(&mut conn);
    conn.go_away();
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames[0].goaway(), (1, Reason::NoError));
    conn.receive(&client.get(3, "/late")).unwrap();
    assert!(events(&mut conn).is_empty(), "a stream after the GOAWAY is not served");
    assert!(!conn.is_done());
    conn.send_headers(1, 200, &[], true).unwrap();
    assert!(conn.is_done());
}

#[test]
fn trailers_both_ways() {
    let (mut conn, mut client) = open(Config::default());
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/rpc")], false);
    write_data(&mut bytes, 1, b"req", false);
    bytes.extend(client.headers(1, &[("x-checksum", "abc")], true));
    conn.receive(&bytes).unwrap();
    let ev = events(&mut conn);
    assert!(matches!(&ev[2], Event::Trailers { stream: 1, fields } if fields[0].name == b"x-checksum"));
    conn.send_headers(1, 200, &[(b"content-type", b"application/grpc")], false).unwrap();
    conn.send_data(1, b"resp".to_vec(), false).unwrap();
    conn.send_trailers(1, &[(b"grpc-status", b"0")]).unwrap();
    let frames = output(&mut conn, &mut client);
    let kinds: Vec<_> = frames.iter().map(|f| (f.head.kind, f.head.flags & flag::END_STREAM)).collect();
    assert_eq!(kinds, [(kind::HEADERS, 0), (kind::DATA, 0), (kind::HEADERS, flag::END_STREAM)]);
    client.decode(&frames[0].payload);
    assert_eq!(client.decode(&frames[2].payload), [("grpc-status".to_string(), "0".to_string())]);
    // Trailers carrying pseudo-headers are malformed.
    let mut bytes = client.headers(3, &[(":method", "POST"), (":scheme", "http"), (":path", "/rpc")], false);
    bytes.extend(client.headers(3, &[(":path", "/x")], true));
    conn.receive(&bytes).unwrap();
    assert_eq!(output(&mut conn, &mut client)[0].rst_reason(), Reason::ProtocolError);
}

#[test]
fn a_self_dependent_stream_is_refused_and_the_table_stays_in_step() {
    let (mut conn, mut client) = open(Config::default());
    let mut block = Vec::new();
    client.enc.encode(
        [(&b":method"[..], &b"GET"[..]), (b":scheme", b"http"), (b":path", b"/"), (b"x-token", b"remembered")],
        &mut block,
    );
    let mut bytes = Vec::new();
    write_head(&mut bytes, block.len() + 5, kind::HEADERS, flag::END_HEADERS | flag::END_STREAM | flag::PRIORITY, 1);
    bytes.extend_from_slice(&1u32.to_be_bytes());
    bytes.push(16);
    bytes.extend_from_slice(&block);
    conn.receive(&bytes).unwrap();
    assert!(events(&mut conn).is_empty());
    assert_eq!(output(&mut conn, &mut client)[0].rst_reason(), Reason::ProtocolError);
    // The next request refers to "x-token" by its dynamic index: still known.
    conn.receive(&client.headers(3, &[(":method", "GET"), (":scheme", "http"), (":path", "/"), ("x-token", "remembered")], true))
        .unwrap();
    let ev = events(&mut conn);
    assert!(matches!(&ev[0], Event::Request { head, .. } if head.fields[0].value == b"remembered"));
}

#[test]
fn a_broken_header_block_is_a_compression_error() {
    let (mut conn, mut client) = open(Config::default());
    let mut bytes = Vec::new();
    write_head(&mut bytes, 1, kind::HEADERS, flag::END_HEADERS, 1);
    bytes.push(0x80); // index 0
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::CompressionError);
    assert_eq!(output(&mut conn, &mut client).last().unwrap().goaway().1, Reason::CompressionError);
}

#[test]
fn settings_are_checked() {
    for (values, reason) in [
        (vec![(setting::ENABLE_PUSH, 2)], Reason::ProtocolError),
        (vec![(setting::INITIAL_WINDOW_SIZE, 1 << 31)], Reason::FlowControlError),
        (vec![(setting::MAX_FRAME_SIZE, 100)], Reason::ProtocolError),
        (vec![(setting::MAX_FRAME_SIZE, 1 << 24)], Reason::ProtocolError),
    ] {
        let (mut conn, _) = open(Config::default());
        let mut bytes = Vec::new();
        write_settings(&mut bytes, &values);
        assert_eq!(conn.receive(&bytes).unwrap_err().reason, reason, "{values:?}");
    }
    let (mut conn, _) = open(Config::default());
    let mut bytes = Vec::new();
    write_head(&mut bytes, 5, kind::SETTINGS, 0, 0);
    bytes.extend_from_slice(&[0; 5]);
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::FrameSizeError);
}

#[test]
fn window_updates_are_checked() {
    let (mut conn, _) = open(Config::default());
    let mut bytes = Vec::new();
    write_window_update(&mut bytes, 0, 0);
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::ProtocolError);
    let (mut conn, _) = open(Config::default());
    let mut bytes = Vec::new();
    write_window_update(&mut bytes, 0, (1 << 31) - 1);
    assert_eq!(conn.receive(&bytes).unwrap_err().reason, Reason::FlowControlError);
    let (mut conn, mut client) = open(Config::default());
    conn.receive(&client.get(1, "/")).unwrap();
    let mut bytes = Vec::new();
    write_window_update(&mut bytes, 1, (1 << 31) - 1);
    conn.receive(&bytes).unwrap();
    assert_eq!(output(&mut conn, &mut client)[0].rst_reason(), Reason::FlowControlError);
}

#[test]
fn a_large_response_head_is_split_to_the_clients_frame_size() {
    let (mut conn, mut client) = open(Config::default());
    conn.receive(&client.get(1, "/")).unwrap();
    let big = vec![b'a'; 40_000];
    conn.send_headers(1, 200, &[(b"x-big", &big)], true).unwrap();
    let frames = output(&mut conn, &mut client);
    assert_eq!(frames[0].head.kind, kind::HEADERS);
    assert!(frames[1..].iter().all(|f| f.head.kind == kind::CONTINUATION && f.head.len <= 16_384));
    let block: Vec<u8> = frames.iter().flat_map(|f| f.payload.clone()).collect();
    assert_eq!(client.decode(&block)[1].1.len(), 40_000);
}

#[test]
fn streams_take_turns_on_the_connection() {
    let (mut conn, mut client) = open(Config::default());
    conn.receive(&client.get(1, "/a")).unwrap();
    conn.receive(&client.get(3, "/b")).unwrap();
    for id in [1, 3] {
        conn.send_headers(id, 200, &[], false).unwrap();
        conn.send_data(id, vec![0; 40_000], true).unwrap();
    }
    let frames = output(&mut conn, &mut client);
    let order: Vec<u32> = frames.iter().filter(|f| f.head.kind == kind::DATA).map(|f| f.head.stream).collect();
    assert_eq!(&order[..4], [1, 3, 1, 3], "round robin, not one stream first");
}

#[test]
fn an_answer_without_the_body_stops_the_client_sending_it() {
    let config = Config { connection_window: 65_535, ..Config::default() };
    let (mut conn, mut client) = open(config);
    let mut bytes = client.headers(1, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    write_data(&mut bytes, 1, &[0; 16_000], false);
    conn.receive(&bytes).unwrap();
    events(&mut conn);
    conn.ignore_body(1);
    conn.send_headers(1, 413, &[], true).unwrap();
    let frames = output(&mut conn, &mut client);
    let kinds: Vec<_> = frames.iter().map(|f| f.head.kind).collect();
    assert!(kinds.ends_with(&[kind::HEADERS, kind::RST_STREAM]), "{kinds:?}");
    assert_eq!(frames.last().unwrap().rst_reason(), Reason::NoError);
    // Body already in flight is dropped, and the connection window comes back.
    let mut more = Vec::new();
    for _ in 0..3 {
        write_data(&mut more, 1, &[0; 16_000], false);
    }
    conn.receive(&more).unwrap();
    assert!(events(&mut conn).is_empty());
    let frames = output(&mut conn, &mut client);
    assert!(frames.iter().any(|f| f.head.kind == kind::WINDOW_UPDATE && f.head.stream == 0));
}

#[test]
fn data_on_a_closed_stream_is_refused_unless_we_closed_it() {
    let (mut conn, mut client) = open(Config::default());
    // Closed normally (both sides ended), then more DATA: STREAM_CLOSED.
    conn.receive(&client.get(1, "/")).unwrap();
    conn.send_headers(1, 204, &[], true).unwrap();
    output(&mut conn, &mut client);
    let mut bytes = Vec::new();
    write_data(&mut bytes, 1, b"x", false);
    conn.receive(&bytes).unwrap();
    assert_eq!(output(&mut conn, &mut client)[0].rst_reason(), Reason::StreamClosed);
    // Closed by the client's own reset: the same.
    let mut bytes = client.headers(3, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    write_rst(&mut bytes, 3, Reason::Cancel);
    write_data(&mut bytes, 3, b"x", false);
    conn.receive(&bytes).unwrap();
    assert_eq!(output(&mut conn, &mut client)[0].rst_reason(), Reason::StreamClosed);
    // Reset by us: what was already on its way is dropped quietly.
    let bytes = client.headers(5, &[(":method", "POST"), (":scheme", "http"), (":path", "/")], false);
    conn.receive(&bytes).unwrap();
    conn.reset(5, Reason::Cancel);
    output(&mut conn, &mut client);
    let mut bytes = Vec::new();
    write_data(&mut bytes, 5, b"x", false);
    conn.receive(&bytes).unwrap();
    assert!(output(&mut conn, &mut client).iter().all(|f| f.head.kind != kind::RST_STREAM));
}
