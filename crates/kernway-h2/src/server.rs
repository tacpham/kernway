//! The server side of an HTTP/2 connection, as a state machine.
//!
//! Feed it what the client sent with [`Connection::receive`]; take what to
//! write back with [`Connection::take_output`]; read what happened with
//! [`Connection::poll_event`]. Answer a request with
//! [`Connection::send_headers`] and [`Connection::send_data`]; the data is
//! queued and leaves as the client's flow-control windows allow.
//!
//! Every limit a hostile client could push against is enforced here, where a
//! test can drive it frame by frame (KEP-0019, "Limits").

use std::collections::{HashMap, VecDeque};

use crate::frame::{self, flag, kind, setting, Head, Reason, DEFAULT_WINDOW, HEAD_LEN, MAX_WINDOW, MIN_MAX_FRAME_SIZE, PREFACE};
use crate::hpack::{self, DecodeError, Field};

/// What a server connection allows and advertises.
#[derive(Debug, Clone)]
pub struct Config {
    /// Streams a client may have open at once (`SETTINGS_MAX_CONCURRENT_STREAMS`).
    pub max_concurrent_streams: u32,
    /// Each stream's receive window (`SETTINGS_INITIAL_WINDOW_SIZE`): body
    /// bytes a client may send before the handler has taken them.
    pub stream_window: u32,
    /// The connection's receive window, across all streams.
    pub connection_window: u32,
    /// The largest decoded header list accepted (`SETTINGS_MAX_HEADER_LIST_SIZE`).
    pub max_header_list_size: u32,
    /// The HPACK table the client may use for what it sends us.
    pub header_table_size: u32,
    /// Streams the client may reset before it must have completed as many:
    /// the rapid-reset bound (CVE-2023-44487).
    pub reset_allowance: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_concurrent_streams: 128,
            stream_window: 1 << 20,
            connection_window: 4 << 20,
            max_header_list_size: 64 << 10,
            header_table_size: 4096,
            reset_allowance: 200,
        }
    }
}

/// A request's head, its pseudo-headers checked (RFC 9113 §8.3.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestHead {
    /// `:method`.
    pub method: String,
    /// `:scheme` (absent only for `CONNECT`).
    pub scheme: Option<String>,
    /// `:authority`, the target host.
    pub authority: Option<String>,
    /// `:path` (absent only for `CONNECT`).
    pub path: String,
    /// The regular fields, in order. Names are lowercase.
    pub fields: Vec<Field>,
    /// The `content-length` declared, if any.
    pub content_length: Option<u64>,
}

/// What the client did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A new request. `end_stream`: it has no body.
    Request {
        /// The stream it arrived on.
        stream: u32,
        /// Its head.
        head: RequestHead,
        /// No body follows.
        end_stream: bool,
    },
    /// Body bytes. Hand back what the handler took with
    /// [`Connection::release`], or the client stops being allowed to send.
    Data {
        /// The stream.
        stream: u32,
        /// The bytes (padding removed).
        data: Vec<u8>,
        /// The body is complete.
        end_stream: bool,
    },
    /// Trailers: the body is complete.
    Trailers {
        /// The stream.
        stream: u32,
        /// The trailer fields.
        fields: Vec<Field>,
    },
    /// The client (or a stream error here) ended the stream: drop its work.
    Reset {
        /// The stream.
        stream: u32,
        /// Why.
        reason: Reason,
    },
    /// The client is going away: it opens no new streams.
    GoAway {
        /// The last stream it may still expect an answer on.
        last_stream: u32,
        /// Why.
        reason: Reason,
    },
}

/// The connection is over: a GOAWAY saying why is queued in the output (or
/// the client sent garbage before the preface, where none is).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionError {
    /// The error code sent.
    pub reason: Reason,
    /// What went wrong.
    pub detail: &'static str,
}

impl std::fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HTTP/2 connection error {}: {}", self.reason, self.detail)
    }
}

impl std::error::Error for ConnectionError {}

/// Why a send was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendError {
    /// The stream is gone: reset by the client, or already ended.
    StreamGone,
    /// Headers before the first `send_headers`, or a second response head.
    BadOrder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Waiting for the client's preface.
    Preface,
    /// The preface came; the first frame must be SETTINGS.
    FirstSettings,
    Open,
    /// A connection error was sent: everything after is ignored.
    Failed,
}

#[derive(Debug)]
struct Stream {
    /// The client may still send (not half-closed remote).
    recv_open: bool,
    /// We may still send (not half-closed local).
    send_open: bool,
    /// The response head went out.
    headers_sent: bool,
    /// What we may still send.
    send_window: i64,
    /// What the client may still send.
    recv_window: i64,
    /// Body bytes handed to the server and not yet released by it.
    held: u32,
    /// Bytes released (or padding) and not yet granted back on the stream.
    unreleased: u32,
    /// Body bytes received, against `content-length`.
    received: u64,
    content_length: Option<u64>,
    /// Data waiting for window, and whether the last of it ends the stream.
    queued: VecDeque<Vec<u8>>,
    queued_len: usize,
    end_queued: bool,
    /// Trailers to send after the queued data.
    trailers: Option<Vec<u8>>,
    /// The server will not read the rest of the body: it is dropped as it
    /// arrives, and the stream reset (`NO_ERROR`) once the response is out.
    ignore_body: bool,
}

/// A header block being assembled from HEADERS + CONTINUATION.
#[derive(Debug)]
struct Block {
    stream: u32,
    end_stream: bool,
    bytes: Vec<u8>,
    /// The stream is refused once the block is decoded (the block must be
    /// decoded all the same, to keep the HPACK table in step).
    refuse: Option<Reason>,
}

/// The server side of one HTTP/2 connection. No I/O: see the module docs.
#[derive(Debug)]
pub struct Connection {
    config: Config,
    phase: Phase,
    input: Vec<u8>,
    output: Vec<u8>,
    events: VecDeque<Event>,
    decoder: hpack::Decoder,
    encoder: hpack::Encoder,
    block: Option<Block>,
    streams: HashMap<u32, Stream>,
    /// Streams the client opened and we still count against the limit.
    open: u32,
    /// The highest stream id the client has used.
    last_stream: u32,
    /// The client's settings that bind what we send.
    peer_max_frame: u32,
    peer_initial_window: i64,
    send_window: i64,
    recv_window: i64,
    /// Received bytes not yet granted back on the connection window.
    conn_unreleased: u32,
    /// We sent GOAWAY with this last stream id.
    going_away: Option<u32>,
    /// Streams reset by the client, and completed by us.
    client_resets: u32,
    completed: u32,
    /// Streams with data or trailers waiting, in turn order.
    ready: VecDeque<u32>,
    /// Empty frames received ([`Connection::idle_frame`]).
    idle_frames: u32,
    /// Streams we reset lately: frames the client sent before it saw the
    /// reset are still arriving, and are dropped without another reset.
    reset_by_us: VecDeque<u32>,
}

/// How many of our own resets are remembered for that.
const RECENT_RESETS: usize = 256;

/// Empty frames a connection may send over its life.
const MAX_IDLE_FRAMES: u32 = 1000;
/// Output not yet taken past which a frame that needs a reply is refused.
const MAX_UNREAD_OUTPUT: usize = 1 << 20;

/// Request fields HTTP/2 forbids (RFC 9113 §8.2.2).
const CONNECTION_SPECIFIC: [&[u8]; 5] = [b"connection", b"keep-alive", b"proxy-connection", b"transfer-encoding", b"upgrade"];

/// Data leaves in frames of at most this many bytes, whatever the client
/// allows: larger frames delay the other streams more than they save.
const MAX_DATA_FRAME: usize = 16_384;

impl Connection {
    /// A new connection. Our SETTINGS (and the connection window) are queued
    /// at once: the server's preface needs no wait for the client's.
    pub fn new(config: Config) -> Self {
        let mut output = Vec::with_capacity(64);
        frame::write_settings(
            &mut output,
            &[
                (setting::MAX_CONCURRENT_STREAMS, config.max_concurrent_streams),
                (setting::INITIAL_WINDOW_SIZE, config.stream_window),
                (setting::MAX_HEADER_LIST_SIZE, config.max_header_list_size),
                (setting::HEADER_TABLE_SIZE, config.header_table_size),
            ],
        );
        let connection_window = config.connection_window.clamp(DEFAULT_WINDOW, MAX_WINDOW as u32);
        if connection_window > DEFAULT_WINDOW {
            frame::write_window_update(&mut output, 0, connection_window - DEFAULT_WINDOW);
        }
        Self {
            decoder: hpack::Decoder::new(config.header_table_size as usize),
            encoder: hpack::Encoder::new(),
            phase: Phase::Preface,
            input: Vec::new(),
            output,
            events: VecDeque::new(),
            block: None,
            streams: HashMap::new(),
            open: 0,
            last_stream: 0,
            peer_max_frame: MIN_MAX_FRAME_SIZE,
            peer_initial_window: i64::from(DEFAULT_WINDOW),
            send_window: i64::from(DEFAULT_WINDOW),
            recv_window: i64::from(connection_window),
            conn_unreleased: 0,
            going_away: None,
            client_resets: 0,
            completed: 0,
            ready: VecDeque::new(),
            idle_frames: 0,
            reset_by_us: VecDeque::new(),
            config,
        }
    }

    /// Feed bytes the client sent. Events become available through
    /// [`poll_event`](Self::poll_event), replies through
    /// [`take_output`](Self::take_output). An error ends the connection: write
    /// out what is queued (the GOAWAY), then close.
    pub fn receive(&mut self, bytes: &[u8]) -> Result<(), ConnectionError> {
        if self.phase == Phase::Failed {
            return Ok(());
        }
        self.input.extend_from_slice(bytes);
        let result = self.process();
        if let Err(e) = &result {
            self.fail(e.reason);
        }
        result
    }

    fn process(&mut self) -> Result<(), ConnectionError> {
        let mut at = 0;
        let result = loop {
            if self.phase == Phase::Preface {
                let have = (self.input.len() - at).min(PREFACE.len());
                if self.input[at..at + have] != PREFACE[..have] {
                    break Err(conn_err(Reason::ProtocolError, "not the HTTP/2 connection preface"));
                }
                if have < PREFACE.len() {
                    break Ok(());
                }
                at += PREFACE.len();
                self.phase = Phase::FirstSettings;
            }
            if self.input.len() - at < HEAD_LEN {
                break Ok(());
            }
            let head = Head::parse(self.input[at..at + HEAD_LEN].try_into().expect("nine bytes"));
            // We never raise SETTINGS_MAX_FRAME_SIZE: 16 KiB is the bound.
            if head.len > MIN_MAX_FRAME_SIZE {
                break Err(conn_err(Reason::FrameSizeError, "frame larger than SETTINGS_MAX_FRAME_SIZE"));
            }
            let end = at + HEAD_LEN + head.len as usize;
            if self.input.len() < end {
                break Ok(());
            }
            let payload = std::mem::take(&mut self.input);
            let outcome = self.frame(head, &payload[at + HEAD_LEN..end]);
            self.input = payload;
            if let Err(e) = outcome {
                break Err(e);
            }
            at = end;
            if self.phase == Phase::Failed {
                break Ok(());
            }
        };
        self.input.drain(..at);
        result
    }

    fn frame(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        if self.phase == Phase::FirstSettings {
            if head.kind != kind::SETTINGS || head.has(flag::ACK) {
                return Err(conn_err(Reason::ProtocolError, "the first frame was not SETTINGS"));
            }
            self.phase = Phase::Open;
        }
        if let Some(block) = &self.block {
            if head.kind != kind::CONTINUATION || head.stream != block.stream {
                return Err(conn_err(Reason::ProtocolError, "a header block was interrupted"));
            }
        }
        match head.kind {
            kind::DATA => self.on_data(head, payload),
            kind::HEADERS => self.on_headers(head, payload),
            kind::PRIORITY => self.on_priority(head, payload),
            kind::RST_STREAM => self.on_rst(head, payload),
            kind::SETTINGS => self.on_settings(head, payload),
            kind::PUSH_PROMISE => Err(conn_err(Reason::ProtocolError, "a client sent PUSH_PROMISE")),
            kind::PING => self.on_ping(head, payload),
            kind::GOAWAY => self.on_goaway(head, payload),
            kind::WINDOW_UPDATE => self.on_window_update(head, payload),
            kind::CONTINUATION => self.on_continuation(head, payload),
            // Unknown types are ignored (§4.1, §5.5).
            _ => Ok(()),
        }
    }

    // ---- frames -------------------------------------------------------

    fn on_data(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        if head.stream == 0 {
            return Err(conn_err(Reason::ProtocolError, "DATA on stream 0"));
        }
        // The whole frame, padding included, counts against both windows.
        let len = i64::from(head.len);
        if len > self.recv_window {
            return Err(conn_err(Reason::FlowControlError, "DATA beyond the connection window"));
        }
        self.recv_window -= len;
        let data = unpad(head, payload)?;
        let Some(stream) = self.streams.get_mut(&head.stream) else {
            // Not open: nobody will take these bytes, so they are granted back now.
            self.conn_unreleased += head.len;
            self.grant_connection();
            if head.stream > self.last_stream {
                return Err(conn_err(Reason::ProtocolError, "DATA on an idle stream"));
            }
            // In flight when we reset it: dropped. Otherwise the client is
            // sending on a stream it knows is closed (§5.1).
            if !self.reset_by_us.contains(&head.stream) {
                self.reset_stream(head.stream, Reason::StreamClosed);
            }
            return Ok(());
        };
        if !stream.recv_open {
            self.conn_unreleased += head.len;
            self.grant_connection();
            self.reset_stream(head.stream, Reason::StreamClosed);
            return Ok(());
        }
        if len > stream.recv_window {
            self.conn_unreleased += head.len;
            self.grant_connection();
            self.reset_stream(head.stream, Reason::FlowControlError);
            return Ok(());
        }
        stream.recv_window -= len;
        if stream.ignore_body {
            // Nobody reads it: the connection gets it back now. The stream's
            // own window need not: it is reset when the response is out.
            let end_stream = head.has(flag::END_STREAM);
            self.conn_unreleased += head.len;
            self.grant_connection();
            if end_stream {
                self.close_recv(head.stream);
            }
            return Ok(());
        }
        // Padding is nobody's to take: grant it back at once.
        let padding = head.len - data.len() as u32;
        stream.unreleased += padding;
        stream.held += data.len() as u32;
        stream.received += data.len() as u64;
        let end_stream = head.has(flag::END_STREAM);
        let length_wrong = match stream.content_length {
            Some(declared) => stream.received > declared || (end_stream && stream.received != declared),
            None => false,
        };
        self.conn_unreleased += padding;
        if head.len == 0 && !end_stream {
            self.idle_frame()?;
        }
        if length_wrong {
            self.reset_stream(head.stream, Reason::ProtocolError);
            return Ok(());
        }
        if end_stream {
            self.close_recv(head.stream);
        }
        self.events.push_back(Event::Data { stream: head.stream, data: data.to_vec(), end_stream });
        if padding > 0 {
            self.release(head.stream, 0);
        }
        Ok(())
    }

    fn on_headers(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        if head.stream == 0 {
            return Err(conn_err(Reason::ProtocolError, "HEADERS on stream 0"));
        }
        let mut fragment = unpad(head, payload)?;
        if head.has(flag::PRIORITY) {
            if fragment.len() < 5 {
                return Err(conn_err(Reason::FrameSizeError, "HEADERS too short for its priority"));
            }
            let depends_on = u32::from_be_bytes(fragment[..4].try_into().expect("four bytes")) & 0x7fff_ffff;
            fragment = &fragment[5..];
            // A stream that depends on itself is a stream error (§5.3.1).
            if depends_on == head.stream {
                return self.start_block(head, fragment, Some(Reason::ProtocolError));
            }
        }
        self.start_block(head, fragment, None)
    }

    fn start_block(&mut self, head: Head, fragment: &[u8], refuse: Option<Reason>) -> Result<(), ConnectionError> {
        if fragment.is_empty() && !head.has(flag::END_HEADERS) {
            self.idle_frame()?;
        }
        let block = Block { stream: head.stream, end_stream: head.has(flag::END_STREAM), bytes: fragment.to_vec(), refuse };
        if head.has(flag::END_HEADERS) {
            self.end_block(block)
        } else {
            self.check_block_size(block.bytes.len())?;
            self.block = Some(block);
            Ok(())
        }
    }

    fn on_continuation(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        let Some(mut block) = self.block.take() else {
            return Err(conn_err(Reason::ProtocolError, "CONTINUATION without a header block"));
        };
        if payload.is_empty() && !head.has(flag::END_HEADERS) {
            self.idle_frame()?;
        }
        block.bytes.extend_from_slice(payload);
        self.check_block_size(block.bytes.len())?;
        if head.has(flag::END_HEADERS) {
            self.end_block(block)
        } else {
            self.block = Some(block);
            Ok(())
        }
    }

    /// The CONTINUATION flood bound: a block may not grow past what any
    /// acceptable header list could take to encode.
    fn check_block_size(&self, len: usize) -> Result<(), ConnectionError> {
        // A field costs at least 32 in the list and, Huffman-coded, at most
        // 30/8 of its decoded bytes on the wire: four times the list bounds it.
        if len > self.config.max_header_list_size as usize * 4 + 1024 {
            return Err(conn_err(Reason::EnhanceYourCalm, "header block too large"));
        }
        Ok(())
    }

    fn end_block(&mut self, block: Block) -> Result<(), ConnectionError> {
        let mut fields = Vec::new();
        let decoded = self.decoder.decode(&block.bytes, self.config.max_header_list_size as usize, |f| fields.push(f));
        let too_large = match decoded {
            Ok(()) => false,
            Err(DecodeError::TooLarge) => true,
            Err(_) => return Err(conn_err(Reason::CompressionError, "header block could not be decoded")),
        };
        let id = block.stream;
        if let Some(reason) = block.refuse {
            if self.streams.contains_key(&id) {
                self.reset_stream(id, reason);
            } else {
                self.last_stream = self.last_stream.max(id);
                self.write_rst(id, reason);
            }
            return Ok(());
        }
        if let Some(stream) = self.streams.get(&id) {
            // Trailers on an open stream.
            if !stream.recv_open {
                self.reset_stream(id, Reason::StreamClosed);
                return Ok(());
            }
            if !block.end_stream || too_large || fields.iter().any(|f| f.name.first() == Some(&b':')) {
                self.reset_stream(id, Reason::ProtocolError);
                return Ok(());
            }
            let received = stream.received;
            if stream.content_length.is_some_and(|declared| declared != received) {
                self.reset_stream(id, Reason::ProtocolError);
                return Ok(());
            }
            self.close_recv(id);
            self.events.push_back(Event::Trailers { stream: id, fields });
            return Ok(());
        }
        if id <= self.last_stream {
            return Err(conn_err(Reason::StreamClosed, "HEADERS on a closed stream"));
        }
        if id.is_multiple_of(2) {
            return Err(conn_err(Reason::ProtocolError, "a client opened an even stream"));
        }
        self.last_stream = id;
        if self.going_away.is_some_and(|last| id > last) {
            return Ok(()); // after our GOAWAY: decoded for the table, then ignored
        }
        if self.open >= self.config.max_concurrent_streams {
            self.write_rst(id, Reason::RefusedStream);
            return Ok(());
        }
        if too_large {
            // RFC 9113 §8.2.3 allows a 431; a reset is simpler and as clear.
            self.write_rst(id, Reason::RefusedStream);
            return Ok(());
        }
        let Some(request) = request_head(fields) else {
            self.write_rst(id, Reason::ProtocolError);
            return Ok(());
        };
        if block.end_stream && request.content_length.is_some_and(|n| n > 0) {
            self.write_rst(id, Reason::ProtocolError);
            return Ok(());
        }
        self.open += 1;
        self.streams.insert(
            id,
            Stream {
                recv_open: !block.end_stream,
                send_open: true,
                headers_sent: false,
                send_window: self.peer_initial_window,
                recv_window: i64::from(self.config.stream_window),
                held: 0,
                unreleased: 0,
                received: 0,
                content_length: request.content_length,
                queued: VecDeque::new(),
                queued_len: 0,
                end_queued: false,
                trailers: None,
                ignore_body: false,
            },
        );
        self.events.push_back(Event::Request { stream: id, head: request, end_stream: block.end_stream });
        Ok(())
    }

    fn on_priority(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        if head.stream == 0 {
            return Err(conn_err(Reason::ProtocolError, "PRIORITY on stream 0"));
        }
        if payload.len() != 5 {
            self.reset_stream(head.stream, Reason::FrameSizeError);
            return Ok(());
        }
        let depends_on = u32::from_be_bytes(payload[..4].try_into().expect("four bytes")) & 0x7fff_ffff;
        if depends_on == head.stream {
            self.reset_stream(head.stream, Reason::ProtocolError);
        }
        Ok(()) // otherwise ignored: RFC 9113 deprecates the priority tree
    }

    fn on_rst(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        if head.stream == 0 {
            return Err(conn_err(Reason::ProtocolError, "RST_STREAM on stream 0"));
        }
        if payload.len() != 4 {
            return Err(conn_err(Reason::FrameSizeError, "RST_STREAM of the wrong size"));
        }
        if head.stream > self.last_stream {
            return Err(conn_err(Reason::ProtocolError, "RST_STREAM on an idle stream"));
        }
        let reason = Reason::from_code(u32::from_be_bytes(payload.try_into().expect("four bytes")));
        if self.streams.contains_key(&head.stream) {
            self.client_resets += 1;
            self.remove(head.stream);
            self.events.push_back(Event::Reset { stream: head.stream, reason });
            // Rapid reset: opening streams only to cancel them makes us start
            // work for nothing. Past the allowance, resets must not outnumber
            // the streams we completed.
            if self.client_resets > self.config.reset_allowance && self.client_resets > self.completed {
                return Err(conn_err(Reason::EnhanceYourCalm, "too many streams reset"));
            }
        }
        Ok(())
    }

    fn on_settings(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        if head.stream != 0 {
            return Err(conn_err(Reason::ProtocolError, "SETTINGS on a stream"));
        }
        if head.has(flag::ACK) {
            if !payload.is_empty() {
                return Err(conn_err(Reason::FrameSizeError, "SETTINGS ACK with a payload"));
            }
            return Ok(());
        }
        if !payload.len().is_multiple_of(6) {
            return Err(conn_err(Reason::FrameSizeError, "SETTINGS of the wrong size"));
        }
        for entry in payload.as_chunks::<6>().0 {
            let id = u16::from_be_bytes([entry[0], entry[1]]);
            let value = u32::from_be_bytes([entry[2], entry[3], entry[4], entry[5]]);
            match id {
                setting::HEADER_TABLE_SIZE => self.encoder.set_max_table_size(value as usize),
                setting::ENABLE_PUSH if value > 1 => return Err(conn_err(Reason::ProtocolError, "ENABLE_PUSH not 0 or 1")),
                setting::INITIAL_WINDOW_SIZE => {
                    if i64::from(value) > MAX_WINDOW {
                        return Err(conn_err(Reason::FlowControlError, "INITIAL_WINDOW_SIZE too large"));
                    }
                    // Every stream's window moves by the difference (§6.9.2),
                    // and may go negative; past the maximum is an error.
                    let delta = i64::from(value) - self.peer_initial_window;
                    self.peer_initial_window = i64::from(value);
                    for (&id, stream) in &mut self.streams {
                        stream.send_window += delta;
                        if stream.send_window > MAX_WINDOW {
                            return Err(conn_err(Reason::FlowControlError, "a stream window grew too large"));
                        }
                        if delta > 0 && (stream.queued_len > 0 || stream.trailers.is_some()) && !self.ready.contains(&id) {
                            self.ready.push_back(id);
                        }
                    }
                }
                setting::MAX_FRAME_SIZE => {
                    if !(MIN_MAX_FRAME_SIZE..=frame::MAX_MAX_FRAME_SIZE).contains(&value) {
                        return Err(conn_err(Reason::ProtocolError, "MAX_FRAME_SIZE out of range"));
                    }
                    self.peer_max_frame = value;
                }
                _ => {} // MAX_CONCURRENT_STREAMS binds pushes, which we never send; unknown ones are ignored
            }
        }
        self.owe_reply()?;
        frame::write_settings_ack(&mut self.output);
        Ok(())
    }

    fn on_ping(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        if head.stream != 0 {
            return Err(conn_err(Reason::ProtocolError, "PING on a stream"));
        }
        let Ok(data) = <[u8; 8]>::try_from(payload) else {
            return Err(conn_err(Reason::FrameSizeError, "PING of the wrong size"));
        };
        if !head.has(flag::ACK) {
            self.owe_reply()?;
            frame::write_ping(&mut self.output, true, data);
        }
        Ok(())
    }

    fn on_goaway(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        if head.stream != 0 {
            return Err(conn_err(Reason::ProtocolError, "GOAWAY on a stream"));
        }
        if payload.len() < 8 {
            return Err(conn_err(Reason::FrameSizeError, "GOAWAY too short"));
        }
        let last_stream = u32::from_be_bytes(payload[..4].try_into().expect("four bytes")) & 0x7fff_ffff;
        let reason = Reason::from_code(u32::from_be_bytes(payload[4..8].try_into().expect("four bytes")));
        self.events.push_back(Event::GoAway { last_stream, reason });
        Ok(())
    }

    fn on_window_update(&mut self, head: Head, payload: &[u8]) -> Result<(), ConnectionError> {
        let Ok(raw) = <[u8; 4]>::try_from(payload) else {
            return Err(conn_err(Reason::FrameSizeError, "WINDOW_UPDATE of the wrong size"));
        };
        let increment = i64::from(u32::from_be_bytes(raw) & 0x7fff_ffff);
        if head.stream == 0 {
            if increment == 0 {
                return Err(conn_err(Reason::ProtocolError, "a zero WINDOW_UPDATE"));
            }
            self.send_window += increment;
            if self.send_window > MAX_WINDOW {
                return Err(conn_err(Reason::FlowControlError, "the connection window grew too large"));
            }
            // Every stream with data waiting may move now.
            for (&id, stream) in &self.streams {
                if (stream.queued_len > 0 || stream.trailers.is_some()) && !self.ready.contains(&id) {
                    self.ready.push_back(id);
                }
            }
            return Ok(());
        }
        if head.stream > self.last_stream {
            return Err(conn_err(Reason::ProtocolError, "WINDOW_UPDATE on an idle stream"));
        }
        let Some(stream) = self.streams.get_mut(&head.stream) else {
            return Ok(()); // closed: a window for it is harmless
        };
        if increment == 0 {
            self.reset_stream(head.stream, Reason::ProtocolError);
            return Ok(());
        }
        stream.send_window += increment;
        if stream.send_window > MAX_WINDOW {
            self.reset_stream(head.stream, Reason::FlowControlError);
            return Ok(());
        }
        if (stream.queued_len > 0 || stream.trailers.is_some()) && !self.ready.contains(&head.stream) {
            self.ready.push_back(head.stream);
        }
        Ok(())
    }

    /// A frame that carries nothing and does nothing (an empty DATA,
    /// HEADERS or CONTINUATION fragment): legal, but a flood of them is
    /// work for no request (CVE-2019-9518).
    fn idle_frame(&mut self) -> Result<(), ConnectionError> {
        self.idle_frames += 1;
        if self.idle_frames > MAX_IDLE_FRAMES {
            return Err(conn_err(Reason::EnhanceYourCalm, "too many empty frames"));
        }
        Ok(())
    }

    /// A frame we must answer (PING, SETTINGS): a client that sends them
    /// faster than it reads the answers grows our output without bound
    /// (CVE-2019-9512, CVE-2019-9515).
    fn owe_reply(&self) -> Result<(), ConnectionError> {
        if self.output.len() > MAX_UNREAD_OUTPUT {
            return Err(conn_err(Reason::EnhanceYourCalm, "replies are not being read"));
        }
        Ok(())
    }

    // ---- what the server does ----------------------------------------

    /// The next thing the client did, if any.
    pub fn poll_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    /// Send the response head on `stream`. `end_stream`: no body follows.
    /// Connection-specific fields (`connection`, `transfer-encoding`, …) must
    /// not be among `fields` (RFC 9113 §8.2.2); they are dropped here.
    pub fn send_headers(&mut self, stream: u32, status: u16, fields: &[(&[u8], &[u8])], end_stream: bool) -> Result<(), SendError> {
        let s = self.streams.get_mut(&stream).ok_or(SendError::StreamGone)?;
        if s.headers_sent || !s.send_open {
            return Err(SendError::BadOrder);
        }
        s.headers_sent = true;
        let status = status.to_string();
        let mut block = Vec::new();
        let all = std::iter::once((&b":status"[..], status.as_bytes()))
            .chain(fields.iter().copied().filter(|(name, _)| !CONNECTION_SPECIFIC.contains(name)));
        self.encoder.encode(all, &mut block);
        frame::write_headers(&mut self.output, stream, &block, end_stream, self.peer_max_frame as usize);
        if end_stream {
            self.close_send(stream);
        }
        Ok(())
    }

    /// Queue body bytes on `stream`. They leave through
    /// [`take_output`](Self::take_output) as the windows allow; watch
    /// [`queued`](Self::queued) to keep from buffering a whole body here.
    pub fn send_data(&mut self, stream: u32, data: Vec<u8>, end_stream: bool) -> Result<(), SendError> {
        let s = self.streams.get_mut(&stream).ok_or(SendError::StreamGone)?;
        if !s.headers_sent || s.end_queued || !s.send_open {
            return Err(SendError::BadOrder);
        }
        if !data.is_empty() {
            s.queued_len += data.len();
            s.queued.push_back(data);
        }
        s.end_queued = end_stream;
        if (s.queued_len > 0 || end_stream) && !self.ready.contains(&stream) {
            self.ready.push_back(stream);
        }
        Ok(())
    }

    /// End `stream` with trailers, after any data queued.
    pub fn send_trailers(&mut self, stream: u32, fields: &[(&[u8], &[u8])]) -> Result<(), SendError> {
        let s = self.streams.get_mut(&stream).ok_or(SendError::StreamGone)?;
        if !s.headers_sent || s.end_queued || !s.send_open {
            return Err(SendError::BadOrder);
        }
        let mut block = Vec::new();
        self.encoder.encode(fields.iter().copied(), &mut block);
        let s = self.streams.get_mut(&stream).expect("checked above");
        s.trailers = Some(block);
        s.end_queued = true;
        if !self.ready.contains(&stream) {
            self.ready.push_back(stream);
        }
        Ok(())
    }

    /// The server will not read the rest of `stream`'s body (it answered
    /// without it): what arrives from now on is dropped, and once the response
    /// is out the stream is reset with `NO_ERROR`, telling the client to stop
    /// sending (RFC 9113 §8.1).
    pub fn ignore_body(&mut self, stream: u32) {
        let Some(s) = self.streams.get_mut(&stream) else { return };
        if !s.recv_open {
            return;
        }
        s.ignore_body = true;
        let held = std::mem::take(&mut s.held);
        let done = !s.send_open;
        self.conn_unreleased += held;
        self.grant_connection();
        if done {
            self.reset(stream, Reason::NoError);
        }
    }

    /// Body bytes queued on `stream` and not yet sent.
    pub fn queued(&self, stream: u32) -> usize {
        self.streams.get(&stream).map_or(0, |s| s.queued_len)
    }

    /// Whether `stream` is still open for sending.
    pub fn is_open(&self, stream: u32) -> bool {
        self.streams.get(&stream).is_some_and(|s| s.send_open)
    }

    /// The handler took `n` body bytes of `stream`: let the client send as
    /// many more (on the stream, and on the connection).
    /// More than was handed out is ignored; a stream already gone gave its
    /// bytes back when it went.
    pub fn release(&mut self, stream: u32, n: usize) {
        if let Some(s) = self.streams.get_mut(&stream) {
            let n = (n.min(s.held as usize)) as u32;
            s.held -= n;
            self.conn_unreleased += n;
            s.unreleased += n;
            // Granted in batches of half a window, not frame by frame.
            if s.recv_open && s.unreleased >= self.config.stream_window / 2 {
                s.recv_window += i64::from(s.unreleased);
                frame::write_window_update(&mut self.output, stream, s.unreleased);
                s.unreleased = 0;
            }
        }
        self.grant_connection();
    }

    fn grant_connection(&mut self) {
        let window = self.config.connection_window.max(DEFAULT_WINDOW);
        if self.conn_unreleased >= window / 2 {
            self.recv_window += i64::from(self.conn_unreleased);
            frame::write_window_update(&mut self.output, 0, self.conn_unreleased);
            self.conn_unreleased = 0;
        }
    }

    /// End `stream` early: an error, or a body the server will not read.
    pub fn reset(&mut self, stream: u32, reason: Reason) {
        if self.streams.contains_key(&stream) {
            self.remove(stream);
            self.write_rst(stream, reason);
        }
    }

    /// Stop taking new streams, letting those already open finish: GOAWAY
    /// with the last stream accepted (graceful shutdown).
    pub fn go_away(&mut self) {
        if self.going_away.is_none() && self.phase != Phase::Failed {
            self.going_away = Some(self.last_stream);
            frame::write_goaway(&mut self.output, self.last_stream, Reason::NoError, b"");
        }
    }

    /// A header block has begun and not ended: the server should bound how
    /// long it may take, as it bounds an HTTP/1.1 head.
    pub fn is_receiving_headers(&self) -> bool {
        self.block.is_some()
    }

    /// Streams open, counting against the limit.
    pub fn open_streams(&self) -> usize {
        self.streams.len()
    }

    /// The connection can end: an error was sent, or GOAWAY was and every
    /// stream before it is done.
    pub fn is_done(&self) -> bool {
        self.phase == Phase::Failed || (self.going_away.is_some() && self.streams.is_empty())
    }

    /// Whether anything is waiting to be written, or could be.
    pub fn wants_write(&self) -> bool {
        !self.output.is_empty() || !self.ready.is_empty()
    }

    /// Take what to write to the client: control frames, response heads, and
    /// as much queued data as the windows allow, up to about `limit` bytes.
    pub fn take_output(&mut self, limit: usize) -> Vec<u8> {
        self.schedule(limit);
        std::mem::take(&mut self.output)
    }

    /// Move queued data into frames, a frame per stream in turn, while the
    /// windows and `limit` allow.
    fn schedule(&mut self, limit: usize) {
        let frame_max = (self.peer_max_frame as usize).min(MAX_DATA_FRAME);
        while self.output.len() < limit {
            let Some(id) = self.ready.pop_front() else { break };
            let Some(s) = self.streams.get_mut(&id) else { continue };
            if s.queued_len > 0 {
                let window = s.send_window.min(self.send_window);
                if window <= 0 {
                    // Waits for a WINDOW_UPDATE, which puts it back in turn.
                    continue;
                }
                let take = (window as usize).min(frame_max).min(s.queued_len);
                let mut payload = Vec::with_capacity(take);
                while payload.len() < take {
                    let front = s.queued.front_mut().expect("queued_len counts these");
                    let want = take - payload.len();
                    if front.len() <= want {
                        payload.extend_from_slice(front);
                        s.queued.pop_front();
                    } else {
                        payload.extend_from_slice(&front[..want]);
                        front.drain(..want);
                    }
                }
                s.queued_len -= take;
                s.send_window -= take as i64;
                self.send_window -= take as i64;
                let last = s.queued_len == 0 && s.end_queued && s.trailers.is_none();
                frame::write_data(&mut self.output, id, &payload, last);
                if last {
                    self.close_send(id);
                    continue;
                }
                if s.queued_len > 0 || s.trailers.is_some() {
                    self.ready.push_back(id);
                }
                continue;
            }
            if let Some(block) = s.trailers.take() {
                frame::write_headers(&mut self.output, id, &block, true, self.peer_max_frame as usize);
                self.close_send(id);
            } else if s.end_queued {
                frame::write_data(&mut self.output, id, &[], true);
                self.close_send(id);
            }
        }
    }

    // ---- stream bookkeeping --------------------------------------------

    fn close_recv(&mut self, id: u32) {
        if let Some(s) = self.streams.get_mut(&id) {
            s.recv_open = false;
            if !s.send_open {
                self.remove(id);
                self.completed += 1;
            }
        }
    }

    fn close_send(&mut self, id: u32) {
        if let Some(s) = self.streams.get_mut(&id) {
            s.send_open = false;
            s.queued.clear();
            s.queued_len = 0;
            if !s.recv_open {
                self.remove(id);
                self.completed += 1;
            } else if s.ignore_body {
                // Answered; the rest of the body is not wanted.
                self.remove(id);
                self.completed += 1;
                self.write_rst(id, Reason::NoError);
            }
        }
    }

    fn remove(&mut self, id: u32) {
        if let Some(s) = self.streams.remove(&id) {
            self.open -= 1;
            self.ready.retain(|&r| r != id);
            // What the client sent that nobody will release is granted back.
            self.conn_unreleased += s.held;
            self.grant_connection();
        }
    }

    /// A stream error: reset it, and tell the server to drop its work.
    fn reset_stream(&mut self, id: u32, reason: Reason) {
        if self.streams.contains_key(&id) {
            self.remove(id);
            self.events.push_back(Event::Reset { stream: id, reason });
        }
        self.write_rst(id, reason);
    }

    fn write_rst(&mut self, id: u32, reason: Reason) {
        frame::write_rst(&mut self.output, id, reason);
        if self.reset_by_us.len() == RECENT_RESETS {
            self.reset_by_us.pop_front();
        }
        self.reset_by_us.push_back(id);
    }

    fn fail(&mut self, reason: Reason) {
        if self.phase != Phase::Preface {
            frame::write_goaway(&mut self.output, self.last_stream, reason, b"");
        }
        self.phase = Phase::Failed;
        self.streams.clear();
        self.ready.clear();
        self.input.clear();
    }
}

fn conn_err(reason: Reason, detail: &'static str) -> ConnectionError {
    ConnectionError { reason, detail }
}

/// The payload without its padding (§6.1, §6.2).
fn unpad(head: Head, payload: &[u8]) -> Result<&[u8], ConnectionError> {
    if !head.has(flag::PADDED) {
        return Ok(payload);
    }
    let Some((&pad, rest)) = payload.split_first() else {
        return Err(conn_err(Reason::FrameSizeError, "padded frame with no pad length"));
    };
    let pad = usize::from(pad);
    if pad > rest.len() {
        return Err(conn_err(Reason::ProtocolError, "padding longer than the frame"));
    }
    Ok(&rest[..rest.len() - pad])
}

/// Check a request's fields (RFC 9113 §8.2, §8.3.1) and split out the
/// pseudo-headers. `None`: malformed.
fn request_head(fields: Vec<Field>) -> Option<RequestHead> {
    let (mut method, mut scheme, mut authority, mut path) = (None, None, None, None);
    let mut regular = Vec::with_capacity(fields.len());
    let mut content_length = None;
    let mut host = None;
    for field in fields {
        if !valid_value(&field.value) {
            return None;
        }
        if let Some(pseudo) = field.name.strip_prefix(b":") {
            if !regular.is_empty() {
                return None; // pseudo-headers come first
            }
            let slot = match pseudo {
                b"method" => &mut method,
                b"scheme" => &mut scheme,
                b"authority" => &mut authority,
                b"path" => &mut path,
                _ => return None, // :status, or one we do not know
            };
            if slot.is_some() {
                return None;
            }
            *slot = Some(String::from_utf8(field.value).ok()?);
            continue;
        }
        if !valid_name(&field.name) || CONNECTION_SPECIFIC.contains(&field.name.as_slice()) {
            return None;
        }
        if field.name == b"te" && field.value != b"trailers" {
            return None;
        }
        if field.name == b"content-length" {
            let n: u64 = std::str::from_utf8(&field.value).ok()?.parse().ok()?;
            if content_length.is_some_and(|m| m != n) {
                return None;
            }
            content_length = Some(n);
        }
        if field.name == b"host" {
            host = Some(String::from_utf8(field.value.clone()).ok()?);
        }
        regular.push(field);
    }
    let method = method?;
    if method.is_empty() || !method.bytes().all(|c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c)) {
        return None;
    }
    // The target as a request line would carry it: no spaces, no controls.
    if path.as_ref().is_some_and(|p| p.bytes().any(|c| c < 0x21 || c == 0x7f)) {
        return None;
    }
    let path = if method == "CONNECT" {
        if scheme.is_some() || path.is_some() || authority.is_none() {
            return None;
        }
        String::new()
    } else {
        let path = path?;
        if path.is_empty() || scheme.is_none() {
            return None;
        }
        path
    };
    Some(RequestHead { method, scheme, authority: authority.or(host), path, fields: regular, content_length })
}

/// A field name: lowercase token characters (RFC 9110 §5.6.2).
fn valid_name(name: &[u8]) -> bool {
    !name.is_empty()
        && name.iter().all(|&c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || b"!#$%&'*+-.^_`|~".contains(&c)
        })
}

/// A field value: no control characters but tab (stricter than §8.2.1's NUL,
/// CR and LF, and what HTTP/1.1 here accepts), and no surrounding whitespace.
fn valid_value(value: &[u8]) -> bool {
    !value.iter().any(|&c| (c < 0x20 && c != b'\t') || c == 0x7f)
        && !value.first().is_some_and(|&c| c == b' ' || c == b'\t')
        && !value.last().is_some_and(|&c| c == b' ' || c == b'\t')
}

#[cfg(test)]
mod tests;
