//! Serving an HTTP/2 connection (KEP-0019): the `kernway-h2` state machine
//! driven over a transport, each stream's request handled by the same
//! dispatch as HTTP/1.1.
//!
//! ```text
//!  reader ──bytes──► h2::Connection ──events──► stream tasks (one per request)
//!                         ▲   │                     │ send_headers / send_data
//!                         │   └──output──► writer ◄─┘ (wakes it)
//! ```
//!
//! One connection is three futures polled together on the shard: the reader
//! feeds what the client sends into the state machine and hands events to the
//! streams; the writer takes what the state machine has to send and writes it;
//! a watcher turns shutdown into GOAWAY. Every stream's request runs in a task
//! of its own on the same shard, so a slow handler holds up nobody else.
//! Nothing here is `Send`: it all lives on one shard.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::Instant;

use di_core::AppContext;
use kernway_core::error::StatusCode;
use kernway_core::request::{HttpVersion, Request};
use kernway_core::response::{Body, Response};
use kernway_h2::{Event, Reason, RequestHead};
use kernway_static::StaticFiles;
use rt_core::Shutdown;

use super::h1::{log_answer, AccessFields};
use super::{ConnConfig, Transport};
use crate::dispatch::{dispatch, Dispatched};
use crate::middleware::Middleware;
use crate::router::Router;

/// Body bytes queued on a stream before its task waits for them to go out.
const HIGH_WATER: usize = 256 * 1024;
/// The most the writer takes from the state machine for one write.
const WRITE_BATCH: usize = 256 * 1024;
/// A spooled body is written to its file in batches of this much.
const SPOOL_BATCH: usize = 256 * 1024;
/// Read buffer: a few frames at a time.
const READ_CHUNK: usize = 32 * 1024;

/// What every stream of the connection needs to answer a request.
struct App {
    router: Arc<Router>,
    context: Arc<AppContext>,
    middlewares: Arc<Vec<Arc<dyn Middleware>>>,
    static_files: Option<Arc<StaticFiles>>,
    conn: Arc<ConnConfig>,
    shutdown: Shutdown,
    peer: Option<std::net::SocketAddr>,
}

/// The connection's state, shared by its reader, writer and stream tasks.
struct Shared {
    h2: kernway_h2::Connection,
    slots: HashMap<u32, Slot>,
    /// The writer, waiting for something to send.
    writer: Option<Waker>,
    /// The transport is gone (EOF, error, or the connection is over).
    closed: bool,
}

/// A stream's mailbox: body bytes not yet taken, and how it ends.
#[derive(Default)]
struct Slot {
    inbox: VecDeque<Vec<u8>>,
    /// The body is complete.
    ended: bool,
    /// The client reset the stream: its task stops.
    reset: bool,
    /// The stream's task, waiting for data, room or a reset.
    waker: Option<Waker>,
}

type Conn = Rc<RefCell<Shared>>;

impl Shared {
    fn wake_writer(&mut self) {
        if let Some(w) = self.writer.take() {
            w.wake();
        }
    }

    fn wake_streams(&mut self) {
        for slot in self.slots.values_mut() {
            if let Some(w) = slot.waker.take() {
                w.wake();
            }
        }
    }
}

/// Serve `stream` as HTTP/2, `buffered` being what was already read from it
/// (the preface, when HTTP/1.1 detection read it). Returns when the
/// connection is over.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn serve_h2<T: Transport>(
    stream: T,
    buffered: Vec<u8>,
    router: Arc<Router>,
    context: Arc<AppContext>,
    middlewares: Arc<Vec<Arc<dyn Middleware>>>,
    static_files: Option<Arc<StaticFiles>>,
    conn: Arc<ConnConfig>,
    shutdown: Shutdown,
) {
    let Some(settings) = conn.http2.clone() else { return };
    let peer = stream.peer_addr();
    // Reading and writing go on at once: the transport is split in two.
    let Some((mut reader, mut writer)) = stream.upgrade() else { return };
    let limits = conn.limits.clone();
    let idle = conn.keep_alive.idle_timeout;
    let head_timeout = conn.limits.head_timeout;
    let app = Rc::new(App { router, context, middlewares, static_files, conn, shutdown: shutdown.clone(), peer });
    let shared: Conn = Rc::new(RefCell::new(Shared {
        h2: kernway_h2::Connection::new(settings),
        slots: HashMap::new(),
        writer: None,
        closed: false,
    }));

    let read_side = {
        let shared = Rc::clone(&shared);
        let app = Rc::clone(&app);
        async move {
            if !buffered.is_empty() && !receive(&shared, &app, &buffered) {
                return;
            }
            let mut buf = vec![0u8; READ_CHUNK];
            // When the header block in progress began.
            let mut block_started: Option<Instant> = None;
            loop {
                // A header block sent a byte at a time is bounded like an
                // HTTP/1.1 head: `head_timeout` from its start, then the
                // connection is dropped.
                let receiving = shared.borrow().h2.is_receiving_headers();
                if !receiving {
                    block_started = None;
                } else {
                    let since = *block_started.get_or_insert_with(Instant::now);
                    let Some(left) = head_timeout.checked_sub(since.elapsed()).filter(|l| !l.is_zero()) else {
                        let mut s = shared.borrow_mut();
                        s.closed = true;
                        s.wake_writer();
                        s.wake_streams();
                        return;
                    };
                    match rt_core::timeout(left, reader.read(&mut buf)).await {
                        Ok(Ok(n)) if n > 0 => {
                            if !receive(&shared, &app, &buf[..n]) {
                                return;
                            }
                            continue;
                        }
                        Ok(_) => {}
                        Err(_) => continue, // the deadline check above ends it
                    }
                    let mut s = shared.borrow_mut();
                    s.closed = true;
                    s.wake_writer();
                    s.wake_streams();
                    return;
                }
                // A connection with no stream open is idle: it gets the idle
                // timeout, then is told to go away.
                let quiet = shared.borrow().h2.open_streams() == 0;
                let read = reader.read(&mut buf);
                let n = if quiet {
                    match rt_core::timeout(idle, read).await {
                        Ok(r) => r,
                        Err(_) => {
                            let mut s = shared.borrow_mut();
                            s.h2.go_away();
                            s.wake_writer();
                            // Still read: a request already on its way is answered.
                            drop(s);
                            continue;
                        }
                    }
                } else {
                    read.await
                };
                match n {
                    Ok(n) if n > 0 => {
                        if !receive(&shared, &app, &buf[..n]) {
                            return;
                        }
                    }
                    _ => {
                        let mut s = shared.borrow_mut();
                        s.closed = true;
                        s.wake_writer();
                        s.wake_streams();
                        return;
                    }
                }
            }
        }
    };

    let write_side = {
        let shared = Rc::clone(&shared);
        let write_timeout = limits.write_timeout;
        async move {
            loop {
                let out = poll_fn(|cx| {
                    let mut s = shared.borrow_mut();
                    if s.h2.wants_write() {
                        let out = s.h2.take_output(WRITE_BATCH);
                        // Room may have opened on the streams' queues.
                        s.wake_streams();
                        return Poll::Ready(Some(out));
                    }
                    if s.closed || s.h2.is_done() {
                        return Poll::Ready(None);
                    }
                    s.writer = Some(cx.waker().clone());
                    Poll::Pending
                })
                .await;
                let Some(out) = out else { break };
                if out.is_empty() {
                    continue;
                }
                let sent = rt_core::timeout(write_timeout, writer.write_all(&out)).await;
                if !matches!(sent, Ok(Ok(()))) {
                    break;
                }
            }
            let mut s = shared.borrow_mut();
            s.closed = true;
            s.wake_streams();
            drop(s);
            writer.shutdown();
        }
    };

    let on_shutdown = {
        let shared = Rc::clone(&shared);
        async move {
            shutdown.wait().await;
            let mut s = shared.borrow_mut();
            s.h2.go_away();
            s.wake_writer();
        }
    };

    // The connection is over when the writer is: everything owed has gone
    // out (or cannot). The reader and the watcher are dropped with it.
    let mut read_side = pin!(read_side);
    let mut write_side = pin!(write_side);
    let mut on_shutdown = pin!(on_shutdown);
    let (mut reading, mut watching) = (true, true);
    poll_fn(|cx| {
        if reading && read_side.as_mut().poll(cx).is_ready() {
            reading = false;
        }
        if watching && on_shutdown.as_mut().poll(cx).is_ready() {
            watching = false;
        }
        write_side.as_mut().poll(cx)
    })
    .await;
}

/// Feed bytes to the state machine and act on what they caused. `false`: the
/// connection is over (its GOAWAY is queued for the writer).
fn receive(shared: &Conn, app: &Rc<App>, bytes: &[u8]) -> bool {
    let mut s = shared.borrow_mut();
    let result = s.h2.receive(bytes);
    let mut started = Vec::new();
    while let Some(event) = s.h2.poll_event() {
        match event {
            Event::Request { stream, head, end_stream } => {
                s.slots.insert(stream, Slot { ended: end_stream, ..Slot::default() });
                started.push((stream, head, end_stream));
            }
            Event::Data { stream, data, end_stream } => match s.slots.get_mut(&stream) {
                Some(slot) => {
                    if !data.is_empty() {
                        slot.inbox.push_back(data);
                    }
                    slot.ended |= end_stream;
                    if let Some(w) = slot.waker.take() {
                        w.wake();
                    }
                }
                // Its task has finished: nobody will read these.
                None => s.h2.release(stream, data.len()),
            },
            Event::Trailers { stream, .. } => {
                if let Some(slot) = s.slots.get_mut(&stream) {
                    slot.ended = true;
                    if let Some(w) = slot.waker.take() {
                        w.wake();
                    }
                }
            }
            Event::Reset { stream, .. } => {
                if let Some(slot) = s.slots.get_mut(&stream) {
                    slot.reset = true;
                    if let Some(w) = slot.waker.take() {
                        w.wake();
                    }
                }
            }
            Event::GoAway { .. } => {}
        }
    }
    s.wake_writer();
    let ok = result.is_ok();
    if let Err(e) = result {
        kernway_log::debug!(target: "kernway_server", "{e}");
        s.closed = true;
        s.wake_streams();
    }
    drop(s);
    for (stream, head, end_stream) in started {
        rt_core::spawn(serve_stream(Rc::clone(shared), Rc::clone(app), stream, head, end_stream));
    }
    ok
}

/// Answer one stream. Stops at once if the client resets it.
async fn serve_stream(shared: Conn, app: Rc<App>, id: u32, head: RequestHead, end_stream: bool) {
    let started = Instant::now();
    let work = answer(&shared, &app, id, head, end_stream, started);
    let finished = UntilReset { shared: &shared, id, inner: pin!(work) }.await;
    let mut s = shared.borrow_mut();
    s.slots.remove(&id);
    if finished.is_some() {
        // Answered: whatever of the body is still coming is not wanted.
        s.h2.ignore_body(id);
    }
    s.wake_writer();
}

/// Runs `inner` until the client resets the stream (then `None`): the work
/// for a cancelled request is dropped, not finished for nobody.
struct UntilReset<'a, F> {
    shared: &'a Conn,
    id: u32,
    inner: std::pin::Pin<&'a mut F>,
}

impl<F: Future> Future for UntilReset<'_, F> {
    type Output = Option<F::Output>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        if self.shared.borrow().slots.get(&self.id).is_none_or(|s| s.reset) {
            return Poll::Ready(None);
        }
        if let Poll::Ready(out) = self.inner.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
        }
        // Wake on a reset too: the inner future may be waiting on something
        // else (a handler's own I/O) and never look at the slot.
        let mut s = self.shared.borrow_mut();
        if let Some(slot) = s.slots.get_mut(&self.id) {
            if slot.reset {
                return Poll::Ready(None);
            }
            match &slot.waker {
                Some(w) if w.will_wake(cx.waker()) => {}
                _ => slot.waker = Some(cx.waker().clone()),
            }
        }
        Poll::Pending
    }
}

/// Read the request's body, run it through the app, send the response.
async fn answer(shared: &Conn, app: &App, id: u32, head: RequestHead, end_stream: bool, started: Instant) {
    let conn = &app.conn;
    let Some(mut request) = build_request(head, app.peer) else {
        respond_plain(shared, id, StatusCode::BAD_REQUEST, "malformed request");
        return;
    };
    if !end_stream {
        match read_body(shared, id, &request, conn).await {
            Ok(Body2::Memory(bytes)) => request.body = bytes,
            Ok(Body2::Spooled(spool)) => request.body_spool = Some(spool),
            Err(Some((status, why))) => {
                log_answer(conn, app.peer, None, Some(started), status, Some(0));
                respond_plain(shared, id, status, &why);
                return;
            }
            Err(None) => return, // reset, or the connection went
        }
    }
    let access = conn.access_log.as_ref().map(|_| {
        let mut fields = AccessFields::default();
        fields.capture(&request);
        fields
    });
    let Dispatched { mut response, is_head, .. } =
        dispatch(request, &app.router, &app.context, &app.middlewares, app.static_files.as_deref(), &conn.limits).await;
    if let Some(release) = &conn.release {
        if !response.headers.contains_key(crate::release::HEADER) {
            response.headers.insert(crate::release::HEADER, release);
        }
    }
    if conn.dev {
        crate::dev::inject(&mut response);
    }
    let sent = send_response(shared, app, id, &mut response, is_head).await;
    log_answer(conn, app.peer, access.as_ref(), Some(started), response.status, sent);
}

/// The request the app sees, from the stream's head. `None`: a field is not
/// UTF-8 (the app's headers are strings).
fn build_request(head: RequestHead, peer: Option<std::net::SocketAddr>) -> Option<Request> {
    let (path, query) = match head.path.split_once('?') {
        Some((p, q)) => (p.to_string(), q),
        None => (head.path.clone(), ""),
    };
    let mut request = Request::new(head.method, path);
    request.version = HttpVersion::Http2;
    request.query = kernway_http::parser::parse_query_string(query);
    request.remote_addr = peer;
    // A cookie may arrive split across fields (RFC 9113 §8.2.3): one again.
    let mut cookies: Vec<&str> = Vec::new();
    let mut has_host = false;
    for field in &head.fields {
        let name = std::str::from_utf8(&field.name).ok()?;
        let value = std::str::from_utf8(&field.value).ok()?;
        match name {
            "cookie" => cookies.push(value),
            "host" => {
                has_host = true;
                request.headers.append(name, value);
            }
            _ => request.headers.append(name, value),
        }
    }
    if !cookies.is_empty() {
        request.headers.append("cookie", &cookies.join("; "));
    }
    // `:authority` is what HTTP/1.1 calls Host.
    if !has_host {
        if let Some(authority) = &head.authority {
            request.headers.append("host", authority);
        }
    }
    Some(request)
}

enum Body2 {
    Memory(Vec<u8>),
    Spooled(kernway_core::request::SpooledBody),
}

/// Why a body was not read: a status to answer with, or `None` when there is
/// nobody to answer.
type BodyError = Option<(StatusCode, String)>;

/// Collect the body: in memory up to `max_inmemory_body`, spooled to a temp
/// file beyond, refused past `max_upload_size` — the HTTP/1.1 rules. Each
/// chunk is released as it is stored, so the client may send the next.
async fn read_body(shared: &Conn, id: u32, request: &Request, conn: &ConnConfig) -> Result<Body2, BodyError> {
    let limits = &conn.upload;
    let declared = request.header("content-length").and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|n| n > limits.max_upload_size) {
        return Err(Some((StatusCode::PAYLOAD_TOO_LARGE, "upload exceeds the configured maximum".into())));
    }
    let idle = conn.keep_alive.idle_timeout;
    // The same floor as HTTP/1.1: a body trickled slower than
    // `body_min_rate` holds a stream (and its share of the window) for
    // nothing.
    let mut clock = crate::limits::BodyClock::start(&conn.limits);
    let mut memory: Vec<u8> = Vec::new();
    let mut spool: Option<(kernway_core::request::SpooledBody, std::fs::File)> = None;
    let mut total: u64 = 0;
    let failed = || Some((StatusCode(500), "could not store the upload".to_string()));
    loop {
        let chunk = match rt_core::timeout(idle, next_chunk(shared, id)).await {
            Ok(Ok(Some(chunk))) => chunk,
            Ok(Ok(None)) => {
                // What is still buffered goes to the file.
                if let Some((body, file)) = spool.take() {
                    let file = super::h1::write_all_blocking(file, std::mem::take(&mut memory)).await.map_err(|_| failed())?;
                    spool = Some((body, file));
                }
                break;
            }
            Ok(Err(())) => return Err(None),
            Err(_) => return Err(Some((StatusCode(408), "the request body stopped arriving".into()))),
        };
        let n = chunk.len();
        total += n as u64;
        if !clock.record(n) {
            return Err(Some((StatusCode(408), "the request body arrived too slowly".into())));
        }
        if total > limits.max_upload_size {
            return Err(Some((StatusCode::PAYLOAD_TOO_LARGE, "upload exceeds the configured maximum".into())));
        }
        if spool.is_none() && total > limits.max_inmemory_body as u64 {
            // Past what may sit in memory: to a temp file, the memory first.
            let mut body = super::h1::new_spool(conn);
            if !super::h1::grow_spool(&mut body, (memory.len() + n) as u64) {
                return Err(Some((StatusCode(507), "no room for the upload".into())));
            }
            let file = super::h1::create_spool_file(&body).await.map_err(|_| failed())?;
            spool = Some((body, file));
        } else if let Some((body, _)) = spool.as_mut() {
            if !super::h1::grow_spool(body, n as u64) {
                return Err(Some((StatusCode(507), "no room for the upload".into())));
            }
        }
        memory.extend_from_slice(&chunk);
        // Spooled: written a batch at a time, not frame by frame.
        if memory.len() >= SPOOL_BATCH {
            if let Some((body, file)) = spool.take() {
                let file = super::h1::write_all_blocking(file, std::mem::take(&mut memory)).await.map_err(|_| failed())?;
                spool = Some((body, file));
            }
        }
        let mut s = shared.borrow_mut();
        s.h2.release(id, n);
        s.wake_writer();
    }
    if declared.is_some_and(|n| n != total) {
        return Err(Some((StatusCode::BAD_REQUEST, "the body does not match its Content-Length".into())));
    }
    Ok(match spool {
        Some((mut body, file)) => {
            drop(file);
            body.len = total;
            Body2::Spooled(super::h1::arrived(body))
        }
        None => Body2::Memory(memory),
    })
}

/// The next body chunk; `None` at the end; `Err` if the stream or the
/// connection went.
async fn next_chunk(shared: &Conn, id: u32) -> Result<Option<Vec<u8>>, ()> {
    poll_fn(|cx| {
        let mut s = shared.borrow_mut();
        let closed = s.closed;
        let Some(slot) = s.slots.get_mut(&id) else { return Poll::Ready(Err(())) };
        if slot.reset {
            return Poll::Ready(Err(()));
        }
        if let Some(chunk) = slot.inbox.pop_front() {
            return Poll::Ready(Ok(Some(chunk)));
        }
        if slot.ended {
            return Poll::Ready(Ok(None));
        }
        if closed {
            return Poll::Ready(Err(()));
        }
        slot.waker = Some(cx.waker().clone());
        Poll::Pending
    })
    .await
}

/// Wait until the stream's queue has room. `false`: the stream is gone.
async fn room(shared: &Conn, id: u32) -> bool {
    poll_fn(|cx| {
        let mut s = shared.borrow_mut();
        if s.closed || !s.h2.is_open(id) {
            return Poll::Ready(false);
        }
        if s.h2.queued(id) < HIGH_WATER {
            return Poll::Ready(true);
        }
        if let Some(slot) = s.slots.get_mut(&id) {
            slot.waker = Some(cx.waker().clone());
        }
        Poll::Pending
    })
    .await
}

fn send_head(shared: &Conn, id: u32, response: &Response, content_length: Option<u64>, end_stream: bool) -> bool {
    let length = content_length.map(|n| n.to_string());
    let mut fields: Vec<(&[u8], &[u8])> = Vec::with_capacity(response.headers.len() + 1);
    for (name, value) in response.headers.iter() {
        // The transport's own (HTTP/1) fields mean nothing here; the length
        // is set below from the body.
        if name.eq_ignore_ascii_case("content-length") {
            continue;
        }
        fields.push((name.as_bytes(), value.as_bytes()));
    }
    if let Some(length) = &length {
        fields.push((b"content-length", length.as_bytes()));
    }
    let mut s = shared.borrow_mut();
    let ok = s.h2.send_headers(id, response.status.0, &fields, end_stream).is_ok();
    s.wake_writer();
    ok
}

fn send_data(shared: &Conn, id: u32, data: Vec<u8>, end_stream: bool) -> bool {
    let mut s = shared.borrow_mut();
    let ok = s.h2.send_data(id, data, end_stream).is_ok();
    s.wake_writer();
    ok
}

/// A short plain-text answer, for a request refused before the app saw it.
fn respond_plain(shared: &Conn, id: u32, status: StatusCode, why: &str) {
    let response = Response::new(status).content_type("text/plain; charset=utf-8");
    let body = why.as_bytes().to_vec();
    if send_head(shared, id, &response, Some(body.len() as u64), false) {
        send_data(shared, id, body, true);
    }
}

/// Send `response` on stream `id`. The body bytes sent, if it all went.
async fn send_response(shared: &Conn, app: &App, id: u32, response: &mut Response, is_head: bool) -> Option<u64> {
    // Some statuses carry no body, and no length (RFC 9110 §8.6).
    let bodiless_status = response.status.0 < 200 || response.status.0 == 204 || response.status.0 == 304;
    if matches!(response.body, Body::Upgrade { .. }) {
        // A WebSocket over HTTP/2 needs extended CONNECT (RFC 8441): not offered.
        let refused = Response::new(StatusCode(501)).content_type("text/plain; charset=utf-8");
        let why = b"protocol upgrades are not available over HTTP/2".to_vec();
        if send_head(shared, id, &refused, Some(why.len() as u64), false) {
            send_data(shared, id, why, true);
        }
        response.status = StatusCode(501);
        return Some(0);
    }
    let length = match &response.body {
        Body::Chunked { .. } => None,
        _ if bodiless_status => None,
        body => Some(body.len()),
    };
    let empty = matches!(response.body, Body::Empty) || length == Some(0) || bodiless_status;
    if is_head || empty {
        return send_head(shared, id, response, length, true).then_some(0);
    }
    if !send_head(shared, id, response, length, false) {
        return None;
    }
    match &mut response.body {
        Body::Bytes(bytes) => {
            let n = bytes.len() as u64;
            send_data(shared, id, std::mem::take(bytes), true).then_some(n)
        }
        Body::File { path, len, range } => send_file(shared, app, id, path.clone(), *range, *len).await,
        Body::Stream { source, .. } => {
            let mut sent = 0u64;
            loop {
                if !room(shared, id).await {
                    return None;
                }
                match source.next().await {
                    Ok(Some(chunk)) => {
                        sent += chunk.len() as u64;
                        if !send_data(shared, id, chunk, false) {
                            return None;
                        }
                    }
                    Ok(None) => return send_data(shared, id, Vec::new(), true).then_some(sent),
                    Err(_) => {
                        shared.borrow_mut().h2.reset(id, Reason::InternalError);
                        return None;
                    }
                }
            }
        }
        Body::Chunked { source } => {
            // A live feed: on shutdown it may end itself so its client
            // reconnects to the next build at once (as over HTTP/1.1).
            let mut stop = app.shutdown.wait();
            let mut watching = true;
            let mut sent = 0u64;
            loop {
                if !room(shared, id).await {
                    return None;
                }
                let next = if !watching {
                    source.next().await
                } else if let Some(next) = stop.until(source.next()).await {
                    next
                } else {
                    watching = false;
                    match source.on_shutdown() {
                        Some(tail) => {
                            sent += tail.len() as u64;
                            return send_data(shared, id, tail, true).then_some(sent);
                        }
                        None => continue,
                    }
                };
                match next {
                    Ok(Some(chunk)) if chunk.is_empty() => {}
                    Ok(Some(chunk)) => {
                        sent += chunk.len() as u64;
                        if !send_data(shared, id, chunk, false) {
                            return None;
                        }
                    }
                    Ok(None) => return send_data(shared, id, Vec::new(), true).then_some(sent),
                    Err(_) => {
                        shared.borrow_mut().h2.reset(id, Reason::InternalError);
                        return None;
                    }
                }
            }
        }
        Body::Empty | Body::Upgrade { .. } => send_data(shared, id, Vec::new(), true).then_some(0),
    }
}

/// Send a file (or a range of it) as DATA frames, read on the blocking pool a
/// chunk at a time while the queue has room. No `sendfile` here: each frame
/// needs its header, and the windows decide how much may go.
async fn send_file(shared: &Conn, app: &App, id: u32, path: std::path::PathBuf, range: Option<(u64, u64)>, len: u64) -> Option<u64> {
    let mut offset = range.map_or(0, |(s, _)| s);
    let total = range.map_or(len, |(s, e)| e - s);
    let file = match rt_core::spawn_blocking(move || std::fs::File::open(&path)).await {
        Some(Ok(f)) => Arc::new(f),
        _ => {
            shared.borrow_mut().h2.reset(id, Reason::InternalError);
            return None;
        }
    };
    let chunk = app.conn.file_chunk.clamp(16 * 1024, HIGH_WATER);
    let mut remaining = total;
    while remaining > 0 {
        if !room(shared, id).await {
            return None;
        }
        let want = usize::try_from(remaining).unwrap_or(usize::MAX).min(chunk);
        let got = match super::h1::read_on_pool(&file, vec![0u8; want], want, offset).await {
            Some((mut buf, Ok(n))) if n > 0 => {
                buf.truncate(n);
                buf
            }
            _ => {
                // The file shrank or failed after the head went out.
                shared.borrow_mut().h2.reset(id, Reason::InternalError);
                return None;
            }
        };
        let n = got.len() as u64;
        remaining -= n;
        offset += n;
        if !send_data(shared, id, got, remaining == 0) {
            return None;
        }
    }
    Some(total)
}
