---
kep: 0014
title: I/O backends per platform — io_uring and native IOCP behind the same stream API, epoll/kqueue always there
status: Accepted
created: 2026-12-04
decided: 2026-12-04
---

# KEP-0014: I/O backends per platform

## Summary

Each shard's reactor gets a **driver** that is picked at startup, per
platform, by probing what the kernel actually allows:

| Platform | Preferred driver | Always-available fallback |
|---|---|---|
| Linux ≥ 6.1, io_uring permitted | **io_uring, completion-based** | epoll (mio) |
| Windows | **native IOCP, overlapped** (`WSARecv`/`WSASend`/`AcceptEx`/`TransmitFile`) | AFD poll (mio) |
| macOS, BSD | kqueue (mio) | — |

The public API of `rt-net` does not change: `read(&mut [u8])`,
`write(&[u8])`, `read_with`, `write_with`, `send_file` and `splice_into` keep
their signatures and meaning. What changes underneath is one rule: **a
completion driver never hands the kernel memory the caller owns.** Reads land
in buffers the shard owns (an io_uring provided-buffer ring, a per-connection
IOCP buffer) and are copied out when `read` is called; writes are copied into
a shard-owned send buffer before they are submitted. Cancelling a future —
dropping it on a timeout, which Kernway does routinely ([KEP-0011]) — can
therefore never leave the kernel writing into freed memory.

`server.io_backend = auto | epoll | uring | iocp` chooses; `auto` takes the
preferred driver only where it is measured to win (see *Gate*), and logs which
driver each shard runs and, on a fallback, why.

## Motivation

Kernway's small-request numbers are inside the noise of actix's
([BENCHMARKS], "All five workloads": plaintext 548k vs 630k, json 583k vs
532k, rounds overlapping). The file workloads are 2–6× ahead because they
stopped doing what the incumbents do and used what the OS offers (`sendfile`
from the page cache, `splice` to disk). The request path has not had that
step yet: it is the same readiness loop every tokio-based server runs —
`epoll_wait`, then one `recv` and one `send` per request, each a syscall.

On a keep-alive connection that is three kernel crossings per request at
best. io_uring can take a batch of connections' receives and sends in **one**
`io_uring_enter` per loop turn, and multishot receive keeps a socket armed
without re-submitting. Windows is worse off today than Linux: mio does not
use IOCP the way Windows servers do (Kestrel, IIS) — it posts an AFD poll per
socket to learn *readiness*, then calls the non-blocking `recv` anyway (the
same technique as wepoll). [PLATFORM]'s "mio uses native IOCP, no emulation"
is half right: the completion port is real, the readiness it reports is
emulated through AFD. And `TransmitFile` (production plan item 7) only exists
as an overlapped operation, so it needs a completion driver to live in.

**Expected outcome**, stated so that it can be wrong:

- Linux: fewer syscalls per request (target ≤ 0.3 `io_uring_enter` per
  request at 64 connections, from ≈ 2–3 today) and a plaintext/json gain that
  survives interleaved rounds on a quiet machine. If it does not survive,
  io_uring stays opt-in and this KEP records why.
- Windows: request-path parity with the Linux epoll path, and `TransmitFile`
  for downloads.
- Everywhere: no behaviour difference an application can observe, proved by
  running the `rt-net`, `kernway-server`, `kernway-tls` and `kernway-ws`
  suites once per driver in CI.

## Guide-level explanation

Nothing to do. A shard logs its driver once at startup:

```text
INFO rt: shard 0 io driver: io_uring (multishot recv, buffer ring 512×16 KiB)
INFO rt: shard 0 io driver: epoll — io_uring refused: EPERM (seccomp; Docker's default profile blocks it)
```

To choose explicitly:

```toml
[server]
io_backend = "epoll"   # auto (default) | epoll | uring | iocp
```

or `KW_SERVER_IO_BACKEND=uring`. Asking for a driver the platform cannot run
is a startup error, not a silent fallback — `auto` is the only mode that
falls back.

What an application can rely on, whichever driver runs:

- `read` returns the bytes the peer sent, in order; `Ok(0)` is end of stream.
- `write`/`write_all` return once the bytes are **Kernway's** responsibility
  — in the kernel's socket buffer (readiness drivers) or in the shard's send
  buffer with the send submitted (completion drivers). Neither means the peer
  has them. A send that fails later is reported by the next operation on the
  stream, or by `flush`, which on a completion driver waits for every send in
  flight. (Readiness drivers behave the same way already: an RST after a
  successful `send` surfaces on the next call.)
- Dropping any I/O future is always safe and loses no received data: bytes
  the kernel delivered while nobody was reading wait for the next `read`.
- The raw socket stays reachable (`AsRawFd`/`AsRawSocket`): a convenience never
  walls the user in. The completion driver uses regular file descriptors, not
  io_uring *direct* descriptors, unless the user opts into those (below).

## Reference-level explanation

### The driver boundary

`rt-core`'s `Reactor` keeps its role — one per shard, owning registration and
waking — and gains a private enum (static dispatch; no `dyn` on the hot path):

```rust
enum Driver {
    Readiness(MioDriver),            // epoll / kqueue / AFD — today's code, unchanged
    #[cfg(target_os = "linux")]
    Uring(UringDriver),
    #[cfg(windows)]
    Iocp(IocpDriver),
}
```

The `#[cfg]`s live in `rt-core/src/sys/` and `rt-net/src/sys/` as today
([PLATFORM] rule). `AsyncTcpStream` keeps one shape; its per-operation code
matches on whether the driver is readiness- or completion-based. Two paths
inside one type, not two stream types: every crate that takes an
`AsyncTcpStream` (TLS, WebSocket, the HTTP client, Redis, MySQL, SSH, DNS…)
works on every driver without knowing which runs.

### Choosing a driver (probe, never assume)

`auto` on Linux:

1. `io_uring_setup` with `IORING_SETUP_SINGLE_ISSUER | DEFER_TASKRUN |
   COOP_TASKRUN` (one ring per shard, used only by that shard's thread).
   `EPERM` (seccomp — Docker's default profile, Kubernetes' `RuntimeDefault`),
   `EPERM`/`EACCES` from `kernel.io_uring_disabled` (6.6+), `ENOSYS` (gVisor,
   old kernels), `EINVAL` (flags unknown, so < 6.1): fall back, log the errno
   and its likely cause.
2. `IORING_REGISTER_PROBE` for every opcode the driver uses (`RECV` with
   buffer select, `SEND`, `ACCEPT`, `ASYNC_CANCEL`, `POLL_ADD`, `SPLICE`) and
   the multishot/buffer-ring support (`IORING_REGISTER_PBUF_RING`). Missing
   any: fall back, naming the missing one.
3. Register the shard's provided-buffer ring. Failure (`ENOMEM` from
   `RLIMIT_MEMLOCK` on older kernels): fall back.

The probe runs per shard (shards may start in different cgroups in theory;
in practice the answer is the same, and it costs one syscall per shard).

### Linux: the io_uring driver

**One ring per shard**, submission batched: SQEs queue up while tasks run and
go to the kernel in the single `io_uring_enter` that also waits — which is
where the executor parks today ([`Reactor::poll_then`]). The wait timeout is
the executor's next timer deadline, as now (`IORING_ENTER_EXT_ARG`). A shard
that never parks (a busy run queue) still submits at least once per
`IO_POLL_INTERVAL`, the same bound the readiness path keeps for polling.

**Cross-thread wake-ups** (the blocking pool, another shard's mailbox) keep
the eventfd the executor uses today; the ring watches it with a multishot
`POLL_ADD`. Shard-to-shard wakes may later use `IORING_OP_MSG_RING` (Future
possibilities).

**Accept**: multishot `ACCEPT` on the shard's listener. Placement
(least-loaded shard) is unchanged — it already moves accepted sockets between
shards before a task exists.

**Receive**: per shard, a provided-buffer ring (default 512 × 16 KiB = 8 MiB;
`server.uring.recv_buffers`, `recv_buffer_size`). A connection's receive is
armed when a `read` first has to wait and is then **multishot**: the kernel
keeps picking ring buffers as data arrives, posting one completion each.
Completions queue on the connection's slot; `read(buf)` copies from the head
buffer and returns the buffer to the ring once it is empty. This adds one
`memcpy` against today's `recv` straight into the caller's buffer — tens of
nanoseconds for a request-sized read, against the ≈ 1 µs syscall it replaces.
`read_with` (rustls's `read_tls`) is given an `io::Read` over the queued
buffers that returns `WouldBlock` when they are empty, so TLS keeps working
without a change.

*Back-pressure.* A connection whose task does not read would keep taking
ring buffers and starve the shard. Each connection may hold at most
`max_queued` (default 4) filled buffers; at the cap the driver cancels its
multishot (`ASYNC_CANCEL`) and re-arms when `read` drains the queue. If the
ring runs dry anyway, the kernel ends multishots with `ENOBUFS`; the driver
re-arms them as buffers return, oldest first. Neither case loses data: bytes
not yet received stay in the kernel's socket buffer, where TCP flow control
throttles the peer — exactly as an unread socket does under epoll.

*End of stream and errors* arrive as a zero-length or negative completion and
are sticky on the slot, as `read_closed` is today.

**Send**: `write(buf)` copies into the connection's send buffer (a slab
chunk; `write_head_body` copies both parts, so header and body still leave in
one operation) and submits `SEND`. It returns at once if the connection has
less than `send_budget` (default 256 KiB) in flight, otherwise it waits for a
completion first — the same back-pressure a full socket buffer applies today.
Partial sends are resubmitted for the remainder by the driver. `write_with`
(rustls's `write_tls`) writes into the send buffer through `io::Write`.

**Operations that need the raw socket** — `send_file` (`sendfile` of
page-cache-resident runs) and `splice_into` (upload bodies) — stay
synchronous syscalls on the fd, driven by readiness: the driver arms a
one-shot `POLL_ADD` when one of them sees `EAGAIN`. Before `splice_into`
starts, the stream cancels its multishot receive (or bytes would land in the
ring instead of the pipe) and hands over whatever was already queued through
an ordinary write into the pipe. Later these may become `IORING_OP_SPLICE`
completions; the API does not care.

**Cancellation**: an SQE only ever points at shard-owned memory (ring
buffers, send slab chunks) or at an fd the stream owns. Dropping a future
cancels nothing in the kernel — the completion still arrives and is queued
(receive) or retires the slab chunk (send). Dropping the **stream** submits
`ASYNC_CANCEL` for its operations, and the slot and the fd are released only
when the last completion for them has been seen: no completion can arrive for
a slot that was reused, and no fd number is closed under an in-flight
operation.

### Windows: the native IOCP driver

One completion port per shard; sockets are associated with it at
registration. Receives use the **zero-byte `WSARecv`** idiom: post a
zero-length overlapped receive (it completes when data arrives, pinning no
buffer while the connection is idle — C10k idle connections cost no receive
memory), then `recv` non-blocking into the caller's buffer. Busy connections
switch to a posted receive into a per-connection buffer (same queue semantics
as io_uring's). Sends are `WSASend` from the send slab, as above. Accept is
`AcceptEx` with pre-created sockets. Downloads use **`TransmitFile`** with the
file handle and offset (production plan item 7) — the Windows counterpart of
`sendfile`, which is why item 7 lands as part of this KEP rather than before
it. Shutdown and cancellation use `CancelIoEx`; the slot is released when the
cancelled operation's completion is dequeued.

The mio AFD driver stays the fallback, selected by `io_backend = "epoll"`
(the name means "the readiness driver" on every platform; `readiness` is
accepted as an alias).

### macOS

kqueue through mio stays. There is no completion API to move to, and the
readiness path is the one the code is already tuned on. Nothing changes.

### Configuration surface

```toml
[server]
io_backend = "auto"            # auto | epoll | readiness | uring | iocp

[server.uring]
recv_buffers      = 512        # per shard, power of two, at most 32768
recv_buffer_size  = 16384      # 1 KiB to 1 MiB
send_budget       = 262144     # bytes queued per connection before writes wait
```

Built as above in phase 2 (`rt_core::UringConfig`, `set_uring_config`,
`AppBuilder::uring`). A value that is not a number or is out of range
refuses to start, like a bad `io_backend`. `max_queued` was dropped: with
single-shot receives a connection holds at most one buffer.
`direct_descriptors` (fixed files) stays a phase 4 option. `io_driver()`
reports the tuning a ring was built with, and the startup log prints it.

`rt_core::io_driver()` reports the running driver and its features for
metrics and the startup log.

### Tests and CI

- Every test in `rt-net`, `kernway-server`, `kernway-tls`, `kernway-ws`,
  `kernway-http-client` runs under each driver the CI host can run: a matrix
  axis `KW_SERVER_IO_BACKEND ∈ {epoll, uring}` on Linux, `{readiness, iocp}`
  on Windows. The job **asserts the driver it asked for is the one that ran**
  — a silent fallback must fail the job, not pass it vacuously.
- Driver-specific tests: future dropped with a receive in flight (no data
  lost, no use-after-free under Miri where Miri can run it, and under ASan on
  the Linux job); a slow reader cannot starve other connections' buffers;
  stream dropped with sends in flight (fd not reused before the last
  completion); `ENOBUFS` recovery; `splice_into` after bytes were queued.
- The existing fuzz targets and the soak test run once on each driver before
  `auto` may prefer it.

### Gate: when `auto` prefers the completion driver

Measured with the interleaved bench (`interleave.sh`) on a **quiet, dedicated
Linux machine** — not Docker Desktop, whose VM noise already swallows
small-request differences ([BENCHMARKS]) — and on Windows for IOCP:

- plaintext **or** json at least **+10 %** req/s, median of ≥ 5 interleaved
  rounds, p99 no worse;
- no workload (download, upload, multipart, json, plaintext, TLS) worse than
  **−3 %**;
- the full CI matrix green on that driver.

Without a dedicated machine, the `io-backends` workflow (run by hand) does
the next best thing on GitHub's runners. `io_backends.sh` runs one binary on
epoll and on io_uring, interleaved on the same machine, over every workload
on HTTP and HTTPS. Three runners do this at once, and the summary gives each
one's io_uring / epoll ratios, their median, and the verdict against the
numbers above. A shared VM is noisier than a quiet machine, so a ratio has to
hold across all three runners to count.

Until a driver passes, `auto` keeps the readiness driver and the completion
driver is opt-in. The measurements go in [BENCHMARKS] either way.

### Phases

1. **Driver seam + io_uring as a readiness source.** `Driver` enum, probing,
   config, startup log, CI matrix. The io_uring driver only replaces
   `epoll_wait` with multishot `POLL_ADD` + batched `io_uring_enter`; every
   operation is still a direct syscall. Proves the plumbing and the fallback
   with no change to I/O semantics. (Expected gain: none to small. Not the
   point.)
2. **io_uring completion I/O**: multishot accept, buffer-ring receive, slab
   send, cancellation rules. The gate is measured here.
3. **Windows IOCP driver** including `TransmitFile`.
4. Optional, each behind its own measurement: direct descriptors, `SEND_ZC`
   for large bodies, `IORING_OP_SPLICE`/`READ` for file paths, registered
   send buffers.

**Phase 1 status (2026-12-04): done.** `rt_core::IoBackend` /
`set_io_backend` / `io_driver`, `server.io_backend` (+ `AppBuilder::io_backend`;
a value naming no driver refuses to start), the startup log, and the
`io-uring` CI job are in. The io_uring driver lives in
`rt-core/src/sys/uring.rs`. Notes from building it:

- **Cancel, don't remove.** `POLL_REMOVE` refuses a poll whose completion work
  is already queued (`EALREADY`), and leaves it armed. The poll holds a
  reference to the socket, so the fd closed but the socket did not, and a UDP
  port stayed bound. `ASYNC_CANCEL` marks the poll and lets that queued work
  end it.
- **Deregistering waits.** A queued cancel would leave the socket open (no
  FIN, port still bound) until the shard next entered the kernel. Closing a
  ring also cancels asynchronously. So `deregister`, and dropping the driver,
  submit the cancel and run the deferred work at once. That costs one syscall,
  the same as `epoll_ctl(DEL)`.
- **A busy shard's poll is free when nothing is pending.** With
  `TASKRUN_FLAG`, a non-blocking poll that has nothing to submit and no
  completion work flagged reads the completion queue without a syscall.
- Measured as expected, about 2% behind epoll with the same syscalls per
  request ([BENCHMARKS]). `auto` stays on epoll.

**Phase 2a status (2026-12-04): receives done.** Under io_uring a TCP stream
is read from a per-shard provided-buffer ring (512 × 16 KiB). A read that
finds nothing received arms a `RECV` with buffer select, and the shard's next
`io_uring_enter` submits it. `IoDriver::completion_reads` reports it, and the
`io-uring` CI job asserts it. `recvfrom` is gone from the request path:
syscalls per `plaintext` request fell from 2.05 to 1.06, leaving the `writev`.
Throughput is level with epoll on all four workloads, within this host's
noise. The `writev` is phase 2b's to remove. Notes:

- **Single-shot, not multishot** (the unresolved question below). The
  multishot receive capped each connection at four queued buffers by
  cancelling at the cap, and it kept receiving for about 46 more buffers
  before the cancel landed. An upload's body, meant for `splice`, went through
  user space instead: 15% slower on 8 MiB uploads. Single-shot holds at most
  one buffer per connection and never needs a cancel, except to pause for
  `splice`.
- **Large reads bypass the ring.** A read into a buffer larger than a ring
  buffer, with nothing queued and no receive armed, reads the socket
  directly: one copy instead of two. Without this, multipart (8 MiB through
  user space) ran 17% slower.
- **`splice` drains the queue first.** Bytes already received go through the
  pipe's write end, then the receive is paused (cancelled, its completion
  awaited), and only then is the socket spliced. Two readers on one socket
  would reorder bytes.
- The ring's memory is freed only after it is unregistered with no receive in
  flight; otherwise it is leaked, never freed under the kernel.

**Phase 2b status (2026-12-04): sends done.** A write to a completion stream
is copied into a buffer the driver owns and returns at once. The writes a
connection makes before the shard next waits go out as one `SEND`, in that
wait's `io_uring_enter`. A keep-alive request now costs no syscall of its
own: 0.054 per `plaintext` request, all `io_uring_enter`, against 2.05 under
epoll. Measured (median of 9 interleaved rounds, loaded host): io_uring
matches or beats epoll on all four workloads, by 0–2%. That is not the
gate's +10%, so `auto` stays on epoll ([BENCHMARKS]). Notes:

- **Ordering.** While a send is in the kernel, later writes collect behind
  it. Anything that writes the socket itself first waits for the queue to
  drain: `sendfile`, and writes over 64 KiB (sent directly, with no copy).
  `shutdown` with bytes queued happens once they are sent, and writes after
  it fail with `EPIPE`, as on a socket.
- **Backpressure.** 256 KiB may be queued per connection; past that,
  writers wait. A send error is sticky: the next write or `flush` reports it.
- **Close must not need the ring.** The first version handed a dropped
  stream's queued bytes to an orphan sent by later waits. Server tests hung:
  a `block_on` that returns never waits again, so the response never left
  and the client never saw a FIN. Deregistration now takes the in-flight
  send's completion if it has posted (sends run inline at submission) and
  keeps any other completions for the next wait. Then it writes the rest
  straight to the socket, as far as the socket buffer takes it. Only what
  does not fit (a peer not reading) becomes an orphan, on a duplicated fd,
  given up after 10 s.
- `IoDriver::completion_reads` became `completion_io`.
- **A streaming socket is read directly.** rustls reads record by record, so
  a TLS upload armed a receive and waited a whole shard round for every
  16 KiB: 37% slower than epoll. When the last arrival filled its buffer,
  the next read with nothing queued now calls `recv` itself. It stays on
  that path while reads come back full, and arms a receive again once one
  comes back short (the socket is drained). This is epoll's short-read rule,
  and it brought TLS upload level.

### Not specified here

- File I/O through io_uring (reads for downloads, writes for uploads). The
  page-cache residency path (`mincore` + `sendfile`) already avoids the
  blocking pool for hot data; whether io_uring file reads beat the pool for
  cold data is a separate measurement.
- `SQPOLL` (a kernel thread polling the submission queue). It spends a core
  per ring to save syscalls; on a thread-per-core server that is a core per
  shard. Not adopted; may be revisited with numbers.
- UDP (`kernway-udp`) and named pipes stay on the readiness driver until
  someone measures a reason to move them.

## Drawbacks

- **Two I/O paths to keep correct, not one.** Every bug class the readiness
  path already paid for (lost edges, short-read drains, the busy loop on a
  re-armed idle socket — see the comments in `reactor.rs`) has a completion
  counterpart, and new ones: buffer-ring exhaustion, completions for a closed
  slot, cancellation ordering. The CI matrix halves the risk; it does not
  remove it.
- **An extra copy on receive and on send.** The completion driver trades a
  syscall for a `memcpy` each way. For small requests that is a clear win on
  paper; for streams of large bodies it may not be, which is why `splice` and
  `sendfile` keep their direct paths.
- **Memory held per shard**: 8 MiB of receive ring by default, plus send
  slabs, whether or not traffic needs it. Small deployments (one vCPU, 512 MiB)
  should size the ring down or stay on epoll.
- **io_uring's security record.** It has had a run of kernel CVEs; Google
  disabled it on ChromeOS, Android and its production servers, and many
  container runtimes block it by default. Kernway can only ever *prefer* it
  where it is allowed — which is exactly what `auto` does — but a team that
  disables io_uring for policy reasons gets no benefit from phase 2.
- **Where Kernway is most often deployed — containers with default seccomp —
  the completion driver will not run at all** ([BENCHMARKS]: EPERM under
  Docker's default profile). The benefit lands on bare metal, VMs, and
  clusters that allow io_uring. That is a real limit on how much this buys.
- **Windows-only code** is code the maintainers rarely run locally.

## Rationale and alternatives

**Owned-buffer API (tokio-uring, monoio, glommio).** `read(buf: B) ->
(io::Result<usize>, B)`: the caller gives the buffer to the kernel and gets
it back. It is the textbook completion API and avoids the extra copy. It is
rejected because it changes every signature in `rt-net` and every crate on top
of it, makes the readiness platforms (macOS) pay for an API shaped for
another, and — the deciding point — makes cancellation a trap: dropping the
future must not free a buffer the kernel still writes, so these runtimes leak
or park buffers on drop, and users learn that the hard way. Kernway cancels by
drop as a design rule ([KEP-0011]); its I/O layer has to make drop safe by
construction, which shard-owned buffers do.

**io_uring as a readiness source only (phase 1 as the end state).** Smallest
change and safest. It keeps one `recv` and one `send` syscall per request, so
it cannot deliver the reduction that motivates the KEP. Kept as phase 1,
precisely so the seam and the fallback are proven before the semantics move.

**A separate stream type (`UringTcpStream`) the user opts into.** Every
protocol crate would need to be generic over it or duplicated, and users would
have to choose a type per platform — the opposite of [KEP-0000]'s "the
framework picks the best path per platform".

**Do nothing.** Kernway stays even with the incumbents on small requests —
they all run the same epoll loop — and Windows keeps mio's AFD emulation and
no `TransmitFile`. Item 7 of the production plan would then need a one-off
overlapped path bolted onto a readiness reactor.

**The `io-uring` crate vs. raw syscalls.** The driver uses the `io-uring`
crate (tokio-rs; the ring layout and opcodes, `libc` and `bitflags` only — no
runtime). Hand-writing the ring's mmap layout and memory ordering is risk with
no gain; the crate is the layer [KEP-0000] treats like `libc`, not a framework
we would be building on.

## Prior art

- **tokio / axum / actix-web**: mio readiness on every platform; no io_uring
  in the default runtime. `tokio-uring` is a separate runtime with the
  owned-buffer API, and has stayed experimental.
- **monoio** (ByteDance), **glommio** (Datadog): thread-per-core runtimes
  built on io_uring with owned-buffer APIs; monoio falls back to epoll/kqueue.
  Their benchmarks are where the "fewer syscalls per request" expectation comes
  from — the gate exists because their numbers are not ours.
- **Seastar**: selectable reactor backends (`--reactor-backend` linux-aio,
  epoll, io_uring), chosen at startup — the closest model to this KEP.
- **Netty**: an io_uring transport alongside epoll and kqueue, selected by the
  application, with the same API on top.
- **libuv / Node.js**: added io_uring for file operations, then turned it off
  by default after a security issue (CVE-2024-22017) — a reminder that `auto`
  must be conservative and the choice visible.
- **.NET Kestrel / IIS**: native overlapped I/O on IOCP, including the
  zero-byte receive idiom for idle connections, and `TransmitFile` for static
  files — the model for phase 3.

## Unresolved questions

- ~~Do GitHub's hosted Linux runners allow io_uring?~~ **Yes** (phase 1,
  2026-12-04): `ubuntu-latest` runs kernel 7.0.0-azure with
  `kernel.io_uring_disabled = 0`. The `io-uring` job's driver assertion passed,
  so the shards really ran io_uring. Buffer rings (5.19+) are well within reach.
- ~~Multishot receive per connection vs. single-shot with buffer select~~
  **Single-shot** (phase 2a): a cancelled multishot receive kept delivering
  for dozens of buffers, which broke `splice` for bodies. The extra SQE per
  read is batched into the wait's `io_uring_enter` and costs no syscall.
- Default ring size relative to connection count: 512 × 16 KiB fits 64–256
  busy connections per shard; a server holding 10k mostly idle keep-alives per
  shard is fine (idle connections hold no buffers), a server with 10k *busy*
  ones needs a larger ring or `max_queued = 1`.
- Whether `io_backend` belongs under `[server]` or a lower `[runtime]` table,
  since the HTTP client and the database drivers share the shards' reactors.

## Future possibilities

- `IORING_OP_MSG_RING` for shard-to-shard wakes and connection hand-off,
  replacing the eventfd write on that path.
- io_uring direct descriptors to pass the 64k-fd-per-process limit on very
  large connection counts (opt-in; such sockets have no raw fd).
- `SEND_ZC` (zero-copy send) for large response bodies that are not in a file.
- Registered I/O (RIO) on Windows for the highest-rate UDP/TCP paths.
- kTLS (production plan follow-up): the kernel encrypts, so `sendfile` and the
  completion send path work under TLS as well.

[KEP-0000]: 0000-principles.md
[KEP-0011]: 0011-request-deadlines.md
[BENCHMARKS]: ../design/BENCHMARKS.md
[PLATFORM]: ../design/PLATFORM.md
[`Reactor::poll_then`]: ../../crates/rt-core/src/reactor.rs
