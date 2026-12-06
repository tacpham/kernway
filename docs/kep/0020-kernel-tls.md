---
kep: 0020
title: Kernel TLS — rustls shakes hands, the kernel carries the records
status: Draft
created: 2026-12-06
decided:
supersedes:
superseded-by:
---

# KEP-0020: Kernel TLS

## Summary

On Linux, after rustls completes a server handshake, the session's record
keys move to the kernel (`setsockopt(TCP_ULP, "tls")`, `SOL_TLS`
`TLS_TX`/`TLS_RX`). From there the connection is plain TCP to Kernway: the
kernel encrypts what is written and decrypts what is read, and `sendfile`
works again — a file's pages are encrypted from the page cache and never
copied through user space. Where the kernel cannot take a session, nothing
changes: rustls carries it as today.

## Motivation

HTTPS download ran 1.15x actix on a Xeon 6973P-C and 1.16x on a Xeon 8370C,
against 1.24–1.90x on EPYC runners. The profile (`profile.yml`, `tls=1`)
showed why: both servers saturate their CPUs on ring's AES-GCM and on the
two copies around it (file → user buffer, user buffer → socket). No user-space
framework avoids those copies; over plain HTTP Kernway's lead comes from
`sendfile`, which TLS took away. Kernel TLS gives it back: one pass over the
data, in the kernel, from the page cache to the wire.

## Design

### The hand-over (`kernway-tls::ktls`)

1. **Probe** (`rt_net::ktls::probe`, once per process): for each of TLS 1.2 /
   1.3 × AES-128-GCM / AES-256-GCM / ChaCha20-Poly1305, install keys on both
   ends of a loopback pair and send a record each way. The result says which
   sessions may move; a kernel without the `tls` module moves none.
2. **Handshake** (`ServerTlsStream::accept_for_kernel`): rustls runs it as
   usual, but the socket is read one record at a time (header, then exactly
   its body). Nothing the client sent after its `Finished` — typically the
   first request — leaves the kernel's receive queue, so the kernel decrypts
   it with the keys it is about to get.
3. **Hand-over** (`ServerTlsStream::into_kernel`): only if the negotiated
   version and cipher passed the probe, the config allows taking the keys
   (`enable_secret_extraction`), every byte read was a whole record, no
   plaintext or outgoing record is held in user space, and the socket does
   not do completion I/O (io_uring receives may already hold the client's
   next bytes). Otherwise the session stays with rustls, unchanged.
4. **Install**: `TCP_ULP "tls"`, then `TLS_TX` and `TLS_RX` with the key, IV
   and next sequence number of each direction.

### After the hand-over (`KernelTlsStream`)

- **Reads**: a record that is not application data makes `read` fail with
  `EIO`. That is the client's `close_notify` (end of stream) or a TLS 1.3
  KeyUpdate; both end the connection. A client that rekeys mid-connection
  reconnects — browsers and HTTP clients do not rekey a connection of this
  size.
- **Confidentiality limit**: the kernel does not count records. The stream
  counts, pessimistically (`ceil(len / 16 KiB) + 1` per write), and ends the
  connection at half of AES-GCM's 2^24.5 records.
- **Close**: `close_notify` is sent as an alert record (`sendmsg` with
  `TLS_SET_RECORD_TYPE`).
- **Writes and files**: `write`/`writev` and `sendfile` on the socket.

### Configuration

`server.tls.kernel = true` turns it on (Linux; ignored elsewhere); off by
default until the hand-over waits for a file (see Measured). A `ServerConfig` built by hand moves only if
it sets `enable_secret_extraction`; `server_config()` sets it on Linux.

## Measured

CI (affdbb1, EPYC 9V74, every session moved at the handshake): HTTPS
download 1.80x actix (1.27x with rustls), upload 1.68x (1.40x) — and small
requests lost: json 0.84x, plaintext 0.77x actix (1.10x / 1.03x with
rustls). The json profile (47657612590) puts the difference in the kernel's
per-record path: pinning user pages (`gup_fast`), saving FPU state for
in-kernel AES (`os_xsave`), `tls_sw_recvmsg`/`tls_decrypt_sg`. A small
response pays that per request; a file pays it per 16 KiB record and saves
two copies.

So the session should move only when it is about to send a file large
enough to gain: the connection stays with rustls for requests, and the
hand-over happens at the first large `sendfile`, if nothing is held in user
space at that moment (rustls framed by us, whole records only). Until that
lands the feature is opt-in.

## Safety

- The keys are in the process's memory either way; the hand-over copies
  them into the kernel and the rustls state that held them is dropped.
- A session moves only after a probe proved the kernel round-trips that
  exact version and cipher, and only when no byte of it is held in user
  space; a failure after the keys were taken closes the connection rather
  than sending anything in the clear.
- `unsafe` is confined to `rt-net` (`setsockopt`, `sendmsg`), next to the
  other socket syscalls.

## Testing

`kernway-tls/tests/ktls.rs`: a rustls client against a kernel session for
every version and cipher this kernel runs — a request sent behind the
handshake, 100 KiB both ways, a 3 MiB file by `sendfile`, `close_notify` in
both directions — and a session accepted the ordinary way staying in user
space. CI loads the `tls` module and sets `KW_EXPECT_KTLS`, so a probe that
finds nothing fails the job instead of skipping.

## Drawbacks

- Linux only; macOS and Windows have no kernel TLS for TCP.
- TLS 1.3 KeyUpdate ends the connection (rustls's `KernelConnection` API,
  which could follow it, needs the unbuffered connection; future work).
- The handshake costs a few more reads (one per record header).

## Alternatives

- **Keep rustls and tune the copies**: the profile shows the AEAD and copies
  dominate for every framework; there is little to tune.
- **`rustls-ktls` / `ktls` crates**: tokio-bound; the hand-over is a page of
  code on our own runtime.
