# Hot reload in development: `kernway dev`

```sh
cargo install --path crates/kernway-cli    # once: the `kernway` command
cd my-app
kernway dev                                # or: kernway dev --bin my-app -- --port 3000
```

`kernway dev` builds the app, runs it, and keeps it current while you edit
([KEP-0016](https://github.com/tacpham/kernway/blob/main/docs/kep/0016-release-deploy-dev-reload.md)):

| You change | What happens | Typically |
|---|---|---|
| a `.rs` file, `Cargo.toml` | `cargo build`, then the new build takes over the running one — the same zero-downtime handover production uses ([Deployment](deployment.md#deploying-a-new-build-without-downtime)). The page reloads itself. | build time + < 1 s |
| `db/*.sql`, `*.properties`, `*.yaml`, `*.env`, other `*.toml` | no rebuild needed, but the app reads these at start: a new process takes over. | < 1 s |
| a file under the static root (`.js`, `.css`, `.html`, images) | nothing is rebuilt; the page reloads. | < 0.5 s |
| a build error | printed; the last good build keeps serving. | |
| a build that fails at start (a panic, a bad config) | the running server keeps serving and logs why; fix it and save again. | |

No connection is refused while a new build takes over, a request in flight
finishes on the old one, and Server-Sent Events streams reconnect to the new
one at once (see [SSE across a deploy](#sse-across-a-deploy)).

## How it works

`kernway dev` starts the app with `KW_DEV=1` and `KW_RELEASE=dev`. In that
mode the server:

- adds `<script src="/__kernway/reload.js">` to every HTML page it sends —
  from the static root or from a handler;
- serves the reload stream at `/__kernway/reload` (SSE): `hello` with an id of
  the running process, then `reload` whenever a file under the static root
  changes. A page reloads on `reload`, and when it reconnects to a process
  with another id — a new build;
- serves every static file `no-cache` (with its ETag), `/r/<release>/…` too,
  so an edit is never hidden by the browser cache.
- serves the dashboard at `/__kernway/`: every route of the app, and the
  panels added with `.dev_panel(name, title, panel)`. Kernway's crates offer
  ready ones:

  ```rust
  KernwayApp::builder()
      .dev_panel("jobs", "Jobs", jobs.dev_panel())   // queues, dead jobs, Retry
      .dev_panel("sync", "Edge sync", sync.dev_panel()) // writers, cursors, pullers
  ```

  A panel answers `GET` with its page and `POST` with its buttons. A `POST`
  from another site (its `Origin` or `Sec-Fetch-Site` says so) is refused with
  `403`. Your own panel can use `kernway_core::dev_page::page` for the same
  look.

Nothing of this exists without `KW_DEV`: a production server has no
`/__kernway/` routes and adds no script.

`kernway dev` watches every local package — the app and its path
dependencies, as `cargo metadata` lists them — and skips `target/`,
`node_modules/` and hidden directories. The binary is run from
`target/kernway/dev/<app>`, so a `cargo build` or `cargo test` of your own
never replaces it under the running server. It learns the pid of each new
build from the readiness notes the server sends (`NOTIFY_SOCKET`, the systemd
protocol).

It reads `deploy.properties` when there is one (`app.binary`, `app.dir`);
otherwise the package in the current directory, which must have a single
binary, or the one `--bin` names.

## State across a reload

A new build is a new process:

| State | After a reload |
|---|---|
| Database, Redis, files | kept (outside the process) |
| In-memory caches, sessions, rate-limit counters | start empty |
| Open connections | finish on the old build; new ones go to the new build |
| SSE streams | end cleanly and reconnect to the new build |

## SSE across a deploy

When a server starts to drain — a new build took over, in development or in
production — every live stream (`SseHub`, `LiveSse`) ends at once with a short,
jittered `retry:`, and the browser's `EventSource` reconnects to the new build.
Events published in between are covered by `Last-Event-ID`:

```rust,ignore
let mut stream = hub.subscribe(&topics, last_event_id.as_deref());
if let Some(after) = stream.missed_after() {
    // This process cannot replay from `after` (it is new, or `after` is too old):
    // replay from the app's own log, published with the same ids.
    let seq: u64 = after.parse().unwrap_or(0);
    stream.replay(op_log.since(seq).await?.into_iter().map(Op::into_event));
}
stream.into_response()
```

Without `replay`, the stream opens with a `resync` event (data: the client's
last id), and the client reloads what it shows.

## Platforms

Linux and macOS hand over without a dropped connection. On Windows the old
process is stopped and the new build started.
