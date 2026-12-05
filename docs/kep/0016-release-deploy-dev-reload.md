---
kep: 0016
title: Releases — package, deploy, roll back, and reload in development
status: Draft
created: 2026-12-05
decided:
supersedes:
superseded-by:
---

# KEP-0016: Releases — package, deploy, roll back, and reload in development

Worked out by three sessions together — Kernway framework, Kernway UI,
joy-pos — with joy-pos as the worked example. For review.

## Summary

One release is one directory, built once and never changed:

```text
joypos-1.4.2+3f9c2ab/
  bin/joypos            the Rust binary
  static/               served files, kernway-ui's dist/ included
  db/schema.sql         declarative schema (SchemaSync, KEP-0009)
  config/               defaults; secrets stay on the host
  manifest.toml         name, version, git sha, release id, sha256 of every file
```

`kernway build` makes it (a `.tar.gz` of that directory). `kernway deploy`
puts it on a host under `releases/<release-id>/`, checks it, points
`current` at it, and sends `SIGUSR2` — the zero-downtime handover of KEP-0015.
`kernway rollback` points `current` back and sends `SIGUSR2` again. `kernway
dev` uses the very same handover on every Rust or schema change, and a
live-reload event for static files.

Browsers never mix releases: the static files of release `<id>` are served at
`/r/<id>/…`, immutable, and the old release's files stay reachable until its
directory is removed; every response says which release answered
(`X-Release`), and kernway-ui offers — never forces — a reload when it changes.

## Motivation

joy-pos today: `cargo build`, `pkill`, start again by hand. Every change to a
`.rs` file or the schema drops the SSE streams; ES modules are cached so hard
that a change needs Cmd+Shift+R (worked around with `?r=N`); some pages are
`include_str!`ed into the binary and others read from disk, so it is easy to
forget a rebuild. There is no production deploy yet; the plan is one cloud VPS
serving several shops, then one edge mini-PC per shop (Linux, reached over
Tailscale) — a fleet of N+1 hosts, some of them in shops that are open and
taking card payments.

## Guide-level explanation

### Production

```sh
kernway build                         # -> target/release/joypos-1.4.2+3f9c2ab.tar.gz
kernway deploy cloud                  # one host
kernway deploy edge --canary shop-01  # one shop first
kernway deploy edge                   # the rest, in waves, inside each shop's deploy window
kernway rollback cloud                # previous release, same handover
```

On each host:

```text
/opt/joypos/releases/1.4.1+a1b2c3d/
/opt/joypos/releases/1.4.2+3f9c2ab/
/opt/joypos/current -> releases/1.4.2+3f9c2ab
/opt/joypos/shared/   .env, uploads, logs        (outlive every release)
```

`deploy`, per host:

1. upload over SSH (Tailscale for the edges); verify every sha256 in the
   manifest; unpack to `releases/<id>/`;
2. preflight: `releases/<id>/bin/joypos --check` — loads config, connects,
   and prints the schema plan without applying it (joy-pos: `SCHEMA_PLAN=1`).
   Any error stops the deploy here, with nothing changed;
3. swap `current` atomically (`rename` of a new symlink over it);
4. `SIGUSR2` (`systemctl reload joypos`). The new process starts **in
   `current`**, runs SchemaSync across every tenant, then accepts — only then
   does it report ready (KEP-0015) and the old process drains and exits;
5. poll `/ready` on the new pid; on any failure, swap `current` back. The old
   process never stopped serving, so nothing needs undoing on its side;
6. keep the last 5 releases; older directories are removed.

### Development

```sh
kernway dev            # watch, rebuild, hand over; the browser stays connected
```

- A `.rs` or `db/schema.sql` change: `cargo build`, then `SIGUSR2` to the dev
  server. The page keeps working; SSE streams reconnect by themselves
  (`EventSource`). Events sent during the swap are not in the new process's
  memory — see *SSE across a handover* below.
- A file under `static/` (app code, kernway-ui's `dist/` from its `tsc
  --watch`): no rebuild. The dev server sends `Cache-Control: no-cache` with an
  ETag, and an SSE event on `/__kernway/reload`; a dev-only script reloads the
  page. No HMR — custom elements cannot be redefined, so HMR for them is
  unreliable.

## Reference-level explanation

### The release id and static files

- `release-id = <version>+<short git sha>`; `manifest.toml` carries it. The
  server reads it at start (`KW_RELEASE` overrides; `dev` in development).
- `StaticFiles::release(dir)` serves `dir` at `/r/<release-id>/…` with
  `Cache-Control: public, max-age=31536000, immutable`, and resolves
  `/r/<other-id>/…` against `releases/<other-id>/static/` while that directory
  exists — a tab still on the old UI can lazy-load a component it has not
  used yet. Nothing has to be hashed or bundled: kernway-ui's modules import
  each other by relative paths, which stay inside one `/r/<id>/` prefix.
- HTML entry points (`shell.html`, `kiosk.html`, `display.html`) are served
  `no-cache` and refer to `/r/<release-id>/…`; a template helper (`{{ asset
  "app.js" }}`) writes the prefix. They come from the release directory, not
  `include_str!`, so one rule holds for every file: what the release
  directory holds is what is served. A single-file build may embed the whole
  `static/` tree instead; it is then served under the same `/r/<id>/` paths.
- Every response carries `X-Release: <release-id>`. Served from another
  origin than the page, the API also lists it in
  `Access-Control-Expose-Headers: X-Release`, or `fetch()` cannot read it.
- The server writes `<meta name="ui-release" content="<release-id>">` into
  each HTML entry point (no-cache, so always current). kernway-ui's data
  client, backend-agnostic, takes the header name as an option (default
  `X-Release`), compares it with the meta, and fires a `ui-release` DOM event
  on a change; the app shows "New version — reload". A form with unsaved
  changes keeps them; the reload is the person's choice.

### Readiness and draining

- The successor reports ready (KEP-0015) only after the application is built:
  SchemaSync over every tenant runs before the shards accept. The ready
  timeout is configurable (`server.upgrade.ready_timeout`, default 60 s)
  and joy-pos measures it with its real tenant count.
- Work that must not be cut by a drain holds a guard: `rt_net::
  track_background()` already makes the drain wait for it. A card payment in
  progress (Stripe Terminal waiting on its reader) holds one; the drain
  timeout on the edges is raised to cover a payment (`server.drain_timeout`,
  e.g. 120 s). Deploy windows (outside a shop's opening hours, or on demand)
  are a `deploy` setting per host group.

### SSE across a handover

`EventSource` reconnects on its own, but events published while it was
reconnecting lived in the old process's buffers and are gone. A draining
server ends every live stream at once (`BodyStream::on_shutdown`: what is
queued, then `retry: 250..1250 ms`), so browsers move to the new build within
a second instead of at the drain timeout. `SseHub` then:

- resumes from its per-core buffer when the client's `Last-Event-ID` is in it;
- otherwise says so: `HubStream::missed_after()` gives the id, and the app
  replays from a durable source (`HubStream::replay`; joy-pos: `op_log`
  sequence numbers, published as the event ids), so nothing is missed;
- without one, the stream opens with a `resync` event (data: the id), so
  the client reloads its state (kernway-ui already re-reads every resource it
  watches after a reconnect).

### Fleet

- Waves: `--canary <host>` first, then the rest in groups; a failed host stops
  the rollout. Hosts in a group are deployed one after the other.
- Cloud and edges run different releases during a rollout. The protocols
  between them (joy-pos's op_log push/sync) and the schema must work for
  release N with N-1 — the same expand/contract rule SchemaSync already
  enforces for the database.

### Delivery and trust

Push over SSH from a developer machine or CI (`kernway-ssh`); the hosts hold no
deploy credentials and expose no deploy endpoint. A pull agent on the edges
(fetch from a URL, verify a signature, then the same steps) is a later option
for shops whose hosts cannot be reached when the deploy runs.

## Drawbacks

- Two layers to learn (release directory + `current`) where a container image
  is one; for teams already on Kubernetes this KEP adds nothing but the dev
  loop and the static-file scheme.
- Every release keeps a full copy of `static/` (kernway-ui's `dist/` is ~460
  files); five releases on disk is the price of tabs never hitting a 404.
- `--check` cannot catch everything; a release that passes it and then fails
  under real traffic needs a rollback, which is fast but not automatic.

## Rationale and alternatives

- **Hashed filenames** need a bundler to rewrite imports; kernway-ui and
  joy-pos deliberately have none. A per-release path prefix gives the same
  cache safety with relative imports untouched.
- **Embed everything in the binary**: one file, but the previous release's
  assets would have to be embedded too, and a static change would need a
  Rust build. Kept as an option for single-file builds, same URLs.
- **HMR**: unreliable for custom elements; a full reload is fast enough with
  no bundler.
- **A migrate step before the switch**: joy-pos has no migrations directory;
  the new binary syncs its declarative schema at start, safe changes only.
  The preflight shows the plan; the successor applies it before it is ready.
- **Containers + Kubernetes rolling update**: right for large fleets; heavy for
  one VPS and shop mini-PCs. Nothing here prevents it later.

## Prior art

Capistrano / Deployer / Kamal (`releases/` + `current`, keep N, rollback by
symlink); nginx and Cloudflare tableflip (binary handover, KEP-0015); Rails
and Phoenix asset paths with a digest; systemd `ExecReload`; Vite live
reload (without its HMR).

## Work, in order

1. KEP-0015 handover — done; follows `current` (binary and working directory).
2. Release id (`manifest.toml` or `KW_RELEASE`), `X-Release` on every response,
   `/r/<id>/` static (immutable; another release's files from
   `releases/<id>`), `release::meta_tag()` for `<meta name="ui-release">` —
   done. Dev `no-cache` + `/__kernway/reload` — done (`KW_DEV`).
   SSE across a handover — done: a draining server ends live streams
   (`BodyStream::on_shutdown`) with a jittered `retry:`, `SseHub` opens a
   stream it cannot resume with `resync`, and `HubStream::replay` fills the
   gap from the app's log. `server.upgrade.ready_timeout` and
   `server.drain_timeout` are config keys.
3. `ui-release` event in kernway-ui's data client — done (kernway-ui 60feeca).
4. `kernway build`, `deploy`, `rollback`, `releases` (crate `kernway-cli`) —
   done; `kernway dev` — done (watch, build, handover through
   `NOTIFY_SOCKET`; an abandoned upgrade is reported as `STATUS=`).
5. joy-pos: subdomain from the shop's name, `--check`, runs from the release
   directory — done (joy-pos 41c1f63). Still to do: payment guard, `/r/<id>/`
   and the meta tag in its pages, edge deploy groups.
6. A cloud to try it on: `tools/cloud-sim` (Debian + systemd + sshd, MySQL),
   joy-pos deployed with `kernway -f tools/cloud-sim/joypos.properties
   deploy sim`.
