# Deployment

## Deploying a new build without downtime

A running server replaces itself with a new build on `SIGUSR2`, and no client
notices: no refused connection, no reset, no failed request
([KEP-0015](https://github.com/tacpham/kernway/blob/main/docs/kep/0015-zero-downtime-upgrade.md)).
`KernwayApp::run()` sets this up; there is nothing to configure.

```sh
cargo build --release
install -m 755 target/release/myapp /opt/myapp/bin/myapp.new
mv /opt/myapp/bin/myapp.new /opt/myapp/bin/myapp   # atomic: the old process keeps its copy
kill -USR2 "$(pidof myapp)"
```

What happens:

1. The running server starts `/opt/myapp/bin/myapp` again, with the same
   arguments and environment, and hands it its **listening sockets**.
2. The new process builds its application, starts its shards and accepts on
   those same sockets. Connections arriving meanwhile wait in the kernel's
   queue and are accepted by either process — none is refused.
3. Once the new process accepts, the old one stops accepting, finishes the
   requests it is serving (within the drain timeout) and exits.

If the new build cannot start — a bad config value, a panic while building a
bean, a missing file — or is not accepting within 60 seconds, it is stopped and
the old server goes on serving. An app that migrates a schema or warms caches
at startup can allow more, and the drain can be lengthened for long requests:

```properties
server.upgrade.ready_timeout = 3m   # KW_SERVER__UPGRADE__READY_TIMEOUT
server.drain_timeout = 120s         # KW_SERVER__DRAIN_TIMEOUT
```

(`KernwayApp::builder().upgrade_ready_timeout(..)` / `.drain_timeout(..)` win
over config.) The log says why an upgrade was abandoned:

```text
WARN rt_net: upgrade abandoned, still serving: the new process exited (exit status: 1) before accepting
```

Fix it, replace the binary again, and send `SIGUSR2` again.

### With systemd

```ini
# /etc/systemd/system/myapp.service
[Service]
Type=notify
NotifyAccess=all
ExecStart=/opt/myapp/bin/myapp
ExecReload=/bin/kill -USR2 $MAINPID
KillMode=mixed
Restart=on-failure
```

`systemctl reload myapp` then deploys. The server reports `READY=1` when it
accepts, and the new process tells systemd it is now the main process
(`MAINPID=`), which is why `NotifyAccess=all` is needed.

Socket activation works too: with a `myapp.socket` unit (`ListenStream=8080`),
the server takes the socket systemd passes instead of binding its own.

### What does not carry over

Memory. Shard-local caches, in-memory sessions and in-process rate-limit
counters start empty in the new process. Keep what must survive a deploy in
Redis, a database, or `kernway-persist`.

For a few seconds both builds accept, so a request can still be served by the
old build just after the new one is up. Changes in behaviour must tolerate that,
as in any rolling deploy.

### Upgrading from your own code

An app that handles its own signals, or wants an admin endpoint or a deploy
hook to trigger the upgrade, uses the pieces `run()` uses:

```rust,ignore
let app = KernwayApp::builder() /* … */ .build();
let upgrader = app.upgrader();
let shutdown = app.shutdown_handle();
std::thread::spawn(move || {
    // … when a deploy is requested:
    match upgrader.upgrade() {
        Ok(pid) => { println!("now served by {pid}"); shutdown.trigger(); }
        Err(e) => eprintln!("still serving: {e}"),
    }
});
app.run_until_shutdown()?;
```

### Releases with `kernway deploy` (KEP-0016)

The `kernway` command (crate `kernway-cli`) does the steps above over SSH. A
`deploy.properties` beside the project says what a release holds and where
it goes:

```properties
app.name       = myapp
app.include    = static, db          # `from:to` renames: crates/web/static:static
app.port       = 8080
app.check      = --check             # run in the new release before it is switched to
app.ready-path = /health
build.docker-image = rust:1-bookworm # build for Linux from any machine
group.prod.hosts = deploy@203.0.113.10, deploy@203.0.113.11
```

- `kernway build` writes `target/kernway/myapp-<version>+<git>.tar.gz`:
  `bin/`, the included paths, `manifest.toml` and `SHA256SUMS`.
- `kernway deploy prod` builds, then host by host: uploads, unpacks into
  `/opt/myapp/releases/<id>`, checks the sums, runs the preflight, swaps
  `current`, `systemctl reload` (the handover; the first time it installs the
  unit), and waits until `ready-path` answers `X-Release: <id>`. If it does
  not, `current` goes back and the rollout stops; the old process never
  stopped serving. Five releases are kept.
- `kernway rollback prod` hands over to the release before, the same way.
- `kernway releases prod` lists what each host holds.

Secrets live in `/opt/myapp/shared/env` on each host (the unit's
`EnvironmentFile`), never in the release.

### Where this does not apply

- **Containers.** The server is usually PID 1; when it exits the container
  stops. Deploy containers by starting the new one behind a load balancer and
  stopping the old one; the old one's graceful shutdown finishes its requests.
- **Windows.** Not implemented; `upgrade()` returns `Unsupported`.

## Docker

```dockerfile
FROM rust:1-bookworm AS builder
WORKDIR /app
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=builder /app/target/release/my-app /app
EXPOSE 8080
CMD ["/app"]
```

`SIGTERM` (what `docker stop` sends) stops the server gracefully: it stops
accepting, finishes in-flight requests, and exits.
