---
kep: 0015
title: Zero-downtime upgrade — hand the listening sockets to the next build
status: Accepted
created: 2026-12-05
decided: 2026-12-05
supersedes:
superseded-by:
---

# KEP-0015: Zero-downtime upgrade

## Summary

A running Kernway server can replace itself with a new build without refusing,
resetting or dropping a single connection. On `SIGUSR2` (or a call to
`Upgrader::upgrade`) it starts the program again — the same path, now holding
the new binary — and passes it the **listening sockets themselves**. The new
process adopts them, starts its shards, and reports that it accepts; only then
does the old process stop accepting, finish the requests it holds (its ordinary
drain) and exit. If the new process dies or is not accepting within a timeout,
it is stopped and the old one carries on as if nothing happened.

The same inheritance path takes sockets from systemd (`LISTEN_FDS`), and a
server under `Type=notify` reports `READY=1` and, after an upgrade,
`MAINPID=` of its successor.

## Motivation

Until now a deploy meant stop, then start. Between the two the port is closed:
clients get `connection refused`, and connections the kernel had queued but the
old process had not accepted are reset when its listener closes (documented in
`run_shards_with_shutdown`). Starting the new process first on the same port
(`SO_REUSEPORT`) narrows the gap but does not close it: each socket has its own
accept queue, and whatever sits in the old sockets' queues when they close is
reset. Under load that is a burst of failed requests on every deploy.

The usual answer is a reverse proxy or load balancer draining one instance
while another takes over. That works, and remains the answer for multi-machine
deployments, but a single-box service should not need one just to deploy.

Outcome: a client connecting nonstop through an upgrade sees no failure. The
end-to-end tests (`crates/rt-net/tests/upgrade.rs`, Linux and macOS) assert
it: four threads connecting in a tight loop, `SIGUSR2`, zero failed
connections, the old process exits 0, the answers switch to the new pid; a
`releases/v1`, `releases/v2`, `current` layout where the successor serves v2's
files after `current` moves; a successor that exits or never accepts leaves
the old server serving with no connection lost and no process left behind.

## Guide-level explanation

`KernwayApp::run()` installs the handler. To deploy:

```sh
cp target/release/myapp /opt/myapp/bin/myapp.new
mv /opt/myapp/bin/myapp.new /opt/myapp/bin/myapp   # atomic replace
kill -USR2 $(pidof myapp)                           # or systemctl reload myapp
```

The old process logs `upgrade: started … (pid N); waiting for it to accept`,
then `upgrade: pid N is accepting; this process stops accepting and drains`,
and exits once its in-flight requests are done (bounded by the drain timeout).
If the new build fails to start — a config error, a panic in a bean, a port it
cannot use — the log says `upgrade abandoned, still serving: …` and nothing
else changes; fix it and signal again.

Under systemd:

```ini
[Service]
Type=notify
NotifyAccess=all          # the successor reports MAINPID= itself
ExecStart=/opt/myapp/bin/myapp
ExecReload=/bin/kill -USR2 $MAINPID
KillMode=mixed
```

Optionally with socket activation (`myapp.socket` with `ListenStream=8080`):
the server takes the sockets systemd passes instead of binding its own.

What is *not* carried over: anything in memory. Shard-local caches, in-memory
sessions, rate-limit counters start empty in the new process. State that must
survive a deploy belongs in Redis, a database, or `kernway-persist`.

An application with its own signal handling uses the pieces directly:

```rust
let upgrader = app.upgrader();                // or rt_net::Upgrader::new()
let shutdown = app.shutdown_handle();
my_admin_endpoint(move || match upgrader.upgrade() {
    Ok(pid) => { shutdown.trigger(); Ok(pid) }
    Err(e) => Err(e),                          // still serving
});
```

## Reference-level explanation

**Handover (old process).** `ShardConfig::upgrades(upgrader)` makes
`run_shards_*` give the `Upgrader` a duplicate (`dup`, same socket) of every
listener once bound, and take it back when the shards stop accepting — so an
ordinary shutdown still closes the port. `Upgrader::upgrade`:

1. refuses if the server is not accepting, or another upgrade is in progress;
2. creates a pipe; spawns the program **as it was started** — `argv[0]` made
   absolute against the logical working directory (`$PWD` when it is the
   working directory), not resolved through symlinks — in that same logical
   directory, with the original arguments and environment. In a
   `current -> releases/<ver>` layout the successor is therefore the release
   `current` names at upgrade time, binary and files alike (`current_exe()`
   would have restarted the old release). Plus:
   - `KW_LISTEN_FDS=7,8,…` — the listener descriptors, kept open in the child
     only (close-on-exec cleared after `fork`, before `exec`);
   - `KW_READY_FD=n` — the pipe's write end;
   - `KW_UPGRADE_FROM=<pid>` — the variables count only in the direct child of
     that pid, so processes the successor starts later ignore them;
   - systemd's `LISTEN_FDS`/`LISTEN_PID`/`LISTEN_FDNAMES` removed;
3. waits for one byte on the pipe, up to `ready_timeout` (default 60 s). EOF
   (the child exited or closed it) or the timeout abandons the upgrade: the
   child gets `SIGTERM`, then `SIGKILL` after 5 s, and is reaped. A server
   that stops (`SIGTERM`) while a successor is still coming up stops that
   successor too, rather than leave it holding the port;
4. on the byte, returns the child's pid. The caller triggers shutdown.

**Takeover (new process).** The first `run_shards_*` in a process reads the
variables (`upgrade::plan`). Each descriptor must be an open, listening,
`SOCK_STREAM` TCP socket (`SO_TYPE`, `SO_ACCEPTCONN`) or the server refuses
to start — binding fresh sockets beside inherited ones would split the port.
(macOS cannot report `SO_ACCEPTCONN`; there the check is bound and
unconnected.) A refused descriptor is left open, untouched.
Each must listen on the configured port (port 0 takes whatever came). If fewer
sockets came than this platform wants (one per shard where `SO_REUSEPORT`
balances), the rest are bound beside them; if more came (the predecessor ran
more shards), they are dealt round-robin and a shard accepts on each in a task
of its own — a socket nobody accepts from would strand the connections the
kernel hashes to it.

**Readiness.** Each shard counts itself in once its listeners are registered
and `init` has run, immediately before its first accept. The last one writes
the byte and closes the pipe, and, when `NOTIFY_SOCKET` is set, sends
`READY=1` (plus `MAINPID=<self>` after an upgrade). The successor is accepting
from that moment: connections queued on the shared sockets are taken by
whichever process accepts first, and after the old process stops, by the new
one alone. No connection is refused at any point because the sockets never
close.

**Signals.** `rt_core::on_upgrade_request(f)` runs `f` on a thread of its own
for each `SIGUSR2`; requests during a running upgrade fold into one more run.
`KernwayApp::run()` wires it to `upgrade()` then `shutdown.trigger()`.

**Platforms.** Unix (Linux, macOS, BSDs). On Windows `supports_upgrade()` is
false, `upgrade()` returns `Unsupported`, and nothing is inherited; the
equivalent there is `WSADuplicateSocket`, not written.

Not specified here: carrying application state across; draining kept-alive
connections more gently than the existing drain does (an idle kept-alive
connection is closed at once, and a client that sends on it at that instant
retries as with any server restart); upgrading across a change of port.

## Drawbacks

- The successor is a child of the old process until the old one exits; then
  it is reparented (to init, or a subreaper). Supervisors that track the main
  pid need telling: systemd via `MAINPID=` (requires `NotifyAccess=all`).
  Supervisors without such a channel (runit, a bare `nohup`) lose track.
- Inside a container the server is usually PID 1: when it exits the container
  stops, successor included. Containers deploy by replacing the container
  behind a load balancer; this feature is for processes on a host.
- For up to `ready_timeout` two builds run side by side, with twice the memory
  and two sets of pools against the database.
- Two processes accept from the same sockets for a moment; whichever accepts a
  connection serves it. A request may therefore be served by the old build
  just after the new one reported ready. Deploys that change behaviour must
  tolerate both builds briefly, as with any rolling deploy.

## Rationale and alternatives

- **Rebind with `SO_REUSEPORT`, then stop the old process.** Simple, no
  descriptor passing, but each `SO_REUSEPORT` socket has its own queue and the
  old sockets' queued connections are reset when they close (Linux has no way
  to migrate them short of an eBPF `SO_REUSEPORT` program). Measurably lossy
  under load.
- **Pass sockets over a Unix socket (`SCM_RIGHTS`) to an independently
  started process** (Envoy hot restart, HAProxy `-x`). Lets a supervisor start
  the new process, so the pid stays the supervisor's child. More moving parts:
  a control socket, a protocol, a new process that must find the old one.
  Possible later as a second way in; the takeover side (adopting descriptors)
  is the same code.
- **Re-exec in place** (`execve` the new binary in the same pid). Keeps the
  pid, but there is no overlap: in-flight requests die with the old image, and
  a new build that fails to start leaves nothing serving.
- **Do nothing; recommend a proxy.** Still right for multiple machines. For one
  box it is a second program to run just to deploy the first.

## Prior art

- nginx: `SIGUSR2` starts the new binary with listeners in the `NGINX`
  environment variable; `SIGQUIT` to the old master once satisfied. Kernway
  folds the second step into the readiness pipe, so it is automatic and safe.
- Cloudflare `tableflip` (Go) and `shellflip` (Rust): parent passes
  descriptors to a child, waits for its readiness, then exits — the same shape
  as this KEP.
- systemd socket activation (`sd_listen_fds(3)`) and `sd_notify(3)`
  (`READY=1`, `MAINPID=`), adopted as they are.
- Envoy hot restart and HAProxy seamless reload pass sockets over a Unix
  domain socket; see the alternatives above.
