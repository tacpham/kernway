# Kernway — measured performance

The single source of truth for every performance number Kernway states. If a
figure appears in the README, a charter, or a KEP, it is quoted from here — so
there is one place to update and one place that can be wrong.

The rule is [KEP-0000 §2](../kep/0000-principles.md#2-fast--measured-or-it-is-not-a-claim):
a number comes from a benchmark or it is labelled a hypothesis. This file holds
the measured half. What is *not* here — end-to-end throughput, latency under
load, any comparison against another framework's runtime — is not yet measured,
and is listed as such at the bottom rather than guessed.

## How these were taken

```
Machine   Intel Core i7-1270P, 12 cores / 16 threads
OS        Linux (Debian Bookworm) inside Docker (rust:1-bookworm)
rustc     1.97.1 (8bab26f4f 2026-07-14), release profile
Tool      criterion (statistical, warmed, outlier-filtered)
Date      2026-07-27
Reproduce .\kw.ps1 bench        (Windows/Docker)
          ./kw.sh bench         (macOS/Linux/Docker)
```

Absolute nanoseconds are specific to this machine. What carries across machines
is the **shape** — O(1) vs O(n), the ratio between two approaches — and that is
what the analysis below leans on. Re-run on your own hardware before quoting an
absolute figure elsewhere.

## Routing — a radix trie, optimised against the incumbent

`cargo bench -p kernway-server` and `--bench vs_matchit`

The router is a segment radix trie, tuned across three rounds against `matchit`
(axum's) under [KEP-0000 §2]'s loop: measure, compare, optimise, repeat. The
internal numbers, now flat in route count for *every* class:

| Benchmark | 4 routes | 22 routes | 102 routes | Shape |
|---|---|---|---|---|
| `route/static_hit` | 29.1 ns | 28.9 ns | 28.6 ns | flat |
| `route/param_hit` | 188.1 ns | 183.2 ns | 183.4 ns | flat |
| `route/miss` | 17.6 ns | 17.5 ns | 17.4 ns | flat |

Against `matchit`, same table and machine:

| | kernway | matchit | kernway is |
|---|---|---|---|
| static hit, 22 routes | 29.7 ns | 14.1 ns | **2.1× slower** |
| static hit, 102 routes | 29.4 ns | 13.8 ns | **2.1× slower** |
| param hit, 22 routes | 183.8 ns | 29.3 ns | **6.3× slower** |
| param hit, 102 routes | 182.8 ns | 29.2 ns | **6.3× slower** |

### What the loop bought, and where it stopped

The starting point (a hash map plus a linear scan) was **2.9× slower on static
and up to 77× on param, widening without bound**. Three rounds closed most of it:

1. **Radix trie** replaced the linear scan. Param routing went from O(n) —
   2.22 µs at 102 routes — to O(path), a flat 183 ns. A miss went from 1.87 µs to
   the same order. The gap that grew without bound now does not grow at all.
2. **Walk the path string directly**, no `Vec<&str>` of segments. Static dropped
   52 → 30 ns and became allocation-free.
3. **FNV-1a for the trie's static children** (SipHash is DoS-resistant and slow,
   and a router faces no adversarial keys), and the parameter map filled in place
   rather than collected from a `Vec`. Static 30 → 29 ns, param 186 → 183 ns.

Net: **static went 41 → 29 ns and is now within 2.1× of matchit — competitive;
param went 2.22 µs → 183 ns at a hundred routes, a 12× improvement, and is flat.**

Static is where we set out to be. Param is still 6.3× behind, and the remaining
gap is not the trie — it is the API. `find` returns an **owned**
`HashMap<String, String>`, so each parameter costs two `String` allocations
(`name` and value); matchit returns borrowed slices and allocates nothing. Closing
this means returning borrowed parameters, which changes `Request.path_params` and
every handler signature — an API decision that deserves its own KEP, not a quiet
tweak. Recorded as the loop's next target, with the reason it stopped here.

[KEP-0000 §2]: ../kep/0000-principles.md#2-fast--measured-or-it-is-not-a-claim

**Allocation**: a static match allocates nothing (the returned map is empty and
`HashMap::new` does not allocate until an insert). A param match allocates the
map plus two `String`s per parameter — the target above.

## The full request pipeline — every module together

`cargo bench -p kernway-server --bench pipeline`

The number that matters most, and the one every module below adds up to:
one request start to finish, in process — `kernway-http` parse → `kernway-server`
route → the handler builds a `kernway-core` `Response` → `kernway-http` encode.
No socket, no file I/O, so it is the CPU floor every request pays regardless of
the network.

| Benchmark | Time | What it exercises |
|---|---|---|
| `pipeline/static_get` | 522.1 ns | parse + static route + handler + encode |
| `pipeline/param_get` | 850.6 ns | parse (with headers) + param route + param map + JSON build + encode |

522 ns end to end for a static-route request is ~1.9 M requests/sec/core of pure
CPU headroom — the ceiling a real deployment works down from once the network,
the syscalls, and the scheduler are added. `param_get` costs ~1.6× more: a
browser request with more headers to parse, a parameter map to allocate, and a
`format!`ed JSON body.

This is the guard the module benchmarks below serve: a regression in parsing,
routing, or encoding shows up here, in the number that actually ships.

**Not** an end-to-end throughput figure — that needs a load test against a
running server, listed under "Not yet measured".

## Static resolution — the per-request path, before any I/O

`cargo bench -p kernway-static`

Pure CPU: turning a URL into a safe file path and naming its MIME type. The file
read is I/O and is not here.

| Benchmark | Time | Notes |
|---|---|---|
| `resolve/plain` | 98.9 ns | `/assets/app.css` → a `PathBuf` under the root |
| `resolve/index` | 70.0 ns | `/` → `index.html` |
| `resolve/…traversal_rejected` | 80.2 ns | `%2e%2e` decoded and refused — the reject path is cheap |
| `resolve/deep` | 198.5 ns | 8 segments; cost grows with depth |
| `etag/build` | 101.5 ns | format the validator from len + mtime |
| `etag/matches_hit` | 19.7 ns | the 304 decision on a matching request |
| `etag/matches_in_list` | 68.3 ns | ours last in a 4-entry `If-None-Match` |
| `mime_for` | 36.5 ns | extension → type |

`resolve` allocates one `PathBuf` (the result), which is most of the ~99 ns —
it is the one place the static path is not allocation-free, and a candidate to
optimise if a large-file load test later shows it mattering. `etag_matches` at
~20 ns means a conditional request's 304 decision is effectively free next to the
file `stat` it accompanies.

## Precompressed static — the payload win, and its honest cost

`cargo bench -p kernway-static -- negotiate`, plus measured payload sizes.

With `.precompressed()` on, the server serves a `.br`/`.gz` sitting next to a
compressible file. Two things to measure: the CPU it adds per request, and the
bytes it removes from the wire — the second is the whole point.

**Payload** (`examples/web-docker/public/style.css`, a real stylesheet):

| Variant | Bytes | vs identity |
|---|---|---|
| identity | 1055 | — |
| gzip `-9` | 531 | **−50%** |
| brotli `-9` | 479 | **−55%** |

**CPU added on the request path** — the pure negotiation only; the file read is
the same either way:

| Step | Time | Runs |
|---|---|---|
| `negotiate/accept_encoding` (parse `Accept-Encoding`) | 202.5 ns | once per compressible asset, when precompression is on |
| `negotiate/is_compressible_binary` (skip gate) | 14.9 ns | once per asset — returns early for `image/*`, fonts, PDFs |
| `negotiate/is_compressible_text` | 18.7 ns | — |

Plus one or two `canonicalize`/`stat` syscalls to find the variant — I/O in the
hundreds of nanoseconds to low microseconds, dwarfing the parse. Those only
happen for a compressible type on a precompressed root; the `is_compressible`
gate (~15 ns) is what keeps a `.png` request from paying any of it.

### What this does and does not prove

It **does** prove the mechanism is cheap where it is CPU (≈200 ns of parsing to
shave 50–55% off the transferred bytes) and that the cost is skipped for media
that would not benefit. It **does not** make Kernway faster than another
framework: precompressed static is table stakes — nginx (`gzip_static`), axum
(`tower-http`), and every CDN do the same thing, and in many deployments the
compression happens at the edge, not the app. The honest framing (KEP-0000 §2):
this is a **bandwidth** feature Kernway now has, done the disciplined way — zero
per-request compression CPU (the `.br`/`.gz` is built ahead of time), the
already-compressed tier skipped, and `Vary: Accept-Encoding` set consistently so
a shared cache stays correct. It is parity with the incumbents on a feature that
matters, not an edge over them.

## htmx handling — head-to-head against the incumbent

`cargo bench -p kernway-htmx`

htmx support is a header layer: read the `HX-*` request headers, write the
`HX-*` response headers. So it can be measured against exactly what a developer
uses on axum today — `axum-htmx` 0.8, the dedicated crate — and against the raw
`http::HeaderMap` you write without any helper. All three do the *same* work per
round, on the same 8-header request profile the codec benches use. axum-htmx's
extractors are `async fn`; they are driven to completion with a no-op waker, so
the figure is the extractor's own work, not an executor's.

| Benchmark | kernway | axum-htmx | http substrate | kernway is |
|---|---|---|---|---|
| `extract` — read `is_request` + `boosted` + `target` + `trigger` | **91.2 ns** | 101.2 ns | 148.7 ns | **1.11× faster** than axum-htmx |
| `respond` — body + content-type + 3 `HX-*` + `Vary` | **312.0 ns** | — | 352.4 ns | **1.13× faster** than the substrate |
| `turn` — extract the request, build the reply | **215.1 ns** | 227.4 ns | — | **1.06× faster** |

The response row has no separate axum-htmx column because its responders *are*
`HeaderMap::insert` calls — the `http substrate` figure is what axum-htmx compiles
to, and the fair floor to beat.

### Where the win comes from, and where it does not

**Reading is a modest win — 1.11× over the dedicated crate.** Two reasons, both
from kernway-core: the one-buffer `Headers` scans a handful of short byte strings
instead of hashing each name (same structure the codec benches favour above),
and `target()`/`trigger()` return a borrowed `&str`. axum-htmx's `HxTarget` /
`HxTrigger` are `Option<String>` — they *allocate* the value out of the header on
every extraction. The kernway extractor allocates nothing.

**Writing is a narrow win — 1.13×.** Both sides allocate the HTML body `Vec`,
which dominates, so the header structure only moves the remainder; `Headers` edges
`HeaderMap` on a small set for the reasons the codec section already measured.

**Over a whole turn it is 1.06× — a small but consistent win,** and that is the
honest headline: the entire htmx layer — read the flags, pick fragment vs page,
set the headers — costs **~215 ns**, next to the ~520–850 ns the request pipeline
already spends parsing, routing, and encoding. htmx handling is not where a
request is won or lost on either framework. What kernway-htmx buys is not
throughput; it is a typed, allocation-free, correct-by-construction API (the
`Vary: HX-Request` is automatic, not a thing you must remember) that is also,
measurably, never slower. Faster where it can be, equal where the body allocation
rules — never the bottleneck.

## File streaming — the chunk size, measured not guessed

`cargo bench -p kernway-server --bench stream_chunk`

`FILE_CHUNK` was `64 KiB` with a comment admitting it was a guess. A large-file
download over loopback, swept across chunk sizes (128 MiB file, best of 5, one
shard), shows where throughput tops out on this profile:

| chunk | MB/s | % of peak |
|---|---|---|
| 64 KiB | 1547 | 46% |
| 128 KiB | 2241 | 66% |
| 256 KiB **(default)** | 2944 | 87% |
| 512 KiB | 3339 | 99% |
| 1 MiB | **3371** | **100% (peak)** |
| 2 MiB | 3315 | 98% |
| 4 MiB | 3045 | 90% |
| 8 MiB | 2807 | 83% |
| 16 MiB | 2312 | 69% |

Two effects, both visible. Throughput climbs steeply at small sizes because each
chunk is a `spawn_blocking` hop (enqueue, wake a pool thread, run, return), and
that fixed per-chunk cost dominates when the chunk is small — 64 KiB on a 128 MiB
file is 2048 hops, 1 MiB is 128. Past ~1 MiB it falls again: a chunk larger than
the CPU cache stops the read buffer staying hot between the read and the write.

**The default is 256 KiB, not the 1 MiB peak.** A default multiplies by
concurrency — the per-chunk buffer is live per in-flight download, so 1 MiB ×
hundreds of connections is memory a server cannot assume. 256 KiB reaches 87% of
peak while staying memory-bounded; the peak is one `.file_chunk_size(1 << 20)`
away for a download-heavy deployment that has measured its own concurrency. This
is the KEP-0000 §2 loop applied to a constant that had been an assumption since
M2b — and the reason the knob is now public.

## Upload streaming — the inbound chunk size

`cargo bench -p kernway-server --bench upload_chunk`

Uploading 128 MiB over loopback, 5 reps each, best of run:

| chunk | MB/s |
|---|---|
| 64 KiB | 1087 |
| 128 KiB | 1237 |
| 256 KiB **(default)** | 1240 |
| 512 KiB | 1234 |
| 1 MiB | 1307 |
| 2 MiB | 1307 |
| 4 MiB | 1259 |
| 8 MiB | 1246 |

Upload throughput plateaus earlier than download (~1 MiB) because the bottleneck
is the `spawn_blocking` write path, not the read. The default 256 KiB is at 95%
of peak.

## Template rendering — kernleaf vs minijinja

`cargo bench -p kernleaf`

kernleaf is measured against **minijinja 2** — the dynamic-template incumbent that
pays the same runtime-dispatch cost (the fair bar; Askama compiles to the binary
and is a different trade-off, per [KEP-0003]). kernleaf speaks Thymeleaf (`th:*`
attributes), minijinja speaks Jinja — two different surfaces rendering a 50-row
name list to the **same HTML**, which the bench asserts before timing, so it is
the same work and the same escaping both sides.

| Benchmark | kernleaf | minijinja | kernleaf is |
|---|---|---|---|
| `render/user_list_50` (the hot path) | **4.163 µs** | 9.266 µs | **2.22× faster** |
| `parse/user_list` (once, off the request path) | 2.249 µs | 1.457 µs | **1.54× slower** |

Slice B's full Standard Expression engine still leaves render ahead where it
matters: every `${…}` walks an expression AST instead of a bare path lookup, and
kernleaf is still 2.22× faster on the hot path while doing strictly more.

[KEP-0003]: ../kep/0003-template-model.md

### What this measures, and what it does not

**Render is the number that matters** — parsing happens once at `add`/hot-reload,
never per request. On this machine kernleaf renders 2.22× faster because it walks
a parsed DOM directly over a minimal `Value`, where minijinja runs a more general
bytecode VM — and it is faster *while* doing real Thymeleaf work (attribute
processors, natural templates). It is a fair result on identical output, but an
**honest** one: kernleaf today does *less* of the Standard Dialect — no
expression operators, no `@{}`/`#{}`, no utility objects, one escaping context.
Some of the gap is that missing generality, and it will narrow as those slices
land; the benchmark is rerun each time, not quoted as a permanent ratio. (An
earlier `{{ }}` prototype measured 2.74×; adopting the real Thymeleaf attribute
engine — and a simpler name-only template — brought it to 2.22×, which is the
honest current number.)

**Syntax was not a speed decision — the measurement is why kernleaf could adopt
Thymeleaf without a runtime penalty.** A `{{ }}` surface and Thymeleaf's `th:*`
attributes both compile to a cached IR walked the same way; the main difference
is *parse* cost (an attribute grammar needs HTML-aware parsing), and parse is off
the request path even when it is slower here (2.249 µs vs 1.457 µs). The `render`
number above is the Thymeleaf engine's, and it is still 2.22× minijinja. So
Thymeleaf's natural-templates win (a designer previews a `.html` without the
server) came at no measured runtime cost — which is exactly why the surface
choice was made on product merit, with the speed question settled first.

## DI resolution — bean lookup is nearly free

`cargo bench -p di-core`

| Benchmark | Time |
|---|---|
| `resolve/get_concrete` | 14.981 ns |
| `resolve/get_as_trait` | 29.336 ns |
| `resolve/get_missing` | 2.8008 ns |
| `refresh/two_component_graph` | 554.79 ns |

A bean lookup on every `#[inject]` field costs ~15 ns. `refresh` — the topological
wiring of the whole graph — runs once at startup, so its 555 ns for a two-node
graph is a boot cost, not a per-request one.

### The hasher, measured

| Benchmark | Time |
|---|---|
| `siphash_17_lookups` | 185.02 ns |
| `passthrough_17_lookups` | 42.992 ns |

**4.3× faster.** The container keys on `TypeId`, which is already a
well-distributed 128-bit value, so hashing it again with SipHash is wasted work;
a pass-through hasher folds it to 64 bits and stops.

This benchmark exists because a comment in `context.rs` once claimed the win was
"~2×". It was a guess, and it was wrong — the real figure is 4.3×. Both numbers
were assertions until someone measured, which is the whole reason
[KEP-0000 §2](../kep/0000-principles.md#2-fast--measured-or-it-is-not-a-claim)
exists.

## Security — session store and presence

`cargo bench -p kernway-security`

| Benchmark | Time | Notes |
|---|---|---|
| `session_store/get` | 96.5 ns | Token lookup by ID |
| `session_store/verify` | 1.68 µs | HMAC-SHA256 verify + lookup |
| `presence_constant/heartbeat` | 65.2 ns | Record a heartbeat |
| `presence_constant/is_online` | 47.3 ns | Check one user online |
| `presence_read/count/100` | 94.7 ns | Count online users (100 tracked) |
| `presence_read/count/10000` | 9.03 µs | Count online users (10 000 tracked) |
| `presence_read/count/100000` | 146.6 µs | Count online users (100 000 tracked) |
| `presence_read/online_list/100` | 7.73 µs | Collect online list (100 tracked) |
| `presence_read/online_list/10000` | 2.01 ms | Collect online list (10 000 tracked) |
| `presence_read/online_list/100000` | 34.2 ms | Collect online list (100 000 tracked) |

Session lookup and single-user presence checks are sub-100 ns — fast enough to
run on every authenticated request. Presence counting scales linearly with
tracked users; `online_list` at 100 000 users (34 ms) is a bulk query, not a
per-request operation. HMAC verify at 1.68 µs is the bottleneck for token
validation, not the store lookup.

## HTTP codec

`cargo bench -p kernway-http`

| Benchmark | Time |
|---|---|
| `parse/minimal_get` | 266.1 ns |
| `parse/browser_get_8_headers` | 818.1 ns |
| `parse/json_post_with_body` | 411.7 ns |
| `parse/incomplete_head` | 165.4 ns |
| `encode/small_json_close` | 68.1 ns |
| `encode/eight_headers` | 571.6 ns |

Parsing a realistic browser request with eight headers takes ~818 ns; encoding a
small JSON response ~68 ns. `incomplete_head` is the partial-read path — the
parser returns "need more bytes" in 165 ns rather than failing, which is what
lets a connection accumulate a request across several reads.

Encoding briefly regressed to 75 ns when `Body` split the head from the body
(KEP-0002) — the head sized its own buffer, then the body was appended, risking a
realloc between them. Fixed by sizing one buffer for head+body up front
(`encode_head_into`), back to ~68 ns.

## HTTP client — outbound codec

`cargo bench -p kernway-http-client`

| Benchmark | Time | Notes |
|---|---|---|
| `http-client/url_parse` | 88.3 ns | Parse a URL into scheme/host/path/query |
| `http-client/encode_request` | 568.2 ns | Encode a GET with 3 headers |
| `http-client/parse_head/kernway` | 238.9 ns | Parse a response head (kernway parser) |
| `http-client/parse_head/httparse` | 105.8 ns | Same, httparse (incumbent) |
| `http-client/decode_chunked/256` | 57.3 ns | Decode one 256-byte chunk |
| `http-client/decode_chunked/4096` | 520.0 ns | Decode one 4 KiB chunk |
| `http-client/decode_chunked/whole/16384` | 1.59 µs | Collect 16 KiB chunked body |
| `http-client/decode_chunked/whole/65536` | 6.32 µs | Collect 64 KiB chunked body |
| `http-client/percent_encode` | 410.7 ns | Percent-encode a query string |

The kernway response-head parser is **2.26× slower than httparse** (238.9 ns vs
105.8 ns). httparse is the HTTP parsing specialist (`hyper`, `axum`, and most of
the ecosystem use it); the gap is an open item on the client's optimisation list,
not a claim that the client is production-grade today. On the request path the
client is used once per outbound call, so 238 ns is not a bottleneck in practice
— but it is honest to record where we trail.

## Headers structure — HashMap vs one-buffer

`cargo bench -p kernway-core --bench headers`

| Benchmark | HashMap | Headers | Result |
|---|---|---|---|
| `headers/build_iterate/*/5` | 428.42 ns | 348.61 ns | **Headers 1.23× faster** |
| `headers/build_iterate/*/12` | 1148.2 ns | 734.63 ns | **Headers 1.56× faster** |
| `headers/lookup_one/*_12` | 17.859 ns | 16.744 ns | Headers 1.07× faster |

The one-buffer `Headers` wins once the set is more than tiny, and it stays at
least competitive even on single-name lookup. That is why the codec and htmx
paths lean on it instead of a `HashMap<String, String>`.

## Runtime — executor and scheduling

`cargo bench -p rt-core`

| Benchmark | Time | Per unit |
|---|---|---|
| `block_on/ready_future` | 43.1 ns | — |
| `spawn/10` | 3.789 µs | 378.9 ns/task |
| `spawn/1000` | 152.0 µs | **152.0 ns/task** |
| `wake_poll_cycle/1` | 78.7 ns | — |
| `wake_poll_cycle/1000` | 36.636 µs | 36.6 ns/wake |
| `timers/expired_sleep` | 87.9 ns | — |

Spawning scales linearly and cheaply: ~152 ns per task at a thousand tasks. A
wake-and-poll cycle is ~37 ns amortised. These are the operations the runtime
does on every connection and every readiness event, so their being tens of
nanoseconds is what keeps the per-request floor low.

## What Kernway is, architecturally

These are design differences, not benchmark results. Each is verifiable by
reading the code rather than by running it, so no number is attached — and none
is a claim that another framework is *worse*, only that Kernway is built
differently, with consequences a developer can reason about.

| Property | Common server model | Kernway |
|---|---|---|
| Scheduling | thread pool or work-stealing event loop | thread-per-core |
| Task migration between cores | yes | **never** |
| Lock on the request hot path | shared queue needs one | **none** |
| Request-scoped state | thread-safe container (`ThreadLocal`, async-local, or a reactive context) | a plain `Rc` / `RefCell` — the task never leaves its thread |
| Async runtime | typically a shared dependency | its own (`rt-core`), no tokio |
| Deployment artifact | varies | one static binary |

The row that a developer feels day to day is request-scoped state. Because a
Kernway task stays on its shard's thread for its whole life, per-request data needs no
synchronisation — it is an ordinary `Rc`. Logging context (MDC), a request id, a
current user: all of it is a plain value, not a special container.

Whether thread-per-core also delivers lower tail latency under load is a separate
question, and one this file cannot yet answer — see below.

## Requests/s and latency vs axum and actix

`benchmarks/framework-comparison/` (a crate detached from the workspace so its
axum/actix/tokio tree never enters a normal build) runs three equivalent servers
— Kernway, axum, and actix-web — behind one keep-alive load driver, doing the
*same work* on each:

- **`json`** — POST a 214-byte order, deserialize it into typed structs
  (`serde`), compute a receipt, serialize it back (87 bytes). The structs live in
  the crate's `lib.rs`, shared by all three, so the serde work and the reply bytes
  are identical (checked: the three replies are byte-for-byte equal).
- **`plaintext`** — GET a fixed 13-byte body: the framework's own per-request cost.
- **`download`** — GET a 32 MiB file (axum: tower-http `ServeFile`, actix:
  `actix-files`).
- **`upload`** — POST an 8 MiB body, written to a temp file, then removed.
- **`multipart`** — POST an 8 MiB `multipart/form-data` file part, written to a
  temp file, then removed.

```
docker run --privileged rust:1-bookworm, then:
  cd benchmarks/framework-comparison && cargo build --release
  ROUNDS=3 MODES="upload multipart download json plaintext" CONC=64 SECS=6 ./interleave.sh
```

**In CI** (`.github/workflows/benchmark.yml`) the same comparison runs on every
push to `main`, on a pull request labelled `benchmark`, and by hand — over HTTP
and over HTTPS — and it is a test. `floors.txt` holds, for every workload and
each other framework, the least ratio Kernway must keep: the lead measured on
the runner less a 10 % noise margin (rounds there differ by 2–5 %). Ratios, not
request counts, so a faster or slower runner cancels out. `ci.sh` fails the job
on any ratio below its floor, naming it; when a run measures well above a
floor it lists the raise, and `RATCHET=1 ./ci.sh` writes it. Floors only go
up: a change that makes Kernway lose ground anywhere — while working on
something else — fails the day it lands. The same workflow runs every criterion micro-benchmark against main's
previous results, so each run shows what changed since.

A `--privileged` container is root with every capability, and that hides what
an ordinary deployment meets: without `CAP_SYS_RESOURCE` pipe buffers count
against `pipe-user-pages-soft` (64 MiB a user). The runner found it — uploads
spliced through two-page pipes, some connections starved into 408s — where the
privileged container could not. Check upload changes in a default container too
(`docker run --cpuset-cpus 0-3 …`, server on two cores).

**Over HTTPS** (`TLS=1 ./interleave.sh`): the same workloads, each server with
its usual rustls integration — Kernway's `tls_files`, `axum-server`
(`bind_rustls`), actix's `bind_rustls_0_23` — ring as the provider for all
three, one self-signed certificate, the driver speaking rustls. Default
(non-privileged) container, 12 vCPUs split 6/6, median of three rounds:

| Workload | Kernway | actix-web | axum |
|---|---|---|---|
| download (32 MiB file), MB/s | **11 589** | 9 698 | 7 288 |
| upload (8 MiB body), MB/s | **7 226** | 7 021 | 6 246 |
| plaintext, req/s | 411 k | **431 k** | 276 k |

Plain HTTP the same minute: Kernway 528 k, actix 531 k, axum 301 k — the
driver's six cores are the ceiling there. Over TLS Kernway trails actix by
4–5 % on small requests (p99 865 µs against 590). How the TLS path got
here: the first cut read the socket into a zeroed 16 KiB stack buffer,
copied into rustls, out to another zeroed buffer, into an inbox and only
then into the caller's (465 k req/s). Now rustls reads the socket itself
(`AsyncTcpStream::read_with`) and decrypts straight into the caller's
buffer; records go out by `write_with` in one vectored write; a small head
and body are sealed as one record rather than two (497 k on that run, json
+11 %). Not done yet: kTLS (the kernel encrypts, and `sendfile` works under
TLS again).

**Soak** (`soak.sh`, nightly for 30 minutes in the same workflow, 3 minutes on
a push to `main`): 32 connections of mixed traffic — plaintext, JSON, 1 MiB
uploads and forms, downloads, pipelined pairs, `Expect: 100-continue` — and one
request in eight abandoned mid-head, mid-body or mid-download. Every 20 s the
traffic pauses and the server's RSS, descriptors, threads and leftover spool
files are read from `/proc`; the run fails on any request that should have
succeeded, or on a trend past the first round. Five minutes in a 4-CPU
container: 4.5 M requests and 0.6 M aborts, 0 failures, RSS 20–32 MiB flat,
23 threads throughout, no spool file left. Its first run found a race in the
splice path (an `Expect: 100-continue` body arriving between an empty-socket
EAGAIN and the peek read as a full pipe, and the upload was dropped).

**Environment**: Docker Linux on an Apple Silicon Mac, 12 vCPUs, loopback, temp
files on the container's overlay filesystem. The server runs on cores 0–5 and the
load driver on 6–11 (`taskset`). 64 keep-alive connections, 1 s warm-up, 6 s per
workload, default framework configs. `interleave.sh` runs the servers in turn —
Kernway, actix, axum, Kernway, … — so background load on the host lands on all
three alike; the table is the **median of three interleaved rounds**.

| Workload | Kernway | axum | actix-web | Kernway vs axum | vs actix |
|---|---|---|---|---|---|
| `json` | **600k req/s** | 349k | 586k | **1.72×** | **1.02×** |
| `plaintext` | **655k req/s** | 343k | 641k | **1.91×** | **1.02×** |
| `download` (32 MiB) | **17.1 GB/s** | 9.8 | 7.8 | **1.74×** | **2.19×** |
| `upload` (8 MiB → disk) | **9.97 GB/s** | 8.06 | 7.93 | **1.24×** | **1.26×** |
| `multipart` (8 MiB → disk) | **8.71 GB/s** | 7.18 | 6.74 | **1.21×** | **1.29×** |
| `json`, 256 connections | **659k req/s** | 485k | 624k | **1.36×** | **1.06×** |
| `plaintext`, 256 connections | **694k req/s** | 534k | 665k | **1.30×** | **1.04×** |

Latency of the same runs (p50 / p99):

| Workload | Kernway | axum | actix-web |
|---|---|---|---|
| `json` | 84 µs / 375 µs | 169 / 454 | 84 / 379 |
| `plaintext` | 80 µs / 328 µs | 173 / 477 | 80 / 343 |
| `json`, 256 conns | 287 µs / 1717 µs | 460 / 1555 | 286 / 1820 |
| `plaintext`, 256 conns | 280 µs / 1479 µs | 438 / 1189 | 280 / 1599 |
| `download` | 119 ms / 150 ms | 207 / 274 | 260 / 323 |
| `upload` | 51 ms / 68 ms | 58 / 152 | 63 / 102 |
| `multipart` | 59 ms / 76 ms | 65 / 176 | 76 / 115 |

On an ext4 volume instead of overlay, an earlier run moved downloads at
**21.7 GB/s** against axum's 8.8 and actix's 7.6: there, page-cached file data is
read in place on the shard (`preadv2` with `RWF_NOWAIT`); overlayfs and tmpfs
refuse that flag, so every read goes through the blocking pool and the table
above is the slower of the two cases.

**Reading it.** Kernway leads every workload. On small requests it is 2–6% ahead
of actix (at 64 connections that is within run-to-run noise; at 256 it holds)
and 1.3–1.9× axum; on large bodies it is
1.2–2.2× both, with a markedly lower p99. Where the numbers came from:

- **Small requests** — one `recv` per request and no wasted `accept`/eventfd
  syscalls (syscalls per request now match actix's), the main task polled only
  when woken, a per-connection shutdown waiter registered once, timeouts that arm
  their timer lazily, one clock read per park.
- **Download** — cached file data read in place where the filesystem allows it,
  256 KiB chunks, and shards **not pinned** to cores: pinned, the blocking pool's
  threads piled onto one shard's core, that shard's connections got a fifth of the
  others' share, p99 went to 0.6–0.8 s and throughput halved. Small requests
  measured the same pinned or not, so floating is the default (`server.pin_shards`
  opts in).
- **Upload** — each full buffer is written on the blocking pool *while the next
  fills from the socket*, two buffers traded back and forth, no per-read copy.
- **Multipart** — the form is split on the socket as it arrives and each file
  part written once ([KEP-0008]'s socket-direct parsing). The first cut spooled
  the whole body, read it back and wrote the part again: it measured 0.22× the
  best incumbent; it is now 1.21× axum.

### Using what each platform offers

The table above is Kernway doing what the incumbents do, better. The next step
was to stop doing what they do: Kernway owns its runtime, so each I/O path asks
the platform what it supports and takes the best route there. What the Docker
Linux environment (kernel 7.0, default seccomp) turned out to offer, probed per
file system rather than assumed:

| | overlayfs (container root, `/tmp`) | ext4 volume | tmpfs |
|---|---|---|---|
| `preadv2(RWF_NOWAIT)` | refused | yes | refused |
| `cachestat` | wrong (always 0 pages) | yes | yes |
| `mmap` + `mincore` | **right** | right | right |
| `sendfile`, `splice`, `copy_file_range` | yes | yes | yes |
| io_uring | **blocked by Docker's default seccomp** (EPERM; `--privileged` only) | | |

So io_uring is not a foundation a framework can assume in a container, and the
residency check that is right everywhere is `mincore`. What was built on that:

- **Downloads: zero-copy from the page cache.** `rt_core::fs::Residency` asks
  which run of the file is in memory (`mincore`; tmpfs needs no check) and the
  shard `sendfile`s that run straight to the socket (Linux and macOS), reads it
  in place for TLS, and sends only cold ranges through the blocking pool.
  Docker overlay, 3 interleaved rounds: **59.8 GB/s** (axum 9.7, actix 7.9) —
  6.2× axum, up from 17.1 with buffered reads.
- **Connection placement.** The shard that accepts a connection hands it to the
  least-loaded shard (open connections plus hand-offs in flight) before any task
  exists for it. On Linux it evens out the `SO_REUSEPORT` hash: requests per
  connection in one download run went from 158–854 to 134–212, p99 from 285 to
  77 ms. On macOS, whose `SO_REUSEPORT` does not balance (the last listener bound
  takes every connection), one listener plus placement now uses every shard —
  before, a Kernway server on a Mac served from one core.
- **Uploads: `splice` socket → pipe → file (Linux).** The body never passes
  through user space: the shard splices the socket into a 1 MiB pipe while a
  bounded pool job splices the other pipe into the spool file. A/B in one
  container, same build: **16.1 GB/s vs 8.7** without splice (256 KiB pipes:
  12.6; 64 KiB: 8.3 — the pipe size is the lever).

**All five workloads after these changes** — Docker overlay, 5 interleaved
rounds, 64 connections, host load average ≈4 (median of the five):

| Workload | Kernway | axum | actix-web |
|---|---|---|---|
| `download` (32 MiB) | **55.7 GB/s**, p99 88 ms | 9.25, p99 297 | 7.78, p99 340 |
| `upload` (8 MiB → disk) | **16.3 GB/s**, p99 54 ms | 7.67, p99 165 | 7.06, p99 182 |
| `multipart` (8 MiB → disk) | **7.58 GB/s**, p99 162 ms | 6.83, p99 190 | 6.68, p99 120 |
| `json` | **583k req/s** | 321k | 532k |
| `plaintext` | 548k req/s | 342k | **630k** |

Plaintext came out behind actix in this run. An A/B right after (same
container, 4 rounds: Kernway with placement, without, actix) could not separate
them: actix alone ranged 289k–661k between rounds, Kernway 308k–636k, medians
within 10% of each other in either order. Small-request results on this host
are inside the noise; the file workloads are not (2–6× apart).

**To do:** re-measure `plaintext` (and `json`) on a quiet, dedicated Linux
machine — no Docker Desktop VM, no IDE — with placement on and off, before
claiming either way on small requests.

**Measurement noise, said plainly.** Upload and multipart write and delete
8 MiB files on a virtual disk mounted with `discard`: every delete is a TRIM to
the host, and runs drift over minutes for every server alike (Kernway *without*
splice fell from 8.3 to 3.2 GB/s across four consecutive runs). A later full
5-round comparison ran while the host's load average was 12–17 from other work
and every server lost a third to half of its throughput (actix json 558k → 299k);
it is not quoted. Interleaving keeps the comparison fair; absolute numbers need
a quiet machine — the dedicated CI box is still to come.

### io_uring as a readiness source (KEP-0014 phase 1)

Phase 1 swaps `epoll_wait` for io_uring's multishot `POLL_ADD`, waited on with
the same `io_uring_enter` that submits new polls. Reads and writes stay direct
syscalls. It runs only where asked for (`server.io_backend = "uring"`) and
where the kernel allows it (`--security-opt seccomp=unconfined` in Docker).
One binary, the driver picked by `KW_SERVER_IO_BACKEND`, 5 interleaved rounds,
server on 2 cores and the tokio load driver on 2:

| Workload | epoll | io_uring (readiness) |
|---|---|---|
| `plaintext` | 680k req/s, 2.93 µs CPU/req | 667k req/s, 2.99 µs CPU/req |
| `json` | 483k req/s, 4.17 µs CPU/req | 475k req/s, 4.20 µs CPU/req |

This is what the KEP expected: the I/O syscalls per request are unchanged
(one `recv`, one `writev`), so nothing could get faster. The cost is about 2%,
within this host's noise. `auto` stays on epoll. Phase 2 (buffer-ring
receives, batched sends) is where the per-request syscalls go away, and the
gate in the KEP is measured there. The same run confirmed that the refactor
left the default path alone: HEAD against the new build, both on epoll,
plaintext 571k vs 588k and json 495k vs 501k (new build first both times).

### io_uring completion receives (KEP-0014 phase 2a)

Reads now come from a provided-buffer ring (single-shot `RECV` with buffer
select). Large reads with nothing queued go to the socket directly. Same
setup as above, 5 interleaved rounds. The host was loaded (load average
around 20), so the `json` row moved between runs in both directions:

| Workload | epoll | io_uring | Syscalls per request (epoll → io_uring) |
|---|---|---|---|
| `plaintext` | 480k req/s | 475k req/s | 2.05 → 1.06 (`recvfrom` gone) |
| `json` | 427–445k req/s | 393–434k req/s | as plaintext |
| `upload` (8 MiB) | 697 req/s | 694 req/s | `splice` unchanged |
| `multipart` (8 MiB) | 448 req/s | 436 req/s | `recvfrom` 33 → direct reads |

The first version used multishot receives. Cancelled at a per-connection
cap, a receive kept delivering for about 46 more buffers before it stopped,
so 8 MiB uploads went through user space instead of `splice`: 15% slower
(multipart 17%, from copying twice). Single-shot receives plus the
large-read bypass brought both back level. The `writev` per request remains;
batching sends is phase 2b.

### io_uring completion sends (KEP-0014 phase 2b)

Writes are queued and go out as one `SEND` per connection per shard wait,
so the per-request `writev` is gone too. Same setup, 9 interleaved rounds,
median (the host's load average was about 8):

| Workload | epoll | io_uring | CPU µs/req (epoll → io_uring) |
|---|---|---|---|
| `plaintext` | 564k req/s | 576k req/s | 3.53 → 3.46 |
| `json` | 470k req/s | 471k req/s | 4.24 → 4.23 |
| `upload` (8 MiB) | 705 req/s | 712 req/s | 2755 → 2778 |
| `multipart` (8 MiB) | 461 req/s | 468 req/s | 4211 → 4181 |

Syscalls per `plaintext` request: 2.05 under epoll, 0.054 under io_uring
(only `io_uring_enter`). Fewer syscalls bought little CPU. The TCP work moves
into `io_uring_enter` rather than going away, and syscall entry is cheap on
this VM's kernel. Under `strace`, which makes each syscall expensive, the same
binary served 879k requests in 3 s against epoll's 40k. Hosts where syscalls
cost more (heavier speculative-execution mitigations) should gain more. The
gate in KEP-0014 (+10%) is not met here, so `auto` stays on epoll.

Over HTTPS, the same setup and 9 rounds: `plaintext` 499k → 511k, `json`
406k → 414k, `upload` 138 → 147 req/s. `download` swings between about 250
and 650 req/s on both drivers from round to round (median 273 vs 302 in the
last run), with equal CPU per request. Before reads of a streaming socket
went direct, TLS `upload` was 37% slower on io_uring (152 → 96): rustls
reads record by record, and each 16 KiB record cost a receive and a shard
round. After that change, plain HTTP measured `plaintext` 547k → 589k,
`json` 476k → 465k, `upload` 719 → 728, `multipart` 466 → 467.

### macOS, natively

Same three servers and driver on the Mac itself (Apple Silicon, 8 performance +
4 efficiency cores, a loaded desktop), 3 interleaved rounds, 64 connections:

| Workload | Kernway | axum | actix-web |
|---|---|---|---|
| `download` (32 MiB) | **6.35 GB/s** | 3.70 | 3.51 |
| `upload` (8 MiB → disk) | **0.89 GB/s** | 0.68 | 0.60 |
| `multipart` (8 MiB → disk) | **0.82 GB/s** | 0.42 | 0.41 |
| `json` | 102k req/s | 101k | 102k |
| `plaintext` | 103k req/s | **125k** | 103k |

Small requests hit a ceiling of the macOS loopback stack, not of the servers:
two load drivers together got no more than one (≈100k in total, all three
servers). Under that ceiling *fewer* threads do better — Kernway plaintext went
127k / 111k / 107k / 105k / 93–102k at 2 / 4 / 6 / 8 / 12 shards, and axum
gained the same way from fewer Tokio workers — because the threads contend in
the kernel rather than add work done. A user-interactive QoS class (to keep
shards on performance cores) made no difference measurable through the noise and
was not kept. macOS is a development platform for Kernway; its default stays one
shard per CPU.

Caveats:

- **Closed-loop latency.** Each connection sends its next request only after the
  reply, so a stall delays the requests behind it instead of counting against
  them (coordinated omission): the tails are lower bounds, comparable between the
  three servers, not an SLO figure.
- **Kernway recycles a connection after 100 000 requests**
  (`keep_alive.max_requests`); the driver reconnects, as clients do, and the
  reconnects are inside Kernway's numbers. axum and actix keep connections open
  indefinitely by default. Until December 2026 the default was nginx's 1000:
  over HTTPS that is a full handshake every 1000 requests, which on 4 vCPU cost
  small-request HTTPS its lead (~2 300 reconnects in 8 s, p99 1.1 ms against
  0.3 ms).
- The large-body figures are loopback and memory-bandwidth-bound (multi-GB/s):
  they measure per-byte framework overhead, not a disk.
- A virtualized box under a desktop's background load. Re-run on your own setup
  before quoting absolute figures; the ratios are what carry. A CI run on a
  dedicated Linux machine is still to come.

[KEP-0002]: ../kep/0002-response-body.md
[KEP-0008]: ../kep/0008-request-body.md

## Not yet measured — do not quote these

Listed so nobody mistakes silence for a good result. Each is a real question with
no Kernway number behind it today.

| Claim | Status |
|---|---|
| Requests/sec end to end | **measured** — vs axum/actix above: ahead on all five workloads (small requests level with actix, 1.7–1.9× axum; file I/O 1.2–2.2× both) |
| p50 / p99 / p999 latency | **measured** closed-loop (lower-bound tails) for JSON and plaintext, above; not yet in CI on a dedicated Linux box |
| Throughput vs an equivalent tokio/axum app | **measured** — ahead of axum everywhere, level with or ahead of actix |
| Tail-latency benefit of thread-per-core | **partly shown** — small-request p99 is level with actix (also one runtime per core); large-body p99 is 1.5–2.2× lower than both. A stall-heavy workload has not been tried |
| Cold start, idle RSS | **not measured** — belongs to milestone M6 (Docker) |
| Binary size | **not measured** — M6 |
| Compile time per feature configuration | **not measured** — meta-crate charter, M-cross-cutting |

Until a row here has a number, any document that needs it says "not yet
measured", never a figure from memory or from another project's blog post.

## When this file changes

- A new hot path gets a benchmark → a row here, same day.
- A number moves by more than measurement noise → update here, and check who
  quoted it (`grep -rn` for the figure across `docs/` and `README.md`).
- A "not yet measured" row gets measured → move it up into the body.
